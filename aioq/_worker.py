"""What brokers that are pulled from have in common: running, renewing and draining."""

import asyncio
import enum
import logging
from . import _registry
from collections.abc import Collection
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from datetime import timedelta
from typing import Any
from typing import Protocol

_logger = logging.getLogger(__name__)

_FIRST_WAIT_AFTER_ERROR = 0.1
_LONGEST_WAIT_AFTER_ERROR = 10.0

_SHORTEST_PULL = 0.1
"""How long an empty pull takes at least, for a broker that doesn't wait for messages."""

_RENEW_AGAIN_AFTER_ERROR = 1.0

_SETTLE_FOR = 50.0
"""How long to keep telling the broker how a run ended, if that fails.  That's most of the
time that it keeps a message for this worker, since a dead connection isn't noticed at
once."""

_LAST_STEPS_TIMEOUT = 4.0
_CUT_OFF_TIMEOUT = 1.0
"""How long the last steps of a shutdown may take after draining, and then how long they
may take to end when they're cancelled."""


class TemporaryError(Exception):
    """The broker can't be reached, or is too busy."""

    def __init__(self, message: str, *, may_have_arrived: bool) -> None:
        super().__init__(message)
        self.may_have_arrived = may_have_arrived


class Lease(Protocol):
    """A message that the broker keeps for this worker, for a while.

    What it asks of the broker raises :class:`TemporaryError` where it's worth trying
    again.  None of it may take forever.
    """

    @property
    def message_id(self) -> str:
        """The broker's own ID, which stays the same when it delivers again."""

    @property
    def delivery(self) -> _registry.Delivery: ...

    async def renew(self) -> None:
        """Keeps the message for a while longer."""

    async def acknowledge(self) -> None:
        """Tells the broker that the message is dealt with."""

    async def retry_later(self) -> None:
        """Lets the broker deliver the message again, after a wait."""

    async def give_back(self) -> None:
        """Lets the broker deliver the message again at once, to anyone."""


class Source(Protocol):
    """Where a worker gets its messages."""

    @property
    def renew_every(self) -> timedelta:
        """How often to renew a lease, which is also done as soon as there is one."""

    async def pull(self, max_messages: int) -> Sequence[Lease]:
        """Waits for messages, though not forever, and returns those that there are.

        Raises:
            TemporaryError: It's worth trying again.
        """


class _Ending(enum.Enum):
    ACKNOWLEDGE = enum.auto()
    RETRY_LATER = enum.auto()
    GIVE_BACK = enum.auto()


@dataclass(eq=False)
class _Held:
    """A message that this worker is running, or telling the broker about."""

    lease: Lease
    is_over: asyncio.Event = field(default_factory=asyncio.Event)
    is_new: asyncio.Event = field(default_factory=asyncio.Event)
    is_cut_off: bool = False
    renewing: asyncio.Task[None] | None = None

    def replace_lease(self, lease: Lease) -> None:
        """Goes by a newer delivery, since the broker may not accept the old one."""
        self.lease = lease
        self.is_new.set()


async def _wait_for_any(
    tasks: Collection[asyncio.Task[Any]],
    events: Collection[asyncio.Event],
    timeout: float | None = None,
) -> None:
    """Waits until a task is done, an event is set, or the time is up."""
    waiters = [asyncio.create_task(x.wait()) for x in events]
    try:
        await asyncio.wait(
            [*tasks, *waiters],
            timeout=timeout,
            return_when=asyncio.FIRST_COMPLETED,
        )
    finally:
        for waiter in waiters:
            waiter.cancel()


def is_cancelled_from_within() -> bool:
    """Whether a cancellation just caught came from what was awaited, and not from
    whoever wants this task to end."""
    current = asyncio.current_task()
    return current is None or not current.cancelling()


async def _keep_renewing(held: _Held, every: timedelta) -> None:
    """Renews until the run is over.

    This is never cancelled, since a request that's cut off can still arrive, and undo
    what the broker is told after it.
    """
    while not held.is_over.is_set():
        wait = every.total_seconds()
        held.is_new.clear()
        try:
            await held.lease.renew()
        except Exception as error:  # pylint: disable=broad-exception-caught
            wait = _RENEW_AGAIN_AFTER_ERROR
            _logger.warning('Failed to renew a message: %s', error)
        await _wait_for_any([], [held.is_over, held.is_new], wait)


async def _tell(lease: Lease, ending: _Ending) -> None:
    if ending is _Ending.ACKNOWLEDGE:
        await lease.acknowledge()
    elif ending is _Ending.RETRY_LATER:
        await lease.retry_later()
    else:
        await lease.give_back()


async def _keep_telling(held: _Held, ending: _Ending) -> None:
    """Tells the broker how a run ended.

    If that keeps failing, then the broker delivers the message again in time, which a
    task has to allow for anyway.
    """
    loop = asyncio.get_running_loop()
    give_up_at = loop.time() + _SETTLE_FOR
    wait = _FIRST_WAIT_AFTER_ERROR
    is_over = False
    while not is_over:
        lease = held.lease
        try:
            await _tell(lease, ending)
            is_over = held.lease is lease
        except TemporaryError as error:
            # The error may be all that's left of a cancellation.
            is_cut_off = not is_cancelled_from_within()
            is_over = is_cut_off or loop.time() + wait > give_up_at
            _logger.warning('Failed to %s a message: %s', ending.name.lower(), error)
            if not is_over:
                await asyncio.sleep(wait)
                wait = min(wait * 2, _LONGEST_WAIT_AFTER_ERROR)
        except Exception:  # pylint: disable=broad-exception-caught
            is_over = True
            _logger.exception('Failed to %s a message', ending.name.lower())


class _Worker:
    """Pulls, runs and settles, each in tasks of their own.

    Nothing here is stopped by cancelling it, but for runs that are out of time.  So
    every message that arrives gets an ending.
    """

    def __init__(
        self,
        source: Source,
        handler: _registry.Handler,
        *,
        stop: asyncio.Event,
        max_concurrent: int,
        drain_timeout: timedelta,
    ) -> None:
        self._source = source
        self._handler = handler
        self._stop = stop
        self._hurry = asyncio.Event()
        self._max_concurrent = max_concurrent
        self._drain_timeout = drain_timeout
        self._held: dict[str, _Held] = {}
        self._runs: dict[asyncio.Task[_Ending], _Held] = {}
        self._settlings: set[asyncio.Task[None]] = set()

    def hurry(self) -> None:
        """Stops without letting runs finish."""
        self._hurry.set()

    @property
    def _is_stopping(self) -> bool:
        return self._stop.is_set() or self._hurry.is_set()

    async def _wait_unless_stopping(
        self,
        tasks: Collection[asyncio.Task[Any]],
        timeout: float | None = None,
    ) -> None:
        await _wait_for_any(tasks, [self._stop, self._hurry], timeout)

    async def _settle(self, held: _Held, ending: _Ending) -> None:
        held.is_over.set()
        if ending is not _Ending.ACKNOWLEDGE and held.renewing is not None:
            # A renewal that arrives late would undo the wait.
            await asyncio.wait([held.renewing])
        try:
            await _keep_telling(held, ending)
        finally:
            self._held.pop(held.lease.message_id, None)
        if held.renewing is not None:
            await asyncio.wait([held.renewing])

    def _start_settling(self, held: _Held, ending: _Ending) -> None:
        settling = asyncio.create_task(self._settle(held, ending))
        self._settlings.add(settling)
        settling.add_done_callback(self._settlings.discard)

    async def _run(self, delivery: _registry.Delivery) -> _Ending:
        ending = _Ending.RETRY_LATER
        try:
            if _registry.is_settled(await self._handler(delivery)):
                ending = _Ending.ACKNOWLEDGE
        except asyncio.CancelledError:
            if not is_cancelled_from_within():
                raise
            _logger.exception(
                'The handler was cancelled from within, to be tried again'
            )
        except Exception:  # pylint: disable=broad-exception-caught
            _logger.exception('The handler raised, so the message will be tried again')
        return ending

    def _end(self, run: asyncio.Task[_Ending]) -> None:
        """Settles a run, from outside, since a task that's cancelled before it starts
        never runs any of its code."""
        held = self._runs.pop(run)
        ending = _Ending.RETRY_LATER
        if run.cancelled():
            # A task can also cancel itself, and would do so again at once.
            if held.is_cut_off:
                ending = _Ending.GIVE_BACK
        elif run.exception() is not None:
            _logger.error(
                'The handler raised, so the message will be tried again',
                exc_info=run.exception(),
            )
        else:
            ending = run.result()
        self._start_settling(held, ending)

    def _start(self, lease: Lease) -> None:
        held = _Held(lease)
        self._held[lease.message_id] = held
        held.renewing = asyncio.create_task(
            _keep_renewing(held, self._source.renew_every)
        )
        run = asyncio.create_task(self._run(lease.delivery))
        self._runs[run] = held
        run.add_done_callback(self._end)

    def _take(self, lease: Lease) -> None:
        held = self._held.get(lease.message_id)
        if held is not None:
            # The broker took it back, such as when it couldn't be reached for long.
            _logger.warning('A message came again while it was still running')
            held.replace_lease(lease)
        elif self._is_stopping:
            self._start_settling(_Held(lease), _Ending.GIVE_BACK)
        else:
            self._start(lease)

    async def _pull_once(self, max_messages: int) -> Sequence[Lease]:
        """Pulls, and cuts that short when it's time to stop."""
        pulling = asyncio.create_task(self._source.pull(max_messages))
        await self._wait_unless_stopping([pulling])
        if not pulling.done():
            pulling.cancel()
            await asyncio.wait([pulling])
        return () if pulling.cancelled() else pulling.result()

    async def _pull(self, max_messages: int) -> Sequence[Lease]:
        wait = _FIRST_WAIT_AFTER_ERROR
        leases: Sequence[Lease] | None = None
        while leases is None and not self._is_stopping:
            try:
                leases = await self._pull_once(max_messages)
            except TemporaryError as error:
                _logger.warning('Failed to pull, trying again in %s s: %s', wait, error)
                await self._wait_unless_stopping([], wait)
                wait = min(wait * 2, _LONGEST_WAIT_AFTER_ERROR)
        return leases or ()

    async def _pull_until_stopped(self) -> None:
        loop = asyncio.get_running_loop()
        while not self._is_stopping:
            # It asks for as many as there's room for, so that none has to wait here.
            room = self._max_concurrent - len(self._held)
            if room <= 0:
                await self._wait_unless_stopping([*self._runs, *self._settlings])
            else:
                started_at = loop.time()
                leases = await self._pull(room)
                for lease in leases:
                    self._take(lease)

                wait = started_at + _SHORTEST_PULL - loop.time()
                if not leases and wait > 0:
                    await self._wait_unless_stopping([], wait)

    async def _drain(self) -> None:
        """Lets what's running finish, and cancels what takes too long."""
        loop = asyncio.get_running_loop()
        drain_until = loop.time() + self._drain_timeout.total_seconds()
        while self._runs and not self._hurry.is_set() and drain_until - loop.time() > 0:
            await _wait_for_any(self._runs, [self._hurry], drain_until - loop.time())

        if self._runs:
            _logger.warning('Cancelling %s runs, to be tried again', len(self._runs))
            for run, held in self._runs.items():
                held.is_cut_off = True
                run.cancel()

    async def _take_last_steps(self) -> None:
        loop = asyncio.get_running_loop()
        give_up_at = loop.time() + _LAST_STEPS_TIMEOUT
        while (self._runs or self._settlings) and give_up_at - loop.time() > 0:
            await asyncio.wait(
                [*self._runs, *self._settlings],
                timeout=give_up_at - loop.time(),
                return_when=asyncio.FIRST_COMPLETED,
            )

        if self._runs or self._settlings:
            _logger.error(
                'Stopping with %s runs that ignored being cancelled, and %s messages '
                'that the broker was not told about',
                len(self._runs),
                len(self._settlings),
            )
        for held in self._held.values():
            held.is_over.set()
        renewings = [x.renewing for x in self._held.values() if x.renewing is not None]
        remaining = [*self._settlings, *renewings]
        for task in remaining:
            task.cancel()
        if remaining:
            await asyncio.wait(remaining, timeout=_CUT_OFF_TIMEOUT)

    async def work(self) -> None:
        try:
            await self._pull_until_stopped()
        finally:
            await self._drain()
            await self._take_last_steps()


async def work(
    source: Source,
    handler: _registry.Handler,
    *,
    stop: asyncio.Event,
    max_concurrent: int,
    drain_timeout: timedelta,
) -> None:
    """Runs what the source has until it's told to stop, and then drains.

    When it's cancelled, it cancels what's running, and still gives that back.
    """
    if max_concurrent < 1:
        raise ValueError('`max_concurrent` has to be at least 1.')

    worker = _Worker(
        source,
        handler,
        stop=stop,
        max_concurrent=max_concurrent,
        drain_timeout=drain_timeout,
    )
    working = asyncio.create_task(worker.work())
    cancellation: asyncio.CancelledError | None = None
    while not working.done():
        try:
            await asyncio.wait([working])
        except asyncio.CancelledError as error:
            cancellation = error
            worker.hurry()

    if cancellation is not None:
        if not working.cancelled() and working.exception() is not None:
            _logger.error('The worker failed', exc_info=working.exception())
        # Whoever cancelled may recognize it by the exception itself, as anyio does.
        raise cancellation
    working.result()
