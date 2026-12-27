"""What brokers that are pulled from have in common: running, renewing and draining."""

import asyncio
import contextlib
import logging
from . import _registry
from collections.abc import Coroutine
from collections.abc import Sequence
from datetime import timedelta
from typing import Any
from typing import Protocol

_logger = logging.getLogger(__name__)

_FIRST_WAIT_AFTER_ERROR = 0.1
_LONGEST_WAIT_AFTER_ERROR = 10.0


class Lease(Protocol):
    """A message that the broker keeps for this worker, for a while."""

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
    def renew_first_after(self) -> timedelta:
        """When to renew a new lease, which may be shorter than a renewed one."""

    @property
    def renew_every(self) -> timedelta: ...

    async def pull(self, max_messages: int) -> Sequence[Lease]:
        """Waits for messages, though not forever, and returns those that there are.

        Raises:
            TemporaryError: It's worth trying again.
        """


class TemporaryError(Exception):
    """The broker can't be reached, or is too busy."""


async def _settle(action: Coroutine[Any, Any, None], what: str) -> None:
    """Tells the broker how a delivery ended.

    If that fails, then the broker delivers the message again in time, which a task has
    to allow for anyway.
    """
    try:
        await action
    except Exception:  # pylint: disable=broad-exception-caught
        _logger.warning('Failed to %s a message', what, exc_info=True)


async def _finish(action: Coroutine[Any, Any, None]) -> None:
    """Sees the last step of a run through, even if the run is cancelled meanwhile."""
    task = asyncio.create_task(action)
    while not task.done():
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.shield(task)


async def _keep_renewing(lease: Lease, source: Source) -> None:
    wait = source.renew_first_after
    while True:
        await asyncio.sleep(wait.total_seconds())
        await _settle(lease.renew(), 'renew')
        wait = source.renew_every


async def _run(lease: Lease, handler: _registry.Handler, source: Source) -> None:
    outcome: object = None
    is_over = False
    renewing = asyncio.create_task(_keep_renewing(lease, source))
    try:
        outcome = await handler(lease.delivery)
        is_over = True
    except Exception:  # pylint: disable=broad-exception-caught
        is_over = True
        _logger.exception('The handler raised, so the message will be tried again')
    finally:
        renewing.cancel()
        if _registry.is_settled(outcome):
            settling = _settle(lease.acknowledge(), 'acknowledge')
        elif is_over:
            settling = _settle(lease.retry_later(), 'give back')
        else:
            settling = _settle(lease.give_back(), 'give back')
        await _finish(settling)


class _Worker:
    def __init__(
        self,
        source: Source,
        handler: _registry.Handler,
        max_concurrent: int,
    ) -> None:
        self._source = source
        self._handler = handler
        self._max_concurrent = max_concurrent
        self._runs: set[asyncio.Task[None]] = set()

    async def _pull(self) -> Sequence[Lease]:
        """Asks for as many messages as there's room for, so that none has to wait."""
        wait = _FIRST_WAIT_AFTER_ERROR
        leases: Sequence[Lease] | None = None
        while leases is None:
            try:
                leases = await self._source.pull(self._max_concurrent - len(self._runs))
            except TemporaryError as error:
                _logger.warning('Failed to pull, trying again in %s s: %s', wait, error)
                await asyncio.sleep(wait)
                wait = min(wait * 2, _LONGEST_WAIT_AFTER_ERROR)
        return leases

    async def pull_forever(self) -> None:
        while True:
            if len(self._runs) >= self._max_concurrent:
                await asyncio.wait(self._runs, return_when=asyncio.FIRST_COMPLETED)

            for lease in await self._pull():
                run = asyncio.create_task(_run(lease, self._handler, self._source))
                self._runs.add(run)
                run.add_done_callback(self._runs.discard)

    async def drain(self, timeout: timedelta | None) -> None:
        """Lets what's running finish, and cancels what takes longer than this."""
        if self._runs and timeout is not None:
            await asyncio.wait(self._runs, timeout=timeout.total_seconds())

        if self._runs:
            _logger.warning('Cancelling %s runs, to be tried again', len(self._runs))
            for run in self._runs:
                run.cancel()
            await asyncio.wait(self._runs)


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
    worker = _Worker(source, handler, max_concurrent)
    pulling = asyncio.create_task(worker.pull_forever())
    stopping = asyncio.create_task(stop.wait())
    drain_for: timedelta | None = None
    try:
        await asyncio.wait([pulling, stopping], return_when=asyncio.FIRST_COMPLETED)
        drain_for = drain_timeout
    finally:
        pulling.cancel()
        stopping.cancel()
        try:
            await worker.drain(drain_for)
        except asyncio.CancelledError:
            await worker.drain(None)
            raise

    with contextlib.suppress(asyncio.CancelledError):
        await pulling
