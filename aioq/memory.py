"""A broker that lives in the process's memory, for tests and for local use.

Messages take the same path as through a real broker, as bytes and back, so what couldn't
be queued for real can't be queued here either.  They're gone when the process ends.
"""

import asyncio
import contextlib
import logging
from . import _message
from . import _registry
from . import _sender
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from datetime import timezone

_logger = logging.getLogger(__name__)

_NO_LIMITS = _sender.Limits()

_SETTLED = (_registry.Outcome.DONE, _registry.Outcome.FAILED)


@dataclass(frozen=True, kw_only=True)
class _Entry:
    body: bytes
    due_at: datetime
    delivery_count: int = 0


async def _call(
    handler: _registry.Handler,
    delivery: _registry.Delivery,
) -> _registry.Outcome:
    return await handler(delivery)


class Broker:
    """One queue, kept in memory.

    It's an :class:`aioq.Sender`, so a test gives it to the client::

        broker = aioq.memory.Broker(limits=aioq.cloud_tasks.LIMITS)
        client = aioq.Client({EMAILS: broker})
        ...
        await broker.run_until_empty(registry.handle)
    """

    def __init__(self, *, limits: _sender.Limits = _NO_LIMITS) -> None:
        """
        Args:
            limits: What the broker can do.  Give it those of the broker that it stands
                in for, so that a test finds what that one would refuse.
        """
        self._limits = limits
        self._entries: list[_Entry] = []
        self._waiters: set[asyncio.Future[None]] = set()

    @property
    def limits(self) -> _sender.Limits:
        return self._limits

    @property
    def messages(self) -> tuple[_message.Message, ...]:
        """The messages that are waiting, in the order that they're due."""
        loaded = [_message.load(x.body) for x in self._entries]
        return tuple(x for x in loaded if isinstance(x, _message.Message))

    def _put(self, entry: _Entry) -> None:
        self._entries.append(entry)
        self._entries.sort(key=lambda x: x.due_at)
        for waiter in self._waiters:
            if not waiter.done():
                waiter.set_result(None)

    async def _wait_for_change(self, timeout: float | None) -> None:
        waiter = asyncio.get_running_loop().create_future()
        self._waiters.add(waiter)
        try:
            await asyncio.wait([waiter], timeout=timeout)
        finally:
            self._waiters.discard(waiter)

    def _put_back(self, entry: _Entry, wait: timedelta) -> None:
        self._put(
            _Entry(
                body=entry.body,
                due_at=datetime.now(timezone.utc) + wait,
                delivery_count=entry.delivery_count + 1,
            )
        )

    async def send(self, dispatch: _sender.Dispatch) -> None:
        due_at = dispatch.due_at or datetime.now(timezone.utc)
        self._put(_Entry(body=dispatch.body, due_at=due_at))

    async def run_until_empty(
        self,
        handler: _registry.Handler,
        *,
        max_deliveries: int = 10,
    ) -> None:
        """Delivers each message, and those they send in turn, until none is left.

        It doesn't wait: a delayed message is delivered at once, and so is one that has
        to be tried again.

        Raises:
            RuntimeError: A message was delivered ``max_deliveries`` times, and still
                has to be tried again.  It stays in the queue.
        """
        while self._entries:
            entry = self._entries.pop(0)
            count = entry.delivery_count + 1
            delivery = _registry.Delivery(body=entry.body, count=count)
            outcome = _registry.Outcome.RETRY
            try:
                # In an asyncio task of its own, as a real delivery would be, so that
                # what it sets in a `ContextVar` ends with it.
                outcome = await asyncio.create_task(_call(handler, delivery))
            finally:
                if outcome not in _SETTLED:
                    self._put_back(entry, timedelta(0))

            if outcome not in _SETTLED and count >= max_deliveries:
                raise RuntimeError(
                    f'A message still has to be tried again after {count} deliveries. '
                    'The log says why.'
                )

    async def _take_due(self) -> _Entry:
        """Waits for the next message to be due, and takes it."""
        entry: _Entry | None = None
        while entry is None:
            wait: float | None = None
            if self._entries:
                until_due = self._entries[0].due_at - datetime.now(timezone.utc)
                wait = until_due.total_seconds()

            if wait is not None and wait <= 0:
                entry = self._entries.pop(0)
            else:
                await self._wait_for_change(wait)
        return entry

    async def _deliver(
        self,
        entry: _Entry,
        handler: _registry.Handler,
        retry_wait: timedelta,
        slots: asyncio.Semaphore,
    ) -> None:
        delivery = _registry.Delivery(body=entry.body, count=entry.delivery_count + 1)
        outcome = _registry.Outcome.RETRY
        try:
            outcome = await handler(delivery)
        except Exception:  # pylint: disable=broad-exception-caught
            _logger.exception('The handler raised, so the message will be tried again')
        finally:
            if outcome not in _SETTLED:
                self._put_back(entry, retry_wait)
            slots.release()

    async def _serve(
        self,
        handler: _registry.Handler,
        retry_wait: timedelta,
        max_concurrent: int,
    ) -> None:
        slots = asyncio.Semaphore(max_concurrent)
        async with asyncio.TaskGroup() as group:
            while True:
                await slots.acquire()
                entry = await self._take_due()
                group.create_task(self._deliver(entry, handler, retry_wait, slots))

    @contextlib.asynccontextmanager
    async def serving(
        self,
        handler: _registry.Handler,
        *,
        retry_wait: timedelta = timedelta(seconds=1),
        max_concurrent: int = 10,
    ) -> AsyncIterator[None]:
        """Delivers messages in the background for as long as the block lasts.

        This is for running an app locally.  Unlike :meth:`run_until_empty`, it waits
        until a message is due, and before trying one again.  Leaving the block cancels
        what's still running, and those messages go back in the queue.
        """
        server = asyncio.create_task(self._serve(handler, retry_wait, max_concurrent))
        try:
            yield
        finally:
            server.cancel()
            # Unlike awaiting it, this tells its cancellation from one of our own.
            await asyncio.wait([server])
            if not server.cancelled():
                server.result()
