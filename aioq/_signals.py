import asyncio
import contextlib
import signal
from collections.abc import AsyncIterator
from collections.abc import Sequence


@contextlib.asynccontextmanager
async def stop_on_signals(
    signals: Sequence[signal.Signals] = (signal.SIGTERM, signal.SIGINT),
) -> AsyncIterator[asyncio.Event]:
    """Gives an event that's set when the process is asked to stop.

    It's for a pull worker, which then finishes what it's running::

        async with aioq.stop_on_signals() as stop:
            await aioq.pubsub.pull(registry.handle, subscription, stop=stop, ...)

    A second signal does what it would have without this, so that pressing Ctrl-C again
    ends the process sooner.

    Aioq never handles signals unless it's asked to like this.
    """
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    previous = {x: signal.getsignal(x) for x in signals}

    def restore() -> None:
        for x, handler in previous.items():
            if loop.remove_signal_handler(x) and handler is not None:
                signal.signal(x, handler)

    def handle() -> None:
        stop.set()
        restore()

    for x in signals:
        loop.add_signal_handler(x, handle)
    try:
        yield stop
    finally:
        restore()
