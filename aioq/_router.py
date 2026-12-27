from . import _queue
from . import _task
from collections.abc import Callable
from collections.abc import Mapping
from datetime import timedelta
from types import MappingProxyType


class Router:
    """The tasks of one module, which share a queue.

    Each module makes its own, and the app names them all when it starts
    (:class:`aioq.Registry`)::

        router = aioq.Router(EMAILS)

        @router.task(timeout=timedelta(seconds=30))
        async def send_welcome_email(user_id: str) -> None: ...
    """

    def __init__(self, queue: _queue.Queue) -> None:
        self._queue = queue
        self._specs: dict[str, _task.TaskSpec[...]] = {}

    @property
    def specs(self) -> Mapping[str, _task.TaskSpec[...]]:
        """The tasks, by name."""
        return MappingProxyType(self._specs)

    def task[**P](
        self,
        name: str | None = None,
        *,
        timeout: timedelta = _task.DEFAULT_TIMEOUT,
        retry_for: timedelta = _task.DEFAULT_RETRY_FOR,
        max_attempts: int | None = None,
    ) -> Callable[[_task.TaskFunc[P]], _task.TaskSpec[P]]:
        """Makes a task of an ``async def`` function that returns nothing.

        Args:
            name: What messages know the task by; the function's name by default.  Give
                one before renaming a function whose calls may still be queued.
            timeout: How long one run may take before it's cancelled.
            retry_for: How long after it was due a call is still tried again, if it
                fails.
            max_attempts: How many deliveries a call may have, at most.  It needs a
                broker that counts them.

        Raises:
            TypeError: The function isn't ``async``, returns something, or has a
                parameter that can't be sent.
            ValueError: The router has a task of that name already.
        """

        if name is not None and not isinstance(name, str):
            raise TypeError('Use `@router.task()`, with the parentheses.')

        def decorate(func: _task.TaskFunc[P]) -> _task.TaskSpec[P]:
            spec = _task.TaskSpec(
                func,
                name if name is not None else func.__name__,
                self._queue,
                timeout=timeout,
                retry_for=retry_for,
                max_attempts=max_attempts,
            )
            if spec.name in self._specs:
                raise ValueError(f'The router already has a task {spec.name!r}.')

            self._specs[spec.name] = spec
            return spec

        return decorate
