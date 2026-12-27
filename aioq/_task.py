import contextlib
import inspect
import pydantic
import types
from . import _arguments
from . import _errors
from . import _queue
from collections.abc import Callable
from collections.abc import Coroutine
from collections.abc import Iterator
from collections.abc import Mapping
from contextvars import ContextVar
from dataclasses import KW_ONLY
from dataclasses import dataclass
from dataclasses import field
from datetime import timedelta
from typing import Any

type TaskFunc[**P] = Callable[P, Coroutine[Any, Any, None]]
"""An ``async def`` function that returns nothing."""

DEFAULT_RETRY_FOR = timedelta(hours=6)
DEFAULT_TIMEOUT = timedelta(minutes=5)


class _DirectCalls:
    """Whether tasks may be called directly."""

    def __init__(self) -> None:
        self._is_allowed_by_default = False
        self._is_allowed_here: ContextVar[bool | None] = ContextVar(
            'aioq._direct_calls', default=None
        )

    @property
    def is_allowed(self) -> bool:
        is_allowed_here = self._is_allowed_here.get()
        return (
            self._is_allowed_by_default if is_allowed_here is None else is_allowed_here
        )

    def set_default(self, is_allowed: bool) -> None:
        self._is_allowed_by_default = is_allowed

    @contextlib.contextmanager
    def scope(self, is_allowed: bool) -> Iterator[None]:
        with self._is_allowed_here.set(is_allowed):
            yield


_direct_calls = _DirectCalls()


def set_direct_calls_allowed(allowed: bool) -> None:
    """Sets whether tasks may be called directly, which runs them here and now.

    By default they may not, since ``await send_welcome_email(user_id)`` is also what
    someone writes who forgot to queue the call.

    This is for the whole process, so an app that wants another default sets it once, as
    it starts.  :func:`allow_direct_calls` is for one block.
    """
    _direct_calls.set_default(allowed)


def allow_direct_calls(allowed: bool = True) -> contextlib.AbstractContextManager[None]:
    """Lets tasks be called directly in a block, and in what the block starts::

    with aioq.allow_direct_calls():
        await send_welcome_email(user_id)
    """
    return _direct_calls.scope(allowed)


def _check_func(func: Callable[..., object]) -> None:
    if not inspect.iscoroutinefunction(func):
        raise TypeError('A task has to be an `async def` function.')

    returned = inspect.get_annotations(func, eval_str=True).get('return')
    if returned not in (None, types.NoneType):
        raise TypeError('A task has to return `None`: nothing receives its result.')


@dataclass(frozen=True, eq=False)
class TaskSpec[**P]:
    """A function that can be queued, with its name, its queue and its limits.

    Made by :meth:`aioq.Router.task`.
    """

    func: TaskFunc[P]
    """The function itself.  Calling it is never checked, unlike calling the spec."""

    name: str
    """What messages know the task by.  Queued messages carry it, so it outlives a
    renamed function only if it's given."""

    queue: _queue.Queue

    _: KW_ONLY

    timeout: timedelta = DEFAULT_TIMEOUT
    """How long one run may take before it's cancelled."""

    retry_for: timedelta = DEFAULT_RETRY_FOR
    """How long after it was due a call is still tried again, if it fails."""

    max_attempts: int | None = None
    """How many deliveries a call may have, on a broker that counts them.

    That's a firm limit: the task never runs more often.  It may run less often, since
    deliveries that found the app down count too.
    """

    _arguments_schema: _arguments.ArgumentsSchema = field(init=False, repr=False)

    def __post_init__(self) -> None:
        _check_func(self.func)
        if self.timeout <= timedelta(0):
            raise ValueError('`timeout` has to be positive.')
        if self.retry_for < timedelta(0):
            raise ValueError('`retry_for` cannot be negative.')
        if self.max_attempts is not None and self.max_attempts < 1:
            raise ValueError('`max_attempts` has to be at least 1.')

        schema = _arguments.ArgumentsSchema(self.func)
        object.__setattr__(self, '_arguments_schema', schema)
        object.__setattr__(self, '__doc__', self.func.__doc__)

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Coroutine[Any, Any, None]:
        """Runs the task here and now, if direct calls are allowed.

        Raises:
            DirectCallError: Direct calls aren't allowed here.
        """
        if not _direct_calls.is_allowed:
            func_name = self.func.__name__
            raise _errors.DirectCallError(
                f'Task {self.name!r} was called directly, which would run it here and '
                f'now. To queue it, use `await client.send({func_name}.bind(...))`. To '
                f'run it, use `{func_name}.func(...)`, or allow direct calls: in a '
                'block with `aioq.allow_direct_calls()`, or everywhere with '
                '`aioq.set_direct_calls_allowed(True)`.'
            )
        return self.func(*args, **kwargs)

    def bind(self, *args: P.args, **kwargs: P.kwargs) -> TaskCall:
        """Makes a call of this task, to be sent with :meth:`aioq.Client.send`.

        Pydantic models are sent by their fields: private attributes and computed fields
        stay behind.  A union of models needs a discriminator if its order may change.

        Raises:
            ArgumentsError: An argument has the wrong type, or changes on the way
                through JSON.
            TypeError: The arguments don't match the function's signature.
        """
        return TaskCall(
            spec=self, arguments=self._arguments_schema.encode(args, kwargs)
        )

    def restore(
        self,
        arguments: Mapping[str, pydantic.JsonValue],
    ) -> inspect.BoundArguments:
        """Turns a message's arguments back into what the function takes.

        Raises:
            ArgumentsError: They don't fit the function's signature.
        """
        return self._arguments_schema.decode(arguments)


@dataclass(frozen=True, kw_only=True)
class TaskCall:
    """A task with checked arguments.

    It's a plain value: it has no ID, and nobody has sent it.
    """

    spec: TaskSpec[...]

    arguments: Mapping[str, pydantic.JsonValue] = field(repr=False)
    """The arguments that were passed, as JSON values by parameter name."""
