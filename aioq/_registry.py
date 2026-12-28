import asyncio
import enum
import inspect
import logging
from . import _attempt
from . import _errors
from . import _message
from . import _router
from . import _task
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from datetime import timedelta
from datetime import timezone

_logger = logging.getLogger(__name__)

_DEFAULT_MAX_DELIVERIES = 100
_DEFAULT_RETRY_REJECTED_FOR = timedelta(hours=1)


@dataclass(frozen=True, kw_only=True)
class Delivery:
    """One time that a broker handed over a message."""

    body: bytes = field(repr=False)

    count: int | None = None
    """Which delivery of the message this is, from 1, if the broker counts them."""


class Outcome(enum.Enum):
    """What a driver should tell its broker."""

    DONE = 'done'
    """The task ran.  Acknowledge the message."""

    RETRY = 'retry'
    """Deliver the message again, after the broker's usual wait."""

    FAILED = 'failed'
    """The call failed for good, and the app has been told.  Acknowledge the message."""


def is_settled(outcome: object) -> bool:
    """Whether a message is dealt with, so that it needn't be delivered again.

    A driver asks this rather than comparing the outcome itself, so that a handler which
    forgets to return one doesn't lose messages.
    """
    return outcome in (Outcome.DONE, Outcome.FAILED)


type Handler = Callable[[Delivery], Awaitable[Outcome]]
"""What drivers give each delivery to: :meth:`Registry.handle`, or a function that wraps
it to set something up for each run.

A driver should have a message delivered again unless :func:`aioq.is_settled` says that
it's dealt with, and when the handler raises.
"""


@dataclass(frozen=True, kw_only=True)
class Failure:
    """A call that failed for good."""

    error: Exception
    """What went wrong the last time."""

    body: bytes = field(repr=False)
    """The message as it was delivered.  :func:`aioq.load_message` reads it again."""

    message: _message.Message | None
    """The message, unless this version of aioq can't read it."""

    delivery_count: int | None


type FailureHandler = Callable[[Failure], Awaitable[None]]


async def log_failure(failure: Failure) -> None:
    """Logs that a call failed for good, and nothing else.

    The call is lost.  Its arguments aren't logged, since they may be private.
    """
    message = failure.message
    _logger.error(
        'Task %s failed for good (message %s): %r',
        message.task if message is not None else 'unknown',
        message.id if message is not None else 'unknown',
        failure.error,
    )


def _collect_specs(
    routers: tuple[_router.Router, ...],
) -> dict[str, _task.TaskSpec[...]]:
    specs: dict[str, _task.TaskSpec[...]] = {}
    for router in routers:
        for name, spec in router.specs.items():
            if name in specs:
                raise ValueError(f'Two tasks are named {name!r}.')
            specs[name] = spec
    return specs


def _count_cancellations() -> int:
    current = asyncio.current_task()
    return current.cancelling() if current is not None else 0


async def _run_task(
    spec: _task.TaskSpec[...],
    arguments: inspect.BoundArguments,
    message: _message.Message,
    delivery_count: int | None,
) -> Exception | None:
    """Runs a task, and returns the error that it failed with, if any."""
    attempt = _attempt.Attempt(
        message_id=message.id,
        task=message.task,
        delivery_count=delivery_count,
        deadline=datetime.now(timezone.utc) + spec.timeout,
        headers=message.headers,
    )
    failure: Exception | None = None
    cancellations_before = _count_cancellations()

    def is_being_cancelled() -> bool:
        """Whether the driver is stopping, so that how the run ended says nothing."""
        return _count_cancellations() > cancellations_before

    try:
        with _attempt.set_current_attempt(attempt):
            async with asyncio.timeout(spec.timeout.total_seconds()) as timeout:
                await spec.func(*arguments.args, **arguments.kwargs)
        # A task that cleans up and then returns may not have done its work.
        if is_being_cancelled():
            raise asyncio.CancelledError
        if timeout.expired():
            raise TimeoutError(f'The task ran for longer than {spec.timeout}.')
    except asyncio.CancelledError as error:
        if is_being_cancelled():
            raise
        failure = RuntimeError('The task was cancelled from within.')
        failure.__cause__ = error
    except Exception as error:  # pylint: disable=broad-exception-caught
        if is_being_cancelled():
            # The task's cleanup failed, which says nothing about the task.
            raise asyncio.CancelledError() from error
        failure = error
    return failure


def _is_giving_up(error: Exception) -> bool:
    """Whether the task gave up, perhaps from inside a task group."""
    if isinstance(error, ExceptionGroup):
        is_giving_up = error.subgroup(_errors.GiveUp) is not None
    else:
        is_giving_up = isinstance(error, _errors.GiveUp)
    return is_giving_up


class Registry:
    """Knows an app's tasks, and runs the messages that a driver delivers."""

    def __init__(
        self,
        *routers: _router.Router,
        on_failure: FailureHandler,
        retry_rejected_for: timedelta = _DEFAULT_RETRY_REJECTED_FOR,
        max_deliveries: int = _DEFAULT_MAX_DELIVERIES,
    ) -> None:
        """
        Args:
            routers: Every router whose tasks may arrive.
            on_failure: Called when a call fails for good.  Nothing else keeps the call,
                so this is where to store it or alert someone.  The message is only
                acknowledged once this returns, so it may be called again for the same
                message.  :func:`aioq.log_failure` only logs.
            retry_rejected_for: How long after it was sent to try again a message that
                doesn't fit the code.  It has to be longer than any receiver lags behind
                a sender, such as during a rollout.
            max_deliveries: How often a message may be delivered.  Past that it fails
                without being run.  This is for tasks that take their process down, where nothing
                else can count, so it should be well above what an outage causes.

        Raises:
            ValueError: Two tasks have the same name.
        """
        self._specs = _collect_specs(routers)
        self._on_failure = on_failure
        self._retry_rejected_for = retry_rejected_for
        self._max_deliveries = max_deliveries

    async def _fail(
        self,
        delivery: Delivery,
        message: _message.Message | None,
        error: Exception,
    ) -> Outcome:
        failure = Failure(
            error=error,
            body=delivery.body,
            message=message,
            delivery_count=delivery.count,
        )
        outcome = Outcome.FAILED
        try:
            await self._on_failure(failure)
        except Exception:  # pylint: disable=broad-exception-caught
            _logger.exception('`on_failure` failed, so the message will be tried again')
            outcome = Outcome.RETRY
        return outcome

    async def _reject(
        self,
        delivery: Delivery,
        message: _message.Message | _message.NewerMessage,
        error: Exception,
    ) -> Outcome:
        """Turns down a message that doesn't fit the code.

        It may have been sent by newer code than this, so another instance may take it.
        That can't be so any more once it's old enough.
        """
        age = datetime.now(timezone.utc) - message.sent_at
        if age < self._retry_rejected_for:
            _logger.warning(
                'Message %s rejected, to be tried again: %s', message.id, error
            )
            outcome = Outcome.RETRY
        else:
            readable = message if isinstance(message, _message.Message) else None
            outcome = await self._fail(delivery, readable, error)
        return outcome

    def _get_spec(self, message: _message.Message) -> _task.TaskSpec[...]:
        spec = self._specs.get(message.task)
        if spec is None:
            raise _errors.UnknownTaskError(f'No task is named {message.task!r}.')
        return spec

    def make_call(self, message: _message.Message) -> _task.TaskCall:
        """Makes the call that a message was sent for, so that it can be sent again.

        This is for a call that failed for good.  Sending it makes a new message, with
        an age of its own.

        Raises:
            ArgumentsError: The arguments don't fit the task's signature.
            UnknownTaskError: There's no such task.
        """
        spec = self._get_spec(message)
        spec.restore(message.arguments)
        return _task.TaskCall(spec=spec, arguments=message.arguments)

    def _resolve(
        self,
        loaded: _message.Message | _message.NewerMessage,
    ) -> tuple[_message.Message, _task.TaskSpec[...], inspect.BoundArguments]:
        """Finds the message's task, and checks its arguments.

        Raises:
            ArgumentsError: The arguments don't fit the task's signature.
            NewerFormatError: The message is in a format that this can't read.
            UnknownTaskError: There's no such task.
        """
        message = _message.require_readable(loaded)
        spec = self._get_spec(message)
        return message, spec, spec.restore(message.arguments)

    async def _run(
        self,
        delivery: Delivery,
        message: _message.Message,
        spec: _task.TaskSpec[...],
        arguments: inspect.BoundArguments,
    ) -> Outcome:
        error = await _run_task(spec, arguments, message, delivery.count)
        if error is None:
            _logger.info('Task %s done (message %s)', message.task, message.id)
            outcome = Outcome.DONE
        elif _is_giving_up(error) or self._is_last(delivery, message, spec):
            outcome = await self._fail(delivery, message, error)
        else:
            _logger.warning(
                'Task %s failed, to be tried again (message %s)',
                message.task,
                message.id,
                exc_info=error,
            )
            outcome = Outcome.RETRY
        return outcome

    @staticmethod
    def _is_last(
        delivery: Delivery,
        message: _message.Message,
        spec: _task.TaskSpec[...],
    ) -> bool:
        """Whether a run that failed shouldn't be followed by another."""
        is_too_old = datetime.now(timezone.utc) - message.due_at >= spec.retry_for
        has_no_attempts_left = (
            spec.max_attempts is not None
            and delivery.count is not None
            and delivery.count >= spec.max_attempts
        )
        return is_too_old or has_no_attempts_left

    def _has_too_many_deliveries(
        self,
        delivery: Delivery,
        spec: _task.TaskSpec[...],
    ) -> bool:
        limits = [self._max_deliveries, spec.max_attempts]
        return delivery.count is not None and any(
            x is not None and delivery.count > x for x in limits
        )

    async def _handle_message(
        self,
        delivery: Delivery,
        loaded: _message.Message | _message.NewerMessage,
    ) -> Outcome:
        try:
            message, spec, arguments = self._resolve(loaded)
        except _errors.AioqError as error:
            outcome = await self._reject(delivery, loaded, error)
        else:
            if self._has_too_many_deliveries(delivery, spec):
                too_many = _errors.TooManyDeliveriesError(
                    f'Delivered {delivery.count} times without finishing.'
                )
                outcome = await self._fail(delivery, message, too_many)
            else:
                outcome = await self._run(delivery, message, spec, arguments)
        return outcome

    async def handle(self, delivery: Delivery) -> Outcome:
        """Runs the task that a message asks for, and says how that ended.

        This raises only when it's cancelled, in which case the message should be
        delivered again.
        """
        try:
            loaded = _message.load(delivery.body)
        except _errors.UnreadableMessageError as error:
            outcome = await self._fail(delivery, None, error)
        else:
            outcome = await self._handle_message(delivery, loaded)
        return outcome
