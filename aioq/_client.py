import uuid
from . import _errors
from . import _message
from . import _queue
from . import _sender
from . import _task
from collections.abc import Callable
from collections.abc import Mapping
from datetime import datetime
from datetime import timedelta
from datetime import timezone


def _make_no_headers() -> Mapping[str, str]:
    return {}


def _check_limits(
    call: _task.TaskCall,
    delay: timedelta,
    limits: _sender.Limits,
) -> None:
    spec = call.spec
    problem = None
    if limits.max_delay is not None and delay > limits.max_delay:
        problem = f'delay a call by {delay}; at most {limits.max_delay}'
    elif limits.max_timeout is not None and spec.timeout > limits.max_timeout:
        problem = f'wait {spec.timeout} for a run; at most {limits.max_timeout}'
    elif (
        limits.max_retention is not None
        and delay + spec.retry_for > limits.max_retention
    ):
        problem = (
            f'keep a call for {delay + spec.retry_for}, its delay and `retry_for`; at '
            f'most {limits.max_retention}'
        )
    elif spec.max_attempts is not None and not limits.counts_deliveries:
        problem = 'count deliveries, which `max_attempts` needs'

    if problem is not None:
        raise _errors.UnsupportedError(
            f'The broker of queue {spec.queue.name!r} cannot {problem} '
            f'(task {spec.name!r}).'
        )


def _check_size(
    call: _task.TaskCall,
    body: bytes,
    limits: _sender.Limits,
) -> None:
    if limits.max_bytes is not None and len(body) > limits.max_bytes:
        raise _errors.UnsupportedError(
            f'The message is {len(body)} bytes, and the broker of queue '
            f'{call.spec.queue.name!r} takes at most {limits.max_bytes} '
            f'(task {call.spec.name!r}).'
        )


class Client:
    """Sends calls, each through the sender of its task's queue.

    The app makes one as it starts, and keeps it::

        async with aioq.cloud_tasks.Sender(...) as sender:
            client = aioq.Client({EMAILS: sender})
    """

    def __init__(
        self,
        senders: Mapping[_queue.Queue, _sender.Sender],
        *,
        make_headers: Callable[[], Mapping[str, str]] = _make_no_headers,
    ) -> None:
        """
        Args:
            senders: The sender for each queue.
            make_headers: Called for each message, for the app's own context to go with
                it, such as a trace.
        """
        self._senders = dict(senders)
        self._make_headers = make_headers

    async def send(
        self,
        call: _task.TaskCall,
        *,
        delay: timedelta = timedelta(0),
    ) -> _message.Message:
        """Sends a call to its queue's broker, to be run later.

        When this raises, the call usually isn't queued.  If the connection broke or
        timed out, though, it may be, and sending it again can queue it twice.

        Args:
            call: The call, made with :meth:`aioq.TaskSpec.bind`.
            delay: How long to wait before it may run.

        Returns:
            The message that was sent.

        Whatever the sender's own library raises, such as when the broker can't be
        reached, is raised as it is.

        Raises:
            ArgumentsError: The arguments are nested too deeply to be read again.
            SendError: The broker answered that it didn't take the message.
            UnknownQueueError: There's no sender for the task's queue.
            UnsupportedError: The queue's broker can't do what the call needs.
        """
        if delay < timedelta(0):
            raise ValueError('`delay` cannot be negative.')

        queue = call.spec.queue
        sender = self._senders.get(queue)
        if sender is None:
            raise _errors.UnknownQueueError(f'No sender for queue {queue.name!r}.')

        _check_limits(call, delay, sender.limits)

        now = datetime.now(timezone.utc)
        message = _message.Message(
            id=uuid.uuid4().hex,
            task=call.spec.name,
            sent_at=now,
            due_at=now + delay,
            arguments=call.arguments,
            headers=self._make_headers(),
        )
        body = _message.dump(message)
        _check_size(call, body, sender.limits)
        await sender.send(
            _sender.Dispatch(
                message_id=message.id,
                body=body,
                due_at=message.due_at if delay else None,
                timeout=call.spec.timeout,
            )
        )
        return message
