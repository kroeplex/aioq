"""Google Cloud Tasks, which pushes messages to an app.  Needs the ``cloud-tasks`` extra.

Sending and receiving are separate, and may be in different apps.  This also uses the
``google`` extra, for the token::

    async with aioq.cloud_tasks.Sender(
        'projects/my-project/locations/us-central1/queues/emails',
        url='https://app.example.com/tasks',
        id_token=aioq.cloud_tasks.IdToken(
            service_account_email='app@my-project.iam.gserviceaccount.com',
            audience='https://app.example.com/tasks',
        ),
        get_token=aioq.google.make_token_getter(),
    ) as sender:
        client = aioq.Client({EMAILS: sender})

:mod:`aioq.fastapi` receives them, with :class:`PushFormat`.
"""

import base64
import http
import httpx
import math
from . import _http
from . import _registry
from . import _sender
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import timedelta
from datetime import timezone
from types import TracebackType
from typing import Self

_API_URL = 'https://cloudtasks.googleapis.com/v2'

_ANSWER_MARGIN = timedelta(seconds=30)
"""How much longer than the task's timeout to wait for an answer."""

_MAX_DEADLINE = timedelta(minutes=30)
_MIN_DEADLINE = timedelta(seconds=15)

LIMITS = _sender.Limits(
    max_timeout=_MAX_DEADLINE - _ANSWER_MARGIN,
    max_delay=timedelta(days=30),
    max_retention=timedelta(days=30, hours=12),  # It drops a message after 31 days.
    # It takes 1 MiB in all.  Google's documentation also says 100 KB, which isn't so.
    max_bytes=1_000_000,
)


@dataclass(frozen=True, kw_only=True)
class IdToken:
    """The identity that Cloud Tasks shows when it calls the app.

    It makes the token itself, for each call.
    """

    service_account_email: str
    """Whoever sends needs the right to act as this account."""

    audience: str
    """What the receiving app expects a token to be for."""


def _format_seconds(duration: timedelta) -> str:
    return f'{math.ceil(duration.total_seconds())}s'


class Sender:
    """Puts messages on one Cloud Tasks queue."""

    def __init__(
        self,
        queue_path: str,
        *,
        url: str,
        id_token: IdToken | None,
        get_token: Callable[[], Awaitable[str]],
        min_backoff: timedelta = timedelta(seconds=10),
        max_backoff: timedelta = timedelta(minutes=10),
        limits: _sender.Limits = LIMITS,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        """
        Args:
            queue_path: The queue, as
                ``projects/<project>/locations/<location>/queues/<queue>``.
            url: Where to deliver messages: the receiving app's route.
            id_token: The identity to deliver them with, or ``None`` for none, which the
                app then can't check.
            get_token: Gets an access token to call Cloud Tasks with.  It's called for
                each message, so it should keep the token until that's about to expire,
                as :func:`aioq.google.make_token_getter` does.
            min_backoff: How long Cloud Tasks waits before it tries a message again, at
                least a second.  The wait then doubles each time.  The queue's own retry
                settings don't apply to these messages.
            max_backoff: How long that wait gets, at most.
            limits: What Cloud Tasks can do, if that has changed.
            http_client: The client to call Cloud Tasks with, if not one of its own.
                Senders can share one, and whoever made it closes it.  Sending is given
                up after 10 seconds, whatever the client allows.
        """
        if not timedelta(seconds=1) <= min_backoff <= max_backoff:
            raise ValueError(
                '`min_backoff` has to be at least a second, and at most `max_backoff`.'
            )

        self._tasks_url = f'{_API_URL}/{queue_path}/tasks'
        self._url = url
        self._id_token = id_token
        self._limits = limits
        self._retry_config = {
            # Past its own limit, Cloud Tasks would drop the message and tell nobody.
            # When to give up is for the receiver to say.
            'maxAttempts': -1,
            # Without these, it would take its defaults, and not what the queue has.
            'minBackoff': _format_seconds(min_backoff),
            'maxBackoff': _format_seconds(max_backoff),
            'maxDoublings': 16,
        }
        self._api = _http.SendingApi('Cloud Tasks', get_token, http_client)

    @property
    def limits(self) -> _sender.Limits:
        return self._limits

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self._api.aclose()

    def _make_task(self, dispatch: _sender.Dispatch) -> dict[str, object]:
        request: dict[str, object] = {
            'url': self._url,
            'httpMethod': 'POST',
            'headers': {'Content-Type': 'application/json'},
            'body': base64.b64encode(dispatch.body).decode(),
        }
        if self._id_token is not None:
            request['oidcToken'] = {
                'serviceAccountEmail': self._id_token.service_account_email,
                'audience': self._id_token.audience,
            }

        deadline = max(dispatch.timeout + _ANSWER_MARGIN, _MIN_DEADLINE)
        task: dict[str, object] = {
            'httpRequest': request,
            'dispatchDeadline': _format_seconds(deadline),
            'retryConfig': self._retry_config,
        }
        if dispatch.due_at is not None:
            due_at = dispatch.due_at.astimezone(timezone.utc)
            task['scheduleTime'] = due_at.isoformat().replace('+00:00', 'Z')
        return task

    async def send(self, dispatch: _sender.Dispatch) -> None:
        """
        Raises:
            SendError: Cloud Tasks couldn't be reached, or answered with an error.
        """
        await self._api.post(self._tasks_url, {'task': self._make_task(dispatch)})


class PushFormat:
    """How Cloud Tasks delivers messages (:class:`aioq.PushFormat`)."""

    def read(self, headers: Mapping[str, str], body: bytes) -> _registry.Delivery:
        # The other count, `TaskExecutionCount`, leaves out deliveries that were
        # answered with a server error, which is what a failed one is.
        retry_count = headers.get('X-CloudTasks-TaskRetryCount', '')
        count = int(retry_count) + 1 if retry_count.isdecimal() else None
        return _registry.Delivery(body=body, count=count)

    def get_status_code(self, outcome: object) -> int:
        # Not 503 or 429, which make Cloud Tasks slow down the whole queue.
        return (
            http.HTTPStatus.OK
            if _registry.is_settled(outcome)
            else http.HTTPStatus.INTERNAL_SERVER_ERROR
        )
