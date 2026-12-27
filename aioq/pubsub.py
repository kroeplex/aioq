"""Google Cloud Pub/Sub, read by a worker.  Needs the ``pubsub`` extra."""

import asyncio
import base64
import contextlib
import httpx
import math
from . import _errors
from . import _registry
from . import _sender
from . import _worker
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from types import TracebackType
from typing import Any
from typing import Self

type TokenGetter = Callable[[], Awaitable[str]]

_API_URL = 'https://pubsub.googleapis.com/v1'

_LEASE = timedelta(seconds=60)
_RENEW_EVERY = timedelta(seconds=20)
_RENEW_FIRST_AFTER = timedelta(seconds=5)
"""A subscription's own deadline applies until then, which is 10 s unless it's changed, and
can't be less."""

_LONGEST_WAIT = timedelta(seconds=600)
_SHORTEST_WAIT = timedelta(seconds=10)

_REQUEST_TIMEOUT = 10.0
_PULL_TIMEOUT = httpx.Timeout(_REQUEST_TIMEOUT, read=120.0)
"""A pull is held open for a while when there's nothing to deliver."""

LIMITS = _sender.Limits(
    max_delay=timedelta(0),
    max_retention=timedelta(days=6, hours=12),  # It drops a message after 7 days.
    max_bytes=10_000_000 - 10_000,
    counts_deliveries=False,
)
"""For a subscription as it's made by default.  Pub/Sub counts deliveries only for one with
a dead-letter topic, and it can be told to keep messages for up to 31 days."""


class _Api:
    """Calls Pub/Sub, or its emulator."""

    def __init__(
        self,
        http_client: httpx.AsyncClient,
        get_token: TokenGetter,
        api_url: str,
    ) -> None:
        self._http_client = http_client
        self._get_token = get_token
        self._api_url = api_url

    async def call(self, path: str, body: Mapping[str, object], **options: Any) -> Any:
        """
        Raises:
            BrokerError: Pub/Sub answered with an error that trying again won't help.
            _worker.TemporaryError: It couldn't be reached, or is too busy.
        """
        try:
            response = await self._http_client.post(
                f'{self._api_url}/{path}',
                headers={'Authorization': f'Bearer {await self._get_token()}'},
                json=body,
                **options,
            )
        except httpx.TransportError as error:
            raise _worker.TemporaryError(f'{type(error).__name__}: {error}') from error

        if response.is_server_error or response.status_code in (408, 429):
            raise _worker.TemporaryError(f'Pub/Sub answered {response.status_code}.')
        if not response.is_success:
            raise _errors.BrokerError(
                f'Pub/Sub answered {response.status_code}: {response.text}'
            )
        return response.json()


@dataclass(frozen=True, kw_only=True)
class _Lease:
    api: _Api
    subscription: str
    ack_id: str
    published_at: datetime
    delivery: _registry.Delivery

    async def _set_deadline(self, wait: timedelta) -> None:
        await self.api.call(
            f'{self.subscription}:modifyAckDeadline',
            {
                'ackIds': [self.ack_id],
                'ackDeadlineSeconds': math.ceil(wait.total_seconds()),
            },
        )

    async def renew(self) -> None:
        await self._set_deadline(_LEASE)

    async def acknowledge(self) -> None:
        await self.api.call(
            f'{self.subscription}:acknowledge', {'ackIds': [self.ack_id]}
        )

    async def retry_later(self) -> None:
        # Waiting for as long as it's been doubles the wait each time, and there's no
        # need to know how often that was.
        age = datetime.now(timezone.utc) - self.published_at
        await self._set_deadline(min(max(age, _SHORTEST_WAIT), _LONGEST_WAIT))

    async def give_back(self) -> None:
        await self._set_deadline(timedelta(0))


class _Source:
    def __init__(self, api: _Api, subscription: str) -> None:
        self._api = api
        self._subscription = subscription

    @property
    def renew_first_after(self) -> timedelta:
        return _RENEW_FIRST_AFTER

    @property
    def renew_every(self) -> timedelta:
        return _RENEW_EVERY

    def _read(self, received: Mapping[str, Any]) -> _Lease:
        message = received['message']
        return _Lease(
            api=self._api,
            subscription=self._subscription,
            ack_id=received['ackId'],
            published_at=datetime.fromisoformat(message['publishTime']),
            delivery=_registry.Delivery(
                body=base64.b64decode(message.get('data', '')),
                count=received.get('deliveryAttempt') or None,
            ),
        )

    async def pull(self, max_messages: int) -> Sequence[_Lease]:
        response = await self._api.call(
            f'{self._subscription}:pull',
            {'maxMessages': max_messages},
            timeout=_PULL_TIMEOUT,
        )
        return [self._read(x) for x in response.get('receivedMessages', [])]


@contextlib.asynccontextmanager
async def _open_http_client(
    http_client: httpx.AsyncClient | None,
) -> AsyncIterator[httpx.AsyncClient]:
    if http_client is not None:
        yield http_client
    else:
        async with httpx.AsyncClient(timeout=_REQUEST_TIMEOUT) as own_client:
            yield own_client


async def pull(
    handler: _registry.Handler,
    subscription: str,
    *,
    get_token: TokenGetter,
    stop: asyncio.Event,
    max_concurrent: int,
    drain_timeout: timedelta = timedelta(seconds=20),
    http_client: httpx.AsyncClient | None = None,
    api_url: str = _API_URL,
) -> None:
    """Runs messages from a subscription until it's told to stop.

    Once ``stop`` is set, it asks for no more messages, lets what's running finish, and
    cancels what hasn't after ``drain_timeout``.  Those messages go back to Pub/Sub for
    someone else to run at once.  The platform has to give the process longer than that.

    Args:
        handler: What runs a delivery: :meth:`aioq.Registry.handle`, or a wrapper.
        subscription: The subscription, as
            ``projects/<project>/subscriptions/<subscription>``.
        get_token: Gets an access token to call Pub/Sub with.
        stop: Set it to stop, such as with :func:`aioq.stop_on_signals`.
        max_concurrent: How many tasks may run at once.
        drain_timeout: How long tasks may take to finish after ``stop``.
        http_client: The client to call Pub/Sub with, if not one of its own.
        api_url: Another address for Pub/Sub, such as its emulator's.

    Raises:
        BrokerError: Pub/Sub refused to give any messages.  What was running has
            ended by then, as after ``stop``.
    """
    async with _open_http_client(http_client) as client:
        await _worker.work(
            _Source(_Api(client, get_token, api_url), subscription),
            handler,
            stop=stop,
            max_concurrent=max_concurrent,
            drain_timeout=drain_timeout,
        )


class Sender:
    """Puts messages on one topic.

    It's an async context manager, which closes its connections at the end.
    """

    def __init__(
        self,
        topic: str,
        *,
        get_token: TokenGetter,
        limits: _sender.Limits = LIMITS,
        http_client: httpx.AsyncClient | None = None,
        api_url: str = _API_URL,
    ) -> None:
        """
        Args:
            topic: The topic, as ``projects/<project>/topics/<topic>``.
            get_token: Gets an access token to call Pub/Sub with.  It's called for each
                message, so it should keep the token until that's about to expire, as
                :func:`aioq.google.make_token_getter` does.
            limits: What the topic's subscription can do, if it isn't set up as by
                default.
            http_client: The client to call Pub/Sub with, if not one of its own.  Senders
                can share one, and whoever made it closes it.
            api_url: Another address for Pub/Sub, such as its emulator's.
        """
        self._topic = topic
        self._limits = limits
        self._http_client = http_client or httpx.AsyncClient(timeout=_REQUEST_TIMEOUT)
        self._owns_http_client = http_client is None
        self._api = _Api(self._http_client, get_token, api_url)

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
        if self._owns_http_client:
            await self._http_client.aclose()

    async def send(self, dispatch: _sender.Dispatch) -> None:
        """
        Raises:
            SendError: Pub/Sub couldn't be reached, or answered with an error.
        """
        message = {'data': base64.b64encode(dispatch.body).decode()}
        try:
            await self._api.call(f'{self._topic}:publish', {'messages': [message]})
        except _worker.TemporaryError as error:
            raise _errors.SendError(
                str(error),
                may_be_queued=not isinstance(error.__cause__, httpx.ConnectError),
            ) from error
        except _errors.BrokerError as error:
            raise _errors.SendError(str(error), may_be_queued=False) from error
