"""Google Cloud Pub/Sub, read by a worker.  Needs the ``pubsub`` extra."""

import asyncio
import base64
import contextlib
import grpc
import grpc.aio
import httpx
import logging
import math
from . import _errors
from . import _http
from . import _registry
from . import _sender
from . import _worker
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from google import pubsub_v1
from google.api_core import exceptions as google_exceptions
from google.pubsub_v1.services.subscriber.transports import (
    SubscriberGrpcAsyncIOTransport as _SubscriberTransport,
)
from types import TracebackType
from typing import Any
from typing import Self
from typing import cast

type TokenGetter = Callable[[], Awaitable[str]]

_logger = logging.getLogger(__name__)

_API_URL = 'https://pubsub.googleapis.com/v1'
_HOST = 'pubsub.googleapis.com:443'

_CHANNEL_OPTIONS = [
    ('grpc.keepalive_time_ms', 30_000),
    ('grpc.max_receive_message_length', -1),
]
"""As Google's own client has them.  A dead connection is noticed even while waiting."""

_LEASE = timedelta(seconds=60)
_RENEW_EVERY = timedelta(seconds=20)

_LONGEST_WAIT = timedelta(seconds=600)
_SHORTEST_WAIT = timedelta(seconds=10)

_CALL_TIMEOUT = 10.0
_PULL_TIMEOUT = 120.0
"""A pull is held open for a while when there's nothing to deliver."""

_PERMANENT_ERRORS = (
    grpc.StatusCode.FAILED_PRECONDITION,
    grpc.StatusCode.INVALID_ARGUMENT,
    grpc.StatusCode.NOT_FOUND,
    grpc.StatusCode.PERMISSION_DENIED,
    grpc.StatusCode.UNIMPLEMENTED,
)
"""A bad token isn't one of them, since the next may be good."""

LIMITS = _sender.Limits(
    max_delay=timedelta(0),
    max_retention=timedelta(days=6, hours=12),  # It drops a message after 7 days.
    max_bytes=10_000_000 - 10_000,
    counts_deliveries=False,
)
"""For a subscription as it's made by default.  Pub/Sub counts deliveries only for one with
a dead-letter topic, and it can be told to keep messages for up to 31 days."""


async def _get_token(get_token: TokenGetter) -> str:
    try:
        token = await get_token()
    except Exception as error:
        raise _worker.TemporaryError(
            f'Failed to get an access token: {error!r}', may_have_arrived=False
        ) from error
    return token


class _TimeoutError(_worker.TemporaryError):
    """Pub/Sub was asked, and didn't answer in time."""


class _Subscription:
    """Calls Pub/Sub for one subscription, over gRPC.

    Unlike its REST API, that lets it know when a pull is cut off.  It would otherwise
    give the next messages to a pull that nobody listens to.
    """

    def __init__(
        self,
        channel: grpc.aio.Channel,
        get_token: TokenGetter,
        path: str,
    ) -> None:
        self._get_token = get_token
        self._path = path
        self._client = pubsub_v1.SubscriberAsyncClient(
            transport=_SubscriberTransport(channel=channel)
        )

    async def _call(
        self, method: Callable[..., Awaitable[Any]], timeout: float, **request: object
    ) -> Any:
        """
        Raises:
            BrokerError: Pub/Sub answered with an error that trying again won't help.
            _worker.TemporaryError: It couldn't be reached, or is too busy.
        """
        is_sending = False
        try:
            async with asyncio.timeout(timeout):
                token = await _get_token(self._get_token)
                is_sending = True
                answer = await method(
                    subscription=self._path,
                    **request,
                    metadata=[('authorization', f'Bearer {token}')],
                    retry=None,
                    timeout=timeout,
                )
        except (TimeoutError, google_exceptions.DeadlineExceeded) as error:
            message = f'Pub/Sub took longer than {timeout} s.'
            if is_sending:
                raise _TimeoutError(message, may_have_arrived=True) from error
            raise _worker.TemporaryError(message, may_have_arrived=False) from error
        except google_exceptions.GoogleAPICallError as error:
            if error.grpc_status_code in _PERMANENT_ERRORS:
                raise _errors.BrokerError(f'Pub/Sub refused: {error}') from error
            raise _worker.TemporaryError(
                f'Failed to call Pub/Sub: {error}', may_have_arrived=True
            ) from error
        except asyncio.CancelledError as error:
            if not _worker.is_cancelled_from_within():
                raise
            raise _worker.TemporaryError(
                'The call to Pub/Sub was cancelled from within.',
                may_have_arrived=is_sending,
            ) from error
        return answer

    async def pull(self, max_messages: int) -> Sequence[pubsub_v1.ReceivedMessage]:
        received: Sequence[pubsub_v1.ReceivedMessage] = ()
        try:
            answer = await self._call(
                self._client.pull, _PULL_TIMEOUT, max_messages=max_messages
            )
            received = answer.received_messages
        except _TimeoutError:
            _logger.info('Pub/Sub had no messages for %s s', _PULL_TIMEOUT)
        return received

    async def acknowledge(self, ack_id: str) -> None:
        await self._call(self._client.acknowledge, _CALL_TIMEOUT, ack_ids=[ack_id])

    async def set_deadline(self, ack_id: str, wait: timedelta) -> None:
        await self._call(
            self._client.modify_ack_deadline,
            _CALL_TIMEOUT,
            ack_ids=[ack_id],
            ack_deadline_seconds=math.ceil(wait.total_seconds()),
        )


@dataclass(frozen=True, kw_only=True)
class _Lease:
    subscription: _Subscription
    message_id: str
    ack_id: str
    published_at: datetime
    delivery: _registry.Delivery

    async def renew(self) -> None:
        await self.subscription.set_deadline(self.ack_id, _LEASE)

    async def acknowledge(self) -> None:
        await self.subscription.acknowledge(self.ack_id)

    async def retry_later(self) -> None:
        # Waiting for as long as it's been doubles the wait each time, and there's no
        # need to know how often that was.
        age = datetime.now(timezone.utc) - self.published_at
        wait = min(max(age, _SHORTEST_WAIT), _LONGEST_WAIT)
        await self.subscription.set_deadline(self.ack_id, wait)

    async def give_back(self) -> None:
        await self.subscription.set_deadline(self.ack_id, timedelta(0))


class _Source:
    def __init__(self, subscription: _Subscription) -> None:
        self._subscription = subscription

    @property
    def renew_every(self) -> timedelta:
        return _RENEW_EVERY

    def _read(self, received: pubsub_v1.ReceivedMessage) -> _Lease:
        return _Lease(
            subscription=self._subscription,
            message_id=received.message.message_id,
            ack_id=received.ack_id,
            # It's annotated as the message type that it's sent as.
            published_at=cast(datetime, received.message.publish_time),
            delivery=_registry.Delivery(
                body=received.message.data,
                count=received.delivery_attempt or None,
            ),
        )

    async def pull(self, max_messages: int) -> Sequence[_Lease]:
        return [self._read(x) for x in await self._subscription.pull(max_messages)]


@contextlib.asynccontextmanager
async def _open_channel(
    channel: grpc.aio.Channel | None,
) -> AsyncIterator[grpc.aio.Channel]:
    if channel is not None:
        yield channel
    else:
        async with grpc.aio.secure_channel(
            _HOST, grpc.ssl_channel_credentials(), options=_CHANNEL_OPTIONS
        ) as own_channel:
            yield own_channel


async def pull(
    handler: _registry.Handler,
    subscription: str,
    *,
    get_token: TokenGetter,
    stop: asyncio.Event,
    max_concurrent: int,
    drain_timeout: timedelta = timedelta(seconds=20),
    channel: grpc.aio.Channel | None = None,
) -> None:
    """Runs messages from a subscription until it's told to stop.

    Once ``stop`` is set, it asks for no more messages, lets what's running finish, and
    cancels what hasn't after ``drain_timeout``.  Those messages go back to Pub/Sub for
    someone else to run at once.  The last steps after that take up to 5 seconds more,
    and the platform has to give the process longer than both.

    It carries on through outages of Pub/Sub, and when ``get_token`` raises.

    Set the subscription up without a retry policy, since the wait before another try is
    set here.  A dead-letter topic takes a message away after 100 deliveries at most, and
    5 by default, without :class:`aioq.Registry`'s ``on_failure`` hearing of it.  So it's
    only a guard against tasks that kill the process, and needs a high limit.

    Args:
        handler: What runs a delivery: :meth:`aioq.Registry.handle`, or a wrapper.
        subscription: The subscription, as
            ``projects/<project>/subscriptions/<subscription>``.
        get_token: Gets an access token to call Pub/Sub with.
        stop: Set it to stop, such as with :func:`aioq.stop_on_signals`.
        max_concurrent: How many tasks may run at once.
        drain_timeout: How long tasks may take to finish after ``stop``.
        channel: The gRPC channel to call Pub/Sub on, if not one of its own.  For its
            emulator, that's ``grpc.aio.insecure_channel('localhost:8085')``.

    Raises:
        BrokerError: Pub/Sub refused to give any messages.  What was running has
            ended by then, as after ``stop``.
    """
    async with _open_channel(channel) as open_channel:
        await _worker.work(
            _Source(_Subscription(open_channel, get_token, subscription)),
            handler,
            stop=stop,
            max_concurrent=max_concurrent,
            drain_timeout=drain_timeout,
        )


class Sender:
    """Puts messages on one topic, over Pub/Sub's REST API.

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
        self._url = f'{api_url}/{topic}:publish'
        self._limits = limits
        self._api = _http.SendingApi('Pub/Sub', get_token, http_client)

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

    async def send(self, dispatch: _sender.Dispatch) -> None:
        """
        Raises:
            SendError: Pub/Sub couldn't be reached, or answered with an error.
        """
        message = {'data': base64.b64encode(dispatch.body).decode()}
        await self._api.post(self._url, {'messages': [message]})
