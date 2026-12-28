"""A Pub/Sub of the tests' own: a gRPC server on this machine, which keeps deadlines."""

# pylint: disable=no-member  # Of protobuf's generated modules.

import aioq.pubsub
import asyncio
import base64
import grpc
import grpc.aio
import httpx
import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from google import pubsub_v1
from google.protobuf import empty_pb2
from types import TracebackType
from typing import Any
from typing import NoReturn
from typing import Self

SUBSCRIPTION = 'projects/my-project/subscriptions/images'
TOPIC = 'projects/my-project/topics/images'
SECOND = 0.02


@dataclass
class _Stored:
    data: bytes
    published_at: datetime
    available_at: float = 0.0
    ack_ids: list[str] = field(default_factory=list)


class FakePubSub:
    """One topic with one subscription.

    A second is only :data:`SECOND` long.  Pub/Sub counts deadlines in whole ones, which
    would make for slow tests.
    """

    channel: grpc.aio.Channel
    port: int
    _server: grpc.aio.Server

    def __init__(self) -> None:
        self._messages: dict[int, _Stored] = {}
        self._next_id = 0
        self.calls: list[tuple[str, Any]] = []
        self.failures: list[grpc.StatusCode] = []
        self.fail_next: dict[str, list[grpc.StatusCode]] = {}
        self.publish_failure: httpx.Response | Exception | None = None
        self.hold_pulls_for = 0.2
        self.delays: dict[str, float | list[float]] = {}
        """How long to take over each method: always, or for the next few requests."""
        self.delivered_count = 0
        self.delivery_attempt = 0
        self._requests: set[asyncio.Task[None]] = set()

    async def __aenter__(self) -> Self:
        def handle(
            func: Callable[..., Any], request_type: Any, serialize: Callable[..., bytes]
        ) -> 'grpc.RpcMethodHandler[Any, Any]':
            return grpc.unary_unary_rpc_method_handler(
                func,
                request_deserializer=request_type.deserialize,
                response_serializer=serialize,
            )

        empty = empty_pb2.Empty.SerializeToString
        methods = {
            'Pull': handle(
                self._handle_pull,
                pubsub_v1.PullRequest,
                pubsub_v1.PullResponse.serialize,
            ),
            'Acknowledge': handle(
                self._handle_acknowledge, pubsub_v1.AcknowledgeRequest, empty
            ),
            'ModifyAckDeadline': handle(
                self._handle_modify, pubsub_v1.ModifyAckDeadlineRequest, empty
            ),
        }
        self._server = grpc.aio.server(
            options=[('grpc.max_receive_message_length', -1)]
        )
        self._server.add_generic_rpc_handlers(
            [
                grpc.method_handlers_generic_handler(
                    'google.pubsub.v1.Subscriber', methods
                )
            ]
        )
        self.port = self._server.add_insecure_port('localhost:0')
        await self._server.start()
        self.channel = grpc.aio.insecure_channel(
            f'localhost:{self.port}', aioq.pubsub.CHANNEL_OPTIONS
        )
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.channel.close()
        await self._server.stop(None)

    @property
    def waiting_count(self) -> int:
        return len(self._messages)

    def get_calls(self, method: str) -> list[Any]:
        return [request for name, request in self.calls if name == method]

    async def _begin(
        self,
        method: str,
        request: Any,
        context: grpc.aio.ServicerContext[Any, Any],
    ) -> None:
        """Does what's the same for every method, which includes failing."""
        metadata = dict(context.invocation_metadata() or ())
        assert metadata['authorization'] == 'Bearer access-token'
        encoded = SUBSCRIPTION.replace('/', '%2F')
        assert metadata['x-goog-request-params'] == f'subscription={encoded}'
        assert request.subscription == SUBSCRIPTION
        self.calls.append((method, request))

        delays = self.delays.get(method, 0)
        if isinstance(delays, list):
            await asyncio.sleep(delays.pop(0) if delays else 0)
        else:
            await asyncio.sleep(delays)

        failures = self.failures or self.fail_next.get(method)
        if failures:
            await self._fail(failures.pop(0), context)

    @staticmethod
    async def _fail(
        code: grpc.StatusCode, context: grpc.aio.ServicerContext[Any, Any]
    ) -> NoReturn:
        await context.abort(code, f'Told to say {code.name}.')
        raise AssertionError('That raises.')

    def _take(self, max_messages: int) -> list[pubsub_v1.ReceivedMessage]:
        now = time.monotonic()
        available = [x for x in self._messages.items() if x[1].available_at <= now]
        received = []
        for key, stored in available[:max_messages]:
            self._next_id += 1
            ack_id = f'{key}/{self._next_id}'
            stored.ack_ids.append(ack_id)
            stored.available_at = now + 10 * SECOND
            self.delivered_count += 1
            received.append(
                pubsub_v1.ReceivedMessage(
                    ack_id=ack_id,
                    delivery_attempt=self.delivery_attempt,
                    message=pubsub_v1.PubsubMessage(
                        data=stored.data,
                        message_id=str(key),
                        publish_time=stored.published_at,
                    ),
                )
            )
        return received

    async def _handle_pull(
        self, request: pubsub_v1.PullRequest, context: Any
    ) -> pubsub_v1.PullResponse:
        """Waits for messages.  It's cancelled when whoever is asking hangs up."""
        await self._begin('pull', request, context)
        assert request.max_messages > 0
        give_up_at = time.monotonic() + self.hold_pulls_for
        received = self._take(request.max_messages)
        while not received and time.monotonic() < give_up_at:
            await asyncio.sleep(0.001)
            received = self._take(request.max_messages)
        return pubsub_v1.PullResponse(received_messages=received)

    async def _finish(self, serving: asyncio.Task[None]) -> None:
        """Sees a request through, even if whoever sent it hangs up."""
        self._requests.add(serving)
        serving.add_done_callback(self._requests.discard)
        await asyncio.shield(serving)

    async def _acknowledge(self, request: Any, context: Any) -> None:
        await self._begin('acknowledge', request, context)
        for ack_id in request.ack_ids:
            key = int(ack_id.split('/')[0])
            # Google only says that an older delivery's may work, so here it doesn't.
            if key in self._messages and self._messages[key].ack_ids[-1] == ack_id:
                del self._messages[key]

    async def _handle_acknowledge(self, request: Any, context: Any) -> empty_pb2.Empty:
        await self._finish(asyncio.create_task(self._acknowledge(request, context)))
        return empty_pb2.Empty()

    async def _modify(self, request: Any, context: Any) -> None:
        await self._begin('modify_ack_deadline', request, context)
        assert 0 <= request.ack_deadline_seconds <= 600
        for ack_id in request.ack_ids:
            stored = self._messages.get(int(ack_id.split('/')[0]))
            # Only the latest delivery has a say.
            if stored is not None and stored.ack_ids[-1] == ack_id:
                wait = request.ack_deadline_seconds * SECOND
                stored.available_at = time.monotonic() + wait

    async def _handle_modify(self, request: Any, context: Any) -> empty_pb2.Empty:
        await self._finish(asyncio.create_task(self._modify(request, context)))
        return empty_pb2.Empty()

    async def _publish(self, request: httpx.Request) -> httpx.Response:
        """Serves the REST API, for sending."""
        assert request.headers['Authorization'] == 'Bearer access-token'
        assert request.url.path == f'/v1/{TOPIC}:publish'
        await asyncio.sleep(self.delays.get('publish', 0))  # type: ignore[arg-type]
        if isinstance(self.publish_failure, Exception):
            raise self.publish_failure
        if self.publish_failure is None:
            for message in json.loads(request.content)['messages']:
                self.put(base64.b64decode(message['data']))
        return self.publish_failure or httpx.Response(200, json={'messageIds': ['1']})

    def make_http_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self._publish))

    def put(self, body: bytes, *, age: timedelta = timedelta(0)) -> None:
        self._next_id += 1
        published_at = datetime.now(timezone.utc) - age
        self._messages[self._next_id] = _Stored(body, published_at)

    def take_back(self) -> None:
        """Lets every message be delivered again, as if its deadline had passed."""
        for stored in self._messages.values():
            stored.available_at = 0.0


class SilentProxy:
    """Stands between the worker and the server, and can let its connections go dead.

    Nobody is told, as when a machine in between goes away.  New ones work.
    """

    port: int
    _server: asyncio.Server

    def __init__(self, target_port: int) -> None:
        self._target_port = target_port
        self._dead: set[int] = set()
        self._connections: list[asyncio.StreamWriter] = []
        self._copies: list[asyncio.Task[None]] = []

    @property
    def connection_count(self) -> int:
        return len(self._connections) // 2

    def go_silent(self) -> None:
        self._dead = set(range(self.connection_count))

    async def _copy(
        self, number: int, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        while data := await reader.read(65536):
            if number not in self._dead:
                writer.write(data)
        writer.close()

    async def _connect(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        number = self.connection_count
        there = await asyncio.open_connection('localhost', self._target_port)
        self._connections += [writer, there[1]]
        for args in [(reader, there[1]), (there[0], writer)]:
            self._copies.append(asyncio.create_task(self._copy(number, *args)))

    async def __aenter__(self) -> Self:
        self._server = await asyncio.start_server(self._connect, 'localhost', 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self._server.close()
        for copy in self._copies:
            copy.cancel()
        for connection in self._connections:
            connection.close()
