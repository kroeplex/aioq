"""A Pub/Sub of the tests' own, which speaks its REST API and keeps deadlines."""

import asyncio
import base64
import httpx
import json
import time
import weakref
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import Any

SUBSCRIPTION = 'projects/my-project/subscriptions/images'
TOPIC = 'projects/my-project/topics/images'
SECOND = 0.02


@dataclass
class _Stored:
    data: str
    published_at: datetime
    available_at: float = 0.0
    ack_ids: list[str] = field(default_factory=list)


class FakePubSub:
    """One topic with one subscription.

    Args:
        second: How long a second is.  Pub/Sub counts deadlines in whole ones, which
            would make for slow tests.
    """

    def __init__(self, second: float = SECOND) -> None:
        self._second = second
        self._messages: dict[int, _Stored] = {}
        self._next_id = 0
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.failures: list[httpx.Response | Exception] = []
        self.fail_next: dict[str, list[httpx.Response]] = {}
        self.hold_pulls_for = 0.2
        self.requests: set[asyncio.Task[httpx.Response]] = set()
        self._hung_up: weakref.WeakSet[asyncio.Task[httpx.Response]] = weakref.WeakSet()
        self.delays: dict[str, float | list[float]] = {}
        """How long to take over each method: always, or for the next few requests."""
        self.delivered_count = 0
        self.delivery_attempt = 0

    @property
    def waiting_count(self) -> int:
        return len(self._messages)

    def get_calls(self, method: str) -> list[dict[str, Any]]:
        return [body for name, body in self.calls if name == method]

    def _take(self, max_messages: int) -> list[dict[str, Any]]:
        now = time.monotonic()
        available = [x for x in self._messages.items() if x[1].available_at <= now]
        received = []
        for key, stored in available[:max_messages]:
            self._next_id += 1
            ack_id = f'{key}/{self._next_id}'
            stored.ack_ids.append(ack_id)
            stored.available_at = now + 10 * self._second
            self.delivered_count += 1
            received.append(
                {
                    'ackId': ack_id,
                    'deliveryAttempt': self.delivery_attempt,
                    'message': {
                        'data': stored.data,
                        'messageId': str(key),
                        'publishTime': stored.published_at.isoformat(),
                    },
                }
            )
        return received

    async def _pull(self, body: dict[str, Any]) -> dict[str, Any]:
        assert body['maxMessages'] > 0
        give_up_at = time.monotonic() + self.hold_pulls_for
        received = self._take(body['maxMessages'])
        while (
            not received
            and time.monotonic() < give_up_at
            and asyncio.current_task() not in self._hung_up
        ):
            await asyncio.sleep(0.001)
            received = self._take(body['maxMessages'])
        return {'receivedMessages': received} if received else {}

    def _publish(self, body: dict[str, Any]) -> dict[str, Any]:
        for message in body['messages']:
            self._next_id += 1
            self._messages[self._next_id] = _Stored(
                data=message['data'], published_at=datetime.now(timezone.utc)
            )
        return {'messageIds': [str(self._next_id)]}

    def _acknowledge(self, body: dict[str, Any]) -> dict[str, Any]:
        for ack_id in body['ackIds']:
            key = int(ack_id.split('/')[0])
            # Google only says that an older delivery's may work, so here it doesn't.
            if key in self._messages and self._messages[key].ack_ids[-1] == ack_id:
                del self._messages[key]
        return {}

    def _modify(self, body: dict[str, Any]) -> dict[str, Any]:
        seconds = body['ackDeadlineSeconds']
        assert isinstance(seconds, int) and 0 <= seconds <= 600
        for ack_id in body['ackIds']:
            stored = self._messages.get(int(ack_id.split('/')[0]))
            # Only the latest delivery has a say.
            if stored is not None and stored.ack_ids[-1] == ack_id:
                stored.available_at = time.monotonic() + seconds * self._second
        return {}

    async def _handle(self, request: httpx.Request) -> httpx.Response:
        """Serves a request to its end, even if whoever sent it hangs up.

        Only a pull that's still waiting for messages ends then.  Otherwise it would take
        the next one, for nobody.
        """
        serving = asyncio.create_task(self._serve(request))
        self.requests.add(serving)
        serving.add_done_callback(self.requests.discard)
        try:
            response = await asyncio.shield(serving)
        except asyncio.CancelledError:
            self._hung_up.add(serving)
            raise
        return response

    async def _serve(self, request: httpx.Request) -> httpx.Response:
        assert request.headers['Authorization'] == 'Bearer access-token'
        path, method = request.url.path.removeprefix('/v1/').split(':')
        assert path == (TOPIC if method == 'publish' else SUBSCRIPTION)
        body = json.loads(request.content)
        self.calls.append((method, body))
        delays = self.delays.get(method, 0)
        if isinstance(delays, list):
            await asyncio.sleep(delays.pop(0) if delays else 0)
        else:
            await asyncio.sleep(delays)
        response = httpx.Response(200)
        if self.failures:
            failure = self.failures.pop(0)
            if isinstance(failure, Exception):
                raise failure
            response = failure
        elif self.fail_next.get(method):
            response = self.fail_next[method].pop(0)
        elif method == 'pull':
            response = httpx.Response(200, json=await self._pull(body))
        elif method == 'publish':
            response = httpx.Response(200, json=self._publish(body))
        elif method == 'acknowledge':
            response = httpx.Response(200, json=self._acknowledge(body))
        else:
            assert method == 'modifyAckDeadline'
            response = httpx.Response(200, json=self._modify(body))
        return response

    def make_http_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self._handle))

    def put(self, body: bytes, *, age: timedelta = timedelta(0)) -> None:
        self._publish({'messages': [{'data': base64.b64encode(body).decode()}]})
        self._messages[self._next_id].published_at -= age

    def take_back(self) -> None:
        """Lets every message be delivered again, as if its deadline had passed."""
        for stored in self._messages.values():
            stored.available_at = 0.0
