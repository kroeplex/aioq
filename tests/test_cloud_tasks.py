import aioq
import aioq.cloud_tasks
import aioq.fastapi
import aioq.google
import base64
import fastapi
import httpx
import json
import pytest
import pytest_mock
from . import _tokens
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import Any

EMAILS = aioq.Queue('emails')
QUEUE_PATH = 'projects/my-project/locations/us-central1/queues/emails'
URL = 'https://app.example.com/tasks'


async def _get_token() -> str:
    return 'access-token'


class FakeCloudTasks:
    """Keeps the tasks that are made, and can deliver them to an app."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.tasks: list[dict[str, Any]] = []
        self.response = httpx.Response(200, json={'name': f'{QUEUE_PATH}/tasks/1'})

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        self.tasks.append(json.loads(request.content)['task'])
        return self.response

    def make_http_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self._handle))

    def make_sender(self, **options: Any) -> aioq.cloud_tasks.Sender:
        return aioq.cloud_tasks.Sender(
            QUEUE_PATH,
            **{
                'url': URL,
                'id_token': aioq.cloud_tasks.IdToken(
                    service_account_email=_tokens.EMAIL, audience=_tokens.AUDIENCE
                ),
                'get_token': _get_token,
                'http_client': self.make_http_client(),
                **options,
            },
        )

    async def deliver(
        self, app: fastapi.FastAPI, issuer: _tokens.Issuer, max_deliveries: int = 5
    ) -> list[int]:
        """Delivers the first task until the app takes it, and returns the answers."""
        request = self.tasks.pop(0)['httpRequest']
        id_token = request['oidcToken']
        token = issuer.make_token(
            aud=id_token['audience'], email=id_token['serviceAccountEmail']
        )
        status_codes: list[int] = []
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app)) as client:
            while not status_codes or (
                status_codes[-1] >= 300 and len(status_codes) < max_deliveries
            ):
                response = await client.request(
                    request['httpMethod'],
                    request['url'],
                    content=base64.b64decode(request['body']),
                    headers={
                        **request['headers'],
                        'Authorization': f'Bearer {token}',
                        'X-CloudTasks-TaskRetryCount': str(len(status_codes)),
                    },
                )
                status_codes.append(response.status_code)
        return status_codes


def _make_dispatch(
    timeout: timedelta = timedelta(minutes=5), due_at: datetime | None = None
) -> aioq.Dispatch:
    return aioq.Dispatch(
        message_id='message-1', body=b'\xffbody', due_at=due_at, timeout=timeout
    )


class Test_Sender__send:
    async def test__request(self) -> None:
        cloud_tasks = FakeCloudTasks()
        async with cloud_tasks.make_sender() as sender:
            await sender.send(_make_dispatch())

        assert len(cloud_tasks.requests) == 1
        request = cloud_tasks.requests[0]
        assert request.method == 'POST'
        assert request.url == f'https://cloudtasks.googleapis.com/v2/{QUEUE_PATH}/tasks'
        assert request.headers['Authorization'] == 'Bearer access-token'
        assert cloud_tasks.tasks == [
            {
                'httpRequest': {
                    'url': URL,
                    'httpMethod': 'POST',
                    'headers': {'Content-Type': 'application/json'},
                    'body': base64.b64encode(b'\xffbody').decode(),
                    'oidcToken': {
                        'serviceAccountEmail': _tokens.EMAIL,
                        'audience': _tokens.AUDIENCE,
                    },
                },
                'dispatchDeadline': '330s',
                'retryConfig': {
                    'maxAttempts': -1,
                    'minBackoff': '10s',
                    'maxBackoff': '600s',
                    'maxDoublings': 16,
                },
            }
        ]

    async def test__backoff(self) -> None:
        cloud_tasks = FakeCloudTasks()
        async with cloud_tasks.make_sender(
            min_backoff=timedelta(milliseconds=1500), max_backoff=timedelta(hours=1)
        ) as sender:
            await sender.send(_make_dispatch())
        assert cloud_tasks.tasks[0]['retryConfig'] == {
            'maxAttempts': -1,
            'minBackoff': '2s',
            'maxBackoff': '3600s',
            'maxDoublings': 16,
        }

    @pytest.mark.parametrize(
        'min_backoff', [timedelta(seconds=0.9), timedelta(minutes=11)]
    )
    def test__impossible_backoff(self, min_backoff: timedelta) -> None:
        with pytest.raises(ValueError, match='min_backoff'):
            FakeCloudTasks().make_sender(min_backoff=min_backoff)

    async def test__without_id_token(self) -> None:
        cloud_tasks = FakeCloudTasks()
        async with cloud_tasks.make_sender(id_token=None) as sender:
            await sender.send(_make_dispatch())
        assert 'oidcToken' not in cloud_tasks.tasks[0]['httpRequest']

    async def test__delayed(self) -> None:
        cloud_tasks = FakeCloudTasks()
        due_at = datetime(2026, 1, 1, 13, tzinfo=timezone(timedelta(hours=1)))
        async with cloud_tasks.make_sender() as sender:
            await sender.send(_make_dispatch(due_at=due_at))
        assert cloud_tasks.tasks[0]['scheduleTime'] == '2026-01-01T12:00:00Z'

    @pytest.mark.parametrize(
        ('timeout', 'deadline'),
        [
            (timedelta(milliseconds=1), '31s'),
            (aioq.cloud_tasks.LIMITS.max_timeout, '1800s'),
            (timedelta(hours=1), '3630s'),
        ],
    )
    async def test__deadline(self, timeout: timedelta, deadline: str) -> None:
        cloud_tasks = FakeCloudTasks()
        async with cloud_tasks.make_sender() as sender:
            await sender.send(_make_dispatch(timeout=timeout))
        assert cloud_tasks.tasks[0]['dispatchDeadline'] == deadline

    async def test__token_is_asked_for_each_time(self) -> None:
        tokens = iter(['token-1', 'token-2'])

        async def get_token() -> str:
            return next(tokens)

        cloud_tasks = FakeCloudTasks()
        async with cloud_tasks.make_sender(get_token=get_token) as sender:
            await sender.send(_make_dispatch())
            await sender.send(_make_dispatch())
        assert [x.headers['Authorization'] for x in cloud_tasks.requests] == [
            'Bearer token-1',
            'Bearer token-2',
        ]

    @pytest.mark.parametrize(
        ('response', 'message', 'may_be_queued'),
        [
            (
                httpx.Response(404, json={'error': {'message': 'No such queue.'}}),
                '404: No such queue.',
                False,
            ),
            (httpx.Response(502, text='<html>'), '502: Bad Gateway', True),
            (httpx.Response(302), '302: Found', False),
        ],
    )
    async def test__refused(
        self, response: httpx.Response, message: str, may_be_queued: bool
    ) -> None:
        cloud_tasks = FakeCloudTasks()
        cloud_tasks.response = response
        async with cloud_tasks.make_sender() as sender:
            with pytest.raises(aioq.SendError, match=message) as raised:
                await sender.send(_make_dispatch())
        assert raised.value.may_be_queued is may_be_queued

    @pytest.mark.parametrize(
        ('error', 'may_be_queued'),
        [
            (httpx.ConnectError('No route.'), False),
            (httpx.ReadTimeout('Too slow.'), True),
        ],
    )
    async def test__no_answer(self, error: Exception, may_be_queued: bool) -> None:
        async def fail(request: httpx.Request) -> httpx.Response:
            raise error

        http_client = httpx.AsyncClient(transport=httpx.MockTransport(fail))
        async with FakeCloudTasks().make_sender(http_client=http_client) as sender:
            with pytest.raises(aioq.SendError) as raised:
                await sender.send(_make_dispatch())
        assert raised.value.may_be_queued is may_be_queued

    async def test__no_token(self) -> None:
        async def get_token() -> str:
            raise RuntimeError('No metadata server.')

        async with FakeCloudTasks().make_sender(get_token=get_token) as sender:
            with pytest.raises(aioq.SendError, match='No metadata server') as raised:
                await sender.send(_make_dispatch())
        assert not raised.value.may_be_queued

    async def test__http_client(self, mocker: pytest_mock.MockerFixture) -> None:
        """It closes its own, and leaves open one that it was given to share."""
        cloud_tasks = FakeCloudTasks()
        shared = cloud_tasks.make_http_client()
        for _ in range(2):
            async with cloud_tasks.make_sender(http_client=shared) as sender:
                await sender.send(_make_dispatch())
        assert not shared.is_closed
        assert len(cloud_tasks.tasks) == 2

        own = cloud_tasks.make_http_client()
        make_client = mocker.patch.object(httpx, 'AsyncClient', return_value=own)
        async with cloud_tasks.make_sender(http_client=None) as sender:
            await sender.send(_make_dispatch())
        assert own.is_closed
        make_client.assert_called_with(timeout=10.0)


class Test_PushFormat__read:
    @pytest.mark.parametrize(
        ('retry_count', 'count'), [('0', 1), ('7', 8), ('', None), ('-1', None)]
    )
    def test__count(self, retry_count: str, count: int | None) -> None:
        headers = httpx.Headers({'X-CloudTasks-TaskRetryCount': retry_count})
        delivery = aioq.cloud_tasks.PushFormat().read(headers, b'body')
        assert (delivery.body, delivery.count) == (b'body', count)
        assert aioq.cloud_tasks.PushFormat().read({}, b'').count is None


class Test_cloud_tasks:
    """From a call to its run, through all the parts, with only Google left out."""

    async def test__call_runs(self) -> None:
        router = aioq.Router(EMAILS)
        ran: list[tuple[str, int | None]] = []

        @router.task()
        async def greet(name: str) -> None:
            ran.append((name, aioq.current_attempt().delivery_count))
            if len(ran) < 3:
                raise ConnectionError('No mail server.')

        issuer = _tokens.Issuer()
        registry = aioq.Registry(router, on_failure=aioq.log_failure)
        app = fastapi.FastAPI()
        app.include_router(
            aioq.fastapi.make_router(
                registry.handle,
                aioq.cloud_tasks.PushFormat(),
                path='/tasks',
                auth=aioq.fastapi.make_bearer_auth(
                    aioq.google.IdTokenChecker(
                        email=_tokens.EMAIL,
                        audience=_tokens.AUDIENCE,
                        http_client=issuer.make_http_client(),
                    )
                ),
            )
        )

        cloud_tasks = FakeCloudTasks()
        async with cloud_tasks.make_sender() as sender:
            await aioq.Client({EMAILS: sender}).send(greet.bind('pat'))
        assert await cloud_tasks.deliver(app, issuer) == [500, 500, 200]
        assert ran == [('pat', 1), ('pat', 2), ('pat', 3)]

    async def test__limits(self) -> None:
        router = aioq.Router(EMAILS)

        @router.task(timeout=timedelta(minutes=30))
        async def take_long(text: str) -> None:
            assert text

        @router.task()
        async def take_text(text: str) -> None:
            assert text

        @router.task(retry_for=timedelta(days=20))
        async def keep_trying() -> None: ...

        cloud_tasks = FakeCloudTasks()
        async with cloud_tasks.make_sender() as sender:
            client = aioq.Client({EMAILS: sender})
            for call, delay in [
                (keep_trying.bind(), timedelta(days=11)),
                (take_long.bind('a'), timedelta(0)),
                (take_text.bind('a' * 1_000_000), timedelta(0)),
                (take_text.bind('a'), timedelta(days=31)),
            ]:
                with pytest.raises(aioq.UnsupportedError):
                    await client.send(call, delay=delay)
            await client.send(take_text.bind('a' * 990_000), delay=timedelta(days=30))
            await client.send(keep_trying.bind(), delay=timedelta(days=10))
        assert len(cloud_tasks.tasks) == 2
