import aioq
import aioq.cloud_tasks
import aioq.fastapi
import fastapi
import httpx
import pytest
from collections.abc import AsyncIterator
from typing import cast


async def _check_token(token: str) -> None:
    if token == 'unknown':
        raise ConnectionError('Cannot tell.')
    if token != 'good':
        raise aioq.InvalidTokenError('Not the good token.')


class App:
    """A FastAPI app with a route for messages, whose handler does what it's told."""

    def __init__(self) -> None:
        self.deliveries: list[aioq.Delivery] = []
        self.events: list[str] = []
        self.outcome: object = aioq.Outcome.DONE

        async def make_context() -> AsyncIterator[None]:
            self.events.append('enter')
            yield
            self.events.append('exit')

        async def handle_error(
            request: fastapi.Request, error: Exception
        ) -> fastapi.Response:
            raise AssertionError(f'{request.url} let {error!r} out.')

        self.fastapi = fastapi.FastAPI(
            dependencies=[fastapi.Depends(make_context)],
            exception_handlers={
                OSError: handle_error,
                fastapi.HTTPException: handle_error,
            },
        )
        self.fastapi.include_router(
            aioq.fastapi.make_router(
                self._handle,
                aioq.cloud_tasks.PushFormat(),
                path='/tasks',
                auth=aioq.fastapi.make_bearer_auth(_check_token),
            )
        )

    async def _handle(self, delivery: aioq.Delivery) -> aioq.Outcome:
        self.events.append('handle')
        self.deliveries.append(delivery)
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return cast(aioq.Outcome, self.outcome)

    async def post(
        self, authorization: str | None = 'Bearer good', **headers: str
    ) -> httpx.Response:
        if authorization is not None:
            headers['Authorization'] = authorization
        transport = httpx.ASGITransport(self.fastapi, raise_app_exceptions=False)
        async with httpx.AsyncClient(
            transport=transport, base_url='https://app.example.com'
        ) as client:
            return await client.post('/tasks', content=b'body', headers=headers)


@pytest.fixture(name='app')
def _app() -> App:
    return App()


class Test_make_router:
    async def test__delivers(self, app: App) -> None:
        response = await app.post(**{'X-CloudTasks-TaskRetryCount': '2'})
        assert response.status_code == 200
        assert app.deliveries == [aioq.Delivery(body=b'body', count=3)]

    async def test__app_dependencies_apply(self, app: App) -> None:
        await app.post()
        assert app.events == ['enter', 'handle', 'exit']

    @pytest.mark.parametrize(
        ('outcome', 'status_code'),
        [
            (aioq.Outcome.DONE, 200),
            (aioq.Outcome.FAILED, 200),
            (aioq.Outcome.RETRY, 500),
            (None, 500),
            (OSError('No database.'), 500),
            (fastapi.HTTPException(204), 500),
        ],
    )
    async def test__outcomes(self, app: App, outcome: object, status_code: int) -> None:
        app.outcome = outcome
        assert (await app.post()).status_code == status_code

    @pytest.mark.parametrize(
        'authorization', [None, '', 'good', 'Basic good', 'Bearer', 'Bearer bad']
    )
    async def test__refused(
        self,
        app: App,
        authorization: str | None,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        response = await app.post(authorization)
        assert response.status_code == 401
        assert response.headers['WWW-Authenticate'] == 'Bearer'
        assert 'token' not in response.text
        assert not app.deliveries
        assert 'Refused a caller of /tasks' in caplog.text

    async def test__cannot_tell_who_it_is(self, app: App) -> None:
        """The broker has to try again, whatever the app does with such errors."""
        assert (await app.post('Bearer unknown')).status_code == 500
        assert not app.deliveries

    async def test__no_check(self) -> None:
        async def handle(delivery: aioq.Delivery) -> aioq.Outcome:
            assert delivery.body == b'body'
            return aioq.Outcome.DONE

        app = App()
        app.fastapi = fastapi.FastAPI()
        app.fastapi.include_router(
            aioq.fastapi.make_router(
                handle, aioq.cloud_tasks.PushFormat(), path='/tasks', auth=None
            )
        )
        assert (await app.post(None)).status_code == 200

    def test__not_in_the_apps_documentation(self, app: App) -> None:
        assert '/tasks' not in app.fastapi.openapi()['paths']
