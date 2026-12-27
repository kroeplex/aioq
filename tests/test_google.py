import aioq
import aioq.google
import asyncio
import base64
import google.auth
import google.auth.exceptions
import httpx
import json
import pytest
import pytest_mock
import threading
import time
from . import _tokens
from collections.abc import Mapping
from google.auth.credentials import TokenState
from typing import Any
from unittest import mock


@pytest.fixture(name='issuer', scope='module')
def _issuer() -> _tokens.Issuer:
    return _tokens.Issuer()


def _make_checker(issuer: _tokens.Issuer) -> aioq.google.IdTokenChecker:
    return aioq.google.IdTokenChecker(
        email=_tokens.EMAIL,
        audience=_tokens.AUDIENCE,
        http_client=issuer.make_http_client(),
    )


@pytest.fixture(name='now')
def _now(mocker: pytest_mock.MockerFixture) -> mock.Mock:
    """The time as `aioq.google` sees it, and not as asyncio does."""
    monotonic = mock.Mock(return_value=0.0)
    mocker.patch.object(aioq.google, 'time', mock.Mock(monotonic=monotonic))
    return monotonic


def _encode(part: Mapping[str, object]) -> str:
    return base64.urlsafe_b64encode(json.dumps(part).encode()).decode().rstrip('=')


class Test_IdTokenChecker:
    @pytest.mark.parametrize('options', [{'email': ''}, {'audience': None}])
    def test__nothing_to_compare_with(self, options: dict[str, Any]) -> None:
        """Such as from an environment variable that isn't set."""
        with pytest.raises(ValueError, match='cannot be empty'):
            aioq.google.IdTokenChecker(**{'email': 'a', 'audience': 'b', **options})

    async def test__accepted(self, issuer: _tokens.Issuer) -> None:
        checker = _make_checker(issuer)
        await checker(issuer.make_token())
        await checker(issuer.make_token(iss='accounts.google.com'))

    @pytest.mark.parametrize(
        'claims',
        [
            {'aud': 'https://other.example.com'},
            {'aud': None},
            {'aud': [_tokens.AUDIENCE, 'https://other.example.com']},
            {'email': 'other@my-project.iam.gserviceaccount.com'},
            {'email': None},
            {'email_verified': False},
            {'email_verified': None},
            {'iss': 'https://issuer.example.com'},
            {'exp': int(time.time()) - 60},
            {'iat': int(time.time()) + 600},
        ],
    )
    async def test__refused(
        self, issuer: _tokens.Issuer, claims: dict[str, Any]
    ) -> None:
        with pytest.raises(aioq.InvalidTokenError):
            await _make_checker(issuer)(issuer.make_token(**claims))

    async def test__not_signed_by_google(self, issuer: _tokens.Issuer) -> None:
        forger = _tokens.Issuer()
        with pytest.raises(aioq.InvalidTokenError):
            await _make_checker(issuer)(forger.make_token())

    async def test__not_signed_at_all(self, issuer: _tokens.Issuer) -> None:
        _, payload, signature = issuer.make_token().split('.')
        for header in (
            {'alg': 'none', 'kid': 'key-1'},
            {'alg': 'HS256', 'kid': 'key-1'},
            {'alg': 'ES256', 'kid': 'key-1'},
            {'alg': 'RS256'},
        ):
            for signed in (
                f'{_encode(header)}.{payload}.',
                f'{_encode(header)}.{payload}.{signature}',
            ):
                with pytest.raises(aioq.InvalidTokenError):
                    await _make_checker(issuer)(signed)

    @pytest.mark.parametrize('token', ['', 'hunter2', 'a.b.c', 'hunter2.hunter2'])
    async def test__garbage(self, issuer: _tokens.Issuer, token: str) -> None:
        with pytest.raises(aioq.InvalidTokenError) as raised:
            await _make_checker(issuer)(token)
        assert 'hunter2' not in str(raised.value)
        assert raised.value.__suppress_context__


class Test_IdTokenChecker__keys:
    async def test__kept_until_they_expire(self, now: mock.Mock) -> None:
        issuer = _tokens.Issuer()
        checker = _make_checker(issuer)
        await checker(issuer.make_token())
        now.return_value = 1000.0
        await checker(issuer.make_token())
        assert issuer.fetch_count == 1

        now.return_value = 1001.0
        await checker(issuer.make_token())
        await asyncio.sleep(0.01)
        assert issuer.fetch_count == 2

    async def test__fetched_behind_the_scenes(self, now: mock.Mock) -> None:
        """Nobody waits for new keys whose own key is known."""
        issuer = _tokens.Issuer()
        checker = _make_checker(issuer)
        await checker(issuer.make_token())

        issuer.gate = asyncio.Event()
        now.return_value = 1001.0
        async with asyncio.timeout(1):
            await checker(issuer.make_token())
            await asyncio.sleep(0)
            await checker(issuer.make_token())
        assert issuer.fetch_count == 2
        issuer.gate.set()

    async def test__no_answer(
        self, now: mock.Mock, mocker: pytest_mock.MockerFixture
    ) -> None:
        mocker.patch.object(aioq.google, '_FETCH_TIMEOUT_SECONDS', 0.05)
        issuer = _tokens.Issuer()
        issuer.gate = asyncio.Event()
        checker = _make_checker(issuer)
        checking = asyncio.create_task(checker(issuer.make_token()))
        await asyncio.sleep(0.01)
        now.return_value = 20.0
        async with asyncio.timeout(1):
            with pytest.raises(ConnectionError):
                await checking

        # The wait for the next fetch starts at the end of this one.
        now.return_value = 24.0
        with pytest.raises(ConnectionError):
            await checker(issuer.make_token())
        assert issuer.fetch_count == 1

    async def test__new_key(self, now: mock.Mock) -> None:
        issuer = _tokens.Issuer()
        checker = _make_checker(issuer)
        await checker(issuer.make_token())

        issuer.add_key('key-2')
        now.return_value = 61.0
        await checker(issuer.make_token('key-2'))
        assert issuer.fetch_count == 2

    async def test__made_up_keys_do_not_cause_fetches(self, now: mock.Mock) -> None:
        issuer = _tokens.Issuer()
        issuer.add_key('made-up', is_published=False)
        checker = _make_checker(issuer)
        for seconds in range(60):
            now.return_value = float(seconds)
            with pytest.raises(aioq.InvalidTokenError):
                await checker(issuer.make_token('made-up'))
        assert issuer.fetch_count == 1

    async def test__made_up_keys_hold_nobody_up(self, now: mock.Mock) -> None:
        """While keys are being fetched for one caller, known ones still work."""
        issuer = _tokens.Issuer()
        issuer.add_key('made-up', is_published=False)
        checker = _make_checker(issuer)
        await checker(issuer.make_token())

        issuer.gate = asyncio.Event()
        now.return_value = 61.0
        attacks = [
            asyncio.create_task(checker(issuer.make_token('made-up'))) for _ in range(9)
        ]
        await asyncio.sleep(0.01)
        await checker(issuer.make_token())
        assert issuer.fetch_count == 2

        issuer.gate.set()
        results = await asyncio.gather(*attacks, return_exceptions=True)
        assert all(isinstance(x, aioq.InvalidTokenError) for x in results)
        assert issuer.fetch_count == 2

    async def test__cancelled_caller_does_not_stop_a_fetch(self) -> None:
        issuer = _tokens.Issuer()
        issuer.gate = asyncio.Event()
        checker = _make_checker(issuer)
        first, second = (
            asyncio.create_task(checker(issuer.make_token())) for _ in range(2)
        )
        await asyncio.sleep(0.01)
        first.cancel()
        third = asyncio.create_task(checker(issuer.make_token()))
        await asyncio.sleep(0)
        issuer.gate.set()
        await second
        await third
        assert first.cancelled()
        assert issuer.fetch_count == 1

    async def test__never_fetched(self, now: mock.Mock) -> None:
        """That says nothing about the token, so it isn't called invalid."""
        issuer = _tokens.Issuer()
        issuer.can_be_reached = False
        checker = _make_checker(issuer)
        for _ in range(3):
            with pytest.raises(ConnectionError):
                await checker(issuer.make_token())
        assert issuer.fetch_count == 1

        issuer.can_be_reached = True
        now.return_value = 5.0
        await checker(issuer.make_token())

    @pytest.mark.parametrize(
        ('status_code', 'response_text'),
        [(200, '<html>'), (200, '[]'), (200, '{}'), (503, '{"error": "Busy."}')],
    )
    async def test__expired_ones_serve_for_a_while(
        self, now: mock.Mock, status_code: int, response_text: str
    ) -> None:
        issuer = _tokens.Issuer()
        checker = _make_checker(issuer)
        await checker(issuer.make_token())

        issuer.response_text = response_text
        issuer.status_code = status_code
        now.return_value = 1000.0 + 3600.0
        await checker(issuer.make_token())
        await asyncio.sleep(0.01)
        now.return_value += 10.0
        with pytest.raises(ConnectionError):
            await checker(issuer.make_token())
        assert issuer.fetch_count == 3

    async def test__without_cache_control(self, now: mock.Mock) -> None:
        issuer = _tokens.Issuer()
        issuer.cache_control = 'private'
        checker = _make_checker(issuer)
        await checker(issuer.make_token())
        now.return_value = 3600.0
        await checker(issuer.make_token())
        assert issuer.fetch_count == 1

    async def test__client_of_its_own(self, mocker: pytest_mock.MockerFixture) -> None:
        issuer = _tokens.Issuer()
        http_client = issuer.make_http_client()
        mocker.patch.object(httpx, 'AsyncClient', return_value=http_client)
        checker = aioq.google.IdTokenChecker(
            email=_tokens.EMAIL, audience=_tokens.AUDIENCE
        )
        await checker(issuer.make_token())
        assert http_client.is_closed


class FakeCredentials:
    def __init__(self) -> None:
        self.refresh_count = 0
        self.token: str | None = None
        self.token_state = TokenState.INVALID
        self.can_refresh = True
        self.gate = threading.Event()
        self.gate.set()

    def refresh(self, request: object) -> None:
        assert request
        assert self.gate.wait(3)
        assert threading.current_thread() is not threading.main_thread()
        self.refresh_count += 1
        if not self.can_refresh:
            raise google.auth.exceptions.RefreshError('Not now.')  # type: ignore[no-untyped-call]
        self.token = f'token-{self.refresh_count}'
        self.token_state = TokenState.FRESH


class Test_make_token_getter:
    @pytest.fixture(name='credentials')
    def _credentials(self, mocker: pytest_mock.MockerFixture) -> FakeCredentials:
        credentials = FakeCredentials()
        mocker.patch.object(google.auth, 'default', return_value=(credentials, None))
        return credentials

    async def test__kept_while_fresh(self, credentials: FakeCredentials) -> None:
        get_token = aioq.google.make_token_getter()
        assert await get_token() == 'token-1'
        assert await get_token() == 'token-1'
        assert credentials.refresh_count == 1

    async def test__refreshed_behind_the_scenes(
        self, credentials: FakeCredentials
    ) -> None:
        get_token = aioq.google.make_token_getter()
        await get_token()
        credentials.token_state = TokenState.STALE
        credentials.gate.clear()
        assert await get_token() == 'token-1'

        credentials.gate.set()
        async with asyncio.timeout(1):
            while await get_token() == 'token-1':
                await asyncio.sleep(0.001)
        assert credentials.refresh_count == 2

    async def test__scopes(self, mocker: pytest_mock.MockerFixture) -> None:
        find = mocker.patch.object(
            google.auth, 'default', return_value=(FakeCredentials(), None)
        )
        get_token = aioq.google.make_token_getter()
        find.assert_not_called()
        await get_token()
        await get_token()
        find.assert_called_once_with(scopes=[aioq.google.CLOUD_PLATFORM_SCOPE])

    async def test__one_refresh_for_all(self, credentials: FakeCredentials) -> None:
        get_token = aioq.google.make_token_getter()
        tokens = await asyncio.gather(*(get_token() for _ in range(9)))
        assert set(tokens) == {'token-1'}
        assert credentials.refresh_count == 1

    async def test__cancelled_caller_does_not_stop_a_refresh(
        self, credentials: FakeCredentials
    ) -> None:
        get_token = aioq.google.make_token_getter()
        credentials.gate.clear()
        first, second = (asyncio.ensure_future(get_token()) for _ in range(2))
        await asyncio.sleep(0.01)
        first.cancel()
        await asyncio.sleep(0)
        credentials.gate.set()
        assert await second == 'token-1'
        assert first.cancelled()

    async def test__failed_refresh(self, credentials: FakeCredentials) -> None:
        get_token = aioq.google.make_token_getter()
        await get_token()

        # It's refreshed some minutes before it expires, so the old one still works.
        credentials.can_refresh = False
        credentials.token_state = TokenState.STALE
        assert await get_token() == 'token-1'

        credentials.token_state = TokenState.INVALID
        with pytest.raises(google.auth.exceptions.RefreshError):
            await get_token()

    def test__in_one_event_loop_after_another(
        self, credentials: FakeCredentials
    ) -> None:
        get_token = aioq.google.make_token_getter()

        async def get_some() -> set[str]:
            credentials.token_state = TokenState.INVALID
            return set(await asyncio.gather(*(get_token() for _ in range(3))))

        assert asyncio.run(get_some()) == {'token-1'}
        assert asyncio.run(get_some()) == {'token-2'}
