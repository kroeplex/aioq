"""Google's credentials: getting tokens, and checking them.  Needs the ``google`` extra."""

import asyncio
import contextlib
import google.auth
import google.auth.credentials
import google.auth.exceptions
import google.auth.jwt
import httpx
import logging
import re
import time
from . import _errors
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Coroutine
from collections.abc import Mapping
from collections.abc import Sequence
from google.auth.transport import requests as google_requests
from typing import Any

_logger = logging.getLogger(__name__)

_CERTS_URL = 'https://www.googleapis.com/oauth2/v1/certs'
_ISSUERS = ('accounts.google.com', 'https://accounts.google.com')

_CLOCK_SKEW_SECONDS = 10

_DEFAULT_CERTS_SECONDS = 3600.0
_EXPIRED_CERTS_GRACE_SECONDS = 3600.0
_FETCH_TIMEOUT_SECONDS = 10.0
_FETCH_AGAIN_AFTER_FAILURE_SECONDS = 5.0
_FETCH_AGAIN_AFTER_SUCCESS_SECONDS = 60.0

CLOUD_PLATFORM_SCOPE = 'https://www.googleapis.com/auth/cloud-platform'


class _SharedCall:
    """Makes a call for everyone who asks while it's going on.

    One of them being cancelled doesn't disturb the others.
    """

    def __init__(self, func: Callable[[], Coroutine[Any, Any, None]]) -> None:
        self._func = func
        self._task: asyncio.Task[None] | None = None

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    def start(self) -> asyncio.Task[None]:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._func())
        return self._task

    async def __call__(self) -> None:
        await asyncio.shield(self.start())


class _TokenGetter:
    def __init__(self, scopes: Sequence[str]) -> None:
        self._scopes = list(scopes)
        self._credentials: google.auth.credentials.Credentials | None = None
        self._refresh = _SharedCall(self._refresh_now)

    def _get_state(self) -> google.auth.credentials.TokenState:
        return (
            self._credentials.token_state
            if self._credentials is not None
            else google.auth.credentials.TokenState.INVALID
        )

    async def _refresh_now(self) -> None:
        # `google-auth` blocks, so what goes over the network does so in a thread.
        if self._credentials is None:
            self._credentials, _ = await asyncio.to_thread(
                google.auth.default, scopes=self._scopes
            )
        try:
            await asyncio.to_thread(
                self._credentials.refresh, google_requests.Request()
            )
        except google.auth.exceptions.GoogleAuthError:
            if self._get_state() is google.auth.credentials.TokenState.INVALID:
                raise
            _logger.warning('Failed to refresh the access token', exc_info=True)

    async def __call__(self) -> str:
        state = self._get_state()
        if state is google.auth.credentials.TokenState.INVALID:
            await self._refresh()
        elif state is google.auth.credentials.TokenState.STALE:
            # It works for some minutes more, so nobody has to wait for the next one.
            self._refresh.start()

        assert self._credentials is not None
        return str(self._credentials.token)


def make_token_getter(
    scopes: Sequence[str] = (CLOUD_PLATFORM_SCOPE,),
) -> Callable[[], Awaitable[str]]:
    """Makes a function that gets an access token from the environment's credentials.

    Those are Google's Application Default Credentials.  They're looked up the first
    time a token is needed, and refreshed when it's about to expire.  Event loops that
    run at the same time need a function each.

    The function raises :class:`google.auth.exceptions.GoogleAuthError` if there are no
    credentials, or if they can't be refreshed.
    """
    return _TokenGetter(scopes)


class _Certs:
    """Google's public keys, fetched again when they've expired."""

    def __init__(self, http_client: httpx.AsyncClient | None) -> None:
        self._http_client = http_client
        self._certs: Mapping[str, str] = {}
        self._expires_at = -float('inf')
        self._next_fetch_at = -float('inf')
        self._fetch = _SharedCall(self._fetch_now)

    @contextlib.asynccontextmanager
    async def _open_http_client(self) -> AsyncIterator[httpx.AsyncClient]:
        if self._http_client is not None:
            yield self._http_client
        else:
            async with httpx.AsyncClient() as http_client:
                yield http_client

    async def _replace(self) -> None:
        async with self._open_http_client() as http_client:
            response = await http_client.get(_CERTS_URL)
        response.raise_for_status()
        certs = response.json()
        if not isinstance(certs, dict) or not certs:
            raise ValueError("Google's public keys have an unknown format.")

        cache_control = response.headers.get('Cache-Control', '')
        max_age = re.search(r'max-age=(\d+)', cache_control)
        lifetime = float(max_age[1]) if max_age else _DEFAULT_CERTS_SECONDS
        self._certs = certs
        self._expires_at = time.monotonic() + lifetime

    async def _fetch_now(self) -> None:
        # Failed fetches are limited too, or anyone could cause one with each request.
        wait = _FETCH_AGAIN_AFTER_FAILURE_SECONDS
        try:
            async with asyncio.timeout(_FETCH_TIMEOUT_SECONDS):
                await self._replace()
            wait = _FETCH_AGAIN_AFTER_SUCCESS_SECONDS
        except httpx.HTTPError, TimeoutError, ValueError:
            _logger.warning("Failed to fetch Google's public keys", exc_info=True)
        finally:
            self._next_fetch_at = time.monotonic() + wait

    @property
    def _are_usable(self) -> bool:
        return time.monotonic() <= self._expires_at + _EXPIRED_CERTS_GRACE_SECONDS

    async def get(self, key_id: str) -> Mapping[str, str]:
        """Returns the keys, which have the one asked for if Google has it.

        Raises:
            ConnectionError: The keys can't be fetched, and there are none to use.
        """
        is_known = key_id in self._certs and self._are_usable
        needs_fetch = time.monotonic() > self._expires_at or not is_known
        may_fetch = self._fetch.is_running or time.monotonic() >= self._next_fetch_at
        if needs_fetch and may_fetch:
            fetching = self._fetch.start()
            if not is_known:
                await asyncio.shield(fetching)

        if not self._are_usable:
            raise ConnectionError("Google's public keys could not be fetched.")
        return self._certs


class IdTokenChecker:
    """Checks that a token is one that Google made for a service account.

    This is how Cloud Tasks and Pub/Sub say who they are.  Use it with
    :func:`aioq.fastapi.make_bearer_auth`.  Event loops that run at the same time need
    one each.
    """

    def __init__(
        self,
        *,
        email: str,
        audience: str,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        """
        Args:
            email: The service account that the broker was told to call as.
            audience: The audience that the broker was told to ask for.  It has to be
                this app's own.  Otherwise a token that the same account sent to another
                app would work here.
            http_client: The client to fetch Google's public keys with, if not one of
                its own.
        """
        if not email or not audience:
            raise ValueError('`email` and `audience` cannot be empty.')

        self._email = email
        self._audience = audience
        self._certs = _Certs(http_client)

    async def _decode(self, token: str) -> Mapping[str, object]:
        """Checks the token's signature and its times, and returns its claims.

        Raises:
            google.auth.exceptions.GoogleAuthError: One of them isn't right.
            ValueError: The same, or it's no token at all.
        """
        header = google.auth.jwt.decode_header(token)  # type: ignore[no-untyped-call]
        if header.get('alg') != 'RS256':
            raise ValueError('Google signs ID tokens with RS256.')

        certs = await self._certs.get(str(header.get('kid')))
        claims: Mapping[str, object] = google.auth.jwt.decode(  # type: ignore[no-untyped-call]
            token,
            certs=certs,
            clock_skew_in_seconds=_CLOCK_SKEW_SECONDS,
        )
        return claims

    async def __call__(self, token: str) -> None:
        """
        Raises:
            ConnectionError: Google's public keys couldn't be fetched, so nothing can be
                said about the token.
            InvalidTokenError: The token isn't Google's, has expired, or is for another
                account or audience.
        """
        try:
            claims = await self._decode(token)
        except (google.auth.exceptions.GoogleAuthError, ValueError) as error:
            # The original error may quote the token, so it isn't kept.
            raise _errors.InvalidTokenError(
                f'The ID token is not valid ({type(error).__name__}).'
            ) from None

        if claims.get('iss') not in _ISSUERS:
            raise _errors.InvalidTokenError('The ID token is not from Google.')

        if claims.get('aud') != self._audience:
            raise _errors.InvalidTokenError('The ID token is for another audience.')

        is_verified = claims.get('email_verified') is True
        if claims.get('email') != self._email or not is_verified:
            raise _errors.InvalidTokenError('The ID token is for another account.')
