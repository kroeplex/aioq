import asyncio
import httpx
from . import _errors
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Mapping

_TIMEOUT = 10.0


def _get_error_message(response: httpx.Response) -> str:
    try:
        message = str(response.json()['error']['message'])
    except KeyError, TypeError, ValueError:
        message = response.reason_phrase
    return message


def _may_have_arrived(error: httpx.RequestError) -> bool:
    return not isinstance(
        error, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)
    )


class SendingApi:
    """A broker's REST API, for putting messages on its queues."""

    def __init__(
        self,
        name: str,
        get_token: Callable[[], Awaitable[str]],
        http_client: httpx.AsyncClient | None,
    ) -> None:
        self._name = name
        self._get_token = get_token
        self._http_client = http_client or httpx.AsyncClient(timeout=_TIMEOUT)
        self._owns_http_client = http_client is None

    async def aclose(self) -> None:
        """Closes the client, unless it was given one."""
        if self._owns_http_client:
            await self._http_client.aclose()

    async def _get_headers(self) -> dict[str, str]:
        try:
            token = await self._get_token()
        except Exception as error:
            raise _errors.SendError(
                f'Failed to get an access token: {error!r}', may_be_queued=False
            ) from error
        return {'Authorization': f'Bearer {token}'}

    async def post(self, url: str, body: Mapping[str, object]) -> None:
        """
        Raises:
            SendError: The broker couldn't be reached, or answered with an error.
        """
        is_sending = False
        try:
            async with asyncio.timeout(_TIMEOUT):
                headers = await self._get_headers()
                is_sending = True
                response = await self._http_client.post(url, headers=headers, json=body)
        except TimeoutError as error:
            raise _errors.SendError(
                f'{self._name} took longer than {_TIMEOUT} s.', may_be_queued=is_sending
            ) from error
        except httpx.RequestError as error:
            raise _errors.SendError(
                f'Failed to call {self._name}: {error!r}',
                may_be_queued=_may_have_arrived(error),
            ) from error

        if not response.is_success:
            raise _errors.SendError(
                f'{self._name} answered {response.status_code}: '
                f'{_get_error_message(response)}',
                may_be_queued=response.is_server_error,
            )
