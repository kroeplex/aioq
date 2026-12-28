import asyncio
import httpx
from . import _access
from . import _errors
from collections.abc import Mapping

_TIMEOUT = 10.0

_UNFINISHED_STATUS_CODES = (408, 499)
"""They say that a request took too long or was cut off, and not that it did nothing."""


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
        get_token: _access.TokenGetter,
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

    async def post(self, url: str, body: Mapping[str, object]) -> None:
        """
        Raises:
            SendError: The broker couldn't be reached, or answered with an error.
        """
        is_sending = False
        try:
            async with asyncio.timeout(_TIMEOUT):
                headers = await _access.get_headers(self._get_token)
                is_sending = True
                response = await self._http_client.post(url, headers=headers, json=body)
        except _access.NoTokenError as error:
            raise _errors.SendError(str(error), may_be_queued=False) from error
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
                may_be_queued=(
                    response.is_server_error
                    or response.status_code in _UNFINISHED_STATUS_CODES
                ),
            )
