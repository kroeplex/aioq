import re
from collections.abc import Awaitable
from collections.abc import Callable

type TokenGetter = Callable[[], Awaitable[str]]

_VISIBLE_ASCII = re.compile(r'[!-~]+')


class NoTokenError(Exception):
    """There's no access token to call a broker with, for now."""


async def get_headers(get_token: TokenGetter) -> dict[str, str]:
    """Makes the header that carries an access token.

    Raises:
        NoTokenError: ``get_token`` failed, or returned something else.  That's checked
            here, since the libraries that send it would put it in their errors.
    """
    try:
        token = await get_token()
    except Exception as error:
        raise NoTokenError(f'Failed to get an access token: {error!r}') from error

    if not isinstance(token, str) or not _VISIBLE_ASCII.fullmatch(token):
        raise NoTokenError('`get_token` returned something that is not a token.')
    return {'authorization': f'Bearer {token}'}
