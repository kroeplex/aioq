import httpx


def may_have_arrived(error: httpx.RequestError) -> bool:
    """Whether the server may have acted on a request that failed like this."""
    return not isinstance(
        error, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)
    )
