"""Receives pushed messages in a FastAPI app.  Needs the ``fastapi`` extra."""

import fastapi
import fastapi.responses
import http
import logging
from . import _errors
from . import _push
from . import _registry
from collections.abc import Awaitable
from collections.abc import Callable
from fastapi import security

_logger = logging.getLogger(__name__)

type Auth = Callable[[fastapi.Request], Awaitable[None]]
"""Raises :class:`fastapi.HTTPException` if the caller isn't who it should be."""


def make_bearer_auth(check_token: Callable[[str], Awaitable[None]]) -> Auth:
    """Makes a check of the token that a request carries, for :func:`make_router`.

    Args:
        check_token: Raises :class:`aioq.InvalidTokenError` for a token that isn't
            accepted, such as :class:`aioq.google.IdTokenChecker`.
    """
    get_credentials = security.HTTPBearer(auto_error=False)

    async def authenticate(request: fastapi.Request) -> None:
        credentials = await get_credentials(request)
        try:
            if credentials is None:
                raise _errors.InvalidTokenError('There is no bearer token.')
            await check_token(credentials.credentials)
        except _errors.InvalidTokenError as error:
            # The caller isn't told why.  If it's the broker, set up wrongly, then this
            # is the only sign of it.
            _logger.warning('Refused a caller of %s: %s', request.url.path, error)
            raise fastapi.HTTPException(
                http.HTTPStatus.UNAUTHORIZED,
                headers={'WWW-Authenticate': 'Bearer'},
            ) from error

    return authenticate


def make_router(
    handler: _registry.Handler,
    push_format: _push.PushFormat,
    *,
    path: str,
    auth: Auth | None,
) -> fastapi.APIRouter:
    """Makes the route that a broker pushes messages to.

    Include it in the app, so that the app's own dependencies apply to it::

        app.include_router(
            aioq.fastapi.make_router(
                registry.handle,
                aioq.cloud_tasks.PushFormat(),
                path='/tasks',
                auth=aioq.fastapi.make_bearer_auth(...),
            )
        )

    What those clean up comes after the broker has its answer, and doesn't hear that a
    task failed.  So what has to succeed for a message to count as done, such as a
    commit, belongs in the task, or in a function that wraps the handler.

    Args:
        handler: What runs a delivery: :meth:`aioq.Registry.handle`, or a wrapper.
        push_format: The broker's format.
        path: Where the broker sends its requests.
        auth: Checks who's calling.  Whoever gets past it can run any task with any
            arguments, so ``None``, for no check, is only for where nobody else can call.
    """
    router = fastapi.APIRouter(
        include_in_schema=False,
    )

    @router.post(path)
    async def receive(request: fastapi.Request) -> fastapi.Response:
        is_accepted = False
        outcome: object = None
        refusal: fastapi.Response | None = None
        try:
            if auth is not None:
                await auth(request)
            is_accepted = True
            delivery = push_format.read(request.headers, await request.body())
            outcome = await handler(delivery)
        except Exception as error:  # pylint: disable=broad-exception-caught
            # Nothing is raised from here.  The app's own exception handlers would choose
            # another status code, which may tell the broker that the message is done.
            if isinstance(error, fastapi.HTTPException) and not is_accepted:
                refusal = fastapi.responses.JSONResponse(
                    {'detail': error.detail}, error.status_code, error.headers
                )
            else:
                _logger.exception(
                    'Failed to handle a message, which will be tried again'
                )
        return refusal or fastapi.Response(
            status_code=push_format.get_status_code(outcome)
        )

    return router
