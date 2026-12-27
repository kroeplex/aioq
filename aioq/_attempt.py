from collections.abc import Mapping
from contextvars import ContextVar
from contextvars import Token
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime


@dataclass(frozen=True, kw_only=True)
class Attempt:
    """The run of a task that's going on now."""

    message_id: str
    """The same for each run of one message, so it can serve to spot a repeat."""

    task: str

    delivery_count: int | None
    """Which delivery of the message this is, from 1, if the broker counts them."""

    deadline: datetime
    """When the run will be cancelled."""

    headers: Mapping[str, str] = field(repr=False)
    """The context that the sending app put in the message."""


_current: ContextVar[Attempt] = ContextVar('aioq._current_attempt')


def current_attempt() -> Attempt:
    """Returns the run that's going on.

    A task that's called directly has no run of its own.  Inside another task it sees
    that one's.

    Raises:
        LookupError: No message is being run here.
    """
    attempt = _current.get(None)
    if attempt is None:
        raise LookupError('No message is being run here.')
    return attempt


def set_current_attempt(attempt: Attempt) -> Token[Attempt]:
    """Makes the attempt the current one, for a block if used with ``with``."""
    return _current.set(attempt)
