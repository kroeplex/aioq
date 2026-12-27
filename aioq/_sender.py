from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from datetime import timedelta
from typing import Protocol


@dataclass(frozen=True, kw_only=True)
class Limits:
    """What a broker can do for a call, so that aioq can refuse what it can't.

    ``None`` means that there's no limit.
    """

    max_timeout: timedelta | None = None
    """The longest :attr:`aioq.TaskSpec.timeout`, with room to spare for answering."""

    max_delay: timedelta | None = None
    """The longest delay; zero if the broker can't delay a message."""

    max_retention: timedelta | None = None
    """How long the broker keeps a message, with room to spare for the last delivery.

    After that it's dropped, and nobody is told."""

    max_bytes: int | None = None
    """The size of the largest message."""

    counts_deliveries: bool = True
    """Whether the broker says how often it has delivered a message."""


@dataclass(frozen=True, kw_only=True)
class Dispatch:
    """A message on its way to a broker.  :class:`aioq.Delivery` is its counterpart."""

    message_id: str
    """The message's ID, for a broker that can use it, such as to spot a repeat."""

    body: bytes = field(repr=False)
    """What to deliver, unchanged."""

    due_at: datetime | None
    """When to deliver it, or ``None`` for at once."""

    timeout: timedelta
    """How long the task may run, for brokers that ask how long to wait for an answer."""


class Sender(Protocol):
    """Puts messages on one queue of a broker.

    This is all that brokers have to look alike in: receiving is up to each of them.
    """

    @property
    def limits(self) -> Limits: ...

    async def send(self, dispatch: Dispatch) -> None:
        """Hands a message to the broker, and returns once the broker has it."""
