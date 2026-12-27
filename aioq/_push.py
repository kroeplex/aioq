from . import _registry
from collections.abc import Mapping
from typing import Protocol


class PushFormat(Protocol):
    """How a broker puts a message in an HTTP request, and what it makes of the answer.

    It knows nothing of web frameworks, and an adapter for one of those, such as
    :mod:`aioq.fastapi`, knows nothing of brokers.
    """

    def read(self, headers: Mapping[str, str], body: bytes) -> _registry.Delivery:
        """Finds the message in a request.

        If it's not there, then what is there should be delivered as it came.  The
        registry then fails it for good, and the app is told.

        Args:
            headers: The request's headers, which can be looked up in any case.
            body: The request's body.
        """

    def get_status_code(self, outcome: object) -> int:
        """Says which status code tells the broker how a delivery ended.

        Args:
            outcome: What the handler returned: an :class:`aioq.Outcome`, unless it
                forgot (:func:`aioq.is_settled`).
        """
