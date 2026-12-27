from dataclasses import dataclass


@dataclass(frozen=True)
class Queue:
    """A named lane for calls.

    A queue is only a reference: which broker carries it, and what it's called there, is
    decided where the app is wired up (:class:`aioq.Client`).  Two queues with the same
    name are the same queue.
    """

    name: str
