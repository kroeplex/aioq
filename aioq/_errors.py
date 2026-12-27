class AioqError(Exception):
    """The base of the errors that aioq raises itself."""


class ArgumentsError(AioqError, ValueError):
    """A call's arguments don't fit the task's signature, or don't survive JSON.

    The message names the parameters, and leaves out their values, which may be private.
    """


class BrokerError(AioqError):
    """The broker refused something, and trying again wouldn't help.

    Such as when a name is wrong, or a permission is missing.
    """


class DirectCallError(AioqError, RuntimeError):
    """A task was called directly, where direct calls aren't allowed."""


class InvalidTokenError(AioqError):
    """A caller's token isn't one that's accepted."""


class NewerFormatError(AioqError):
    """A message was written by a version of aioq whose format this one can't read."""


class SendError(AioqError):
    """The broker answered that it didn't take a message."""

    def __init__(self, message: str, *, may_be_queued: bool) -> None:
        super().__init__(message)

        self.may_be_queued = may_be_queued
        """Whether the message may be queued all the same, such as after an error of the
        broker's own.  Sending it again could then queue it twice."""


class TooManyDeliveriesError(AioqError):
    """A message was delivered so often that it isn't run any more."""


class UnknownQueueError(AioqError, LookupError):
    """A call was sent to a queue that the client has no sender for."""


class UnknownTaskError(AioqError, LookupError):
    """A message names a task that the registry doesn't have."""


class UnreadableMessageError(AioqError, ValueError):
    """What was delivered isn't a message of aioq's."""


class UnsupportedError(AioqError, ValueError):
    """A call needs something that its queue's broker can't do."""


class GiveUp(Exception):
    """Raised by a task to say that trying again can't help.

    The call then fails for good at once::

        raise aioq.GiveUp('The user was deleted.')
    """
