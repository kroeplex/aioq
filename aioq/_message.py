import pydantic
from . import _errors
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime

_FORMAT_VERSION = 1


@dataclass(frozen=True, kw_only=True)
class Message:
    """A call that has been sent."""

    id: str
    """Stays the same each time the message is delivered."""

    task: str
    """The name of the task to run."""

    sent_at: datetime

    due_at: datetime
    """When the task may first run; the same as :attr:`sent_at` without a delay."""

    arguments: Mapping[str, pydantic.JsonValue] = field(repr=False)
    """The arguments that the caller passed, by parameter name."""

    headers: Mapping[str, str] = field(repr=False)
    """The app's own context, such as a trace."""


@dataclass(frozen=True, kw_only=True)
class NewerMessage:
    """What can be read of a message in a newer format."""

    id: str
    sent_at: datetime
    due_at: datetime
    version: int


class _Head(pydantic.BaseModel):
    """The fields that keep their meaning in every version of the format."""

    model_config = pydantic.ConfigDict(strict=True)

    aioq: int = pydantic.Field(ge=_FORMAT_VERSION)
    id: str
    sent_at: pydantic.AwareDatetime
    due_at: pydantic.AwareDatetime


class _Envelope(_Head):
    task: str
    arguments: dict[str, pydantic.JsonValue]
    headers: dict[str, str] = {}


def load(body: bytes) -> Message | NewerMessage:
    """Reads a message from the bytes that a broker delivered.

    Raises:
        UnreadableMessageError: The bytes aren't a message, in any version.
    """
    message: Message | NewerMessage
    try:
        head = _Head.model_validate_json(body)
        if head.aioq > _FORMAT_VERSION:
            message = NewerMessage(
                id=head.id,
                sent_at=head.sent_at,
                due_at=head.due_at,
                version=head.aioq,
            )
        else:
            envelope = _Envelope.model_validate_json(body)
            message = Message(
                id=envelope.id,
                task=envelope.task,
                sent_at=envelope.sent_at,
                due_at=envelope.due_at,
                arguments=envelope.arguments,
                headers=envelope.headers,
            )
    except pydantic.ValidationError:
        # The original error would quote the body, which may be private.
        raise _errors.UnreadableMessageError('Not a message of aioq.') from None

    return message


def dump(message: Message) -> bytes:
    """Writes a message as the bytes that a broker carries.

    Raises:
        ArgumentsError: The bytes couldn't be read again, such as when the arguments are
            nested too deeply.
        TypeError: The headers aren't strings.
    """
    try:
        envelope = _Envelope(
            aioq=_FORMAT_VERSION,
            id=message.id,
            task=message.task,
            sent_at=message.sent_at,
            due_at=message.due_at,
            arguments=dict(message.arguments),
            headers=dict(message.headers),
        )
    except pydantic.ValidationError:
        raise TypeError('The headers of a message have to be strings.') from None

    body = envelope.model_dump_json().encode()
    try:
        load(body)
    except _errors.UnreadableMessageError:
        raise _errors.ArgumentsError(
            'The message could not be read again. Are its arguments nested too deeply?'
        ) from None
    return body


def require_readable(message: Message | NewerMessage) -> Message:
    """
    Raises:
        NewerFormatError: The message is in a format that this can't read.
    """
    if isinstance(message, NewerMessage):
        raise _errors.NewerFormatError(
            f'The message is in version {message.version} of the format.'
        )
    return message


def load_message(body: bytes) -> Message:
    """Reads a message from the bytes that a broker delivered.

    This is for an app that has stored :attr:`aioq.Failure.body`.

    Raises:
        NewerFormatError: The message is in a format that this can't read.
        UnreadableMessageError: The bytes aren't a message, in any version.
    """
    return require_readable(load(body))
