import aioq
import json
import pytest
from . import _messages
from aioq import _message
from datetime import datetime
from datetime import timedelta
from datetime import timezone


def test_dump__format() -> None:
    """The format is a contract with messages that are already queued."""
    sent_at = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    message = aioq.Message(
        id='0b6f',
        task='greet',
        sent_at=sent_at,
        due_at=sent_at + timedelta(minutes=5),
        arguments={'name': 'pat'},
        headers={'traceparent': '00-1'},
    )
    body = _message.dump(message)
    assert json.loads(body) == {
        'aioq': 1,
        'id': '0b6f',
        'task': 'greet',
        'sent_at': '2026-01-01T12:00:00Z',
        'due_at': '2026-01-01T12:05:00Z',
        'arguments': {'name': 'pat'},
        'headers': {'traceparent': '00-1'},
    }
    assert _message.load(body) == message


def test_dump__headers_that_are_not_strings() -> None:
    now = datetime.now(timezone.utc)
    message = aioq.Message(
        id='0b6f',
        task='greet',
        sent_at=now,
        due_at=now,
        arguments={},
        headers={'token': b'hunter2'},  # type: ignore[dict-item]
    )
    with pytest.raises(TypeError, match='have to be strings') as raised:
        _message.dump(message)
    assert 'hunter2' not in str(raised.value)
    assert 'hunter2' not in repr(message)


def test_load_message() -> None:
    assert aioq.load_message(_messages.make_body()).id == 'message-1'
    with pytest.raises(aioq.NewerFormatError, match='version 2'):
        aioq.load_message(_messages.make_body(aioq=2))
    with pytest.raises(aioq.UnreadableMessageError):
        aioq.load_message(b'junk')


class Test_load:
    def test__added_field_is_ignored(self) -> None:
        message = _message.load(_messages.make_body(priority=3))
        assert isinstance(message, aioq.Message)
        assert message.id == 'message-1'

    def test__newer_format(self) -> None:
        message = _message.load(_messages.make_body(aioq=2, arguments_v2=[]))
        assert isinstance(message, _message.NewerMessage)
        assert (message.id, message.version) == ('message-1', 2)

    @pytest.mark.parametrize(
        'body',
        [
            b'',
            b'\xff',
            b'[]',
            b'{"aioq": 1}',
            _messages.make_body(aioq=0),
            _messages.make_body(aioq='1'),
            _messages.make_body(sent_at='2026-01-01T12:00:00'),
            _messages.make_body(task=1),  # type: ignore[arg-type]
            _messages.make_body(headers={'a': 1}),
        ],
    )
    def test__unreadable(self, body: bytes) -> None:
        with pytest.raises(aioq.UnreadableMessageError) as raised:
            _message.load(body)
        assert raised.value.__suppress_context__
