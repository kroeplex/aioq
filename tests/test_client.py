# The tasks here are only defined, never run:
# pylint: disable=unused-argument

import aioq
import aioq.memory
import pytest
from aioq import _message
from collections.abc import Mapping
from datetime import datetime
from datetime import timedelta
from datetime import timezone

EMAILS = aioq.Queue('emails')
router = aioq.Router(EMAILS)


@router.task(timeout=timedelta(minutes=2), max_attempts=3)
async def greet(name: str) -> None: ...


@router.task()
async def take_anything(value: object) -> None: ...


class RecordingSender:
    def __init__(self, limits: aioq.Limits) -> None:
        self.limits = limits
        self.dispatches: list[aioq.Dispatch] = []

    async def send(self, dispatch: aioq.Dispatch) -> None:
        self.dispatches.append(dispatch)


class Test_Client__send:
    async def test__at_once(self) -> None:
        def make_headers() -> Mapping[str, str]:
            return {'traceparent': '00-1'}

        sender = RecordingSender(aioq.Limits())
        client = aioq.Client({EMAILS: sender}, make_headers=make_headers)
        message = await client.send(greet.bind('pat'))
        assert message.task == 'greet'
        assert message.arguments == {'name': 'pat'}
        assert message.headers == {'traceparent': '00-1'}
        assert message.due_at == message.sent_at
        assert abs(datetime.now(timezone.utc) - message.sent_at) < timedelta(minutes=1)

        assert len(sender.dispatches) == 1
        dispatch = sender.dispatches[0]
        assert _message.load(dispatch.body) == message
        assert dispatch.message_id == message.id
        assert dispatch.due_at is None
        assert dispatch.timeout == timedelta(minutes=2)

        assert (await client.send(greet.bind('pat'))).id != message.id

    async def test__delayed(self) -> None:
        sender = RecordingSender(aioq.Limits(max_delay=timedelta(days=30)))
        client = aioq.Client({EMAILS: sender})
        message = await client.send(greet.bind('pat'), delay=timedelta(minutes=5))
        assert message.due_at - message.sent_at == timedelta(minutes=5)
        assert sender.dispatches[0].due_at == message.due_at

        with pytest.raises(ValueError, match='negative'):
            await client.send(greet.bind('pat'), delay=timedelta(seconds=-1))

    async def test__nested_too_deeply(self) -> None:
        """It passes on its own, and couldn't be read inside a message."""
        value: object = 1
        for _ in range(199):
            value = [value]

        sender = RecordingSender(aioq.Limits())
        with pytest.raises(aioq.ArgumentsError):
            await aioq.Client({EMAILS: sender}).send(take_anything.bind(value))
        assert not sender.dispatches

    async def test__unknown_queue(self) -> None:
        with pytest.raises(aioq.UnknownQueueError, match='emails'):
            await aioq.Client({}).send(greet.bind('pat'))

    @pytest.mark.parametrize(
        ('limits', 'problem'),
        [
            (aioq.Limits(max_delay=timedelta(0)), 'delay'),
            (aioq.Limits(max_timeout=timedelta(minutes=1)), 'wait'),
            (aioq.Limits(counts_deliveries=False), 'max_attempts'),
            (aioq.Limits(max_retention=timedelta(hours=6)), 'keep a call for'),
            (aioq.Limits(max_bytes=100), 'bytes'),
        ],
    )
    async def test__unsupported(self, limits: aioq.Limits, problem: str) -> None:
        sender = RecordingSender(limits)
        with pytest.raises(aioq.UnsupportedError, match=problem):
            await aioq.Client({EMAILS: sender}).send(
                greet.bind('pat'), delay=timedelta(seconds=1)
            )
        assert not sender.dispatches
