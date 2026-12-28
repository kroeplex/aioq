import aioq
import aioq.pubsub
import anyio
import asyncio
import contextlib
import grpc
import grpc.aio
import httpx
import inspect
import logging
import os
import pytest
import pytest_mock
import random
import re
import signal
import time
from . import _pubsub
from aioq import _http
from aioq import _worker
from collections import Counter
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import cast
from unittest import mock

IMAGES = aioq.Queue('images')

_LEASE = 60


async def _get_token() -> str:
    return 'access-token'


def _get_waits(pubsub: _pubsub.FakePubSub) -> list[int]:
    """How long the worker asked to wait each time, leaving out renewals."""
    calls = pubsub.get_calls('modify_ack_deadline')
    return [x.ack_deadline_seconds for x in calls if x.ack_deadline_seconds != _LEASE]


def _get_worker_tasks() -> list[str]:
    """What still runs of aioq's own, leaving out gRPC and the tests."""
    coroutines = [x.get_coro() for x in asyncio.all_tasks()]
    files = tuple(str(x.__file__) for x in (_worker, aioq.pubsub))
    return [
        x.__qualname__
        for x in coroutines
        if inspect.iscoroutine(x) and x.cr_code.co_filename in files
    ]


class App:
    """An app with one task, whose calls take as long and fail as often as they say."""

    def __init__(self, pubsub: _pubsub.FakePubSub) -> None:
        self.pubsub = pubsub
        self.http_client = self.pubsub.make_http_client()
        self.stop = asyncio.Event()
        self.started: list[str] = []
        self.finished: list[str] = []
        self.cancelled: list[str] = []
        self.running_count = 0
        self.most_running = 0
        self.gate = asyncio.Event()
        self.token_error: BaseException | None = None
        self.token_gate = asyncio.Event()
        self.token_gate.set()
        self.token_count = 0
        self.token: str | None = 'access-token'
        self.when_cancelled = 'ends'

        router = aioq.Router(IMAGES)

        @router.task()
        async def resize(name: str, seconds: float = 0, failures: int = 0) -> None:
            self.started.append(name)
            self.running_count += 1
            self.most_running = max(self.most_running, self.running_count)
            try:
                if name == 'gated':
                    await self.gate.wait()
                await asyncio.sleep(seconds)
                if self.started.count(name) <= failures:
                    raise ConnectionError('No storage.')
            except asyncio.CancelledError:
                self.cancelled.append(name)
                raise
            finally:
                self.running_count -= 1
            self.finished.append(name)

        self.resize = resize
        self.registry = aioq.Registry(router, on_failure=aioq.log_failure)
        self.client = aioq.Client(
            {
                IMAGES: aioq.pubsub.Sender(
                    _pubsub.TOPIC,
                    get_token=self.get_token,
                    http_client=self.http_client,
                )
            }
        )

    async def get_token(self) -> str:
        self.token_count += 1
        try:
            await self.token_gate.wait()
        except asyncio.CancelledError:
            if self.when_cancelled == 'fails':
                raise RuntimeError('Interrupted.') from None
            if self.when_cancelled == 'carries on':
                await self.token_gate.wait()
            raise
        if self.token_error is not None:
            raise self.token_error
        return cast(str, self.token)

    async def pull(
        self,
        stop: asyncio.Event | None = None,
        *,
        handler: aioq.Handler | None = None,
        max_concurrent: int = 10,
        drain_timeout: timedelta = timedelta(seconds=2),
        channel: grpc.aio.Channel | None = None,
    ) -> None:
        await aioq.pubsub.pull(
            handler or self.registry.handle,
            _pubsub.SUBSCRIPTION,
            get_token=self.get_token,
            stop=stop or self.stop,
            max_concurrent=max_concurrent,
            drain_timeout=drain_timeout,
            channel=channel or self.pubsub.channel,
        )

    @contextlib.asynccontextmanager
    async def pulling(
        self,
        *,
        max_concurrent: int = 10,
        drain_timeout: timedelta = timedelta(seconds=2),
    ) -> AsyncIterator[asyncio.Task[None]]:
        worker = asyncio.create_task(
            self.pull(max_concurrent=max_concurrent, drain_timeout=drain_timeout)
        )
        yield worker
        self.stop.set()
        await worker


async def _wait_until(condition: object) -> None:
    assert callable(condition)
    async with asyncio.timeout(3):
        while not condition():
            await asyncio.sleep(0.001)


@pytest.fixture(name='app')
async def _app(mocker: pytest_mock.MockerFixture) -> AsyncIterator[App]:
    """An app whose driver goes by the fake's seconds, which are short."""
    for module, name in [
        (aioq.pubsub, '_RENEW_EVERY'),
        (_worker, '_RENEW_AGAIN_AFTER_ERROR'),
    ]:
        in_real_seconds = getattr(module, name)
        mocker.patch.object(module, name, in_real_seconds * _pubsub.SECOND)
    async with _pubsub.FakePubSub() as pubsub:
        yield App(pubsub)


class Test_pull:
    async def test__runs_and_acknowledges(self, app: App) -> None:
        async with app.pulling():
            await app.client.send(app.resize.bind('a'))
            await app.client.send(app.resize.bind('b'))
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert sorted(app.finished) == ['a', 'b']

    async def test__tries_again_later(self, app: App) -> None:
        async with app.pulling():
            await app.client.send(app.resize.bind('a', failures=2))
            await _wait_until(lambda: app.finished == ['a'])
        assert app.started == ['a', 'a', 'a']
        assert _get_waits(app.pubsub) == [10, 10]

    async def test__renews_what_takes_long(self, app: App) -> None:
        """Pub/Sub would give the message to someone else after 0.2 s."""
        async with app.pulling():
            await app.client.send(app.resize.bind('a', seconds=0.7))
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert app.started == ['a']
        renewals = app.pubsub.get_calls('modify_ack_deadline')
        assert len(renewals) >= 2
        assert {x.ack_deadline_seconds for x in renewals} == {_LEASE}

    @pytest.mark.parametrize(
        ('failures', 'delay'), [([grpc.StatusCode.UNAVAILABLE] * 3, 0.0), ([], 0.12)]
    )
    async def test__renewing_goes_badly(
        self, app: App, failures: list[grpc.StatusCode], delay: float
    ) -> None:
        """It's in time all the same, so nobody else gets the message."""
        app.pubsub.fail_next['modify_ack_deadline'] = failures
        app.pubsub.delays['modify_ack_deadline'] = delay
        async with app.pulling():
            await app.client.send(app.resize.bind('a', seconds=0.5))
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert app.started == ['a']
        assert app.pubsub.delivered_count == 1

    async def test__late_renewal(self, app: App) -> None:
        """It doesn't undo the wait before another try."""
        app.pubsub.delays['modify_ack_deadline'] = [0.1]
        async with app.pulling():
            await app.client.send(app.resize.bind('a', failures=1))
            async with asyncio.timeout(30 * _pubsub.SECOND):
                await _wait_until(lambda: app.finished == ['a'])

    async def test__comes_again_while_running(self, app: App) -> None:
        """It isn't run twice at once, and the newest delivery is acknowledged."""
        await app.client.send(app.resize.bind('gated'))
        async with app.pulling():
            await _wait_until(lambda: app.pubsub.get_calls('modify_ack_deadline'))
            await asyncio.sleep(0.01)
            app.pubsub.take_back()
            await _wait_until(lambda: app.pubsub.delivered_count == 2)
            # The new delivery has a deadline of its own, so it's renewed at once.
            async with asyncio.timeout(5 * _pubsub.SECOND):
                await _wait_until(
                    lambda: len(app.pubsub.get_calls('modify_ack_deadline')) == 2
                )
            app.gate.set()
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert app.started == app.finished == ['gated']

    @pytest.mark.parametrize(
        'error', [RuntimeError('No metadata server.'), asyncio.CancelledError()]
    )
    async def test__no_token(self, app: App, error: BaseException) -> None:
        """The worker outlives that, and so does what it's running."""
        await app.client.send(app.resize.bind('gated'))
        async with app.pulling(max_concurrent=1):
            await _wait_until(lambda: app.started)
            app.token_error = error
            failed_at = app.token_count
            await _wait_until(lambda: app.token_count >= failed_at + 3)
            app.token_error = None
            renewed_at = len(app.pubsub.get_calls('modify_ack_deadline'))
            await _wait_until(
                lambda: len(app.pubsub.get_calls('modify_ack_deadline')) > renewed_at
            )
            app.gate.set()
            await _wait_until(lambda: not app.pubsub.waiting_count)
            await app.client.send(app.resize.bind('next'))
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert app.started == app.finished == ['gated', 'next']

    @pytest.mark.parametrize('token', ['secret-token\n', '', None])
    async def test__no_token_after_all(
        self, app: App, caplog: pytest.LogCaptureFixture, token: str | None
    ) -> None:
        """Such as one read from a file with its line break.  It doesn't get logged."""
        await app.client.send(app.resize.bind('a'))
        app.token = token
        async with app.pulling():
            await _wait_until(lambda: app.token_count >= 4)
            app.token = 'access-token'
            await _wait_until(lambda: app.finished == ['a'])
        assert 'something that is not a token' in caplog.text
        assert 'secret' not in caplog.text

    async def test__token_never_comes(
        self,
        app: App,
        caplog: pytest.LogCaptureFixture,
        mocker: pytest_mock.MockerFixture,
    ) -> None:
        mocker.patch.object(aioq.pubsub, '_PULL_TIMEOUT', 0.05)
        await app.client.send(app.resize.bind('a'))
        app.token_gate.clear()
        async with app.pulling():
            await _wait_until(lambda: app.token_count == 4)
            # Only calls from now on get past it.
            app.token_gate = asyncio.Event()
            app.token_gate.set()
            await _wait_until(lambda: app.finished == ['a'])
        assert 'Failed to pull' in caplog.text

    @pytest.mark.parametrize('how', ['raises', 'cancels itself', 'panics'])
    async def test__ends_in_an_unusual_way(self, app: App, how: str) -> None:
        """The message waits before another try, and its slot is free for others."""

        class Panic(BaseException):
            """What some extensions raise, so that nobody catches it."""

        calls = []

        async def handle(delivery: aioq.Delivery) -> aioq.Outcome:
            calls.append(delivery.body)
            if delivery.body == b'odd':
                if how == 'raises':
                    raise asyncio.CancelledError
                if how == 'panics':
                    raise Panic
                current = asyncio.current_task()
                assert current is not None
                current.cancel()
                await asyncio.sleep(1)
            app.stop.set()
            return aioq.Outcome.DONE

        app.pubsub.put(b'odd')
        app.pubsub.put(b'next')
        async with asyncio.timeout(1):
            await app.pull(handler=handle, max_concurrent=1)
        assert calls == [b'odd', b'next']
        assert _get_waits(app.pubsub) == [10]

    async def test__broker_does_not_wait_for_messages(self, app: App) -> None:
        app.pubsub.hold_pulls_for = 0.0
        async with app.pulling():
            await asyncio.sleep(0.35)
            await app.client.send(app.resize.bind('a'))
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert 3 <= len(app.pubsub.get_calls('pull')) <= 7

    async def test__no_messages_in_time(
        self,
        app: App,
        caplog: pytest.LogCaptureFixture,
        mocker: pytest_mock.MockerFixture,
    ) -> None:
        """That isn't an error."""
        mocker.patch.object(aioq.pubsub, '_PULL_TIMEOUT', 0.05)
        async with app.pulling():
            await _wait_until(lambda: len(app.pubsub.get_calls('pull')) == 3)
            await app.client.send(app.resize.bind('a'))
            await _wait_until(lambda: app.finished == ['a'])
        assert not caplog.records

    async def test__channel_of_its_own(
        self, app: App, mocker: pytest_mock.MockerFixture
    ) -> None:
        open_channel = mocker.patch.object(
            grpc.aio, 'secure_channel', return_value=app.pubsub.channel
        )
        app.pubsub.put(b'')
        handler = mock.AsyncMock(side_effect=lambda _: app.stop.set())
        await aioq.pubsub.pull(
            handler,
            _pubsub.SUBSCRIPTION,
            get_token=_get_token,
            stop=app.stop,
            max_concurrent=1,
        )
        handler.assert_awaited_once()
        host, credentials = open_channel.call_args.args
        assert host == 'pubsub.googleapis.com:443'
        assert isinstance(credentials, grpc.ChannelCredentials)
        assert open_channel.call_args.kwargs == {'options': aioq.pubsub.CHANNEL_OPTIONS}
        with pytest.raises(grpc.aio.UsageError, match='closed'):
            await app.pubsub.channel.channel_ready()

    async def test__large_message(self, app: App) -> None:
        """gRPC takes 4 MB unless it's told otherwise."""
        sizes = []

        async def handle(delivery: aioq.Delivery) -> aioq.Outcome:
            sizes.append(len(delivery.body))
            app.stop.set()
            return aioq.Outcome.DONE

        app.pubsub.put(b'x' * 9_000_000)
        await app.pull(handler=handle)
        assert sizes == [9_000_000]

    async def test__connection_goes_dead(self, app: App) -> None:
        """That's noticed in time to acknowledge a task that ran meanwhile."""
        options = dict(aioq.pubsub.CHANNEL_OPTIONS)
        assert options['grpc.keepalive_time_ms'] == 30_000
        assert options['grpc.http2.ping_timeout_ms'] == 5_000
        options['grpc.keepalive_time_ms'] = 200
        options['grpc.http2.ping_timeout_ms'] = 100

        await app.client.send(app.resize.bind('gated'))
        async with _pubsub.SilentProxy(app.pubsub.port) as proxy:
            address = f'localhost:{proxy.port}'
            async with grpc.aio.insecure_channel(
                address, [*options.items()]
            ) as channel:
                worker = asyncio.create_task(app.pull(channel=channel))
                await _wait_until(lambda: app.pubsub.get_calls('modify_ack_deadline'))
                await asyncio.sleep(0.01)
                proxy.go_silent()
                app.gate.set()
                async with asyncio.timeout(2):
                    await _wait_until(lambda: not app.pubsub.waiting_count)
                app.stop.set()
                await worker
            assert proxy.connection_count > 1
        assert app.finished == ['gated']

    async def test__nothing_to_run_at_once(self, app: App) -> None:
        with pytest.raises(ValueError, match='at least 1'):
            await app.pull(max_concurrent=0)

    async def test__asks_for_no_more_than_it_can_run(self, app: App) -> None:
        for i in range(12):
            await app.client.send(app.resize.bind(str(i), seconds=0.01))
        async with app.pulling(max_concurrent=3):
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert app.most_running == 3
        assert app.pubsub.delivered_count == 12
        assert max(x.max_messages for x in app.pubsub.get_calls('pull')) == 3

    @pytest.mark.parametrize(
        ('age', 'wait'),
        [
            (timedelta(0), 10),
            (timedelta(seconds=99.5), 100),
            (timedelta(days=1), 600),
        ],
    )
    async def test__waits_longer_each_time(
        self, app: App, age: timedelta, wait: int
    ) -> None:
        counts = []

        async def handle(delivery: aioq.Delivery) -> aioq.Outcome:
            counts.append(delivery.count)
            app.stop.set()
            return aioq.Outcome.RETRY

        app.pubsub.put(b'', age=age)
        app.pubsub.delivery_attempt = 7
        await aioq.pubsub.pull(
            handle,
            _pubsub.SUBSCRIPTION,
            get_token=_get_token,
            stop=app.stop,
            max_concurrent=1,
            channel=app.pubsub.channel,
        )
        assert counts == [7]
        assert _get_waits(app.pubsub) == [wait]

    async def test__outage(
        self,
        app: App,
        caplog: pytest.LogCaptureFixture,
        mocker: pytest_mock.MockerFixture,
    ) -> None:
        mocker.patch.object(_worker, '_LONGEST_WAIT_AFTER_ERROR', 0.2)
        app.pubsub.put(b'junk')
        app.pubsub.failures = [
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.INTERNAL,
            grpc.StatusCode.UNKNOWN,
            grpc.StatusCode.RESOURCE_EXHAUSTED,
            grpc.StatusCode.UNAUTHENTICATED,
            grpc.StatusCode.CANCELLED,
            grpc.StatusCode.ABORTED,
            grpc.StatusCode.DEADLINE_EXCEEDED,
        ]
        started_at = time.monotonic()
        async with app.pulling():
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert re.findall(r'again in (\S+) s', caplog.text) == ['0.1'] + ['0.2'] * 7
        assert time.monotonic() - started_at >= 1.5

    async def test__set_up_wrongly(self, app: App) -> None:
        """Trying again wouldn't help, and whoever runs the worker has to hear of it."""
        app.pubsub.failures = [grpc.StatusCode.NOT_FOUND]
        with pytest.raises(aioq.BrokerError, match='NOT_FOUND'):
            await app.pull()

    async def test__comes_again_while_acknowledged(self, app: App) -> None:
        app.pubsub.delays['acknowledge'] = [0.05]
        async with app.pulling():
            await app.client.send(app.resize.bind('a'))
            await _wait_until(lambda: app.pubsub.get_calls('acknowledge'))
            app.pubsub.take_back()
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert app.pubsub.delivered_count == 2
        assert app.finished == ['a']

    async def test__failed_acknowledgement(self, app: App) -> None:
        """It's sent again, so that the task isn't run again."""
        app.pubsub.fail_next['acknowledge'] = [grpc.StatusCode.UNAVAILABLE] * 2
        async with app.pulling():
            await app.client.send(app.resize.bind('a'))
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert app.finished == ['a']

    @pytest.mark.parametrize(
        'code', [grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.UNAVAILABLE]
    )
    async def test__acknowledgement_never_works(
        self, app: App, mocker: pytest_mock.MockerFixture, code: grpc.StatusCode
    ) -> None:
        """Then the message comes again, which a task has to allow for."""
        mocker.patch.object(_worker, '_SETTLE_FOR', 0.05)
        app.pubsub.fail_next['acknowledge'] = [code]
        async with app.pulling():
            await app.client.send(app.resize.bind('a'))
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert app.finished == ['a', 'a']


class Test_pull__stop:
    async def test__finishes_what_is_running(self, app: App) -> None:
        await app.client.send(app.resize.bind('gated'))
        worker = asyncio.create_task(app.pull())
        await _wait_until(lambda: app.started)

        app.stop.set()
        await asyncio.sleep(0.05)
        await app.client.send(app.resize.bind('too late'))
        await asyncio.sleep(0.05)
        assert not worker.done()

        app.gate.set()
        await worker
        assert app.started == app.finished == ['gated']
        assert app.pubsub.waiting_count == 1

    async def test__cancels_what_takes_too_long(self, app: App) -> None:
        await app.client.send(app.resize.bind('gated'))
        worker = asyncio.create_task(app.pull(drain_timeout=timedelta(seconds=0.05)))
        await _wait_until(lambda: app.started)
        app.stop.set()
        await worker
        assert app.cancelled == ['gated']

        # It's given back for someone else to run at once.
        assert app.pubsub.get_calls('modify_ack_deadline')[-1].ack_deadline_seconds == 0
        app.gate.set()
        app.stop.clear()
        async with app.pulling():
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert app.finished == ['gated']

    async def test__acknowledges_what_just_finished(self, app: App) -> None:
        """Even when there's no time left to drain."""
        app.pubsub.delays['acknowledge'] = 0.05
        await app.client.send(app.resize.bind('a'))
        worker = asyncio.create_task(app.pull(drain_timeout=timedelta(0)))
        await _wait_until(lambda: app.pubsub.get_calls('acknowledge'))
        app.stop.set()
        await worker
        assert app.finished == ['a']
        assert not app.pubsub.waiting_count

    @pytest.mark.parametrize('is_draining', [False, True])
    async def test__cancelled_outright(self, app: App, is_draining: bool) -> None:
        await app.client.send(app.resize.bind('gated'))
        worker = asyncio.create_task(app.pull())
        await _wait_until(lambda: app.started)
        if is_draining:
            app.stop.set()
            await asyncio.sleep(0.01)
        worker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker
        assert app.cancelled == ['gated']
        assert app.pubsub.get_calls('modify_ack_deadline')[-1].ack_deadline_seconds == 0

    async def test__does_not_wait_for_messages(self, app: App) -> None:
        app.pubsub.hold_pulls_for = 2.0
        worker = asyncio.create_task(app.pull())
        await _wait_until(lambda: app.pubsub.get_calls('pull'))
        app.stop.set()
        async with asyncio.timeout(0.5):
            await worker

    async def test__takes_nothing_with_it(
        self, app: App, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Its last pull ends too, or that would take the next message, for nobody."""
        caplog.set_level(
            logging.DEBUG
        )  # Google's own client would then get in the way.
        app.pubsub.hold_pulls_for = 2.0
        worker = asyncio.create_task(app.pull())
        await _wait_until(lambda: app.pubsub.get_calls('pull'))
        app.stop.set()
        await worker
        await asyncio.sleep(0.01)
        app.pubsub.put(b'')
        await asyncio.sleep(0.05)
        assert not app.pubsub.delivered_count
        assert 'access-token' not in caplog.text

    async def test__does_not_wait_after_an_error(
        self, app: App, mocker: pytest_mock.MockerFixture
    ) -> None:
        mocker.patch.object(_worker, '_FIRST_WAIT_AFTER_ERROR', 2.0)
        app.pubsub.failures = [grpc.StatusCode.UNAVAILABLE]
        worker = asyncio.create_task(app.pull())
        await _wait_until(lambda: app.pubsub.get_calls('pull'))
        await asyncio.sleep(0.01)
        app.stop.set()
        async with asyncio.timeout(0.5):
            await worker
        assert len(app.pubsub.get_calls('pull')) == 1

    async def test__already_stopped(self, app: App) -> None:
        await app.client.send(app.resize.bind('a'))
        app.stop.set()
        await app.pull()
        assert not app.pubsub.get_calls('pull')

    @pytest.mark.parametrize('is_running', [False, True])
    async def test__message_arrives_with_the_stop(self, is_running: bool) -> None:
        """It's given back, unless an earlier delivery of it is running here."""
        stop = asyncio.Event()
        leases = [
            mock.create_autospec(_worker.Lease, instance=True, message_id='1')
            for _ in range(2)
        ]
        batches = [leases[:1], leases[1:]] if is_running else [leases[1:]]

        class Source:
            renew_every = timedelta(seconds=20)

            async def pull(self, max_messages: int) -> list[_worker.Lease]:
                assert max_messages > 0
                batch = batches.pop(0)
                if not batches:
                    stop.set()
                return batch

        async def handle(_: aioq.Delivery) -> aioq.Outcome:
            await stop.wait()
            await asyncio.sleep(0.01)
            return aioq.Outcome.DONE

        handler = mock.AsyncMock(side_effect=handle)
        await _worker.work(
            Source(),
            handler,
            stop=stop,
            max_concurrent=2,
            drain_timeout=timedelta(seconds=1),
        )
        assert handler.await_count == int(is_running)
        assert leases[1].acknowledge.await_count == int(is_running)
        assert leases[1].give_back.await_count == int(not is_running)

    async def test__cancelled_by_anyio(self, app: App) -> None:
        with anyio.move_on_after(0.05) as scope:
            await app.pull()
        assert scope.cancelled_caught

    @pytest.mark.parametrize('cancel_count', [0, 1, 2, 5])
    async def test__leaves_nothing_behind(self, app: App, cancel_count: int) -> None:
        """Nor does it take long, however long it may drain."""
        app.pubsub.delays['modify_ack_deadline'] = 0.05
        for name in ['a', 'gated', 'gated', 'gated']:
            await app.client.send(app.resize.bind(name))
        worker = asyncio.create_task(app.pull(drain_timeout=timedelta(minutes=1)))
        await _wait_until(lambda: len(app.started) == 4)
        async with asyncio.timeout(1):
            for _ in range(cancel_count):
                worker.cancel()
                await asyncio.sleep(0.001)
            if not cancel_count:
                app.gate.set()
                app.stop.set()
            await asyncio.wait([worker])
        assert worker.cancelled() is (cancel_count > 0)
        assert not _get_worker_tasks()
        assert _get_waits(app.pubsub) == ([0, 0, 0] if cancel_count else [])

    @pytest.mark.parametrize('is_draining', [False, True])
    @pytest.mark.parametrize('when_cancelled', ['ends', 'fails', 'carries on'])
    async def test__nothing_can_hold_it_up(
        self,
        app: App,
        mocker: pytest_mock.MockerFixture,
        is_draining: bool,
        when_cancelled: str,
    ) -> None:
        """Neither a task that ignores being cancelled, nor a token that never comes."""
        mocker.patch.object(_worker, '_LAST_STEPS_TIMEOUT', 0.1)
        mocker.patch.object(_worker, '_CUT_OFF_TIMEOUT', 0.1)
        end = asyncio.Event()
        ended = asyncio.Event()
        finish_one = asyncio.Event()

        async def handle(_: aioq.Delivery) -> aioq.Outcome:
            app.started.append('')
            if len(app.started) == 2:
                await finish_one.wait()
            else:
                while not end.is_set():
                    with contextlib.suppress(asyncio.CancelledError):
                        await end.wait()
                ended.set()
            return aioq.Outcome.DONE

        app.pubsub.put(b'')
        worker = asyncio.create_task(
            app.pull(
                handler=handle, max_concurrent=2, drain_timeout=timedelta(seconds=0.05)
            )
        )
        await _wait_until(lambda: app.started)
        app.pubsub.put(b'')
        await _wait_until(lambda: len(app.started) == 2)
        app.token_gate.clear()
        app.when_cancelled = when_cancelled
        # Both renewals are waiting for a token by then.
        renewed_at = app.token_count
        await _wait_until(lambda: app.token_count == renewed_at + 2)
        finish_one.set()
        if is_draining:
            app.stop.set()
        else:
            worker.cancel()
        async with asyncio.timeout(1):
            await asyncio.wait([worker])
        assert not ended.is_set()
        if when_cancelled != 'carries on':
            await asyncio.sleep(2 * _pubsub.SECOND)
            assert len(_get_worker_tasks()) == 1  # The run that ignores it.
        app.token_gate.set()
        end.set()
        await ended.wait()

    async def test__second_signal(self) -> None:
        handler = mock.Mock()
        previous = signal.signal(signal.SIGTERM, handler)
        try:
            async with aioq.stop_on_signals() as stop:
                os.kill(os.getpid(), signal.SIGTERM)
                await _wait_until(stop.is_set)
                handler.assert_not_called()
                os.kill(os.getpid(), signal.SIGTERM)
                await _wait_until(lambda: handler.called)
            assert signal.getsignal(signal.SIGTERM) is handler
        finally:
            signal.signal(signal.SIGTERM, previous)

    async def test__on_sigterm(self, app: App) -> None:
        await app.client.send(app.resize.bind('gated'))
        async with aioq.stop_on_signals() as stop:
            worker = asyncio.create_task(app.pull(stop))
            await _wait_until(lambda: app.started)
            os.kill(os.getpid(), signal.SIGTERM)
            await _wait_until(stop.is_set)
            app.gate.set()
            await worker
        assert app.finished == ['gated']
        assert signal.getsignal(signal.SIGTERM) is signal.SIG_DFL

    async def test__workers_come_and_go(self, app: App) -> None:
        """A rollout under load: nothing is lost, and nothing starts after its stop."""
        app.pubsub.delays['acknowledge'] = 0.002
        names = [str(i) for i in range(150)]
        for name in names:
            await app.client.send(
                app.resize.bind(
                    name,
                    seconds=random.uniform(0, 0.04),
                    failures=random.choice([0, 0, 0, 1]),
                )
            )

        async def run_workers() -> None:
            while app.pubsub.waiting_count:
                stop = asyncio.Event()
                drain_timeout = timedelta(seconds=random.choice([0, 0.02, 1]))
                worker = asyncio.create_task(
                    app.pull(stop, max_concurrent=10, drain_timeout=drain_timeout)
                )
                await asyncio.sleep(random.uniform(0, 0.1))
                if random.random() < 0.2:
                    worker.cancel()
                stop.set()
                with contextlib.suppress(asyncio.CancelledError):
                    await worker

        async with asyncio.timeout(4):
            await asyncio.gather(*(run_workers() for _ in range(3)))
        assert set(app.finished) == set(names)
        assert app.running_count == 0

        # No acknowledgement was cut off.
        repeated = [x for x, count in Counter(app.finished).items() if count > 1]
        assert not repeated


class Test_Sender__send:
    async def test__limits(self, app: App) -> None:
        with pytest.raises(aioq.UnsupportedError, match='delay'):
            await app.client.send(app.resize.bind('a'), delay=timedelta(seconds=1))

    @pytest.mark.parametrize(
        ('failure', 'may_be_queued'),
        [
            (httpx.Response(503), True),
            (httpx.ReadTimeout('Too slow.'), True),
            (httpx.ConnectError('No route.'), False),
            (httpx.ConnectTimeout('No route.'), False),
            (httpx.Response(408), True),
            (httpx.Response(429), False),
            (httpx.Response(499), True),
            (httpx.Response(404), False),
        ],
    )
    async def test__refused(
        self, app: App, failure: httpx.Response | Exception, may_be_queued: bool
    ) -> None:
        app.pubsub.publish_failure = failure
        with pytest.raises(aioq.SendError) as raised:
            await app.client.send(app.resize.bind('a'))
        assert raised.value.may_be_queued is may_be_queued

    @pytest.mark.parametrize('may_be_queued', [False, True])
    async def test__takes_too_long(
        self, app: App, mocker: pytest_mock.MockerFixture, may_be_queued: bool
    ) -> None:
        """Whether it's queued depends on whether it was sent yet."""
        mocker.patch.object(_http, '_TIMEOUT', 0.05)
        if may_be_queued:
            app.pubsub.delays['publish'] = 0.5
        else:
            app.token_gate.clear()
        with pytest.raises(aioq.SendError) as raised:
            await app.client.send(app.resize.bind('a'))
        assert raised.value.may_be_queued is may_be_queued

    async def test__no_token(self, app: App) -> None:
        app.token_error = RuntimeError('No metadata server.')
        with pytest.raises(aioq.SendError, match='No metadata server') as raised:
            await app.client.send(app.resize.bind('a'))
        assert not raised.value.may_be_queued

    async def test__no_token_after_all(self, app: App) -> None:
        app.token = 'secret-token\n'
        with pytest.raises(aioq.SendError, match='not a token') as raised:
            await app.client.send(app.resize.bind('a'))
        assert not raised.value.may_be_queued
        assert 'secret' not in str(raised.value)

    async def test__http_client(
        self, app: App, mocker: pytest_mock.MockerFixture
    ) -> None:
        """It closes its own, and leaves open one that it was given to share."""
        dispatch = aioq.Dispatch(
            message_id='1', body=b'', due_at=None, timeout=timedelta(minutes=5)
        )
        for http_client in (app.http_client, None):
            mocker.patch.object(httpx, 'AsyncClient', return_value=app.http_client)
            async with aioq.pubsub.Sender(
                _pubsub.TOPIC, get_token=_get_token, http_client=http_client
            ) as sender:
                await sender.send(dispatch)
            assert app.http_client.is_closed is (http_client is None)
        assert app.pubsub.waiting_count == 2
