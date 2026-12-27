import aioq
import aioq.pubsub
import asyncio
import contextlib
import httpx
import os
import pytest
import pytest_mock
import random
import re
import signal
import time
from . import _pubsub
from aioq import _worker
from collections import Counter
from collections.abc import AsyncIterator
from datetime import timedelta

IMAGES = aioq.Queue('images')


async def _get_token() -> str:
    return 'access-token'


class App:
    """An app with one task, whose calls take as long and fail as often as they say."""

    def __init__(self) -> None:
        self.pubsub = _pubsub.FakePubSub()
        self.http_client = self.pubsub.make_http_client()
        self.stop = asyncio.Event()
        self.started: list[str] = []
        self.finished: list[str] = []
        self.cancelled: list[str] = []
        self.running_count = 0
        self.most_running = 0
        self.gate = asyncio.Event()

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
                    _pubsub.TOPIC, get_token=_get_token, http_client=self.http_client
                )
            }
        )

    async def pull(
        self,
        stop: asyncio.Event | None = None,
        *,
        max_concurrent: int = 10,
        drain_timeout: timedelta = timedelta(seconds=2),
    ) -> None:
        await aioq.pubsub.pull(
            self.registry.handle,
            _pubsub.SUBSCRIPTION,
            get_token=_get_token,
            stop=stop or self.stop,
            max_concurrent=max_concurrent,
            drain_timeout=drain_timeout,
            http_client=self.http_client,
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
def _app(mocker: pytest_mock.MockerFixture) -> App:
    """An app whose driver goes by the fake's seconds, which are short."""
    for name in ('_RENEW_FIRST_AFTER', '_RENEW_EVERY'):
        in_real_seconds = getattr(aioq.pubsub, name)
        mocker.patch.object(aioq.pubsub, name, in_real_seconds * _pubsub.SECOND)
    return App()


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
        waits = app.pubsub.get_calls('modifyAckDeadline')
        assert [x['ackDeadlineSeconds'] for x in waits] == [10, 10]

    async def test__renews_what_takes_long(self, app: App) -> None:
        """Pub/Sub would give the message to someone else after 0.2 s."""
        async with app.pulling():
            await app.client.send(app.resize.bind('a', seconds=0.7))
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert app.started == ['a']
        renewals = app.pubsub.get_calls('modifyAckDeadline')
        assert len(renewals) >= 2
        assert {x['ackDeadlineSeconds'] for x in renewals} == {60}

    async def test__asks_for_no_more_than_it_can_run(self, app: App) -> None:
        for i in range(12):
            await app.client.send(app.resize.bind(str(i), seconds=0.01))
        async with app.pulling(max_concurrent=3):
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert app.most_running == 3
        assert app.pubsub.delivered_count == 12
        assert max(x['maxMessages'] for x in app.pubsub.get_calls('pull')) == 3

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
            http_client=app.http_client,
        )
        assert counts == [7]
        [call] = app.pubsub.get_calls('modifyAckDeadline')
        assert call['ackDeadlineSeconds'] == wait

    async def test__outage(
        self,
        app: App,
        caplog: pytest.LogCaptureFixture,
        mocker: pytest_mock.MockerFixture,
    ) -> None:
        mocker.patch.object(_worker, '_LONGEST_WAIT_AFTER_ERROR', 0.2)
        app.pubsub.put(b'junk')
        app.pubsub.failures = [
            httpx.ConnectError('No route.'),
            httpx.Response(503),
            httpx.ReadTimeout('Too slow.'),
            httpx.Response(429),
        ]
        started_at = time.monotonic()
        async with app.pulling():
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert re.findall(r'again in (\S+) s', caplog.text) == ['0.1'] + ['0.2'] * 3
        assert time.monotonic() - started_at >= 0.7

    async def test__set_up_wrongly(self, app: App) -> None:
        """Trying again wouldn't help, and whoever runs the worker has to hear of it."""
        app.pubsub.failures = [httpx.Response(404, text='No such subscription.')]
        with pytest.raises(aioq.BrokerError, match='No such subscription'):
            await app.pull()

    async def test__failed_acknowledgement(self, app: App) -> None:
        """The message comes again, which a task has to allow for."""
        await app.client.send(app.resize.bind('gated'))
        async with app.pulling():
            await _wait_until(lambda: app.started)
            app.pubsub.fail_next['acknowledge'] = httpx.Response(503)
            app.gate.set()
            await _wait_until(lambda: not app.pubsub.waiting_count)
        assert app.finished == ['gated', 'gated']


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
        assert app.pubsub.get_calls('modifyAckDeadline')[-1]['ackDeadlineSeconds'] == 0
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
        assert app.pubsub.get_calls('modifyAckDeadline')[-1]['ackDeadlineSeconds'] == 0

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
            (httpx.Response(404), False),
        ],
    )
    async def test__refused(
        self, app: App, failure: httpx.Response | Exception, may_be_queued: bool
    ) -> None:
        app.pubsub.failures = [failure]
        with pytest.raises(aioq.SendError) as raised:
            await app.client.send(app.resize.bind('a'))
        assert raised.value.may_be_queued is may_be_queued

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
