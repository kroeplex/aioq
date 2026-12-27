import aioq
import aioq.memory
import asyncio
import pytest
import pytest_mock
from contextvars import ContextVar
from datetime import timedelta

QUEUE = aioq.Queue('test')


class App:
    """An app with a few tasks, one of which sends another."""

    def __init__(self) -> None:
        self.broker = aioq.memory.Broker()
        self.client = aioq.Client({QUEUE: self.broker})
        self.ran: list[object] = []
        self.failures_left = 0
        self.gate = asyncio.Event()

        router = aioq.Router(QUEUE)

        @router.task()
        async def note(value: int) -> None:
            self.ran.append(value)

        @router.task()
        async def count_down(start: int) -> None:
            self.ran.append(start)
            if start > 0:
                await self.client.send(count_down.bind(start - 1))

        @router.task()
        async def fail_at_first() -> None:
            if self.failures_left > 0:
                self.failures_left -= 1
                raise ConnectionError('Not yet.')
            self.ran.append('done')

        @router.task()
        async def wait_for_gate() -> None:
            self.ran.append('started')
            await self.gate.wait()
            self.ran.append('finished')

        self.note = note
        self.count_down = count_down
        self.fail_at_first = fail_at_first
        self.wait_for_gate = wait_for_gate
        self.registry = aioq.Registry(router, on_failure=aioq.log_failure)

    async def wait_until_ran(self, *expected: object) -> None:
        async with asyncio.timeout(2):
            while self.ran != list(expected):
                await asyncio.sleep(0.001)


@pytest.fixture(name='app')
def _app() -> App:
    return App()


class Test_Broker:
    async def test__messages(self, app: App) -> None:
        later = await app.client.send(app.note.bind(1), delay=timedelta(hours=1))
        sooner = await app.client.send(app.note.bind(2))
        assert app.broker.messages == (sooner, later)

    async def test__limits(self) -> None:
        limits = aioq.Limits(max_delay=timedelta(0))
        assert aioq.memory.Broker(limits=limits).limits is limits


class Test_Broker__run_until_empty:
    async def test__chain(self, app: App) -> None:
        await app.client.send(app.count_down.bind(2))
        await app.broker.run_until_empty(app.registry.handle)
        assert app.ran == [2, 1, 0]
        assert not app.broker.messages

    async def test__does_not_wait_for_a_delay(self, app: App) -> None:
        await app.client.send(app.note.bind(1), delay=timedelta(days=30))
        await app.broker.run_until_empty(app.registry.handle)
        assert app.ran == [1]

    async def test__tries_again(self, app: App) -> None:
        app.failures_left = 2
        await app.client.send(app.fail_at_first.bind())
        await app.broker.run_until_empty(app.registry.handle)
        assert app.ran == ['done']

    async def test__keeps_failing(self, app: App) -> None:
        app.failures_left = 100
        await app.client.send(app.fail_at_first.bind())
        with pytest.raises(RuntimeError, match='after 3 deliveries'):
            await app.broker.run_until_empty(app.registry.handle, max_deliveries=3)
        assert app.failures_left == 97
        assert len(app.broker.messages) == 1

    async def test__handler_raises(self, app: App) -> None:
        async def handle(delivery: aioq.Delivery) -> aioq.Outcome:
            raise OSError(f'No database for delivery {delivery.count}.')

        await app.client.send(app.note.bind(1))
        with pytest.raises(OSError, match='delivery 1'):
            await app.broker.run_until_empty(handle)
        assert len(app.broker.messages) == 1

    async def test__handler_forgets_to_answer(self, app: App) -> None:
        """A wrapper without a `return` must not lose messages."""

        async def handle(delivery: aioq.Delivery) -> None:
            await app.registry.handle(delivery)

        await app.client.send(app.note.bind(1))
        with pytest.raises(RuntimeError, match='after 2 deliveries'):
            await app.broker.run_until_empty(
                handle, max_deliveries=2  # type: ignore[arg-type]
            )
        assert len(app.broker.messages) == 1

    async def test__runs_do_not_share_a_context(self, app: App) -> None:
        seen: list[str | None] = []
        variable: ContextVar[str | None] = ContextVar('variable', default=None)

        async def handle(delivery: aioq.Delivery) -> aioq.Outcome:
            seen.append(variable.get())
            variable.set('left behind')
            return await app.registry.handle(delivery)

        await app.client.send(app.count_down.bind(1))
        await app.broker.run_until_empty(handle)
        assert seen == [None, None]


class Test_Broker__serving:
    def test__in_one_event_loop_after_another(self, app: App) -> None:
        async def serve(value: int, *expected: object) -> None:
            async with app.broker.serving(app.registry.handle):
                await asyncio.sleep(0.01)
                await app.client.send(app.note.bind(value))
                await app.wait_until_ran(*expected)

        asyncio.run(serve(1, 1))
        asyncio.run(serve(2, 1, 2))

    async def test__runs_what_is_sent_meanwhile(self, app: App) -> None:
        async with app.broker.serving(app.registry.handle):
            await app.client.send(app.note.bind(1))
            await app.wait_until_ran(1)
            await app.client.send(app.note.bind(2))
            await app.wait_until_ran(1, 2)

    async def test__waits_until_due(self, app: App) -> None:
        async with app.broker.serving(app.registry.handle):
            later = await app.client.send(app.note.bind(1), delay=timedelta(hours=1))
            await app.client.send(app.note.bind(2), delay=timedelta(milliseconds=20))
            await app.wait_until_ran(2)
            await app.client.send(app.note.bind(3))
            await app.wait_until_ran(2, 3)
            assert app.broker.messages == (later,)

    async def test__tries_again(self, app: App) -> None:
        app.failures_left = 2
        await app.client.send(app.fail_at_first.bind())
        async with app.broker.serving(
            app.registry.handle, retry_wait=timedelta(milliseconds=1)
        ):
            await app.wait_until_ran('done')

    async def test__waits_before_it_tries_again(self, app: App) -> None:
        app.failures_left = 1
        await app.client.send(app.fail_at_first.bind())
        async with app.broker.serving(
            app.registry.handle, retry_wait=timedelta(hours=1)
        ):
            async with asyncio.timeout(2):
                while app.failures_left > 0:
                    await asyncio.sleep(0.001)
            await app.client.send(app.note.bind(1))
            await app.wait_until_ran(1)
            assert [x.task for x in app.broker.messages] == ['fail_at_first']

    async def test__max_concurrent(self, app: App) -> None:
        for _ in range(3):
            await app.client.send(app.wait_for_gate.bind())
        async with app.broker.serving(app.registry.handle, max_concurrent=2):
            await app.wait_until_ran('started', 'started')
            assert len(app.broker.messages) == 1
            app.gate.set()
            async with asyncio.timeout(2):
                while app.ran.count('finished') < 3:
                    await asyncio.sleep(0.001)

    async def test__its_own_failure_is_not_hidden(
        self, app: App, mocker: pytest_mock.MockerFixture
    ) -> None:
        mocker.patch.object(app.broker, '_take_due', side_effect=OSError('Broken.'))
        with pytest.RaisesGroup(OSError):
            async with app.broker.serving(app.registry.handle):
                await asyncio.sleep(0.01)

    async def test__stopping_gives_back(self, app: App) -> None:
        await app.client.send(app.wait_for_gate.bind())
        async with app.broker.serving(app.registry.handle):
            await app.wait_until_ran('started')
            assert not app.broker.messages
        assert len(app.broker.messages) == 1

    async def test__handler_raises(
        self, app: App, caplog: pytest.LogCaptureFixture
    ) -> None:
        deliveries: list[int | None] = []

        async def handle(delivery: aioq.Delivery) -> aioq.Outcome:
            deliveries.append(delivery.count)
            if len(deliveries) == 1:
                raise OSError('No database.')
            return await app.registry.handle(delivery)

        await app.client.send(app.note.bind(1))
        async with app.broker.serving(handle, retry_wait=timedelta(milliseconds=1)):
            await app.wait_until_ran(1)
        assert deliveries == [1, 2]
        assert 'No database.' in caplog.text
