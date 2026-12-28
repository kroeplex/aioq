import aioq
import asyncio
import contextlib
import logging
import pydantic
import pytest
from . import _messages
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import Annotated
from typing import Any

HOUR = timedelta(hours=1)
QUEUE = aioq.Queue('test')


def _look_up(name: object) -> object:
    """A validator that fails as Pydantic doesn't expect."""
    if name == 'missing':
        raise KeyError(name)
    return name


class App:
    """An app whose one task does what the test says, and which keeps its failures."""

    def __init__(self) -> None:
        self.attempts: list[aioq.Attempt] = []
        self.failures: list[aioq.Failure] = []
        self.behave: Callable[[], Awaitable[None]] = self.succeed

    async def succeed(self) -> None: ...

    async def fail(self) -> None:
        raise ConnectionError('No mail server.')

    async def keep_failure(self, failure: aioq.Failure) -> None:
        self.failures.append(failure)

    def make_registry(
        self,
        *,
        timeout: timedelta = timedelta(seconds=30),
        retry_for: timedelta = 6 * HOUR,
        max_attempts: int | None = None,
        on_failure: aioq.FailureHandler | None = None,
        **options: Any,
    ) -> aioq.Registry:
        router = aioq.Router(QUEUE)

        @router.task(timeout=timeout, retry_for=retry_for, max_attempts=max_attempts)
        async def greet(
            name: Annotated[str, pydantic.BeforeValidator(_look_up)] = 'you',
        ) -> None:
            assert name
            self.attempts.append(aioq.current_attempt())
            await self.behave()

        return aioq.Registry(
            router, on_failure=on_failure or self.keep_failure, **options
        )


@pytest.fixture(name='app')
def _app() -> App:
    return App()


def _deliver(body: bytes, count: int | None = None) -> aioq.Delivery:
    return aioq.Delivery(body=body, count=count)


class Test_Registry:
    def test__duplicate_name(self) -> None:
        async def greet() -> None: ...

        routers = aioq.Router(QUEUE), aioq.Router(aioq.Queue('other'))
        for router in routers:
            router.task()(greet)

        with pytest.raises(ValueError, match="Two tasks are named 'greet'"):
            aioq.Registry(*routers, on_failure=aioq.log_failure)


class Test_Registry__handle:
    async def test__done(self, app: App) -> None:
        body = _messages.make_body(headers={'traceparent': '00-1'})
        before = datetime.now(timezone.utc)
        outcome = await app.make_registry().handle(_deliver(body, count=2))
        assert outcome is aioq.Outcome.DONE
        assert not app.failures

        (attempt,) = app.attempts
        assert attempt.message_id == 'message-1'
        assert attempt.task == 'greet'
        assert attempt.delivery_count == 2
        assert attempt.headers == {'traceparent': '00-1'}
        assert attempt.deadline - before >= timedelta(seconds=30)

        with pytest.raises(LookupError):
            aioq.current_attempt()

    async def test__failure_is_tried_again(
        self, app: App, caplog: pytest.LogCaptureFixture
    ) -> None:
        app.behave = app.fail
        body = _messages.make_body(sent_ago=5 * HOUR)
        assert await app.make_registry().handle(_deliver(body)) is aioq.Outcome.RETRY
        assert not app.failures
        assert 'No mail server.' in caplog.text

    async def test__failure_after_retry_for(self, app: App) -> None:
        app.behave = app.fail
        body = _messages.make_body(sent_ago=6 * HOUR)
        outcome = await app.make_registry().handle(_deliver(body, count=7))
        assert outcome is aioq.Outcome.FAILED

        (failure,) = app.failures
        assert isinstance(failure.error, ConnectionError)
        assert failure.body == body
        assert failure.message is not None and failure.message.id == 'message-1'
        assert failure.delivery_count == 7

    async def test__own_retry_for(self, app: App) -> None:
        app.behave = app.fail
        registry = app.make_registry(retry_for=2 * HOUR)
        body = _messages.make_body(sent_ago=1.9 * HOUR)
        assert await registry.handle(_deliver(body)) is aioq.Outcome.RETRY
        body = _messages.make_body(sent_ago=2 * HOUR)
        assert await registry.handle(_deliver(body)) is aioq.Outcome.FAILED

    async def test__retry_for_counts_from_when_it_was_due(self, app: App) -> None:
        app.behave = app.fail
        body = _messages.make_body(sent_ago=48 * HOUR, delay=47 * HOUR)
        assert await app.make_registry().handle(_deliver(body)) is aioq.Outcome.RETRY

    async def test__late_message_still_runs(self, app: App) -> None:
        """An outage makes messages old, and that alone doesn't fail them."""
        body = _messages.make_body(sent_ago=48 * HOUR)
        outcome = await app.make_registry().handle(_deliver(body, count=50))
        assert outcome is aioq.Outcome.DONE

    async def test__max_attempts(self, app: App) -> None:
        app.behave = app.fail
        registry = app.make_registry(max_attempts=3)
        body = _messages.make_body()
        assert await registry.handle(_deliver(body, count=2)) is aioq.Outcome.RETRY
        assert await registry.handle(_deliver(body, count=3)) is aioq.Outcome.FAILED
        assert isinstance(app.failures[0].error, ConnectionError)
        assert len(app.attempts) == 2

    async def test__max_attempts_is_firm(self, app: App) -> None:
        """A run that took its process down has used up a delivery."""
        registry = app.make_registry(max_attempts=1)
        body = _messages.make_body()
        assert await registry.handle(_deliver(body, count=2)) is aioq.Outcome.FAILED
        assert isinstance(app.failures[0].error, aioq.TooManyDeliveriesError)
        assert not app.attempts

    async def test__max_attempts_without_a_count(self, app: App) -> None:
        app.behave = app.fail
        registry = app.make_registry(max_attempts=1)
        delivery = _deliver(_messages.make_body(), count=None)
        assert await registry.handle(delivery) is aioq.Outcome.RETRY

    async def test__give_up(self, app: App) -> None:
        async def give_up() -> None:
            raise aioq.GiveUp('The user was deleted.')

        app.behave = give_up
        delivery = _deliver(_messages.make_body())
        assert await app.make_registry().handle(delivery) is aioq.Outcome.FAILED
        assert isinstance(app.failures[0].error, aioq.GiveUp)

    async def test__give_up_in_a_task_group(self, app: App) -> None:
        async def give_up() -> None:
            raise aioq.GiveUp('The user was deleted.')

        async def give_up_in_group() -> None:
            async with asyncio.TaskGroup() as group:
                group.create_task(give_up())

        app.behave = give_up_in_group
        delivery = _deliver(_messages.make_body())
        assert await app.make_registry().handle(delivery) is aioq.Outcome.FAILED

    async def test__timeout(self, app: App) -> None:
        app.behave = asyncio.Event().wait  # type: ignore[assignment]
        registry = app.make_registry(timeout=timedelta(milliseconds=10))
        body = _messages.make_body(sent_ago=6 * HOUR)
        assert await registry.handle(_deliver(body)) is aioq.Outcome.FAILED
        assert isinstance(app.failures[0].error, TimeoutError)

    async def test__cancelled_from_outside(self, app: App) -> None:
        """A driver that stops cancels its runs, which isn't the task's failure."""
        started = asyncio.Event()

        async def wait() -> None:
            started.set()
            await asyncio.Event().wait()

        app.behave = wait
        body = _messages.make_body(sent_ago=6 * HOUR)
        handling = asyncio.create_task(app.make_registry().handle(_deliver(body)))
        await started.wait()
        handling.cancel()
        with pytest.raises(asyncio.CancelledError):
            await handling
        assert not app.failures

    async def test__cleanup_fails_as_it_is_cancelled(self, app: App) -> None:
        """That's still the driver stopping, however the task takes it."""
        started = asyncio.Event()

        async def fail_to_clean_up() -> None:
            try:
                started.set()
                await asyncio.Event().wait()
            finally:
                raise ConnectionError('Cannot roll back.')

        app.behave = fail_to_clean_up
        registry = app.make_registry(max_attempts=1)
        delivery = _deliver(_messages.make_body(sent_ago=6 * HOUR), count=1)
        handling = asyncio.create_task(registry.handle(delivery))
        await started.wait()
        handling.cancel()
        with pytest.raises(asyncio.CancelledError):
            await handling
        assert not app.failures

    async def test__driver_that_drains_after_it_was_cancelled(self, app: App) -> None:
        """A cancellation that the driver has dealt with doesn't count."""

        async def give_up() -> None:
            raise aioq.GiveUp('The user was deleted.')

        async def drain() -> aioq.Outcome:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                delivery = _deliver(_messages.make_body())
                return await app.make_registry().handle(delivery)
            raise AssertionError('Not cancelled.')

        app.behave = give_up
        draining = asyncio.create_task(drain())
        await asyncio.sleep(0)
        draining.cancel()
        assert await draining is aioq.Outcome.FAILED
        assert isinstance(app.failures[0].error, aioq.GiveUp)

    async def test__cleanup_fails_after_a_timeout(self, app: App) -> None:
        async def fail_to_clean_up() -> None:
            try:
                await asyncio.Event().wait()
            finally:
                raise ConnectionError('Cannot roll back.')

        app.behave = fail_to_clean_up
        registry = app.make_registry(timeout=timedelta(milliseconds=10))
        body = _messages.make_body(sent_ago=6 * HOUR)
        assert await registry.handle(_deliver(body)) is aioq.Outcome.FAILED
        assert isinstance(app.failures[0].error, ConnectionError)

    async def test__cleans_up_and_returns_when_cancelled(self, app: App) -> None:
        """It may not have done its work, so that isn't taken for success."""

        async def behave() -> None:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.Event().wait()

        app.behave = behave
        run = asyncio.create_task(
            app.make_registry().handle(_deliver(_messages.make_body()))
        )
        await asyncio.sleep(0.01)
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run

        registry = app.make_registry(timeout=timedelta(milliseconds=10))
        outcome = await registry.handle(_deliver(_messages.make_body()))
        assert outcome is aioq.Outcome.RETRY

    async def test__cancelled_from_within(self, app: App) -> None:
        async def cancel_itself() -> None:
            raise asyncio.CancelledError()

        app.behave = cancel_itself
        delivery = _deliver(_messages.make_body())
        assert await app.make_registry().handle(delivery) is aioq.Outcome.RETRY

    async def test__too_many_deliveries(self, app: App) -> None:
        body = _messages.make_body()
        registry = app.make_registry()
        assert await registry.handle(_deliver(body, count=100)) is aioq.Outcome.DONE
        assert await registry.handle(_deliver(body, count=101)) is aioq.Outcome.FAILED
        assert len(app.attempts) == 1
        assert isinstance(app.failures[0].error, aioq.TooManyDeliveriesError)

        registry = app.make_registry(max_deliveries=5)
        assert await registry.handle(_deliver(body, count=5)) is aioq.Outcome.DONE
        assert await registry.handle(_deliver(body, count=6)) is aioq.Outcome.FAILED

    @pytest.mark.parametrize(
        ('body_options', 'error_type'),
        [
            ({'task': 'unknown'}, aioq.UnknownTaskError),
            ({'arguments': {'name': 1}}, aioq.ArgumentsError),
            ({'arguments': {'name': 'missing'}}, aioq.ArgumentsError),
            ({'arguments': {'unknown': 1}}, aioq.ArgumentsError),
            ({'aioq': 2}, aioq.NewerFormatError),
        ],
    )
    async def test__rejected(
        self,
        app: App,
        body_options: dict[str, object],
        error_type: type[Exception],
    ) -> None:
        registry = app.make_registry()

        def make_delivery(sent_ago: timedelta, delay: timedelta) -> aioq.Delivery:
            return _deliver(
                _messages.make_body(
                    **body_options, sent_ago=sent_ago, delay=delay  # type: ignore[arg-type]
                )
            )

        # Newer code may have sent it, and another instance may have that code.
        young = make_delivery(sent_ago=HOUR * 0.9, delay=timedelta(0))
        assert await registry.handle(young) is aioq.Outcome.RETRY
        assert not app.failures

        # That goes by when it was sent, however late it was due.
        old = make_delivery(sent_ago=HOUR, delay=HOUR)
        assert await registry.handle(old) is aioq.Outcome.FAILED
        assert isinstance(app.failures[0].error, error_type)
        assert app.failures[0].body == old.body
        assert not app.attempts

    async def test__own_retry_rejected_for(self, app: App) -> None:
        registry = app.make_registry(retry_rejected_for=48 * HOUR)
        body = _messages.make_body('unknown', sent_ago=47 * HOUR)
        assert await registry.handle(_deliver(body)) is aioq.Outcome.RETRY
        body = _messages.make_body('unknown', sent_ago=48 * HOUR)
        assert await registry.handle(_deliver(body)) is aioq.Outcome.FAILED

    async def test__unreadable(self, app: App) -> None:
        outcome = await app.make_registry().handle(_deliver(b'junk'))
        assert outcome is aioq.Outcome.FAILED
        assert app.failures[0].body == b'junk'
        assert app.failures[0].message is None

    async def test__on_failure_fails(
        self, app: App, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The message is kept until the app has taken over."""

        async def cannot_keep(failure: aioq.Failure) -> None:
            raise OSError(f'Disk full, with {failure.body!r}.')

        registry = app.make_registry(on_failure=cannot_keep)
        assert await registry.handle(_deliver(b'junk')) is aioq.Outcome.RETRY
        assert 'Disk full' in caplog.text


class Test_Registry__make_call:
    async def test__failed_call_can_be_sent_again(self, app: App) -> None:
        app.behave = app.fail
        registry = app.make_registry()
        body = _messages.make_body(arguments={'name': 'pat'}, sent_ago=6 * HOUR)
        await registry.handle(_deliver(body))

        message = aioq.load_message(app.failures[0].body)
        call = registry.make_call(message)
        assert call.spec.name == 'greet'
        assert call.arguments == {'name': 'pat'}

    def test__no_longer_fits(self, app: App) -> None:
        registry = app.make_registry()
        with pytest.raises(aioq.UnknownTaskError):
            registry.make_call(aioq.load_message(_messages.make_body('unknown')))
        with pytest.raises(aioq.ArgumentsError):
            registry.make_call(
                aioq.load_message(_messages.make_body(arguments={'name': 1}))
            )


async def test_log_failure(caplog: pytest.LogCaptureFixture) -> None:
    app = App()
    app.behave = app.fail
    body = _messages.make_body(arguments={'name': 'hunter2'}, sent_ago=6 * HOUR)
    registry = app.make_registry(on_failure=aioq.log_failure)
    with caplog.at_level(logging.ERROR):
        assert await registry.handle(_deliver(body)) is aioq.Outcome.FAILED
        assert await registry.handle(_deliver(b'junk')) is aioq.Outcome.FAILED
    assert 'greet failed for good (message message-1)' in caplog.text
    assert 'hunter2' not in caplog.text
