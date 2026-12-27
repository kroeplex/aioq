"""What becomes of queued calls when their task changes (RFC 0001).

Each case defines a task as it was when a call was sent and as it is when the call
arrives.  The same goes the other way, when new code sends to an instance with the old.
"""

# Some tasks here are only sent, never run:
# pylint: disable=unused-argument

import aioq
import aioq.memory
import pydantic
import pytest
from collections.abc import Callable
from datetime import timedelta
from typing import Any

QUEUE = aioq.Queue('test')

ran: list[tuple[object, ...]] = []


@pytest.fixture(autouse=True)
def _clear() -> None:
    ran.clear()


async def _send_and_receive(
    sent: Callable[..., Any],
    received: Callable[..., Any],
    *args: object,
    name: str | None = 'task',
    **kwargs: object,
) -> str:
    """Returns why the call was rejected, or an empty string if it ran."""
    broker = aioq.memory.Broker()
    spec = aioq.Router(QUEUE).task(name)(sent)
    await aioq.Client({QUEUE: broker}).send(spec.bind(*args, **kwargs))

    router = aioq.Router(QUEUE)
    router.task(name)(received)
    reasons: list[str] = []

    async def keep_reason(failure: aioq.Failure) -> None:
        assert isinstance(failure.error, aioq.ArgumentsError | aioq.UnknownTaskError)
        reasons.append(str(failure.error))

    registry = aioq.Registry(
        router, on_failure=keep_reason, retry_rejected_for=timedelta(0)
    )
    await broker.run_until_empty(registry.handle)
    return ''.join(reasons)


async def _only_name(name: str) -> None:
    ran.append((name,))


async def _with_default(name: str, locale: str = 'en') -> None:
    ran.append((name, locale))


async def _with_another_default(name: str, locale: str = 'fr') -> None:
    ran.append((name, locale))


async def _without_default(name: str, locale: str) -> None:
    ran.append((name, locale))


async def _reordered(locale: str = 'en', name: str = '') -> None:
    ran.append((name, locale))


async def _renamed(full_name: str) -> None:
    ran.append((full_name,))


async def _other_type(name: int) -> None:
    ran.append((name,))


async def _wider_type(name: str | int) -> None:
    ran.append((name,))


async def test_changes__add_parameter_with_default() -> None:
    reason = await _send_and_receive(_only_name, _with_default, 'pat')
    assert not reason
    assert ran == [('pat', 'en')]


async def test_changes__add_parameter_with_default__on_old_code() -> None:
    """Old instances take new calls, until one uses the parameter."""
    reason = await _send_and_receive(_with_default, _only_name, 'pat')
    assert not reason
    assert ran == [('pat',)]

    reason = await _send_and_receive(_with_default, _only_name, 'pat', locale='fr')
    assert reason == 'locale: extra_forbidden'


async def test_changes__reorder_parameters() -> None:
    reason = await _send_and_receive(_with_default, _reordered, 'pat', 'fr')
    assert not reason
    assert ran == [('pat', 'fr')]


async def test_changes__change_default() -> None:
    await _send_and_receive(_with_default, _with_another_default, 'pat')
    await _send_and_receive(_with_default, _with_another_default, 'pat', 'en')
    assert ran == [('pat', 'fr'), ('pat', 'en')]


async def test_changes__add_parameter_without_default() -> None:
    reason = await _send_and_receive(_only_name, _without_default, 'pat')
    assert reason == 'locale: missing'


async def test_changes__remove_parameter() -> None:
    reason = await _send_and_receive(_with_default, _only_name, 'pat', 'fr')
    assert reason == 'locale: extra_forbidden'


async def test_changes__rename_parameter() -> None:
    reason = await _send_and_receive(_only_name, _renamed, 'pat')
    assert set(reason.split(', ')) == {'full_name: missing', 'name: extra_forbidden'}
    assert not ran


async def test_changes__drop_default() -> None:
    reason = await _send_and_receive(_with_default, _without_default, 'pat')
    assert reason == 'locale: missing'

    reason = await _send_and_receive(_with_default, _without_default, 'pat', 'en')
    assert not reason


async def test_changes__change_type() -> None:
    reason = await _send_and_receive(_only_name, _other_type, '7')
    assert reason == 'name: int_type'

    reason = await _send_and_receive(_only_name, _wider_type, '7')
    assert not reason
    assert ran == [('7',)]


async def test_changes__add_positional_only_parameter_in_front() -> None:
    async def old(name: str, /) -> None: ...

    async def new(greeting: str = 'hi', name: str = '', /) -> None:
        ran.append((greeting, name))

    assert not await _send_and_receive(old, new, 'pat')
    assert ran == [('hi', 'pat')]


async def test_changes__rename_task() -> None:
    reason = await _send_and_receive(_only_name, _with_default, 'pat', name=None)
    assert reason == "No task is named '_only_name'."


async def test_changes__add_field_to_nested_model() -> None:
    class NewOptions(pydantic.BaseModel):
        size: int = 1
        dry_run: bool = False

    class OldOptions(pydantic.BaseModel):
        size: int = 1

    async def new(options: NewOptions) -> None: ...

    async def old(options: OldOptions) -> None:
        ran.append((options.size,))

    reason = await _send_and_receive(new, old, NewOptions(size=2))
    assert not reason
    assert ran == [(2,)]

    reason = await _send_and_receive(new, old, NewOptions(dry_run=True))
    assert reason == 'options: extra_forbidden'
    assert ran == [(2,)]
