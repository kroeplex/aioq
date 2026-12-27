# The tasks here are only defined, never run:
# pylint: disable=unused-argument

import aioq
import pytest
from collections.abc import AsyncIterator
from datetime import timedelta
from typing import Any
from typing import cast

EMAILS = aioq.Queue('emails')


async def _greet(name: str) -> None:
    """Says hello."""


class Test_Router__task:
    def test__defaults(self) -> None:
        router = aioq.Router(EMAILS)
        spec = router.task()(_greet)
        assert (spec.func, spec.name, spec.queue) == (_greet, '_greet', EMAILS)
        assert spec.timeout == timedelta(minutes=5)
        assert spec.retry_for == timedelta(hours=6)
        assert spec.max_attempts is None
        assert spec.__doc__ == 'Says hello.'
        assert dict(router.specs) == {'_greet': spec}

    def test__options(self) -> None:
        spec = aioq.Router(EMAILS).task(
            'greet',
            timeout=timedelta(seconds=30),
            retry_for=timedelta(0),
            max_attempts=3,
        )(_greet)
        assert spec.name == 'greet'
        assert spec.timeout == timedelta(seconds=30)
        assert spec.retry_for == timedelta(0)
        assert spec.max_attempts == 3

    def test__duplicate(self) -> None:
        router = aioq.Router(EMAILS)
        router.task('greet')(_greet)
        with pytest.raises(ValueError, match="already has a task 'greet'"):
            router.task('greet')(_greet)

    def test__without_parentheses(self) -> None:
        with pytest.raises(TypeError, match='with the parentheses'):
            aioq.Router(EMAILS).task(_greet)  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        'options',
        [
            {'timeout': timedelta(0)},
            {'retry_for': timedelta(seconds=-1)},
            {'max_attempts': 0},
        ],
    )
    def test__bad_options(self, options: dict[str, Any]) -> None:
        with pytest.raises(ValueError):
            aioq.Router(EMAILS).task(**options)(_greet)

    def test__bad_function(self) -> None:
        def not_async() -> None: ...

        async def returns_something() -> int:
            return 1

        async def yields() -> AsyncIterator[None]:
            yield

        async def takes_anything(*args: int) -> None: ...

        async def takes_any_name(**kwargs: int) -> None: ...

        async def has_no_type(x) -> None: ...  # type: ignore[no-untyped-def]

        class Opaque: ...

        async def is_opaque(x: Opaque) -> None: ...

        for func in [
            not_async,
            returns_something,
            yields,
            takes_anything,
            takes_any_name,
            has_no_type,
        ]:
            with pytest.raises(TypeError):
                aioq.Router(EMAILS).task()(cast(Any, func))

        with pytest.raises(TypeError, match="'x'"):
            aioq.Router(EMAILS).task()(is_opaque)
