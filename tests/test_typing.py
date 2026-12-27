"""What the type checker has to refuse.

mypy runs over the tests, and reports an ignore comment that it didn't need.  So each one
here says that mypy found the error.
"""

# The tasks here are only defined, never run:
# pylint: disable=unused-argument

import aioq
import contextlib
from collections.abc import Callable

router = aioq.Router(aioq.Queue('test'))


@router.task()
async def greet(name: str, *, times: int = 1) -> None: ...


def _ignore_errors(func: Callable[[], object]) -> None:
    with contextlib.suppress(TypeError, ValueError):
        func()


def test_typing__bind() -> None:
    greet.bind('pat', times=2)
    _ignore_errors(lambda: greet.bind(1))  # type: ignore[arg-type]
    _ignore_errors(lambda: greet.bind(times=2))  # type: ignore[call-arg]
    _ignore_errors(lambda: greet.bind('pat', nmae=1))  # type: ignore[call-arg]
    _ignore_errors(lambda: greet.bind('pat', 2))  # type: ignore[call-arg]
    _ignore_errors(lambda: greet.bind('pat', times='2'))  # type: ignore[arg-type]


async def test_typing__direct_call() -> None:
    with aioq.allow_direct_calls():
        await greet('pat', times=2)
        await greet(1)  # type: ignore[arg-type]


def test_typing__task() -> None:
    def not_async(name: str) -> None: ...

    async def returns_something(name: str) -> int:
        return len(name)

    _ignore_errors(lambda: router.task()(not_async))  # type: ignore[arg-type]
    _ignore_errors(lambda: router.task()(returns_something))  # type: ignore[arg-type]
