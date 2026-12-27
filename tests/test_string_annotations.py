# The tasks here are only defined, never run:
# pylint: disable=unused-argument

from __future__ import annotations

import aioq
import pydantic
import pytest


class Options(pydantic.BaseModel):
    size: int = 1


router = aioq.Router(aioq.Queue('test'))


@router.task()
async def resize(name: str, options: Options | None = None) -> None: ...


def test_TaskSpec__bind__string_annotations() -> None:
    call = resize.bind('cat.png', Options(size=2))
    assert call.arguments == {'name': 'cat.png', 'options': {'size': 2}}

    with pytest.raises(aioq.ArgumentsError, match='name: string_type'):
        resize.bind(1)  # type: ignore[arg-type]


def test_Router__task__type_that_is_not_defined_yet() -> None:
    class Incomplete(pydantic.BaseModel):
        other: DefinedNowhere  # type: ignore[name-defined]  # pylint: disable=undefined-variable

    async def take_incomplete(value: object) -> None: ...

    take_incomplete.__annotations__['value'] = Incomplete
    with pytest.raises(TypeError, match="'value' cannot be sent"):
        router.task()(take_incomplete)
