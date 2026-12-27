import aioq
import asyncio
import dataclasses
import enum
import functools
import pydantic
import pytest
import uuid
from datetime import date
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from decimal import Decimal
from typing import Annotated
from typing import Any
from typing import Literal
from typing import TypedDict
from zoneinfo import ZoneInfo

router = aioq.Router(aioq.Queue('test'))
runs: list[tuple[object, ...]] = []


class Color(enum.Enum):
    RED = 'red'


@dataclasses.dataclass
class Item:
    count: int
    when: datetime


class Options(pydantic.BaseModel):
    size: int = 1
    color: Color = Color.RED


class FancyOptions(Options):
    sparkle: bool = True


@pytest.fixture(autouse=True)
def _clear_runs() -> None:
    runs.clear()


@router.task()
async def greet(name: str, times: int = 1, *, loud: bool = False) -> None:
    runs.append((name, times, loud))


@router.task()
async def take_anything(value: Any) -> None:
    runs.append((value,))


@router.task()
async def take_secret(value: pydantic.SecretStr) -> None:
    runs.append((value,))


@router.task()
async def take_number(value: float) -> None:
    runs.append((value,))


@router.task()
async def take_options(options: Options) -> None:
    runs.append((options,))


@router.task()
async def take_rich(
    item: Item,
    id_: uuid.UUID,
    wait: timedelta,
    price: Decimal,
    color: Color,
    sizes: tuple[int, ...],
    tags: frozenset[str],
    note: str | None,
    options: Options,
) -> None:
    runs.append((item, id_, wait, price, color, sizes, tags, note, options))


@router.task()
async def take_awkward_names(
    json: int, schema: int, model_config: int, _private: int
) -> None:
    runs.append((json, schema, model_config, _private))


class Cat(pydantic.BaseModel):
    kind: Literal['cat'] = 'cat'


class Dog(pydantic.BaseModel):
    kind: Literal['dog'] = 'dog'


def _refuse_token(value: str) -> str:
    raise ValueError(f'Bad token {value}.')


def _look_up(value: str) -> str:
    return {'known': 'yes'}[value]


class Picky(pydantic.BaseModel):
    by_key: dict[str, int] = {}
    pet: Annotated[Cat | Dog, pydantic.Field(discriminator='kind')] = Cat()
    token: Annotated[str, pydantic.AfterValidator(_refuse_token)] = ''
    fragile: Annotated[str, pydantic.BeforeValidator(_look_up)] = ''


@router.task()
async def take_picky(value: Picky) -> None:
    runs.append((value,))


class Camel(pydantic.BaseModel):
    """A model as an app may have it for its own API."""

    full_name: str = pydantic.Field(alias='fullName')
    id_: str = pydantic.Field(default_factory=lambda: uuid.uuid4().hex)
    pet: Cat | Dog = Cat()

    @pydantic.computed_field
    def initial(self) -> str:
        return self.full_name[0]


@router.task()
async def take_camel(value: Camel) -> None:
    runs.append((value,))


@router.task()
async def take_time(value: datetime) -> None:
    runs.append((value,))


class Report(pydantic.BaseModel):
    day: date = pydantic.Field(default_factory=date.today)
    tags: list[str] = pydantic.Field(default_factory=list)

    @functools.cached_property
    def title(self) -> str:
        return f'Report of {self.day}'


@router.task()
async def take_report(report: Report, options: Options) -> None:
    assert options
    runs.append((report,))


class Size(TypedDict):
    width: int


@router.task()
async def take_size(size: Size) -> None:
    runs.append((size,))


class Event(pydantic.BaseModel):
    at: datetime


@router.task()
async def take_event(value: Event) -> None:
    runs.append((value,))


@dataclasses.dataclass(eq=False)
class ByIdentity:
    name: str


@router.task()
async def take_by_identity(value: ByIdentity) -> None:
    runs.append((value.name,))


class Reading(pydantic.BaseModel):
    """Writes infinity as ``Infinity``, which isn't JSON."""

    model_config = pydantic.ConfigDict(ser_json_inf_nan='constants')

    value: float | None


@router.task()
async def take_reading(reading: Reading) -> None:
    runs.append((reading,))


@router.task()
async def take_default_in_annotation(
    value: Annotated[int, pydantic.Field(default=5)] = 7,
) -> None:
    runs.append((value,))


async def _run_as_delivered(call: aioq.TaskCall) -> None:
    """Runs a call as its receiver would, from its JSON arguments."""
    arguments = call.spec.restore(call.arguments)
    await call.spec.func(*arguments.args, **arguments.kwargs)


class Test_TaskSpec__bind:
    def test__does_not_run(self) -> None:
        call = greet.bind('pat')
        assert call.spec is greet
        assert not runs

    def test__sends_only_what_was_passed(self) -> None:
        assert greet.bind('pat').arguments == {'name': 'pat'}
        assert greet.bind('pat', 1).arguments == {'name': 'pat', 'times': 1}
        assert take_options.bind(Options(size=2)).arguments == {'options': {'size': 2}}

    async def test__position_and_name_are_alike(self) -> None:
        assert (
            greet.bind('pat', 2).arguments == greet.bind(times=2, name='pat').arguments
        )
        await _run_as_delivered(greet.bind('pat', 2, loud=True))
        assert runs == [('pat', 2, True)]

    async def test__rich_types_survive(self) -> None:
        arguments = (
            Item(1, datetime(2026, 1, 1, tzinfo=timezone.utc)),
            uuid.UUID(int=1),
            timedelta(seconds=90),
            Decimal('1.10'),
            Color.RED,
            (1, 2),
            frozenset({'a'}),
            None,
            Options(size=5),
        )
        await _run_as_delivered(take_rich.bind(*arguments))
        assert runs == [arguments]

    async def test__awkward_names(self) -> None:
        await _run_as_delivered(take_awkward_names.bind(1, 2, 3, _private=4))
        assert runs == [(1, 2, 3, 4)]

    def test__wrong_arguments(self) -> None:
        with pytest.raises(TypeError, match="missing a required argument: 'name'"):
            greet.bind()  # type: ignore[call-arg]

        with pytest.raises(TypeError, match="unexpected keyword argument 'nmae'"):
            greet.bind('pat', nmae=1)  # type: ignore[call-arg]

    @pytest.mark.parametrize('times', ['2', 2.5, True, None])
    def test__wrong_type_is_not_converted(self, times: Any) -> None:
        with pytest.raises(aioq.ArgumentsError, match='times: int_type'):
            greet.bind('pat', times)

    @pytest.mark.parametrize(
        'value',
        [
            {'by_key': {'hunter2': 'not a number'}},
            {'pet': {'kind': 'hunter2'}},
            {'token': 'hunter2'},
            {'fragile': 'hunter2'},
        ],
    )
    def test__error_keeps_the_value_out(self, value: dict[str, Any]) -> None:
        """Pydantic's own messages quote keys, tags and what validators say."""
        with pytest.raises(aioq.ArgumentsError) as raised:
            take_picky.restore({'value': value})
        assert 'hunter2' not in str(raised.value)
        assert raised.value.__suppress_context__

    def test__value_that_changes(self) -> None:
        with pytest.raises(aioq.ArgumentsError, match='value: changed'):
            take_secret.bind(pydantic.SecretStr('hunter2'))

        with pytest.raises(aioq.ArgumentsError, match='value: changed'):
            take_anything.bind(date(2026, 1, 1))

        with pytest.raises(aioq.ArgumentsError, match='options: changed'):
            take_options.bind(FancyOptions())

    async def test__models_of_an_api(self) -> None:
        """Aliases, computed fields, tagged unions and IDs made up by default."""
        value = Camel(fullName='Pat', pet=Dog())
        call = take_camel.bind(value)
        assert call.arguments == {
            'value': {'full_name': 'Pat', 'id_': value.id_, 'pet': {'kind': 'dog'}}
        }
        await _run_as_delivered(call)
        assert runs == [(value,)]

    def test__default_that_depends_on_the_day(self) -> None:
        """It would come back the same today, and not tomorrow."""
        call = take_report.bind(Report(), Options())
        today = date.today().isoformat()
        assert call.arguments == {'report': {'day': today, 'tags': []}, 'options': {}}

        call = take_report.bind(Report(day=date(2026, 1, 1)), Options())
        assert call.arguments == {'report': {'day': '2026-01-01'}, 'options': {}}

    async def test__used_cached_property(self) -> None:
        report = Report(day=date(2026, 1, 1))
        assert report.title == 'Report of 2026-01-01'
        await _run_as_delivered(take_report.bind(report, Options()))
        assert runs == [(Report(day=date(2026, 1, 1)),)]

    def test__unknown_key(self) -> None:
        with pytest.raises(aioq.ArgumentsError, match='size: extra_forbidden'):
            take_size.bind({'width': 1, 'hunter2': 2})  # type: ignore[typeddict-unknown-key]

    def test__model_that_was_changed_to_be_invalid(
        self, recwarn: pytest.WarningsRecorder
    ) -> None:
        """Pydantic would warn about it, and quote the value."""
        options = Options.model_construct(size='hunter2')
        with pytest.raises(aioq.ArgumentsError) as raised:
            take_options.bind(options)
        assert 'hunter2' not in str(raised.value)
        assert not recwarn.list

    async def test__latest_time(self) -> None:
        value = datetime.max.replace(tzinfo=timezone(timedelta(hours=-1)))
        await _run_as_delivered(take_time.bind(value))
        assert runs == [(value,)]

    async def test__hour_that_is_repeated(self) -> None:
        """When clocks go back, Python finds no time in that hour equal to another."""
        for fold in 0, 1:
            value = datetime(
                2026, 10, 25, 2, 30, tzinfo=ZoneInfo('Europe/Berlin'), fold=fold
            )
            await _run_as_delivered(take_time.bind(value))
            await _run_as_delivered(take_event.bind(Event(at=value)))
            assert runs[-2][0].astimezone(timezone.utc) == value.astimezone(  # type: ignore[attr-defined]
                timezone.utc
            )

    async def test__class_without_equality(self) -> None:
        await _run_as_delivered(take_by_identity.bind(ByIdentity('pat')))
        assert runs == [('pat',)]

    async def test__default_in_annotation(self) -> None:
        call = take_default_in_annotation.bind()
        assert call.arguments == {}
        await _run_as_delivered(call)
        assert runs == [(7,)]

    def test__repr_keeps_arguments_out(self) -> None:
        assert 'hunter2' not in repr(greet.bind('hunter2'))

    def test__value_without_json(self) -> None:
        with pytest.raises(
            aioq.ArgumentsError, match='survive JSON: value: float_type'
        ):
            take_number.bind(float('nan'))

        with pytest.raises(aioq.ArgumentsError, match='written as JSON'):
            take_anything.bind(object())

        with pytest.raises(aioq.ArgumentsError):
            take_anything.bind(float('inf'))

        with pytest.raises(aioq.ArgumentsError, match='written as JSON'):
            take_reading.bind(Reading(value=float('inf')))


class Test_TaskSpec__call:
    async def test__refused_by_default(self) -> None:
        with pytest.raises(aioq.DirectCallError) as raised:
            await greet('pat')
        for advice in [
            'client.send(greet.bind(...))',
            'greet.func(...)',
            'aioq.allow_direct_calls()',
            'aioq.set_direct_calls_allowed(True)',
        ]:
            assert advice in str(raised.value)
        assert not runs

    async def test__allowed_in_a_block(self) -> None:
        with aioq.allow_direct_calls():
            await greet('pat', loud=True)
            await asyncio.create_task(greet('sam'))
        assert runs == [('pat', 1, True), ('sam', 1, False)]

        with pytest.raises(aioq.DirectCallError):
            await greet('pat')

    async def test__block_is_only_for_its_own_context(self) -> None:
        is_open, is_checked = asyncio.Event(), asyncio.Event()

        async def allow() -> None:
            with aioq.allow_direct_calls():
                is_open.set()
                await is_checked.wait()

        allowing = asyncio.create_task(allow())
        await is_open.wait()
        with pytest.raises(aioq.DirectCallError):
            await greet('pat')
        is_checked.set()
        await allowing

    async def test__allowed_for_the_process(self) -> None:
        """Web servers run an app's startup in another asyncio task than its requests."""

        async def start_up() -> None:
            aioq.set_direct_calls_allowed(True)

        try:
            await asyncio.create_task(start_up())
            await asyncio.create_task(greet('pat'))
            with (
                aioq.allow_direct_calls(False),
                pytest.raises(aioq.DirectCallError),
            ):
                await greet('pat')
        finally:
            aioq.set_direct_calls_allowed(False)
        assert runs == [('pat', 1, False)]

    async def test__func_is_never_checked(self) -> None:
        await greet.func('pat')
        assert runs == [('pat', 1, False)]
