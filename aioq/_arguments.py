import dataclasses
import inspect
import pydantic
import pydantic_core
import typing
from . import _errors
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Mapping
from datetime import datetime
from datetime import timedelta
from typing import Any

_REFUSED_KINDS = (
    inspect.Parameter.VAR_KEYWORD,
    inspect.Parameter.VAR_POSITIONAL,
)


def _find_problems(error: Exception, names: Iterable[str]) -> dict[str, str]:
    """Says what's wrong with which argument.

    Only the argument's name and the kind of error are safe to repeat: Pydantic's
    messages and locations can quote the value, such as a dictionary's keys.
    """
    if isinstance(error, pydantic.ValidationError):
        details = error.errors(
            include_context=False, include_input=False, include_url=False
        )
        problems = {str(x['loc'][0]): x['type'] for x in details if x['loc']}
    else:
        # A validator of the app's raised something of its own.
        problems = {}
    return problems or dict.fromkeys(names, type(error).__name__)


def _describe(problems: Mapping[str, str]) -> str:
    return ', '.join(f'{k}: {v}' for k, v in problems.items()) or 'invalid'


def _is_supported(type_: Any) -> bool:
    try:
        is_supported = bool(pydantic.TypeAdapter(type_).pydantic_complete)
    except pydantic.PydanticUserError:
        is_supported = False
    return is_supported


def _make_type_adapter(
    func: Callable[..., object],
    signature: inspect.Signature,
) -> pydantic.TypeAdapter[dict[str, Any]]:
    """Models the function's arguments as a typed dictionary.

    A dictionary, unlike a model, tells an argument that wasn't passed from one that was
    passed its default, and takes parameters of any name.
    """
    hints = typing.get_type_hints(func, include_extras=True)
    fields: dict[str, Any] = {}

    for name, parameter in signature.parameters.items():
        if parameter.kind in _REFUSED_KINDS:
            raise TypeError(f'A task cannot take {parameter}.')

        if name not in hints:
            raise TypeError(f'Parameter {name!r} of a task needs a type.')

        is_required = parameter.default is inspect.Parameter.empty
        fields[name] = (
            typing.Required[hints[name]]
            if is_required
            else typing.NotRequired[hints[name]]
        )

    unsupported = [repr(k) for k in fields if not _is_supported(hints[k])]
    if unsupported:
        raise TypeError(
            f'The type of {', '.join(unsupported)} cannot be sent: Pydantic does not '
            'know it, or it refers to a type that is not defined yet.'
        )

    make_typed_dict: Any = typing.TypedDict  # mypy only knows its static form.
    arguments_type = make_typed_dict('Arguments', fields)
    arguments_type.__pydantic_config__ = pydantic.ConfigDict(strict=True)
    return pydantic.TypeAdapter(arguments_type)


def _have_same_items(old: Mapping[Any, Any], new: Mapping[Any, Any]) -> bool:
    return old.keys() == new.keys() and all(_is_same(v, new[k]) for k, v in old.items())


def _is_same_model(old: pydantic.BaseModel, new: pydantic.BaseModel) -> bool:
    """Compares the fields of a model.

    A default that was made up again, such as today's date, doesn't count even if it's
    the same now, since it may not be when the message arrives.
    """
    is_same = True
    for name, field in type(old).model_fields.items():
        value = getattr(old, name)
        is_made_up = (
            field.default_factory is not None and name not in new.model_fields_set
        )
        # An empty list or dictionary is what most factories are for, and is safe.
        if (is_made_up and value) or not _is_same(value, getattr(new, name)):
            is_same = False
    return is_same


def _is_same(old: Any, new: Any) -> bool:
    """Whether a value came through JSON unchanged.

    That's not quite equality, where Python is too strict: a time in the hour that's
    repeated when clocks go back never equals the same time in another timezone, and
    some classes compare by identity.
    """
    if type(old) is not type(new):
        is_same = bool(old == new)
    elif isinstance(old, datetime) and old.tzinfo and new.tzinfo:
        is_same = old - new == timedelta(0)
    elif isinstance(old, pydantic.BaseModel):
        is_same = _is_same_model(old, new)
    elif dataclasses.is_dataclass(old):
        names = [x.name for x in dataclasses.fields(old)]
        is_same = all(_is_same(getattr(old, x), getattr(new, x)) for x in names)
    elif isinstance(old, dict):
        is_same = _have_same_items(old, new)
    elif isinstance(old, list | tuple):
        is_same = len(old) == len(new) and all(map(_is_same, old, new))
    else:
        is_same = bool(old == new)
    return is_same


class ArgumentsSchema:
    """Turns a function's arguments into JSON and back, checking them both ways."""

    def __init__(self, func: Callable[..., object]) -> None:
        self._signature = inspect.signature(func)
        self._type_adapter = _make_type_adapter(func, self._signature)

    def _validate_json(
        self,
        arguments: Mapping[str, pydantic.JsonValue],
    ) -> dict[str, Any]:
        # `extra` reaches nested models too, which would otherwise ignore what they
        # don't know.
        return self._type_adapter.validate_json(
            pydantic_core.to_json(arguments),
            by_alias=False,
            by_name=True,
            extra='forbid',
        )

    def _validate(self, arguments: Mapping[str, Any]) -> dict[str, Any]:
        """
        Raises:
            ArgumentsError: An argument has the wrong type.
        """
        try:
            validated = self._type_adapter.validate_python(
                arguments, by_alias=False, by_name=True, extra='forbid'
            )
        except Exception as error:
            problems = _find_problems(error, arguments)
            # The original error may quote the arguments, so it isn't kept.
            raise _errors.ArgumentsError(_describe(problems)) from None

        # A default in an annotation (`Annotated[int, Field(default=…)]`) would add
        # arguments that weren't passed.
        return {k: validated[k] for k in arguments}

    def _dump(
        self,
        arguments: Mapping[str, Any],
        only_set: bool,
    ) -> dict[str, pydantic.JsonValue]:
        """Converts validated arguments to JSON values.

        Raises:
            ArgumentsError: An argument has no JSON form.
        """
        try:
            arguments_json = self._type_adapter.dump_json(
                dict(arguments),
                by_alias=False,
                exclude_computed_fields=True,
                exclude_unset=only_set,
                warnings=False,
            )
            dumped = pydantic_core.from_json(arguments_json, allow_inf_nan=False)
        except Exception as error:
            raise _errors.ArgumentsError(
                f'Arguments cannot be written as JSON ({type(error).__name__}).'
            ) from None
        return typing.cast(dict[str, pydantic.JsonValue], dumped)

    def _find_changes(
        self,
        arguments: Mapping[str, Any],
        dumped: Mapping[str, pydantic.JsonValue],
    ) -> dict[str, str]:
        """Says which arguments don't come back from JSON as they were, and how so."""
        try:
            restored = self._validate_json(dumped)
        except Exception as error:  # pylint: disable=broad-exception-caught
            problems = _find_problems(error, arguments)
        else:
            problems = {
                k: 'changed'
                for k, v in arguments.items()
                if not _is_same(v, restored[k])
            }
        return problems

    def encode(
        self,
        args: tuple[Any, ...],
        kwargs: Mapping[str, Any],
    ) -> dict[str, pydantic.JsonValue]:
        """Converts the arguments of a call to JSON values, by parameter name.

        Only what was passed is included, so that a parameter with a default can be
        added without old code refusing calls that don't use it.  Inside a Pydantic
        model that's so as well, except in an argument that doesn't survive without its
        defaults, such as one with an ID that's made up by default.

        Raises:
            ArgumentsError: An argument has the wrong type, or changes on the way
                through JSON.
            TypeError: The arguments don't match the signature.
        """
        arguments = self._validate(self._signature.bind(*args, **kwargs).arguments)
        dumped = self._dump(arguments, only_set=True)
        in_full: set[str] = set()

        while problems := self._find_changes(arguments, dumped):
            needing_defaults = problems.keys() - in_full
            if not needing_defaults:
                raise _errors.ArgumentsError(
                    f'Arguments do not survive JSON: {_describe(problems)}'
                )

            everything = self._dump(arguments, only_set=False)
            dumped |= {k: everything[k] for k in needing_defaults}
            in_full |= needing_defaults
        return dumped

    def decode(
        self,
        arguments: Mapping[str, pydantic.JsonValue],
    ) -> inspect.BoundArguments:
        """Converts JSON values back to arguments that the function can be called with.

        Raises:
            ArgumentsError: The arguments don't fit the signature.
        """
        try:
            restored = self._validate_json(arguments)
        except Exception as error:
            problems = _find_problems(error, arguments)
            raise _errors.ArgumentsError(_describe(problems)) from None

        bound = self._signature.bind_partial()
        bound.arguments.update({k: restored[k] for k in arguments})
        bound.apply_defaults()
        return bound
