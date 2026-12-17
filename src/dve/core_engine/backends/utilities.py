"""Necessary, otherwise uncategorised backend functionality."""

import inspect
import sys
from dataclasses import is_dataclass
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, ClassVar, GenericAlias, Literal, Union  # type: ignore

import polars as pl  # type: ignore
from polars.datatypes.classes import DataTypeClass as PolarsType
from pydantic import BaseModel, create_model
from pydantic.fields import FieldInfo

from dve.core_engine.backends.base.utilities import _get_non_heterogenous_type
from dve.core_engine.constants import RECORD_INDEX_COLUMN_NAME
from dve.core_engine.type_hints import Messages

# We need to rely on a Python typing implementation detail in Python <= 3.7.
if sys.version_info[:2] <= (3, 7):
    # Crimes against typing.
    from typing import _GenericAlias  # type: ignore

    from typing_extensions import Annotated, get_args, get_origin, get_type_hints
else:
    from typing import Annotated, get_args, get_origin, get_type_hints

DEFAULT_ISO_FORMATS: dict[type, str] = {
    date: "%Y-%m-%d",
    datetime: "%Y-%m-%dT%H:%M:%S",
    time: "%H:%M:%S",
}
"""Mapping of default ISO formats to use when date format not supplied"""

PYTHON_DATE_FORMAT_REGEX_HELPER: dict[str, str] = {
    "Y": r"[0-9]{4}",
    "y": r"[0-9]{2}",
    "m": r"[0-9]{2}",
    "d": r"[0-9]{2}",
    "H": r"[0-9]{2}",
    "M": r"[0-9]{2}",
    "S": r"[0-9]{2}",
    "z": r"[+-][0-9]+(:[0-9]{2})?(\.[0-9]*)?",
    "Z": r"[A-Z]{0,3}",
}

REGEXP_NEED_ESCAPE_CHARS: tuple[str, str, str] = ("+", "-", ".")
"""Helper to map python date format to regexp expression. Not exhaustive, but aims to cover
   all foreseen use cases."""


def datetime_format_to_regex(format_str: str) -> str:
    """
    Helper function to convert python datetime formats to regexp string checks for casting
    purposes.
    """
    tokens = list(format_str.replace("%", ""))

    for idx, tkn in enumerate(tokens):
        if rpl := PYTHON_DATE_FORMAT_REGEX_HELPER.get(tkn):
            tokens[idx] = rpl
        elif tkn in REGEXP_NEED_ESCAPE_CHARS:
            tokens[idx] = rf"\{tkn}"
        else:
            continue
        tokens = [PYTHON_DATE_FORMAT_REGEX_HELPER.get(tkn, tkn) for tkn in tokens]
    return "".join(["^", *tokens, "$"])


PYTHON_TYPE_TO_POLARS_TYPE: dict[type, PolarsType] = {
    # issue with decimal conversion at the moment...
    str: pl.Utf8,  # type: ignore
    int: pl.Int64,  # type: ignore
    bool: pl.Boolean,  # type: ignore
    float: pl.Float64,  # type: ignore
    bytes: pl.Binary,  # type: ignore
    date: pl.Date,  # type: ignore
    datetime: pl.Datetime,  # type: ignore
    Decimal: pl.Utf8,  # type: ignore
    time: pl.Time,  # type: ignore
}
"""A mapping of Python types to the equivalent Polars types."""


def is_type_complex(type_: Any) -> bool:
    """Check whether a type is a complex type or not."""
    _simple_types = (str, int, float, bool, bytes, date, datetime, time, Decimal)

    if type_ in _simple_types or (
        inspect.isclass(type_) and any(issubclass(type_, st) for st in _simple_types)
    ):
        return False

    return True


def is_field_complex(field: FieldInfo) -> bool:
    """
    Replacement function for Pydantic v1 `is_complex` check provided
    by the v1 ModelField object.
    """
    type_annotation = field.annotation
    return is_type_complex(type_annotation)


def stringify_type(type_: Union[type, GenericAlias]) -> type:
    """Stringify an individual type."""
    if isinstance(type_, type) and not isinstance(
        type_, GenericAlias
    ):  # A model, return the contents.  # pylint: disable=C0301
        if issubclass(type_, BaseModel):
            return stringify_model(type_)

    is_complex = is_field_complex(create_model("", t=(type_, ...)).model_fields["t"])
    if not is_complex:  # A non-container type, return string.
        return str

    origin = get_origin(type_)
    if origin is None:  # A non-generic container type, return as-is
        return type_  # type: ignore

    type_args = get_args(type_)
    if not type_args:
        return origin

    string_type_args = tuple(map(stringify_type, type_args))
    if sys.version_info[:2] <= (3, 7):
        if not isinstance(origin, _GenericAlias) and isinstance(type_, _GenericAlias):
            return type_.copy_with(string_type_args)
    return origin[string_type_args]


def stringify_model(model: type[BaseModel]) -> type[BaseModel]:
    """Stringify a `pydantic` model."""
    fields = {}
    for field_name, field in model.model_fields.items():
        fields[field_name] = (stringify_type(field.annotation), ...)  # type: ignore
    return create_model(model.__class__.__name__, **fields)  # type: ignore


def dedup_messages(messages: Messages) -> Messages:
    """Deduplicate a message list.

    This is relatively expensive, so should really only be used for file reader messages.

    For file reader messages, this is necessary because in some cases (e.g. with XML files)
    we might be reading the same file more than once for different entities and producing the
    same message. This could lead to some confusion for end users if not addressed.

    """
    return list(dict.fromkeys(messages))


def get_polars_type_from_annotation(type_annotation: Any) -> PolarsType:
    """Get a polars type from a Python type annotation.

    Supported types  are any of the following (this definition is recursive):
    - Supported basic Python types. These are:
      * `str`: pl.Utf8
      * `int`: pl.Int64
      * `bool`: pl.Boolean
      * `float`: pl.Float64
      * `bytes`: pl.Binary
      * `datetime.date`: pl.Date
      * `datetime.datetime`: pl.Datetime
      * `decimal.Decimal`: pl.Decimal with precision of 38 and scale of 18
    - A list of supported types (e.g. `List[str]` or `typing.List[str]`).
      This will return a pl.List type (variable length)
    - A `typing.Optional` type or a `typing.Union` of the type and `None` (e.g.
      `typing.Optional[str]`, `typing.Union[List[str], None]`). This will remove the
      'optional' wrapper and return the inner type
    - A subclass of `typing.TypedDict` with values typed using supported types. This
      will parse the value types as Polars types and return a Polars Struct.
    - A dataclass or `pydantic.BaseModel` with values typed using supported types.
      This will parse the field types as Polars types and return a Polars Struct.
    - Any supported type, with a `typing_extensions.Annotated` wrapper.
    - A `decimal.Decimal` wrapped with `typing_extensions.Annotated` with a `DecimalConfig`
      indicating precision and scale. This will return a Polars Decimal
      with the specfied scale and precision.
    - A `pydantic.types.condecimal` created type.

    Any `ClassVar` types within `TypedDict`s, dataclasses, or `pydantic` models will be
    ignored.

    """
    type_origin = get_origin(type_annotation)

    if type_origin is Literal:
        # TODO - look at using _get_non_heterogenous_type instead?
        polars_types = [get_polars_type_from_annotation(type(t)) for t in get_args(type_annotation)]
        if not polars_types or not all(t == polars_types[0] for t in polars_types):
            raise ValueError(
                f"Unable to determine a single concrete type for Literal. Got {type_annotation!r}"
            )
        return polars_types[0]

    # An `Optional` or `Union` type, check to ensure non-heterogenity.
    if type_origin is Union:
        python_type = _get_non_heterogenous_type(get_args(type_annotation))
        return get_polars_type_from_annotation(python_type)

    # Type hint is e.g. `List[str]`, check to ensure non-heterogenity.
    if type_origin is list or (isinstance(type_origin, type) and issubclass(type_origin, list)):
        element_type = _get_non_heterogenous_type(get_args(type_annotation))
        return pl.List(get_polars_type_from_annotation(element_type))  # type: ignore

    if type_origin is Annotated:
        python_type, *other_args = get_args(type_annotation)  # pylint: disable=unused-variable
        return get_polars_type_from_annotation(python_type)
    # Ensure that we have a concrete type at this point.
    if not isinstance(type_annotation, type):
        raise ValueError(f"Unsupported type annotation {type_annotation!r}")

    if (
        # Type hint is a dict subclass, but not dict. Possibly a `TypedDict`.
        (issubclass(type_annotation, dict) and type_annotation is not dict)
        # Type hint is a dataclass.
        or is_dataclass(type_annotation)
        # Type hint is a `pydantic` model.
        or (type_origin is None and issubclass(type_annotation, BaseModel))
    ):
        fields: dict[str, PolarsType] = {}
        for field_name, field_annotation in get_type_hints(type_annotation).items():
            # Technically non-string keys are disallowed, but people are bad.
            if not isinstance(field_name, str):
                raise ValueError(
                    f"Dictionary/Dataclass keys must be strings, got {type_annotation!r}"
                )  # pragma: no cover
            if get_origin(field_annotation) is ClassVar:
                continue

            fields[field_name] = get_polars_type_from_annotation(field_annotation)

        if not fields:
            raise ValueError(
                f"No type annotations in dict/dataclass type (got {type_annotation!r})"
            )

        return pl.Struct(fields)  # type: ignore

    if type_annotation is list:
        raise ValueError(
            f"List must have type annotation (e.g. `List[str]`), got {type_annotation!r}"
        )
    if type_annotation is dict or type_origin is dict:
        raise ValueError(f"Dict must be `typing.TypedDict` subclass, got {type_annotation!r}")

    for type_ in type_annotation.mro():
        polars_type = PYTHON_TYPE_TO_POLARS_TYPE.get(type_)
        if polars_type:
            return polars_type
    raise ValueError(f"No equivalent DuckDB type for {type_annotation!r}")


def _add_polars_record_index(self, entity: pl.LazyFrame) -> pl.LazyFrame:  # pylint: disable=W0613
    """Add a record index to polars dataframe"""
    if RECORD_INDEX_COLUMN_NAME in entity.columns:
        return entity
    return entity.with_row_index(name=RECORD_INDEX_COLUMN_NAME, offset=1)


def _drop_polars_record_index(self, entity: pl.LazyFrame) -> pl.LazyFrame:  # pylint: disable=W0613
    """Drop record index from polars dataframe"""
    if RECORD_INDEX_COLUMN_NAME not in entity.columns:
        return entity
    return entity.drop(RECORD_INDEX_COLUMN_NAME)


def polars_record_index(cls):
    """Class decorator to add record index methods for polars implementations"""
    setattr(cls, "add_record_index", _add_polars_record_index)
    setattr(cls, "drop_record_index", _drop_polars_record_index)
    return cls


def get_all_pydantic_model_fields(model: BaseModel) -> dict[str, Any]:
    """Returns a dictionary of all fields in a given pydantic model including computed fields"""
    _base_fields = {name: _type.annotation for name, _type in model.model_fields.items()}
    _computed_fields = {name: cf.return_type for name, cf in model.model_computed_fields.items()}
    return _base_fields | _computed_fields
