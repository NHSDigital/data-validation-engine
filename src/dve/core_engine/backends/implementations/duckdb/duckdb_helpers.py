# pylint: disable=protected-access
# ignore: type[attr-defined]

"""Helper objects for duckdb data contract implementation"""

import itertools
from collections.abc import Generator, Iterator
from dataclasses import is_dataclass
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any, ClassVar, Literal, Optional, Union
from urllib.parse import urlparse

import duckdb.typing as ddbtyp
import numpy as np
from duckdb import connect, DuckDBPyConnection, DuckDBPyRelation, StarExpression
from duckdb.typing import DuckDBPyType
from pandas import DataFrame
from pydantic import BaseModel
from typing_extensions import Annotated, get_args, get_origin, get_type_hints

from dve.common.error_utils import get_feedback_errors_uri
from dve.core_engine.backends.base.utilities import _get_non_heterogenous_type
from dve.core_engine.backends.utilities import DEFAULT_ISO_FORMATS, datetime_format_to_regex
from dve.core_engine.constants import RECORD_INDEX_COLUMN_NAME
from dve.core_engine.type_hints import URI, EntityName
from dve.metadata_parser.utilities import resilient_get
from dve.parser.file_handling.service import LocalFilesystemImplementation, _get_implementation


class DDBDecimal:
    """DuckDB Decimal type"""

    TYPE_TEXT = "DECIMAL"

    def __init__(self, width: int = 18, scale: int = 3):
        self._width = width
        self._scale = scale

    def __str__(self):
        return DDBDecimal.TYPE_TEXT + f"({self._width},{self._scale})"

    def __call__(self):
        return self.__str__()


class DDBList:
    """DuckDB List type"""

    TYPE_TEXT = "[]"

    def __init__(self, element_type: DuckDBPyType):
        self._element_type = element_type

    def __str__(self):
        return str(self._element_type) + DDBList.TYPE_TEXT

    def __call__(self):
        return self.__str__()


class DDBStruct:
    """DuckDB StructType"""

    TYPE_TEXT = "STRUCT"

    def __init__(self, sub_elements: dict[str, DuckDBPyType]):
        self._sub_elements = {**sub_elements}

    def add_element(self, field_name: str, data_type: DuckDBPyType):
        """Add another element to the struct"""
        self._sub_elements.update({field_name: data_type})

    def __str__(self):
        return (
            DDBStruct.TYPE_TEXT
            + "("
            + ", ".join(f"{fld} {dtype}" for fld, dtype in self._sub_elements.items())
            + ")"
        )

    def __call__(self):
        return self.__str__()


PYTHON_TYPE_TO_DUCKDB_TYPE: dict[type, DuckDBPyType] = {
    str: ddbtyp.VARCHAR,
    int: ddbtyp.BIGINT,
    bool: ddbtyp.BOOLEAN,
    float: ddbtyp.FLOAT,
    bytes: ddbtyp.BLOB,
    date: ddbtyp.DATE,
    datetime: ddbtyp.TIMESTAMP,
    Decimal: DDBDecimal()(),
    time: ddbtyp.TIME,
}
"""A mapping of Python types to the equivalent DuckDB types."""


def table_exists(connection: DuckDBPyConnection, table_name: str) -> bool:
    """check if a table exists in a given DuckDBPyConnection"""
    return table_name in get_all_existing_ddb_tables(connection)


def get_all_existing_ddb_tables(connection: DuckDBPyConnection) -> tuple[str]:
    """Fetch all tables available ina given duckdb connection"""
    return tuple(itertools.chain.from_iterable(connection.sql("SHOW TABLES").fetchall()))


def relation_is_empty(relation: DuckDBPyRelation) -> bool:
    """Check if a duckdb relation is empty"""
    if relation.limit(1).shape[0] == 0:
        return True

    cl_all_null_check_exprs = [
        f'bool_and("{cl}" is NULL)' for cl in relation.columns if cl != RECORD_INDEX_COLUMN_NAME
    ]
    return relation.aggregate(" AND ".join(cl_all_null_check_exprs)).fetchone()[0]  # type: ignore


def get_duckdb_type_from_annotation(type_annotation: Any) -> DuckDBPyType:
    """Get a duckdb type from a Python type annotation.

    Supported types are any of the following (this definition is recursive):
    - Supported basic Python types. These are:
      * `str`: VARCHAR
      * `int`: BIGINT
      * `bool`: BOOLEAN
      * `float`: FLOAT
      * `bytes`: BLOB
      * `datetime.date`: DATE
      * `datetime.datetime`: TIMESTAMP
      * `decimal.Decimal`: DECIMAL with precision of 18 and scale of 3
    - A list of supported types (e.g. `List[str]` or `typing.List[str]`).
      This will return a duckdb LIST type (variable length)
    - A `typing.Optional` type or a `typing.Union` of the type and `None` (e.g.
      `typing.Optional[str]`, `typing.Union[List[str], None]`). This will remove the
      'optional' wrapper and return the inner type
    - A subclass of `typing.TypedDict` with values typed using supported types. This
      will parse the value types as Polars types and return a duckdb STRUCT.
    - A dataclass or `pydantic.BaseModel` with values typed using supported types.
      This will parse the field types as duckdb types and return a duckdb STRUCT.
    - Any supported type, with a `typing_extensions.Annotated` wrapper.

    Any `ClassVar` types within `TypedDict`s, dataclasses, or `pydantic` models will be
    ignored.

    """
    type_origin = get_origin(type_annotation)

    if type_origin is Literal:
        ddb_types = [get_duckdb_type_from_annotation(type(t)) for t in get_args(type_annotation)]
        if not ddb_types or not all(t == ddb_types[0] for t in ddb_types):
            raise ValueError(
                f"Unable to determine a single concrete type for Literal. Got {type_annotation!r}"
            )
        return ddb_types[0]

    # An `Optional` or `Union` type, check to ensure non-heterogenity.
    if type_origin is Union:
        python_type = _get_non_heterogenous_type(get_args(type_annotation))
        return get_duckdb_type_from_annotation(python_type)

    # Type hint is e.g. `List[str]`, check to ensure non-heterogenity.
    if type_origin is list or (isinstance(type_origin, type) and issubclass(type_origin, list)):
        element_type = _get_non_heterogenous_type(get_args(type_annotation))
        return DDBList(get_duckdb_type_from_annotation(element_type))()

    if type_origin is Annotated:
        python_type, *other_args = get_args(type_annotation)  # pylint: disable=unused-variable
        return get_duckdb_type_from_annotation(python_type)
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
        fields: dict[str, DuckDBPyType] = {}
        for field_name, field_annotation in get_type_hints(type_annotation).items():
            # Technically non-string keys are disallowed, but people are bad.
            if not isinstance(field_name, str):
                raise ValueError(
                    f"Dictionary/Dataclass keys must be strings, got {type_annotation!r}"
                )  # pragma: no cover
            if get_origin(field_annotation) is ClassVar:
                continue

            fields[field_name] = get_duckdb_type_from_annotation(field_annotation)

        if not fields:
            raise ValueError(
                f"No type annotations in dict/dataclass type (got {type_annotation!r})"
            )

        return DDBStruct(fields)()

    if type_annotation is list:
        raise ValueError(
            f"List must have type annotation (e.g. `List[str]`), got {type_annotation!r}"
        )
    if type_annotation is dict or type_origin is dict:
        raise ValueError(f"dict must be `typing.TypedDict` subclass, got {type_annotation!r}")

    for type_ in type_annotation.mro():
        duck_type = PYTHON_TYPE_TO_DUCKDB_TYPE.get(type_)
        if duck_type:
            return duck_type
    raise ValueError(f"No equivalent DuckDB type for {type_annotation!r}")


def coerce_inferred_numpy_array_to_list(pandas_df: DataFrame) -> DataFrame:
    """Function to modify numpy inferred array when cnverting from duckdb relation to
    pandas dataframe - these cause issues with pydantic models
    (ie. numpy array can't be viewed as a list)

    pandas_df (DataFrame): The dataframe to type check and covert where needed
    """
    pandas_df = pandas_df.replace({np.nan: None})
    for col in pandas_df.columns:
        if isinstance(pandas_df[col].iloc[0], (np.ndarray,)):
            pandas_df[col] = pandas_df[col].apply(lambda x: x.tolist() if x is not None else x)
    return pandas_df


def _ddb_read_parquet(
    self, path: URI, **kwargs  # pylint: disable=unused-argument
) -> DuckDBPyRelation:
    """Read entity from a parquet file. Due to different behaviours in writing parquet
    files to single files/ mutiple files in a directory and duckdb being inflexible
    checks whether a directory supplied (in which case points at parquet files within)
    or a single file, in which case retains supplied path.
    """
    if isinstance(_get_implementation(path), LocalFilesystemImplementation):
        path = urlparse(path).path

    if Path(path).is_dir():
        if not path.endswith("/"):
            path += "/"
        # is a directory - provide edit glob to include all parquet files
        return self._connection.read_parquet(file_glob=f"{path}*.parquet")
    return self._connection.read_parquet(file_glob=path)


def _ddb_write_parquet(  # pylint: disable=unused-argument
    self, entity: Union[Iterator[dict[str, Any]], DuckDBPyRelation], target_location: URI, **kwargs
) -> URI:
    """Method to write parquet files from type cast entities
    following data contract application
    """
    if isinstance(_get_implementation(target_location), LocalFilesystemImplementation):
        Path(target_location).parent.mkdir(parents=True, exist_ok=True)

    if isinstance(entity, Generator):
        entity = self._connection.query(
            "select dta.* from (select unnest($data) as dta)", params={"data": list(entity)}
        )

    entity.to_parquet(file_name=target_location, compression="snappy", **kwargs)  # type: ignore
    return target_location


def duckdb_read_parquet(cls):
    """Class decorator to add read_parquet method for duckdb implementations"""
    cls.read_parquet = _ddb_read_parquet
    return cls


def duckdb_write_parquet(cls):
    """Class decorator to add write_parquet method for duckdb implementations"""
    cls.write_parquet = _ddb_write_parquet
    return cls


def _ddb_filter_contract_errors(
    self,
    working_directory: URI,
    entity: DuckDBPyRelation,
    entity_name: EntityName,
) -> DuckDBPyRelation:
    contract_error_location = get_feedback_errors_uri(working_directory, "data_contract")
    if not Path(contract_error_location).exists():
        return entity
    relevant_record_rejection_codes_rel = (
        self._connection.read_json(
            contract_error_location,
            columns={
                "RecordIndex": "INTEGER",
                "FailureType": "STRING",
                "Status": "STRING",
                "OriginalEntity": "STRING",
            },
        )
        .filter(
            f"FailureType == 'record' AND Status != 'informational' AND OriginalEntity = '{entity_name}'"  # pylint: disable=C0301
        )  # pylint: disable=C0301
        .select("RecordIndex")
        .distinct()
        .order("RecordIndex asc")
    )

    if relation_is_empty(relevant_record_rejection_codes_rel):
        return entity

    filtered_entity = entity.join(
        relevant_record_rejection_codes_rel, condition="__record_index__ == RecordIndex", how="anti"
    )
    return filtered_entity


def ddb_filter_contract_errors(cls):
    """Class decorator to filter out records that failed casting and have record rejection scope"""
    cls.filter_data_contract_record_rejections = _ddb_filter_contract_errors
    return cls


@staticmethod  # type: ignore
def _duckdb_get_entity_count(entity: DuckDBPyRelation) -> int:
    """Method to obtain entity count from a persisted parquet entity"""
    return entity.shape[0]


def duckdb_get_entity_count(cls):
    """Class decorator to count records in an entity supplied"""
    cls.get_entity_count = _duckdb_get_entity_count
    return cls


def _duckdb_check_entity_empty(self, entity: DuckDBPyRelation) -> bool:  # pylint: disable=W0613
    return relation_is_empty(entity)


def duckdb_check_entity_empty(cls):
    """Class decorator to check whether a supplied entity is empty"""
    cls.check_entity_empty = _duckdb_check_entity_empty
    return cls


def get_all_registered_udfs(connection: DuckDBPyConnection) -> set[str]:
    """Function to supply the names of a registered functions stored in the supplied
    duckdb connection. Creates the temp table used to store registered functions (if not exists).
    """
    return {rw[0] for rw in connection.sql("SELECT function_name from duckdb_functions()").fetchall()}


def duckdb_rel_to_dictionaries(
    entity: DuckDBPyRelation, batch_size=1000
) -> Iterator[dict[str, Any]]:
    """Iterator converting DuckDBPyRelation to lists of dictionaries.
    Avoids issues where dates are getting converted to datetimes using polars as intermediate."""
    # TODO - look into float conversion - floats that can't be stored exactly in binary
    # TODO - are given to nearest approximation. Tried Decimal, causes issues in arrays
    # TODO - with templating (as in complex fields, repr used when str called in jinja templating).
    cols: tuple[str] = tuple(entity.columns)  # type: ignore
    while rows := entity.fetchmany(batch_size):
        yield from (dict(zip(cols, rw)) for rw in rows)


def _add_duckdb_record_index(
    self, entity: DuckDBPyRelation  # pylint: disable=W0613
) -> DuckDBPyRelation:
    """Add record index to duckdb relation"""
    if RECORD_INDEX_COLUMN_NAME in entity.columns:
        return entity

    return entity.select(f"*, row_number() OVER () as {RECORD_INDEX_COLUMN_NAME}")


def _drop_duckdb_record_index(
    self, entity: DuckDBPyRelation  # pylint: disable=W0613
) -> DuckDBPyRelation:
    """Drop record index from duckdb relation"""
    if RECORD_INDEX_COLUMN_NAME not in entity.columns:
        return entity
    return entity.select(StarExpression(exclude=[RECORD_INDEX_COLUMN_NAME]))


def duckdb_record_index(cls):
    """Class decorator to add record index methods for duckdb implementations"""
    setattr(cls, "add_record_index", _add_duckdb_record_index)
    setattr(cls, "drop_record_index", _drop_duckdb_record_index)
    return cls


def _cast_as_ddb_type(field_expr: str, type_annotation: Any) -> str:
    """Cast to Duck DB type"""
    return f"""TRY_CAST({field_expr} as {get_duckdb_type_from_annotation(type_annotation)})"""


def _ddb_safely_quote_name(field_name: str) -> str:
    """Quote field names in case reserved"""
    try:
        sep_idx = field_name.index(".")
        return f'"{field_name[: sep_idx]}"' + field_name[sep_idx:]
    except ValueError:
        return f'"{field_name}"'


# pylint: disable=R0801,R0911,R0912
def get_duckdb_cast_statement_from_annotation(
    element_name: str,
    type_annotation: Any,
    parent_element: bool = True,
) -> str:
    """Generate casting statements for duckdb relations from type annotations"""
    type_origin = get_origin(type_annotation)

    quoted_name = _ddb_safely_quote_name(element_name)

    # An `Optional` or `Union` type, check to ensure non-heterogenity.
    if type_origin is Union:
        python_type = _get_non_heterogenous_type(get_args(type_annotation))
        return get_duckdb_cast_statement_from_annotation(
            element_name,
            python_type,
            parent_element,
        )

    # Type hint is e.g. `List[str]`, check to ensure non-heterogenity.
    if type_origin is list or (isinstance(type_origin, type) and issubclass(type_origin, list)):
        element_type = _get_non_heterogenous_type(get_args(type_annotation))
        stmt = f"LIST_TRANSFORM({quoted_name}, x -> {get_duckdb_cast_statement_from_annotation('x',element_type, False,)})"  # pylint: disable=C0301
        return stmt if not parent_element else _cast_as_ddb_type(stmt, type_annotation)

    if type_origin is Annotated:
        python_type, *other_args = get_args(type_annotation)  # pylint: disable=unused-variable
        return get_duckdb_cast_statement_from_annotation(
            element_name,
            python_type,
            parent_element,
        )  # add other expected params here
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
        fields: dict[str, str] = {}
        for field_name, field_annotation in get_type_hints(type_annotation).items():
            # Technically non-string keys are disallowed, but people are bad.
            if not isinstance(field_name, str):
                raise ValueError(
                    f"Dictionary/Dataclass keys must be strings, got {type_annotation!r}"
                )  # pragma: no cover
            if get_origin(field_annotation) is ClassVar:
                continue

            fields[field_name] = get_duckdb_cast_statement_from_annotation(
                f"{element_name}.{field_name}",
                field_annotation,
                False,
            )

        if not fields:
            raise ValueError(
                f"No type annotations in dict/dataclass type (got {type_annotation!r})"
            )
        cast_exprs = ",".join([f'"{nme}":= {stmt}' for nme, stmt in fields.items()])
        stmt = f"STRUCT_PACK({cast_exprs})"
        return stmt if not parent_element else _cast_as_ddb_type(stmt, type_annotation)

    if type_annotation is list:
        raise ValueError(
            f"List must have type annotation (e.g. `List[str]`), got {type_annotation!r}"
        )
    if type_annotation is dict or type_origin is dict:
        raise ValueError(f"dict must be `typing.TypedDict` subclass, got {type_annotation!r}")

    for type_ in type_annotation.mro():
        if issubclass(type_, (date, time)):
            _date_format: str = resilient_get(
                type_, "DATE_FORMAT", "TIME_FORMAT"
            ) or DEFAULT_ISO_FORMATS.get(
                type_, DEFAULT_ISO_FORMATS.get(datetime)
            )  # type: ignore
            dt_cast_statement = rf"CASE WHEN REGEXP_FULL_MATCH(TRIM({quoted_name}), '{datetime_format_to_regex(_date_format)}') THEN TRY_STRPTIME(TRIM({quoted_name}), '{_date_format}') ELSE NULL END"  # pylint: disable=C0301

            # datetime is subclass of date, so needs to be handled first
            if issubclass(type_, datetime):
                stmt = rf"TRY_CAST({dt_cast_statement} as TIMESTAMP)"
                return stmt
            if issubclass(type_, date):
                stmt = rf"TRY_CAST({dt_cast_statement} as DATE)"
                return stmt
            if issubclass(type_, time):
                stmt = rf"TRY_CAST({dt_cast_statement} as TIME)"
                return stmt
        else:
            duck_type = get_duckdb_type_from_annotation(type_)
            if duck_type:
                stmt = f"TRIM({quoted_name})"
                return _cast_as_ddb_type(stmt, type_) if parent_element else stmt
    raise ValueError(f"No equivalent DuckDB type for {type_annotation!r}")

def create_duckdb_connection(database_uri: Optional[URI] = None, read_only:bool = False, **config):
    """Create a duckdb connection"""
    return connect(
        database=database_uri or ":memory:",
        read_only=read_only,
        config=config
    )
