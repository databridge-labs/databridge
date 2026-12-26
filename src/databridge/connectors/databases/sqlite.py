"""Read-only SQLite extraction with explicit schema consistency checks."""

import sqlite3
from collections.abc import Iterator
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path

import pyarrow as pa

from databridge.config import SQLiteSource
from databridge.connectors.base import SourceConnector
from databridge.exceptions import ExtractionError


class SQLiteConnector(SourceConnector):
    def __init__(self, config: SQLiteSource) -> None:
        self.config = config

    @contextmanager
    def open_batches(self, batch_size: int) -> Iterator[Iterator[pa.RecordBatch]]:
        if batch_size < 1:
            raise ExtractionError("Batch size must be positive.")
        with ExitStack() as stack:
            try:
                uri = Path(self.config.path).resolve().as_uri() + "?mode=ro"
                connection = stack.enter_context(
                    closing(sqlite3.connect(uri, uri=True))
                )
                connection.execute("PRAGMA query_only = ON")
                cursor = stack.enter_context(closing(connection.cursor()))
                cursor.execute(self.config.query, self.config.parameters)
                if cursor.description is None:
                    raise ExtractionError("Source query must return columns.")
                names = [column[0] for column in cursor.description]
                if len(names) != len(set(names)):
                    raise ExtractionError("Source query has duplicate column names.")
                declared = self.config.column_types
                schema = None
                if declared is not None:
                    if set(declared) != set(names):
                        columns = sorted(set(declared) ^ set(names))
                        raise ExtractionError(
                            "Declared schema must match query columns. "
                            f"Mismatched: {columns}."
                        )
                    schema = pa.schema(
                        [(name, pa.type_for_alias(declared[name])) for name in names]
                    )
            except (
                sqlite3.Error,
                OSError,
                ValueError,
                OverflowError,
                pa.ArrowException,
            ):
                raise ExtractionError("SQLite extraction failed.") from None
            yield self._safe_batches(cursor, names, batch_size, schema)

    @staticmethod
    def _safe_batches(
        cursor: sqlite3.Cursor,
        names: list[str],
        batch_size: int,
        schema: pa.Schema | None,
    ) -> Iterator[pa.RecordBatch]:
        try:
            yield from SQLiteConnector._batches(cursor, names, batch_size, schema)
        except (sqlite3.Error, OSError, ValueError, pa.ArrowException):
            raise ExtractionError("SQLite extraction failed.") from None

    @staticmethod
    def _batches(
        cursor: sqlite3.Cursor,
        names: list[str],
        batch_size: int,
        declared_schema: pa.Schema | None = None,
    ) -> Iterator[pa.RecordBatch]:
        schema: pa.Schema | None = None
        while True:
            rows = cursor.fetchmany(batch_size)
            if not rows:
                if schema is None:
                    if declared_schema is not None:
                        yield pa.RecordBatch.from_arrays(
                            [
                                pa.array([], type=field.type)
                                for field in declared_schema
                            ],
                            schema=declared_schema,
                        )
                    else:
                        yield pa.RecordBatch.from_arrays(
                            [pa.nulls(0) for _ in names], names=names
                        )
                return
            if declared_schema is None:
                arrays = [
                    _inferred_array(name, [row[index] for row in rows])
                    for index, name in enumerate(names)
                ]
                batch = pa.RecordBatch.from_arrays(arrays, names=names)
            else:
                arrays = [
                    _typed_array(field.name, [row[index] for row in rows], field.type)
                    for index, field in enumerate(declared_schema)
                ]
                batch = pa.RecordBatch.from_arrays(arrays, schema=declared_schema)
            if schema is None:
                schema = batch.schema
            elif batch.schema != schema:
                raise ExtractionError(_schema_change(schema, batch.schema))
            yield batch


def _schema_change(previous: pa.Schema, current: pa.Schema) -> str:
    changes = ", ".join(
        f"{before.name!r} ({before.type} to {after.type})"
        for before, after in zip(previous, current, strict=True)
        if before != after
    )
    return (
        f"SQLite result schema changed between batches: {changes}. "
        "Declare column types in source.schema."
    )


def _typed_array(name: str, values: list[object], dtype: pa.DataType) -> pa.Array:
    """Reject lossy conversions before constructing a declared Arrow array."""
    for value in values:
        if value is None:
            continue
        if pa.types.is_int64(dtype):
            valid = type(value) is int
        elif pa.types.is_float64(dtype):
            valid = type(value) is float or (
                isinstance(value, int) and int(float(value)) == value
            )
        elif pa.types.is_string(dtype):
            valid = isinstance(value, str)
        else:
            valid = isinstance(value, bytes)
        if not valid:
            raise ExtractionError(
                f"SQLite value violates declared column type {dtype} in column {name!r}."
            )
    return pa.array(values, type=dtype, safe=True)


def _inferred_array(name: str, values: list[object]) -> pa.Array:
    """Reject implicit conversions that could lose SQLite values."""
    kinds = {type(value) for value in values if value is not None}
    if not kinds:
        return pa.nulls(len(values))
    if kinds == {int}:
        dtype = pa.int64()
    elif kinds <= {int, float}:
        dtype = pa.float64()
    elif kinds == {str}:
        dtype = pa.string()
    elif kinds == {bytes}:
        dtype = pa.binary()
    else:
        raise ExtractionError(
            f"SQLite column {name!r} contains incompatible value types."
        )
    return _typed_array(name, values, dtype)
