"""Optional PostgreSQL connector using ADBC Arrow streaming."""

from collections.abc import Iterator
from contextlib import closing, contextmanager
from importlib import import_module
from typing import cast

import pyarrow as pa
import pyarrow.compute as pc

from databridge.config import PostgreSQLSource
from databridge.connectors.arrow import split_batches
from databridge.connectors.base import SourceConnector
from databridge.exceptions import ConfigurationError, ExtractionError

# The driver returns cents for money and wraps large oid values.
_AMBIGUOUS = {b"money", b"oid"}
# PostgreSQL dates start in 4713 BC. The driver maps infinity below that.
_FIRST_DAY = -2_440_588
_FIRST_MICROSECOND = _FIRST_DAY * 86_400_000_000


class PostgreSQLConnector(SourceConnector):
    def __init__(self, config: PostgreSQLSource) -> None:
        self._config = config

    @contextmanager
    def open_batches(self, batch_size: int) -> Iterator[Iterator[pa.RecordBatch]]:
        if batch_size < 1:
            raise ConfigurationError("Batch size must be positive.")
        try:
            driver = import_module("adbc_driver_postgresql.dbapi")
        except ImportError:
            raise ConfigurationError(
                "PostgreSQL requires the optional ADBC driver. "
                "Install databridge with the 'postgresql' extra."
            ) from None
        failures = cast(
            tuple[type[Exception], ...], (driver.Error, OSError, pa.ArrowException)
        )
        try:
            connection = driver.connect(_conninfo(self._config))
        except failures:
            raise ExtractionError("PostgreSQL connection failed.") from None
        with closing(connection), closing(connection.cursor()) as cursor:
            # The newline ends a trailing comment before the driver wraps the query.
            query = self._config.query.rstrip().rstrip(";") + "\n"
            try:
                cursor.execute("SET TRANSACTION READ ONLY")
                cursor.execute(query)
                reader = cursor.fetch_record_batch()
            except failures:
                raise ExtractionError("PostgreSQL query failed.") from None
            with closing(reader):
                yield _batches(reader, batch_size, failures)


def _conninfo(config: PostgreSQLSource) -> str:
    options = {
        "host": config.host,
        "port": str(config.port),
        "user": config.username,
        "password": config.password.get_secret_value(),
        "dbname": config.database,
        "sslmode": config.sslmode,
        "connect_timeout": "30",
        "application_name": "databridge",
    }
    if config.sslmode == "verify-full":
        options["sslrootcert"] = config.sslrootcert or "system"
    return " ".join(f"{key}={_quote(value)}" for key, value in options.items())


def _quote(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _batches(
    reader: pa.RecordBatchReader,
    batch_size: int,
    failures: tuple[type[Exception], ...],
) -> Iterator[pa.RecordBatch]:
    try:
        targets = [_target_type(field) for field in reader.schema]
        for batch in split_batches(reader, batch_size):
            columns = [
                _convert(field.name, column, target)
                for field, column, target in zip(
                    batch.schema, batch.columns, targets, strict=True
                )
            ]
            yield pa.RecordBatch.from_arrays(columns, names=batch.schema.names)
    except failures:
        raise ExtractionError("PostgreSQL streaming failed.") from None


def _target_type(field: pa.Field) -> pa.DataType:
    """Choose a plain Arrow type, or reject one that cannot be faithful."""
    dtype = field.type
    leaf = field
    while pa.types.is_list(leaf.type):
        leaf = leaf.type.value_field
    declared = (leaf.metadata or {}).get(b"POSTGRESQL:type")
    opaque = isinstance(leaf.type, pa.OpaqueType)
    if (
        declared in _AMBIGUOUS
        or pa.types.is_struct(leaf.type)
        or (opaque and (leaf is not field or leaf.type.type_name != "numeric"))
    ):
        raise ExtractionError(
            f"PostgreSQL column {field.name!r} has a type that cannot be extracted "
            "faithfully. Convert it in the query, for example with ::text."
        )
    if opaque:
        return _numeric_type(field)
    if isinstance(dtype, pa.JsonType):
        return pa.string()
    return dtype


def _numeric_type(field: pa.Field) -> pa.DataType:
    """Use a decimal for numeric(p, s); keep unconstrained numeric as exact text."""
    modifier = int((field.metadata or {}).get(b"POSTGRESQL:typmod", b"-1")) - 4
    if modifier < 0:
        return pa.string()
    precision = modifier >> 16 & 0xFFFF
    scale = modifier & 0x7FF  # Eleven bits; negative scales exceed any precision.
    if scale > precision or precision > 76:
        return pa.string()
    if precision > 38:
        return pa.decimal256(precision, scale)
    return pa.decimal128(precision, scale)


def _convert(name: str, column: pa.Array, target: pa.DataType) -> pa.Array:
    leaf = column
    while pa.types.is_list(leaf.type):
        leaf = leaf.flatten()
    if pa.types.is_date32(leaf.type):
        earliest = pc.min(leaf.cast(pa.int32())).as_py()
        valid = earliest is None or earliest >= _FIRST_DAY
    elif pa.types.is_timestamp(leaf.type):
        earliest = pc.min(leaf.cast(pa.int64())).as_py()
        valid = earliest is None or earliest >= _FIRST_MICROSECOND
    else:
        valid = True
    if not valid:
        raise ExtractionError(
            f"PostgreSQL column {name!r} contains infinity or a date out of range."
        )
    if column.type == target:
        return column
    try:
        return column.storage.cast(target)
    except pa.ArrowInvalid:
        raise ExtractionError(
            f"PostgreSQL column {name!r} contains NaN, which a decimal cannot "
            "represent. Convert it in the query, for example with ::text."
        ) from None
