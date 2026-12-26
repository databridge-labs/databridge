"""Optional ClickHouse HTTP connector using Arrow streaming."""

import re
from collections.abc import Iterator
from contextlib import closing, contextmanager
from importlib import import_module
from typing import Any, cast

import pyarrow as pa

from databridge.config import ClickHouseSource
from databridge.connectors.base import SourceConnector
from databridge.exceptions import ConfigurationError, ExtractionError

_DATETIME = re.compile(r"DateTime(?:\('([^']+)'\))?")
# ClickHouse sends these as bare integers or raw bytes, which loses their meaning.
_AMBIGUOUS = re.compile(r"\b(?:DateTime|Enum8|Enum16|IPv4|IPv6|U?Int128|U?Int256)\b")


class ClickHouseConnector(SourceConnector):
    def __init__(self, config: ClickHouseSource) -> None:
        self._config = config

    @contextmanager
    def open_batches(self, batch_size: int) -> Iterator[Iterator[pa.RecordBatch]]:
        if batch_size < 1:
            raise ConfigurationError("Batch size must be positive.")
        try:
            driver = import_module("clickhouse_connect")
            driver_errors = import_module("clickhouse_connect.driver.exceptions")
            http_errors = import_module("urllib3.exceptions")
        except ImportError:
            raise ConfigurationError(
                "ClickHouse requires the optional clickhouse-connect driver. "
                "Install databridge with the 'clickhouse' extra."
            ) from None
        failures = cast(
            tuple[type[Exception], ...],
            (
                driver_errors.ClickHouseError,
                http_errors.HTTPError,
                OSError,
                pa.ArrowException,
            ),
        )
        config = self._config
        # Older drivers append a FORMAT clause without removing the semicolon.
        query = config.query.rstrip().rstrip(";")
        try:
            client = driver.get_client(
                host=config.host,
                port=config.port,
                secure=config.secure,
                verify=True,
                username=config.username,
                password=config.password.get_secret_value(),
                database=config.database,
                settings={"readonly": 1},
            )
        except failures:
            raise ExtractionError("ClickHouse connection failed.") from None
        with closing(client):
            try:
                timezones = _datetime_columns(client, query)
                response = client.raw_stream(
                    query,
                    settings={"output_format_arrow_string_as_string": 1},
                    fmt="ArrowStream",
                )
            except failures:
                raise ExtractionError("ClickHouse query failed.") from None
            with closing(response):
                try:
                    reader = pa.ipc.open_stream(response)
                except failures:
                    raise ExtractionError("ClickHouse query failed.") from None
                yield _batches(reader, batch_size, timezones, failures)


def _datetime_columns(client: Any, query: str) -> dict[str, str]:
    """Map DateTime columns to time zones; reject types Arrow cannot identify."""
    described = client.query(f"DESCRIBE TABLE (\n{query}\n)")
    timezones: dict[str, str] = {}
    for name, declared, *_ in described.result_rows:
        base = declared
        for wrapper in ("LowCardinality(", "Nullable("):
            if base.startswith(wrapper):
                base = base[len(wrapper) : -1]
        if match := _DATETIME.fullmatch(base):
            timezones[name] = match[1] or "UTC"
        elif _AMBIGUOUS.search(base):
            raise ExtractionError(
                f"ClickHouse column {name!r} has a type that cannot be extracted "
                "faithfully. Convert it in the query, for example with toString()."
            )
    return timezones


def _batches(
    reader: pa.RecordBatchStreamReader,
    batch_size: int,
    timezones: dict[str, str],
    failures: tuple[type[Exception], ...],
) -> Iterator[pa.RecordBatch]:
    empty = True
    try:
        for batch in reader:
            for offset in range(0, batch.num_rows, batch_size):
                empty = False
                yield _restore_datetimes(batch.slice(offset, batch_size), timezones)
        if empty:
            yield _restore_datetimes(
                pa.RecordBatch.from_pylist([], schema=reader.schema), timezones
            )
    except failures:
        raise ExtractionError("ClickHouse streaming failed.") from None


def _restore_datetimes(
    batch: pa.RecordBatch, timezones: dict[str, str]
) -> pa.RecordBatch:
    """Turn epoch seconds back into timestamps."""
    for index, field in enumerate(batch.schema):
        if field.name in timezones:
            dtype = pa.timestamp("s", tz=timezones[field.name])
            column = batch.column(index).cast(pa.int64()).cast(dtype)
            batch = batch.set_column(index, field.with_type(dtype), column)
    return batch
