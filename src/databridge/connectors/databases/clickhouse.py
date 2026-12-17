"""Optional ClickHouse HTTP connector using Arrow streaming."""

from collections.abc import Iterator
from contextlib import contextmanager
from importlib import import_module
from typing import cast

import pyarrow as pa

from databridge.config import ClickHouseSource
from databridge.connectors.base import SourceConnector
from databridge.exceptions import ConfigurationError, ExtractionError


class ClickHouseConnector(SourceConnector):
    def __init__(self, config: ClickHouseSource) -> None:
        self._config = config

    @contextmanager
    def open_batches(self, batch_size: int) -> Iterator[Iterator[pa.RecordBatch]]:
        if batch_size < 1:
            raise ConfigurationError("Batch size must be positive.")
        try:
            driver = import_module("clickhouse_connect")
            errors = import_module("clickhouse_connect.driver.exceptions")
        except ImportError:
            raise ConfigurationError(
                "ClickHouse requires the optional clickhouse-connect driver."
            ) from None
        driver_error = cast(type[Exception], errors.ClickHouseError)
        config = self._config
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
        except (driver_error, OSError):
            raise ExtractionError("ClickHouse connection failed.") from None
        try:
            try:
                stream = client.query_arrow_stream(config.query)
            except (driver_error, OSError):
                raise ExtractionError("ClickHouse query failed.") from None
            with stream as tables:
                yield _batches(iter(tables), batch_size, driver_error)
        finally:
            client.close()


def _batches(
    stream: Iterator[pa.Table], batch_size: int, driver_error: type[Exception]
) -> Iterator[pa.RecordBatch]:
    try:
        for table in stream:
            yield from table.to_batches(max_chunksize=batch_size)
    except (driver_error, OSError, pa.ArrowException):
        raise ExtractionError("ClickHouse streaming failed.") from None
