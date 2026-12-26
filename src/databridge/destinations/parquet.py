"""Streaming Parquet output with atomic publication."""

from collections.abc import Iterable
from contextlib import AbstractContextManager
from functools import partial
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from databridge.config import ParquetDestination
from databridge.destinations.base import DestinationConnector
from databridge.destinations.files import stage_file

_GROUP_ROWS = 128 * 1024
_GROUP_BYTES = 64 * 1024 * 1024


class ParquetConnector(DestinationConnector):
    def __init__(self, config: ParquetDestination) -> None:
        self._config = config

    def stage(self, batches: Iterable[pa.RecordBatch]) -> AbstractContextManager[int]:
        open_writer = partial(_GroupedWriter, compression=self._config.compression)
        return stage_file(batches, self._config, "Parquet", open_writer)


class _GroupedWriter:
    """Combine small batches, because each write starts a new row group."""

    def __init__(self, sink: Any, schema: pa.Schema, *, compression: str) -> None:
        self._writer = pq.ParquetWriter(sink, schema, compression=compression)
        self._schema = schema
        self._pending: list[pa.RecordBatch] = []
        self._rows = 0
        self._bytes = 0

    def write_batch(self, batch: pa.RecordBatch) -> None:
        self._pending.append(batch)
        self._rows += batch.num_rows
        self._bytes += batch.nbytes
        if self._rows >= _GROUP_ROWS or self._bytes >= _GROUP_BYTES:
            self._flush()

    def close(self) -> None:
        try:
            if self._rows:
                self._flush()
        finally:
            self._writer.close()

    def _flush(self) -> None:
        table = pa.Table.from_batches(self._pending, schema=self._schema)
        self._pending = []
        self._rows = 0
        self._bytes = 0
        self._writer.write_table(table)
