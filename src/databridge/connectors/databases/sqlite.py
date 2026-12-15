"""Read-only SQLite extraction with explicit schema consistency checks."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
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
        try:
            uri = Path(self.config.path).resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True)) as connection:
                connection.execute("PRAGMA query_only = ON")
                with closing(connection.cursor()) as cursor:
                    cursor.execute(self.config.query, self.config.parameters)
                    if cursor.description is None:
                        raise ExtractionError("Source query must return columns.")
                    names = [column[0] for column in cursor.description]
                    if len(names) != len(set(names)):
                        raise ExtractionError(
                            "Source query has duplicate column names."
                        )
                    yield self._batches(cursor, names, batch_size)
        except (sqlite3.Error, OSError, ValueError, pa.ArrowException):
            raise ExtractionError("SQLite extraction failed.") from None

    @staticmethod
    def _batches(
        cursor: sqlite3.Cursor, names: list[str], batch_size: int
    ) -> Iterator[pa.RecordBatch]:
        schema: pa.Schema | None = None
        while True:
            rows = cursor.fetchmany(batch_size)
            if not rows:
                if schema is None:
                    yield pa.RecordBatch.from_arrays(
                        [pa.nulls(0) for _ in names], names=names
                    )
                return
            arrays = [
                pa.array([row[index] for row in rows]) for index in range(len(names))
            ]
            batch = pa.RecordBatch.from_arrays(arrays, names=names)
            if schema is None:
                schema = batch.schema
            elif batch.schema != schema:
                raise ExtractionError("SQLite result schema changed between batches.")
            yield batch
