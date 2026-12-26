"""Helpers for drivers that stream Arrow data directly."""

from collections.abc import Iterator

import pyarrow as pa


def split_batches(
    reader: pa.RecordBatchReader, batch_size: int
) -> Iterator[pa.RecordBatch]:
    """Limit batch sizes, and yield one empty batch for an empty result."""
    empty = True
    for batch in reader:
        for offset in range(0, batch.num_rows, batch_size):
            empty = False
            yield batch.slice(offset, batch_size)
    if empty:
        yield pa.RecordBatch.from_pylist([], schema=reader.schema)
