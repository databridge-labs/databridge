"""Manage extraction lifecycle independently of destinations."""

from collections.abc import Iterator
from contextlib import contextmanager

import pyarrow as pa

from databridge.config import PipelineConfig
from databridge.connectors.registry import ConnectorRegistry, default_registry
from databridge.monitoring.logger import extraction_event


@contextmanager
def extract(
    config: PipelineConfig, registry: ConnectorRegistry | None = None
) -> Iterator[Iterator[pa.RecordBatch]]:
    connector = (registry or default_registry()).create(config.source)
    rows = 0
    batches = 0
    exhausted = False

    def counted(stream: Iterator[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        nonlocal rows, batches, exhausted
        for batch in stream:
            rows += batch.num_rows
            batches += 1
            yield batch
        exhausted = True

    extraction_event("started", rows, batches)
    try:
        with connector.open_batches(config.execution.batch_size) as stream:
            yield counted(stream)
    except Exception:
        extraction_event("failed", rows, batches)
        raise
    else:
        extraction_event("completed" if exhausted else "closed", rows, batches)
