"""Streaming schema and completeness validation."""

from collections.abc import Iterable, Iterator

import pyarrow as pa

from databridge.config import QualityConfig
from databridge.quality.completeness import QualityError, check_completeness


def validate_batches(
    batches: Iterable[pa.RecordBatch], config: QualityConfig
) -> Iterator[pa.RecordBatch]:
    """Yield unchanged batches only after validation; fail on the first violation.

    Consumers must stage output until the entire iterator completes successfully.
    """
    schema: pa.Schema | None = None
    for batch in batches:
        if schema is None:
            schema = batch.schema
        elif not schema.equals(batch.schema, check_metadata=True):
            raise QualityError("Batch schema changed during execution.")
        if len(set(batch.schema.names)) != len(batch.schema.names):
            raise QualityError("Duplicate batch column names.")
        if config.required_columns:
            result = check_completeness(
                batch,
                config.required_columns,
                native=config.backend == "native",
            )
            if not result.passed:
                raise QualityError("Required columns contain null values.")
        yield batch
    if schema is None:
        raise QualityError("Source did not provide a batch schema.")
