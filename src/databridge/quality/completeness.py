"""Batch completeness validation using PyArrow."""

from collections.abc import Sequence
from dataclasses import dataclass

import pyarrow as pa

from databridge.exceptions import DataBridgeError


class QualityError(DataBridgeError):
    """A quality check could not be completed or failed."""


@dataclass(frozen=True)
class CompletenessResult:
    rows: int
    null_counts: dict[str, int]

    @property
    def passed(self) -> bool:
        return all(count == 0 for count in self.null_counts.values())


def check_completeness(
    batch: pa.RecordBatch,
    required_columns: Sequence[str],
) -> CompletenessResult:
    """Check required columns without changing the batch."""
    names = batch.schema.names
    if len(set(names)) != len(names):
        raise QualityError("Duplicate batch column names.")
    if len(set(required_columns)) != len(required_columns):
        raise QualityError("Duplicate required column names.")
    if any(name not in names for name in required_columns):
        raise QualityError("Required column is missing.")

    counts = [column.null_count for column in batch.columns]

    if len(counts) != len(names) or any(
        type(count) is not int or not 0 <= count <= batch.num_rows for count in counts
    ):
        raise QualityError("Invalid completeness result.")
    return CompletenessResult(
        rows=batch.num_rows,
        null_counts={name: counts[names.index(name)] for name in required_columns},
    )
