"""Streaming CSV output with atomic publication."""

from collections.abc import Iterable
from contextlib import AbstractContextManager

import pyarrow as pa
from pyarrow import csv

from databridge.config import CsvDestination
from databridge.destinations.base import DestinationConnector, DestinationError
from databridge.destinations.files import stage_file

__all__ = ["CsvConnector", "DestinationError", "stage_csv", "write_csv"]


class CsvConnector(DestinationConnector):
    def __init__(self, config: CsvDestination) -> None:
        self._config = config

    def stage(self, batches: Iterable[pa.RecordBatch]) -> AbstractContextManager[int]:
        return stage_csv(batches, self._config)


def stage_csv(
    batches: Iterable[pa.RecordBatch], config: CsvDestination
) -> AbstractContextManager[int]:
    """Stage CSV and publish only on successful context exit."""
    return stage_file(batches, config, "CSV", csv.CSVWriter)


def write_csv(batches: Iterable[pa.RecordBatch], config: CsvDestination) -> int:
    """Stage and publish CSV in one operation."""
    with stage_csv(batches, config) as rows:
        return rows
