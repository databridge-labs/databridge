from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path

import pyarrow as pa
import pytest

from databridge.config import (
    CsvDestination,
    DestinationConfig,
    PipelineConfig,
    SQLiteSource,
)
from databridge.connectors.base import SourceConnector
from databridge.connectors.registry import ConnectorRegistry
from databridge.destinations.base import DestinationConnector
from databridge.destinations.csv import CsvConnector
from databridge.destinations.registry import DestinationRegistry, default_destinations
from databridge.engine.runner import run_pipeline
from databridge.exceptions import ConfigurationError


def test_default_destinations() -> None:
    config = CsvDestination(type="csv", path="output.csv")
    assert isinstance(default_destinations().create(config), CsvConnector)


def test_unregistered_destination() -> None:
    config = CsvDestination(type="csv", path="output.csv")
    with pytest.raises(ConfigurationError, match="Destination connector is not"):
        DestinationRegistry().create(config)


def test_mismatched_destination() -> None:
    with pytest.raises(ConfigurationError, match="type does not match"):
        default_destinations().create(DestinationConfig(type="csv"))


def test_runner_publishes_after_source_closes(tmp_path: Path) -> None:
    events: list[str] = []

    class Source(SourceConnector):
        def __init__(self, config: SQLiteSource) -> None: ...

        @contextmanager
        def open_batches(self, batch_size: int) -> Iterator[Iterator[pa.RecordBatch]]:
            yield iter([pa.record_batch({"id": [1, 2]})])
            events.append("source closed")

    class Destination(DestinationConnector):
        def __init__(self, config: CsvDestination) -> None: ...

        @contextmanager
        def stage(self, batches: Iterable[pa.RecordBatch]) -> Iterator[int]:
            rows = sum(batch.num_rows for batch in batches)
            events.append("staged")
            yield rows
            events.append("published")

    sources = ConnectorRegistry()
    sources.register("sqlite", SQLiteSource, Source)
    destinations = DestinationRegistry()
    destinations.register("csv", CsvDestination, Destination)
    config = PipelineConfig.model_validate(
        {
            "version": 1,
            "pipeline": {"name": "test"},
            "source": {"type": "sqlite", "path": "unused.db", "query": "SELECT 1"},
            "destination": {"type": "csv", "path": str(tmp_path / "unused.csv")},
        }
    )
    assert run_pipeline(config, sources, destinations).rows_loaded == 2
    assert events == ["staged", "source closed", "published"]
