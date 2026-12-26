"""Execute a complete streaming pipeline."""

from contextlib import ExitStack
from dataclasses import dataclass
from time import perf_counter

from databridge.config import PipelineConfig
from databridge.connectors.registry import ConnectorRegistry
from databridge.destinations.registry import DestinationRegistry, default_destinations
from databridge.engine.extractor import extract
from databridge.engine.paths import validate_paths
from databridge.engine.transformer import transform_batches
from databridge.engine.validator import validate_batches


@dataclass(frozen=True)
class PipelineResult:
    """Metrics for a successfully published pipeline."""

    rows_loaded: int
    duration_seconds: float


def run_pipeline(
    config: PipelineConfig,
    registry: ConnectorRegistry | None = None,
    destinations: DestinationRegistry | None = None,
) -> PipelineResult:
    """Stream batches and publish only after successful source closure."""
    started = perf_counter()
    validate_paths(config)
    connector = (destinations or default_destinations()).create(config.destination)
    with ExitStack() as destination, extract(config, registry) as batches:
        transformed = transform_batches(batches, config.transformations)
        validated = validate_batches(transformed, config.quality)
        rows = destination.enter_context(connector.stage(validated))
    return PipelineResult(rows_loaded=rows, duration_seconds=perf_counter() - started)
