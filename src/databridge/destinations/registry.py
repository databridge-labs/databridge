"""Registry of destination connectors."""

from databridge.config import CsvDestination, ParquetDestination
from databridge.destinations.base import DestinationConnector
from databridge.destinations.csv import CsvConnector
from databridge.destinations.parquet import ParquetConnector
from databridge.registry import Registry


class DestinationRegistry(Registry[DestinationConnector]):
    kind = "Destination"


def default_destinations() -> DestinationRegistry:
    registry = DestinationRegistry()
    registry.register("csv", CsvDestination, CsvConnector)
    registry.register("parquet", ParquetDestination, ParquetConnector)
    return registry
