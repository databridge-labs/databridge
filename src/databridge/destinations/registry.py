"""Registry of destination connectors."""

from databridge.config import CsvDestination
from databridge.destinations.base import DestinationConnector
from databridge.destinations.csv import CsvConnector
from databridge.registry import Registry


class DestinationRegistry(Registry[DestinationConnector]):
    kind = "Destination"


def default_destinations() -> DestinationRegistry:
    registry = DestinationRegistry()
    registry.register("csv", CsvDestination, CsvConnector)
    return registry
