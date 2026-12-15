"""Explicit registry for source connector factories."""

from collections.abc import Callable

from databridge.config import SQLiteSource
from databridge.connectors.base import SourceConnector
from databridge.connectors.databases.sqlite import SQLiteConnector
from databridge.exceptions import ConfigurationError

type SourceFactory = Callable[[SQLiteSource], SourceConnector]


class ConnectorRegistry:
    def __init__(self) -> None:
        self._factories: dict[str, SourceFactory] = {}

    def register(self, name: str, factory: SourceFactory) -> None:
        if name in self._factories:
            raise ConfigurationError("Connector is already registered.")
        self._factories[name] = factory

    def create(self, config: SQLiteSource) -> SourceConnector:
        factory = self._factories.get(config.type)
        if factory is None:
            raise ConfigurationError("Source connector is not registered.")
        return factory(config)


def default_registry() -> ConnectorRegistry:
    registry = ConnectorRegistry()
    registry.register("sqlite", SQLiteConnector)
    return registry
