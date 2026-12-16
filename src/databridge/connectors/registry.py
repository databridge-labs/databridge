"""Type-checked registry for source connector factories."""

from collections.abc import Callable

from databridge.config import ClickHouseSource, SourceConfig, SQLiteSource
from databridge.connectors.base import SourceConnector
from databridge.connectors.databases.clickhouse import ClickHouseConnector
from databridge.connectors.databases.sqlite import SQLiteConnector
from databridge.exceptions import ConfigurationError

type SourceFactory = Callable[[SourceConfig], SourceConnector]


class ConnectorRegistry:
    def __init__(self) -> None:
        self._factories: dict[str, SourceFactory] = {}

    def register[T: SourceConfig](
        self, name: str, config_type: type[T], factory: Callable[[T], SourceConnector]
    ) -> None:
        if name in self._factories:
            raise ConfigurationError("Connector is already registered.")

        def checked(config: SourceConfig) -> SourceConnector:
            if not isinstance(config, config_type):
                raise ConfigurationError("Source configuration type does not match.")
            return factory(config)

        self._factories[name] = checked

    def create(self, config: SourceConfig) -> SourceConnector:
        factory = self._factories.get(config.type)
        if factory is None:
            raise ConfigurationError("Source connector is not registered.")
        return factory(config)


def default_registry() -> ConnectorRegistry:
    registry = ConnectorRegistry()
    registry.register("sqlite", SQLiteSource, SQLiteConnector)
    registry.register("clickhouse", ClickHouseSource, ClickHouseConnector)
    return registry
