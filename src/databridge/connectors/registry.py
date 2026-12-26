"""Registry of source connectors."""

from databridge.config import ClickHouseSource, PostgreSQLSource, SQLiteSource
from databridge.connectors.base import SourceConnector
from databridge.connectors.databases.clickhouse import ClickHouseConnector
from databridge.connectors.databases.postgresql import PostgreSQLConnector
from databridge.connectors.databases.sqlite import SQLiteConnector
from databridge.registry import Registry


class ConnectorRegistry(Registry[SourceConnector]):
    kind = "Source"


def default_registry() -> ConnectorRegistry:
    registry = ConnectorRegistry()
    registry.register("sqlite", SQLiteSource, SQLiteConnector)
    registry.register("clickhouse", ClickHouseSource, ClickHouseConnector)
    registry.register("postgresql", PostgreSQLSource, PostgreSQLConnector)
    return registry
