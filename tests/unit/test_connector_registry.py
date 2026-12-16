import pytest

from databridge.config import SourceConfig, SQLiteSource
from databridge.connectors.databases.sqlite import SQLiteConnector
from databridge.connectors.registry import ConnectorRegistry, default_registry
from databridge.exceptions import ConfigurationError


def test_default_registry() -> None:
    config = SQLiteSource(type="sqlite", path="test.db", query="SELECT 1")
    assert isinstance(default_registry().create(config), SQLiteConnector)


def test_duplicate_registration() -> None:
    registry = default_registry()
    with pytest.raises(ConfigurationError):
        registry.register("sqlite", SQLiteSource, SQLiteConnector)


def test_unregistered() -> None:
    config = SQLiteSource(type="sqlite", path="test.db", query="SELECT 1")
    with pytest.raises(ConfigurationError):
        ConnectorRegistry().create(config)


def test_mismatched_config() -> None:
    with pytest.raises(ConfigurationError, match="type does not match"):
        default_registry().create(SourceConfig(type="sqlite"))


def test_custom_registration() -> None:
    registry = ConnectorRegistry()
    registry.register(
        "custom",
        SourceConfig,
        lambda _: SQLiteConnector(
            SQLiteSource(type="sqlite", path="test.db", query="SELECT 1")
        ),
    )
    assert isinstance(registry.create(SourceConfig(type="custom")), SQLiteConnector)
