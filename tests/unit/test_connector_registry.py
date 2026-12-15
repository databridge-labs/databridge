import pytest

from databridge.config import SQLiteSource
from databridge.connectors.databases.sqlite import SQLiteConnector
from databridge.connectors.registry import ConnectorRegistry, default_registry
from databridge.exceptions import ConfigurationError


def test_default_registry() -> None:
    config = SQLiteSource(type="sqlite", path="test.db", query="SELECT 1")
    assert isinstance(default_registry().create(config), SQLiteConnector)


def test_duplicate_registration() -> None:
    registry = default_registry()
    with pytest.raises(ConfigurationError):
        registry.register("sqlite", SQLiteConnector)


def test_unregistered() -> None:
    config = SQLiteSource(type="sqlite", path="test.db", query="SELECT 1")
    with pytest.raises(ConfigurationError):
        ConnectorRegistry().create(config)
