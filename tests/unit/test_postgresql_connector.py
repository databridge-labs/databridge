"""PostgreSQL adapter tests without a network or optional driver."""

from types import SimpleNamespace

import pyarrow as pa
import pytest

from databridge.config import PostgreSQLSource
from databridge.connectors.databases import postgresql
from databridge.exceptions import ConfigurationError, ExtractionError


class DriverError(Exception):
    pass


def _source(**options: object) -> PostgreSQLSource:
    return PostgreSQLSource.model_validate(
        {
            "type": "postgresql",
            "host": "localhost",
            "username": "reader",
            "password": "it's\\secret",
            "database": "shop",
            "query": "SELECT 1;",
            **options,
        }
    )


def _install(
    monkeypatch: pytest.MonkeyPatch, table: pa.Table, events: list[str]
) -> None:
    cursor = SimpleNamespace(
        execute=events.append,
        fetch_record_batch=lambda: table.to_reader(),
        close=lambda: events.append("cursor closed"),
    )
    connection = SimpleNamespace(
        cursor=lambda: cursor, close=lambda: events.append("connection closed")
    )
    driver = SimpleNamespace(connect=lambda _: connection, Error=DriverError)
    monkeypatch.setattr(postgresql, "import_module", lambda _: driver)


def test_missing_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(name: str) -> None:
        raise ImportError(name)

    monkeypatch.setattr(postgresql, "import_module", missing)
    with (
        pytest.raises(ConfigurationError, match="'postgresql' extra"),
        postgresql.PostgreSQLConnector(_source()).open_batches(2),
    ):
        pytest.fail("Driver should be required.")


def test_read_only_streaming_and_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[str] = []
    _install(monkeypatch, pa.table({"id": [1, 2, 3]}), events)
    with postgresql.PostgreSQLConnector(_source()).open_batches(2) as batches:
        assert [batch.num_rows for batch in batches] == [2, 1]
    assert events == [
        "SET TRANSACTION READ ONLY",
        "SELECT 1\n",
        "cursor closed",
        "connection closed",
    ]


def test_connection_failure_hides_details(monkeypatch: pytest.MonkeyPatch) -> None:
    def connect(_: str) -> None:
        raise DriverError("password secret")

    driver = SimpleNamespace(connect=connect, Error=DriverError)
    monkeypatch.setattr(postgresql, "import_module", lambda _: driver)
    with (
        pytest.raises(ExtractionError, match="^PostgreSQL connection failed.$"),
        postgresql.PostgreSQLConnector(_source()).open_batches(2),
    ):
        pytest.fail("Connection should fail.")


def test_tls_is_verified_by_default() -> None:
    info = postgresql._conninfo(_source())
    assert "sslmode='verify-full'" in info
    assert "sslrootcert='system'" in info
    assert "password='it\\'s\\\\secret'" in info
    custom = postgresql._conninfo(_source(sslrootcert="/etc/ca.pem"))
    assert "sslrootcert='/etc/ca.pem'" in custom
    assert "sslrootcert" not in postgresql._conninfo(_source(sslmode="require"))


def test_password_is_hidden() -> None:
    assert "secret" not in repr(_source())
