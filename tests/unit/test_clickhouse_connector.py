"""ClickHouse adapter tests without a network or optional driver."""

from collections.abc import Iterator
from contextlib import contextmanager
from types import SimpleNamespace

import pyarrow as pa
import pytest
from pydantic import SecretStr

from databridge.config import ClickHouseSource
from databridge.connectors.databases import clickhouse
from databridge.exceptions import ConfigurationError


def _connector() -> clickhouse.ClickHouseConnector:
    return clickhouse.ClickHouseConnector(
        ClickHouseSource(
            type="clickhouse",
            host="localhost",
            username="reader",
            password=SecretStr("test"),
            query="SELECT 1",
        )
    )


def test_missing_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(name: str) -> None:
        raise ImportError(name)

    monkeypatch.setattr(clickhouse, "import_module", missing)
    with (
        pytest.raises(ConfigurationError, match="optional"),
        _connector().open_batches(2),
    ):
        pytest.fail("Driver should be required.")


def test_streaming_and_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[str] = []

    @contextmanager
    def stream(query: str) -> Iterator[Iterator[pa.Table]]:
        assert query == "SELECT 1"
        try:
            yield iter([pa.table({"id": [1, 2, 3]})])
        finally:
            events.append("stream closed")

    def get_client(**kwargs: object) -> SimpleNamespace:
        assert kwargs["verify"] is True
        assert kwargs["settings"] == {"readonly": 1}
        return SimpleNamespace(
            query_arrow_stream=stream, close=lambda: events.append("client closed")
        )

    def module(name: str) -> SimpleNamespace:
        if name.endswith(".exceptions"):
            return SimpleNamespace(ClickHouseError=RuntimeError)
        return SimpleNamespace(get_client=get_client)

    monkeypatch.setattr(clickhouse, "import_module", module)
    with _connector().open_batches(2) as batches:
        assert [batch.num_rows for batch in batches] == [2, 1]
    assert events == ["stream closed", "client closed"]
