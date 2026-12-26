"""ClickHouse adapter tests without a network or optional driver.

The fake client serves real Arrow IPC bytes, the format the driver streams.
"""

import io
from types import SimpleNamespace

import pyarrow as pa
import pytest
from pydantic import SecretStr

from databridge.config import ClickHouseSource
from databridge.connectors.databases import clickhouse
from databridge.exceptions import ConfigurationError, ExtractionError


class DriverError(Exception):
    pass


class TransportError(Exception):
    pass


class BrokenStream(io.BytesIO):
    """Fail part-way through, as urllib3 does when a server aborts a query."""

    def read(self, size: int | None = -1) -> bytes:
        data = super().read(size)
        if not data:
            raise TransportError("secret detail")
        return data


def _connector(query: str = "SELECT 1") -> clickhouse.ClickHouseConnector:
    return clickhouse.ClickHouseConnector(
        ClickHouseSource(
            type="clickhouse",
            host="localhost",
            username="reader",
            password=SecretStr("test"),
            query=query,
        )
    )


def _ipc(table: pa.Table, *, finish: bool = True) -> bytes:
    sink = pa.BufferOutputStream()
    writer = pa.ipc.new_stream(sink, table.schema)
    writer.write_table(table)
    if finish:
        writer.close()
    return bytes(sink.getvalue())


def _install(
    monkeypatch: pytest.MonkeyPatch,
    response: io.BytesIO,
    types: dict[str, str],
) -> SimpleNamespace:
    calls = SimpleNamespace(closed=False, described="", streamed="")

    def query(statement: str) -> SimpleNamespace:
        calls.described = statement
        return SimpleNamespace(result_rows=[(n, t, "") for n, t in types.items()])

    def raw_stream(query: str, settings: object, fmt: str) -> io.BytesIO:
        assert fmt == "ArrowStream"
        calls.streamed = query
        return response

    def close() -> None:
        calls.closed = True

    def get_client(**kwargs: object) -> SimpleNamespace:
        assert kwargs["verify"] is True
        assert kwargs["settings"] == {"readonly": 1}
        return SimpleNamespace(query=query, raw_stream=raw_stream, close=close)

    modules = {
        "clickhouse_connect": SimpleNamespace(get_client=get_client),
        "clickhouse_connect.driver.exceptions": SimpleNamespace(
            ClickHouseError=DriverError
        ),
        "urllib3.exceptions": SimpleNamespace(HTTPError=TransportError),
    }
    monkeypatch.setattr(clickhouse, "import_module", modules.__getitem__)
    return calls


def test_missing_driver(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(name: str) -> None:
        raise ImportError(name)

    monkeypatch.setattr(clickhouse, "import_module", missing)
    with (
        pytest.raises(ConfigurationError, match="'clickhouse' extra"),
        _connector().open_batches(2),
    ):
        pytest.fail("Driver should be required.")


def test_streaming_and_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    response = io.BytesIO(_ipc(pa.table({"id": [1, 2, 3]})))
    calls = _install(monkeypatch, response, {"id": "Int64"})
    with _connector().open_batches(2) as batches:
        assert [batch.num_rows for batch in batches] == [2, 1]
    assert response.closed
    assert calls.closed


def test_empty_result_keeps_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    empty = pa.table({"id": pa.array([], pa.int64())})
    _install(monkeypatch, io.BytesIO(_ipc(empty)), {"id": "Int64"})
    with _connector().open_batches(2) as stream:
        batches = list(stream)
    assert [batch.num_rows for batch in batches] == [0]
    assert batches[0].schema == empty.schema


def test_interrupted_stream_is_sanitized(monkeypatch: pytest.MonkeyPatch) -> None:
    data = _ipc(pa.table({"id": [1]}), finish=False)
    calls = _install(monkeypatch, BrokenStream(data), {"id": "Int64"})
    with (
        pytest.raises(ExtractionError, match="^ClickHouse streaming failed.$"),
        _connector().open_batches(2) as stream,
    ):
        list(stream)
    assert calls.closed


def test_datetimes_are_restored(monkeypatch: pytest.MonkeyPatch) -> None:
    epoch = pa.array([1767225600, None], pa.uint32())
    _install(
        monkeypatch,
        io.BytesIO(_ipc(pa.table({"a": epoch, "b": epoch}))),
        {"a": "Nullable(DateTime)", "b": "Nullable(DateTime('Asia/Kolkata'))"},
    )
    with _connector().open_batches(5) as stream:
        batch = next(stream)
    assert batch.schema.types == [
        pa.timestamp("s", tz="UTC"),
        pa.timestamp("s", tz="Asia/Kolkata"),
    ]
    assert batch.column(0).cast(pa.int64()).to_pylist() == [1767225600, None]


@pytest.mark.parametrize(
    "declared",
    [
        "Enum8('a' = 1)",
        "Nullable(IPv4)",
        "IPv6",
        "Array(DateTime)",
        "Map(String, DateTime('UTC'))",
        "UInt256",
    ],
)
def test_ambiguous_types_are_rejected(
    monkeypatch: pytest.MonkeyPatch, declared: str
) -> None:
    calls = _install(monkeypatch, io.BytesIO(), {"status": declared})
    with (
        pytest.raises(ExtractionError, match="'status'.*toString"),
        _connector().open_batches(2),
    ):
        pytest.fail("Type should be rejected.")
    assert calls.closed


def test_trailing_semicolon(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _install(
        monkeypatch, io.BytesIO(_ipc(pa.table({"id": [1]}))), {"id": "Int64"}
    )
    with _connector("SELECT 1 AS id; \n").open_batches(2) as stream:
        list(stream)
    assert calls.described == "DESCRIBE TABLE (\nSELECT 1 AS id\n)"
    assert calls.streamed == "SELECT 1 AS id"
