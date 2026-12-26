"""ClickHouse extraction against a real server, using synthetic data only.

Set DATABRIDGE_TEST_CLICKHOUSE_HOST, _PORT, _USER and _PASSWORD to run these tests.
"""

import csv
import os
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from databridge.config import PipelineConfig
from databridge.engine.runner import run_pipeline
from databridge.exceptions import ExtractionError

_PREFIX = "DATABRIDGE_TEST_CLICKHOUSE_"

pytestmark = pytest.mark.skipif(
    f"{_PREFIX}HOST" not in os.environ, reason="No ClickHouse test server configured."
)


def _config(
    query: str, destination: dict[str, str], password: str | None = None
) -> PipelineConfig:
    return PipelineConfig.model_validate(
        {
            "version": 1,
            "pipeline": {"name": "clickhouse-live"},
            "source": {
                "type": "clickhouse",
                "host": os.environ[f"{_PREFIX}HOST"],
                "port": int(os.environ[f"{_PREFIX}PORT"]),
                "secure": False,
                "username": os.environ[f"{_PREFIX}USER"],
                "password": password or os.environ[f"{_PREFIX}PASSWORD"],
                "query": query,
            },
            "destination": destination,
            "execution": {"batch_size": 1000},
        }
    )


def _run(
    tmp_path: Path, query: str, *, password: str | None = None
) -> tuple[int, list[list[str]]]:
    target = tmp_path / "output.csv"
    result = run_pipeline(
        _config(query, {"type": "csv", "path": str(target)}, password)
    )
    with target.open(newline="") as stream:
        return result.rows_loaded, list(csv.reader(stream))


def test_rows(tmp_path: Path) -> None:
    loaded, rows = _run(
        tmp_path,
        "SELECT number AS id, concat('user_', toString(number)) AS name, "
        "number % 100 AS score FROM numbers(10000) ORDER BY id",
    )
    assert loaded == 10000
    assert rows[0] == ["id", "name", "score"]
    assert rows[1] == ["0", "user_0", "0"]
    assert rows[-1] == ["9999", "user_9999", "99"]


def test_empty_result(tmp_path: Path) -> None:
    loaded, rows = _run(tmp_path, "SELECT number AS id FROM numbers(0)")
    assert loaded == 0
    assert rows == [["id"]]


def test_datetime(tmp_path: Path) -> None:
    _, rows = _run(tmp_path, "SELECT toDateTime('2026-01-01 00:00:00', 'UTC') AS at;")
    assert rows == [["at"], ["2026-01-01 00:00:00Z"]]


def test_ambiguous_type(tmp_path: Path) -> None:
    with pytest.raises(ExtractionError, match="'address'.*toString"):
        _run(tmp_path, "SELECT toIPv4('192.0.2.1') AS address")
    _, rows = _run(tmp_path, "SELECT toString(toIPv4('192.0.2.1')) AS address")
    assert rows == [["address"], ["192.0.2.1"]]


def test_failure_during_streaming(tmp_path: Path) -> None:
    with pytest.raises(ExtractionError):
        _run(tmp_path, "SELECT throwIf(number = 3000000) AS x FROM numbers(5000000)")
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "query", ["SELEC 1", "CREATE TABLE denied (id Int8) ENGINE = Memory"]
)
def test_rejected_query(tmp_path: Path, query: str) -> None:
    with pytest.raises(ExtractionError, match="query failed"):
        _run(tmp_path, query)


def test_wrong_password(tmp_path: Path) -> None:
    with pytest.raises(ExtractionError, match="connection failed"):
        _run(tmp_path, "SELECT 1", password="incorrect")


def test_parquet_keeps_types(tmp_path: Path) -> None:
    target = tmp_path / "output.parquet"
    config = _config(
        "SELECT toDateTime('2026-01-01 00:00:00', 'UTC') AS at, [1, 2] AS tags, "
        "toUUID('00000000-0000-0000-0000-000000000001') AS id",
        {"type": "parquet", "path": str(target)},
    )
    assert run_pipeline(config).rows_loaded == 1
    row = pq.read_table(target).to_pylist()[0]
    assert row["at"] == datetime(2026, 1, 1, tzinfo=UTC)
    assert row["tags"] == [1, 2]
