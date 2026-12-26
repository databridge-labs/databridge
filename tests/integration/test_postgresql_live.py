"""PostgreSQL extraction against a real server, using synthetic data only.

Set DATABRIDGE_TEST_POSTGRESQL_HOST, _PORT, _USER, _PASSWORD and _DATABASE to run
these tests.
"""

import os
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from databridge.config import PipelineConfig
from databridge.engine.runner import run_pipeline
from databridge.exceptions import ExtractionError

_PREFIX = "DATABRIDGE_TEST_POSTGRESQL_"

pytestmark = pytest.mark.skipif(
    f"{_PREFIX}HOST" not in os.environ, reason="No PostgreSQL test server configured."
)


def _run(tmp_path: Path, query: str, **options: str) -> pa.Table:
    target = tmp_path / "output.parquet"
    config = PipelineConfig.model_validate(
        {
            "version": 1,
            "pipeline": {"name": "postgresql-live"},
            "source": {
                "type": "postgresql",
                "host": os.environ[f"{_PREFIX}HOST"],
                "port": int(os.environ[f"{_PREFIX}PORT"]),
                "username": os.environ[f"{_PREFIX}USER"],
                "password": os.environ[f"{_PREFIX}PASSWORD"],
                "database": os.environ[f"{_PREFIX}DATABASE"],
                "sslmode": "disable",
                "query": query,
                **options,
            },
            "destination": {"type": "parquet", "path": str(target)},
            "execution": {"batch_size": 1000},
        }
    )
    result = run_pipeline(config)
    table = pq.read_table(target)
    assert table.num_rows == result.rows_loaded
    return table


def test_rows(tmp_path: Path) -> None:
    table = _run(
        tmp_path,
        "SELECT id, 'user_' || id AS name FROM generate_series(1, 10000) AS id "
        "ORDER BY id",
    )
    assert table.column("id").to_pylist() == list(range(1, 10001))
    assert table.column("name")[-1].as_py() == "user_10000"


def test_types(tmp_path: Path) -> None:
    table = _run(
        tmp_path,
        """SELECT 1::bigint AS big, 1.5::float8 AS real, true AS flag, ''::text AS txt,
        '\\xff00'::bytea AS raw, date '2026-01-01' AS day,
        timestamp '2026-01-01 01:02:03.5' AS local,
        timestamptz '2026-01-01 05:30+05:30' AS instant,
        1.250::numeric AS exact,
        '{"a": 1}'::jsonb AS doc, array[1, 2] AS tags, NULL::int AS missing
        UNION ALL SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
        NULL, NULL, NULL""",
    )
    first, second = table.to_pylist()
    assert first == {
        "big": 1,
        "real": 1.5,
        "flag": True,
        "txt": "",
        "raw": b"\xff\x00",
        "day": date(2026, 1, 1),
        "local": datetime(2026, 1, 1, 1, 2, 3, 500000),
        "instant": datetime(2026, 1, 1, tzinfo=UTC),
        "exact": "1.250",
        "doc": '{"a": 1}',
        "tags": [1, 2],
        "missing": None,
    }
    assert set(second.values()) == {None}


@pytest.mark.parametrize(
    "declared, expected",
    [
        ("numeric(10, 2)", pa.decimal128(10, 2)),
        ("numeric(50, 3)", pa.decimal256(50, 3)),
        ("numeric(3, -2)", pa.string()),
    ],
)
def test_numeric(tmp_path: Path, declared: str, expected: pa.DataType) -> None:
    table = _run(tmp_path, f"SELECT (-1200.5)::{declared} AS amount")
    assert table.schema.field("amount").type == expected
    if expected != pa.string():
        assert table.column("amount")[0].as_py() == Decimal("-1200.5")


def test_empty_result(tmp_path: Path) -> None:
    table = _run(tmp_path, "SELECT 1::numeric(5, 2) AS amount WHERE false")
    assert table.num_rows == 0
    assert table.schema.field("amount").type == pa.decimal128(5, 2)


@pytest.mark.parametrize(
    "expression",
    ["'1'::money", "1::oid", "'192.0.2.1'::inet", "array[1.5]", "array['1'::money]"],
)
def test_ambiguous_types_are_rejected(tmp_path: Path, expression: str) -> None:
    with pytest.raises(ExtractionError, match="'value'.*::text"):
        _run(tmp_path, f"SELECT {expression} AS value")
    assert _run(tmp_path, f"SELECT ({expression})::text AS value").num_rows == 1


@pytest.mark.parametrize(
    "expression",
    [
        "'infinity'::date",
        "'-infinity'::timestamp",
        "'infinity'::timestamptz",
        "array['infinity'::date]",
        "'NaN'::numeric(5, 2)",
    ],
)
def test_unrepresentable_values_are_rejected(tmp_path: Path, expression: str) -> None:
    with pytest.raises(ExtractionError, match="'value' contains"):
        _run(tmp_path, f"SELECT {expression} AS value")
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("query", ["SELECT 1 AS id;\n", "SELECT 1 AS id -- comment"])
def test_query_endings(tmp_path: Path, query: str) -> None:
    assert _run(tmp_path, query).to_pylist() == [{"id": 1}]


@pytest.mark.parametrize(
    "query", ["SELEC 1", "CREATE TABLE denied (id int)", "SELECT 1; SELECT 2"]
)
def test_rejected_query(tmp_path: Path, query: str) -> None:
    with pytest.raises(ExtractionError):
        _run(tmp_path, query)


def test_failure_during_streaming(tmp_path: Path) -> None:
    with pytest.raises(ExtractionError, match="^PostgreSQL streaming failed.$"):
        _run(tmp_path, "SELECT 1 / (900000 - g) AS x FROM generate_series(1, 999999) g")
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "options", [{"password": "in'corr\\ect"}, {"sslmode": "verify-full"}]
)
def test_failed_connection(tmp_path: Path, options: dict[str, str]) -> None:
    with pytest.raises(ExtractionError, match="^PostgreSQL connection failed.$"):
        _run(tmp_path, "SELECT 1", **options)
