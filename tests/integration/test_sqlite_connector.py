import sqlite3
from contextlib import closing
from pathlib import Path

import pyarrow as pa
import pytest

from databridge.config import SQLiteSource
from databridge.connectors.databases.sqlite import SQLiteConnector
from databridge.exceptions import ExtractionError


@pytest.fixture
def database(tmp_path: Path) -> Path:
    path = tmp_path / "source.db"
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE items (id INTEGER, name TEXT)")
        connection.executemany(
            "INSERT INTO items VALUES (?, ?)", [(1, "a"), (2, "b"), (3, "c")]
        )
        connection.commit()
    return path


def source(path: Path, query: str) -> SQLiteSource:
    return SQLiteSource(type="sqlite", path=str(path), query=query)


def test_batches(database: Path) -> None:
    config = source(database, "SELECT * FROM items WHERE id >= :minimum ORDER BY id")
    config.parameters = {"minimum": 1}
    with SQLiteConnector(config).open_batches(2) as stream:
        batches = list(stream)
    assert [batch.num_rows for batch in batches] == [2, 1]
    assert batches[0].to_pydict() == {"id": [1, 2], "name": ["a", "b"]}


def test_empty(database: Path) -> None:
    config = source(database, "SELECT * FROM items WHERE 0")
    with SQLiteConnector(config).open_batches(2) as stream:
        batch = next(stream)
        assert batch.num_rows == 0
        assert batch.schema.names == ["id", "name"]


def test_missing(tmp_path: Path) -> None:
    path = tmp_path / "missing.db"
    with (
        pytest.raises(ExtractionError),
        SQLiteConnector(source(path, "SELECT 1")).open_batches(2),
    ):
        pass
    assert not path.exists()


@pytest.mark.parametrize(
    "query", ["DELETE FROM items", "SELECT 1 AS x, 2 AS x", "SELECT invalid FROM items"]
)
def test_invalid_query(database: Path, query: str) -> None:
    with (
        pytest.raises(ExtractionError),
        SQLiteConnector(source(database, query)).open_batches(2) as stream,
    ):
        list(stream)


def test_schema_drift(database: Path) -> None:
    config = source(database, "SELECT CASE id WHEN 1 THEN 1 ELSE 'x' END FROM items")
    with (
        pytest.raises(ExtractionError),
        SQLiteConnector(config).open_batches(1) as stream,
    ):
        list(stream)


@pytest.mark.parametrize(
    "query, dtype, expected",
    [
        (
            "SELECT CASE id WHEN 1 THEN NULL ELSE id END AS x FROM items",
            "int64",
            [None, 2, 3],
        ),
        (
            "SELECT CASE id WHEN 3 THEN NULL ELSE id END AS x FROM items",
            "int64",
            [1, 2, None],
        ),
        (
            "SELECT CASE id WHEN 1 THEN id ELSE id + 0.5 END AS x FROM items",
            "float64",
            [1.0, 2.5, 3.5],
        ),
    ],
)
def test_declared_schema(
    database: Path, query: str, dtype: str, expected: list[object]
) -> None:
    config = SQLiteSource.model_validate(
        {
            "type": "sqlite",
            "path": str(database),
            "query": query,
            "schema": {"x": dtype},
        }
    )
    with SQLiteConnector(config).open_batches(1) as stream:
        batches = list(stream)
    assert all(
        batch.schema.field("x").type == pa.type_for_alias(dtype) for batch in batches
    )
    values = [value for batch in batches for value in batch.column(0).to_pylist()]
    assert values == expected


@pytest.mark.parametrize(
    "query, dtype",
    [
        ("SELECT 9007199254740993 AS x", "float64"),
        ("SELECT 1.5 AS x", "int64"),
        ("SELECT '1' AS x", "int64"),
    ],
)
def test_declared_schema_rejects_loss(database: Path, query: str, dtype: str) -> None:
    config = SQLiteSource.model_validate(
        {
            "type": "sqlite",
            "path": str(database),
            "query": query,
            "schema": {"x": dtype},
        }
    )
    with (
        pytest.raises(ExtractionError, match="declared column type"),
        SQLiteConnector(config).open_batches(1) as stream,
    ):
        list(stream)


def test_consumer_error_is_preserved(database: Path) -> None:
    error = ValueError("consumer failure")
    config = source(database, "SELECT * FROM items")
    with (
        pytest.raises(ValueError) as caught,
        SQLiteConnector(config).open_batches(2) as stream,
    ):
        next(stream)
        raise error
    assert caught.value is error


def test_inferred_schema_rejects_precision_loss(database: Path) -> None:
    config = source(database, "SELECT 9007199254740993 AS x UNION ALL SELECT 1.5")
    with (
        pytest.raises(ExtractionError, match="column type"),
        SQLiteConnector(config).open_batches(2) as stream,
    ):
        list(stream)


def test_schema_change_names_column_and_remedy(database: Path) -> None:
    query = "SELECT id, CASE id WHEN 1 THEN NULL ELSE id END AS late FROM items"
    with (
        pytest.raises(
            ExtractionError, match=r"'late' \(null to int64\).*source.schema"
        ),
        SQLiteConnector(source(database, query)).open_batches(1) as stream,
    ):
        list(stream)


def test_oversized_parameter(database: Path) -> None:
    config = source(database, "SELECT :value AS x")
    config.parameters = {"value": 2**70}
    with (
        pytest.raises(ExtractionError),
        SQLiteConnector(config).open_batches(1),
    ):
        pytest.fail("Parameter should be rejected.")
