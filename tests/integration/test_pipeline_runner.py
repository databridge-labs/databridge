"""End-to-end SQLite to CSV pipeline execution."""

import csv
import sqlite3
from contextlib import closing
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from databridge.config import ParquetDestination, PipelineConfig
from databridge.engine.runner import run_pipeline
from databridge.quality.completeness import QualityError


def _config(tmp_path: Path) -> PipelineConfig:
    source = tmp_path / "source.db"
    with closing(sqlite3.connect(source)) as connection:
        connection.execute("CREATE TABLE customers (id INTEGER, name TEXT)")
        connection.executemany(
            "INSERT INTO customers VALUES (?, ?)", [(1, "Alice"), (2, None)]
        )
        connection.commit()
    return PipelineConfig.model_validate(
        {
            "version": 1,
            "pipeline": {"name": "test"},
            "source": {
                "type": "sqlite",
                "path": str(source),
                "query": "SELECT id, name FROM customers ORDER BY id",
                "schema": {"id": "int64", "name": "string"},
            },
            "destination": {
                "type": "csv",
                "path": str(tmp_path / "output.csv"),
                "mode": "overwrite",
            },
            "execution": {"batch_size": 1},
            "transformations": {"rename": {"id": "customer_id"}},
            "quality": {"required_columns": ["customer_id"]},
        }
    )


def test_run_pipeline(tmp_path: Path) -> None:
    config = _config(tmp_path)
    result = run_pipeline(config)
    assert result.rows_loaded == 2
    assert result.duration_seconds >= 0
    with Path(config.destination.path).open(newline="") as stream:
        assert list(csv.reader(stream)) == [
            ["customer_id", "name"],
            ["1", "Alice"],
            ["2", ""],
        ]


def test_run_pipeline_late_quality_failure(tmp_path: Path) -> None:
    config = _config(tmp_path)
    config.quality.required_columns.append("name")
    target = Path(config.destination.path)
    target.write_text("original")
    with pytest.raises(QualityError):
        run_pipeline(config)
    assert target.read_text() == "original"
    assert not list(tmp_path.glob(".databridge-*"))


def test_run_pipeline_to_parquet(tmp_path: Path) -> None:
    config = _config(tmp_path)
    target = tmp_path / "output.parquet"
    config.destination = ParquetDestination(type="parquet", path=str(target))
    assert run_pipeline(config).rows_loaded == 2
    assert pq.read_table(target).to_pylist() == [
        {"customer_id": 1, "name": "Alice"},
        {"customer_id": 2, "name": None},
    ]
