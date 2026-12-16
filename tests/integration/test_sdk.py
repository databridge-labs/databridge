"""Public SDK integration tests."""

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
import yaml

from databridge import DataBridgeError, Pipeline, PipelineResult


def test_public_pipeline_from_yaml(tmp_path: Path) -> None:
    source = tmp_path / "source.db"
    target = tmp_path / "output.csv"
    definition = tmp_path / "pipeline.yaml"
    with closing(sqlite3.connect(source)) as connection:
        connection.execute("CREATE TABLE records (id INTEGER)")
        connection.execute("INSERT INTO records VALUES (1)")
        connection.commit()
    definition.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "pipeline": {"name": "sdk-test"},
                "source": {
                    "type": "sqlite",
                    "path": str(source),
                    "query": "SELECT id FROM records",
                },
                "destination": {
                    "type": "csv",
                    "path": str(target),
                    "mode": "overwrite",
                },
            }
        ),
        encoding="utf-8",
    )
    pipeline = Pipeline.from_yaml(definition)
    result = pipeline.run()
    assert isinstance(result, PipelineResult)
    assert result.rows_loaded == 1
    assert target.read_text().splitlines() == ['"id"', "1"]
    assert pipeline.run().rows_loaded == 1


def test_public_pipeline_invalid_yaml(tmp_path: Path) -> None:
    with pytest.raises(DataBridgeError):
        Pipeline.from_yaml(tmp_path / "missing.yaml")
