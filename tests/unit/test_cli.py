import sqlite3
from contextlib import closing
from pathlib import Path

import yaml

from typer.testing import CliRunner

from databridge import __version__
from databridge.cli import app


def test_version() -> None:
    result = CliRunner().invoke(app, ["version"])
    assert result.exit_code == 0
    assert result.stdout.strip() == __version__


def test_help() -> None:
    result = CliRunner().invoke(app, ["--help"])
    assert result.exit_code == 0
    assert "version" in result.stdout


def test_run_pipeline(tmp_path: Path) -> None:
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
                "pipeline": {"name": "cli-test"},
                "source": {
                    "type": "sqlite",
                    "path": str(source),
                    "query": "SELECT id FROM records",
                },
                "destination": {"type": "csv", "path": str(target)},
            }
        ),
        encoding="utf-8",
    )
    result = CliRunner().invoke(app, ["run", str(definition)])
    assert result.exit_code == 0
    assert "Rows loaded: 1" in result.stdout
    assert target.read_text().splitlines() == ['"id"', "1"]

    result = CliRunner().invoke(app, ["run", str(definition)])
    assert result.exit_code == 1
    assert "Destination already exists." in result.stderr


def test_run_invalid_config(tmp_path: Path) -> None:
    result = CliRunner().invoke(app, ["run", str(tmp_path / "missing.yaml")])
    assert result.exit_code == 2
    assert "Unable to read a valid YAML configuration." in result.stderr
