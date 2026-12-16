from pathlib import Path

import pytest
from typer.testing import CliRunner

from databridge.cli import app
from databridge.config import ClickHouseSource, SQLiteSource, load_config
from databridge.exceptions import ConfigurationError

VALID = """version: 1
pipeline:
  name: example
source:
  type: sqlite
  path: input.db
  query: SELECT 1
destination:
  type: csv
  path: output.csv
"""


def test_valid_config(tmp_path: Path) -> None:
    path = tmp_path / "pipeline.yaml"
    path.write_text(VALID)
    config = load_config(path)
    assert config.execution.batch_size == 50_000
    assert config.destination.mode == "error"
    assert CliRunner().invoke(app, ["validate", str(path)]).exit_code == 0


@pytest.mark.parametrize(
    "content",
    [
        VALID + "version: 1\n",
        VALID + "unknown: true\n",
        VALID.replace("version: 1", "version: 2"),
        VALID.replace("input.db", "${MISSING_DATABRIDGE_TEST}"),
        VALID + "execution: {batch_size: 0}\n",
        "!!python/object:builtins.object {}",
        "broken: [",
    ],
)
def test_invalid_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, content: str
) -> None:
    monkeypatch.delenv("MISSING_DATABRIDGE_TEST", raising=False)
    path = tmp_path / "pipeline.yaml"
    path.write_text(content)
    with pytest.raises(ConfigurationError):
        load_config(path)
    assert CliRunner().invoke(app, ["validate", str(path)]).exit_code == 2


def test_environment_resolution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DB_PATH", "private.db")
    path = tmp_path / "pipeline.yaml"
    path.write_text(VALID.replace("input.db", "${DB_PATH}"))
    source = load_config(path).source
    assert isinstance(source, SQLiteSource)
    assert source.path == "private.db"


def test_missing_file(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError):
        load_config(tmp_path / "missing.yaml")


def test_clickhouse_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DB_PASSWORD", "test-secret")
    path = tmp_path / "pipeline.yaml"
    path.write_text(
        VALID.replace(
            "type: sqlite\n  path: input.db",
            "type: clickhouse\n  host: localhost\n  username: reader\n"
            "  password: ${DB_PASSWORD}",
        )
    )
    source = load_config(path).source
    assert isinstance(source, ClickHouseSource)
    assert source.secure
    assert source.port == 8443
    assert source.password.get_secret_value() == "test-secret"
    assert "test-secret" not in repr(source)


def test_unknown_source(tmp_path: Path) -> None:
    path = tmp_path / "pipeline.yaml"
    path.write_text(VALID.replace("type: sqlite", "type: unknown"))
    with pytest.raises(ConfigurationError):
        load_config(path)
