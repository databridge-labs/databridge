from pathlib import Path

import pytest
from typer.testing import CliRunner

from databridge.cli import app
from databridge.config import load_config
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
    assert load_config(path).source.path == "private.db"


def test_missing_file(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError):
        load_config(tmp_path / "missing.yaml")
