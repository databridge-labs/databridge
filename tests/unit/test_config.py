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


def test_alias_expansion_is_bounded(tmp_path: Path) -> None:
    lines = ["a0: &a0 [x, x, x, x, x, x, x, x, x]"]
    for level in range(1, 30):
        aliases = ", ".join([f"*a{level - 1}"] * 9)
        lines.append(f"a{level}: &a{level} [{aliases}]")
    path = tmp_path / "pipeline.yaml"
    path.write_text("\n".join(lines))
    with pytest.raises(ConfigurationError, match="too many values"):
        load_config(path)


def test_recursive_alias_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "pipeline.yaml"
    path.write_text("a: &a [*a, *a, *a]")
    with pytest.raises(ConfigurationError, match="recursive"):
        load_config(path)


def test_shared_alias_is_allowed(tmp_path: Path) -> None:
    path = tmp_path / "pipeline.yaml"
    path.write_text(
        VALID
        + "transformations: {select: &columns [id]}\n"
        + "quality: {required_columns: *columns}\n"
    )
    assert load_config(path).quality.required_columns == ["id"]


def test_typed_environment_values(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CH_PORT", "9443")
    monkeypatch.setenv("CH_SECURE", "false")
    monkeypatch.setenv("BATCH", "250")
    path = tmp_path / "pipeline.yaml"
    path.write_text(
        VALID.replace(
            "type: sqlite\n  path: input.db",
            "type: clickhouse\n  host: localhost\n  username: reader\n"
            "  password: test\n  port: ${CH_PORT}\n  secure: ${CH_SECURE}",
        )
        + "execution: {batch_size: '${BATCH}'}\n"
    )
    config = load_config(path)
    assert isinstance(config.source, ClickHouseSource)
    assert config.source.port == 9443
    assert config.source.secure is False
    assert config.execution.batch_size == 250


@pytest.mark.parametrize("value", ["", "ten", "-1", "1.5", "1000001"])
def test_invalid_environment_number(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("BATCH", value)
    path = tmp_path / "pipeline.yaml"
    path.write_text(VALID + "execution: {batch_size: '${BATCH}'}\n")
    with pytest.raises(ConfigurationError):
        load_config(path)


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


@pytest.mark.parametrize(
    "content, expected",
    [
        (VALID.replace("path: output.csv", "pth: hidden"), "destination.pth"),
        (VALID.replace("path: input.db", "pth: hidden"), "source.pth"),
        (VALID.replace("type: csv", "type: hidden"), "'csv', 'parquet'"),
        (VALID + "execution: {batch_size: 0}\n", "execution.batch_size"),
        (
            VALID.replace("type: sqlite", "type: hidden"),
            "'sqlite', 'clickhouse', 'postgresql'",
        ),
        (VALID.replace("input.db", "${MISSING_TEST_VARIABLE}"), "MISSING_TEST_VAR"),
    ],
)
def test_errors_name_the_problem(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, content: str, expected: str
) -> None:
    monkeypatch.delenv("MISSING_TEST_VARIABLE", raising=False)
    path = tmp_path / "pipeline.yaml"
    path.write_text(content)
    with pytest.raises(ConfigurationError) as caught:
        load_config(path)
    assert expected in str(caught.value)
    assert "hidden" not in str(caught.value)
