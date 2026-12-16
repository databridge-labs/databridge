"""Source and destination collision protection."""

import os
from pathlib import Path

import pytest

from databridge.config import (
    CsvDestination,
    PipelineConfig,
    PipelineInfo,
    SQLiteSource,
)
from databridge.engine.paths import validate_paths
from databridge.exceptions import ConfigurationError


def _config(source: Path, target: Path) -> PipelineConfig:
    return PipelineConfig(
        version=1,
        pipeline=PipelineInfo(name="test"),
        source=SQLiteSource(type="sqlite", path=str(source), query="SELECT 1"),
        destination=CsvDestination(type="csv", path=str(target), mode="overwrite"),
    )


@pytest.mark.parametrize("suffix", ["", "-wal", "-shm", "-journal"])
def test_reject_source_and_companion_files(tmp_path: Path, suffix: str) -> None:
    source = tmp_path / "source.db"
    source.touch()
    with pytest.raises(ConfigurationError):
        validate_paths(_config(source, Path(str(source) + suffix)))


def test_reject_hard_link(tmp_path: Path) -> None:
    source = tmp_path / "source.db"
    source.touch()
    target = tmp_path / "output.csv"
    os.link(source, target)
    with pytest.raises(ConfigurationError):
        validate_paths(_config(source, target))


def test_allow_distinct_destination(tmp_path: Path) -> None:
    source = tmp_path / "source.db"
    source.touch()
    validate_paths(_config(source, tmp_path / "output.csv"))
