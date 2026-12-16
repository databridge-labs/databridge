"""CSV publication and rollback tests."""

import csv
from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pytest

from databridge.config import CsvDestination
from databridge.destinations.csv import DestinationError, write_csv
from databridge.quality.completeness import QualityError


def test_streaming_csv(tmp_path: Path) -> None:
    target = tmp_path / "output.csv"
    batch = pa.record_batch([[1, 2], ["a,b", 'a"b']], names=["id", "name"])
    config = CsvDestination(type="csv", path=str(target))
    assert write_csv([batch, batch], config) == 4
    with target.open(newline="") as stream:
        assert list(csv.reader(stream)) == [
            ["id", "name"],
            ["1", "a,b"],
            ["2", 'a"b'],
            ["1", "a,b"],
            ["2", 'a"b'],
        ]


def test_late_failure_preserves_output(tmp_path: Path) -> None:
    target = tmp_path / "output.csv"
    target.write_text("original")

    def batches() -> Iterator[pa.RecordBatch]:
        yield pa.record_batch([[1]], names=["id"])
        raise QualityError("late failure")

    config = CsvDestination(type="csv", path=str(target), mode="overwrite")
    with pytest.raises(QualityError):
        write_csv(batches(), config)
    assert target.read_text() == "original"
    assert list(tmp_path.iterdir()) == [target]


def test_no_clobber(tmp_path: Path) -> None:
    target = tmp_path / "output.csv"
    target.write_text("original")
    config = CsvDestination(type="csv", path=str(target))
    with pytest.raises(DestinationError) as error:
        write_csv([pa.record_batch([[1]], names=["id"])], config)
    assert error.value.code == "destination_exists"
    assert target.read_text() == "original"
    assert list(tmp_path.iterdir()) == [target]


def test_empty_batch(tmp_path: Path) -> None:
    target = tmp_path / "output.csv"
    config = CsvDestination(type="csv", path=str(target))
    batch = pa.record_batch([pa.array([], type=pa.int64())], names=["id"])
    assert write_csv([batch], config) == 0
    assert target.read_text().splitlines() == ['"id"']


def test_missing_schema(tmp_path: Path) -> None:
    target = tmp_path / "output.csv"
    config = CsvDestination(type="csv", path=str(target))
    with pytest.raises(DestinationError) as error:
        write_csv([], config)
    assert error.value.code == "missing_schema"
    assert not list(tmp_path.iterdir())


def test_missing_parent(tmp_path: Path) -> None:
    target = tmp_path / "missing" / "output.csv"
    config = CsvDestination(type="csv", path=str(target))
    with pytest.raises(DestinationError) as error:
        write_csv([pa.record_batch([[1]], names=["id"])], config)
    assert error.value.code == "path_missing"
    assert str(target) not in str(error.value)
    assert not list(tmp_path.iterdir())


def test_upstream_oserror_is_preserved(tmp_path: Path) -> None:
    target = tmp_path / "output.csv"
    target.write_text("original")
    failure = FileNotFoundError("upstream failure")

    def batches() -> Iterator[pa.RecordBatch]:
        yield pa.record_batch([[1]], names=["id"])
        raise failure

    config = CsvDestination(type="csv", path=str(target), mode="overwrite")
    with pytest.raises(FileNotFoundError) as caught:
        write_csv(batches(), config)
    assert caught.value is failure
    assert target.read_text() == "original"
    assert list(tmp_path.iterdir()) == [target]
