"""CSV publication and rollback tests."""

import csv
import errno
import os
import stat
from collections.abc import Iterator
from pathlib import Path
from typing import Literal

import pyarrow as pa
import pytest

from databridge.config import CsvDestination
from databridge.destinations.csv import DestinationError, stage_csv, write_csv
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


def test_unsupported_column_is_named(tmp_path: Path) -> None:
    batch = pa.record_batch({"id": [1], "tags": [["a"]]})
    with pytest.raises(DestinationError, match=r"'tags' \(list<") as caught:
        write_csv(
            [batch], CsvDestination(type="csv", path=str(tmp_path / "output.csv"))
        )
    assert caught.value.code == "serialization_failed"
    assert "'id'" not in str(caught.value)
    assert not list(tmp_path.iterdir())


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


def test_cleanup_failure_preserves_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "output.csv"
    failure = QualityError("upstream failure")

    def batches() -> Iterator[pa.RecordBatch]:
        yield pa.record_batch([[1]], names=["id"])
        raise failure

    def fail_unlink(self: Path, *, missing_ok: bool = False) -> None:
        raise PermissionError("cleanup failure")

    config = CsvDestination(type="csv", path=str(target))
    with monkeypatch.context() as patch, pytest.raises(QualityError) as caught:
        patch.setattr(Path, "unlink", fail_unlink)
        write_csv(batches(), config)
    assert caught.value is failure
    assert not target.exists()


def test_cleanup_failure_after_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "output.csv"

    def fail_unlink(self: Path, *, missing_ok: bool = False) -> None:
        raise PermissionError("cleanup failure")

    config = CsvDestination(type="csv", path=str(target))
    batch = pa.record_batch([[1]], names=["id"])
    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", fail_unlink)
        assert write_csv([batch], config) == 1
    assert target.read_text().splitlines() == ['"id"', "1"]


def test_unsupported_atomic_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "output.csv"

    def fail_link(source: Path, destination: Path) -> None:
        raise OSError(errno.ENOTSUP, "unsupported")

    monkeypatch.setattr(os, "link", fail_link)
    config = CsvDestination(type="csv", path=str(target))
    batch = pa.record_batch([[1]], names=["id"])
    with pytest.raises(DestinationError) as caught:
        write_csv([batch], config)
    assert caught.value.code == "atomic_publish_unsupported"
    assert not list(tmp_path.iterdir())


def test_successful_overwrite(tmp_path: Path) -> None:
    target = tmp_path / "output.csv"
    target.write_text("original")
    config = CsvDestination(type="csv", path=str(target), mode="overwrite")
    batch = pa.record_batch([[1]], names=["id"])
    assert write_csv([batch], config) == 1
    assert target.read_text().splitlines() == ['"id"', "1"]
    assert list(tmp_path.iterdir()) == [target]


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory synchronization")
def test_directory_sync_after_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "output.csv"
    original = os.fsync
    synced = []

    def track_sync(descriptor: int) -> None:
        if stat.S_ISDIR(os.fstat(descriptor).st_mode):
            assert target.exists()
            synced.append(True)
        original(descriptor)

    monkeypatch.setattr(os, "fsync", track_sync)
    config = CsvDestination(type="csv", path=str(target))
    batch = pa.record_batch([[1]], names=["id"])
    assert write_csv([batch], config) == 1
    assert synced == [True]


@pytest.mark.skipif(os.name != "posix", reason="POSIX directory synchronization")
def test_directory_sync_failure_preserves_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    target = tmp_path / "output.csv"
    original = os.fsync

    def fail_directory_sync(descriptor: int) -> None:
        if stat.S_ISDIR(os.fstat(descriptor).st_mode):
            raise OSError("directory sync failed")
        original(descriptor)

    monkeypatch.setattr(os, "fsync", fail_directory_sync)
    config = CsvDestination(type="csv", path=str(target))
    batch = pa.record_batch([[1]], names=["id"])
    assert write_csv([batch], config) == 1
    assert target.exists()
    assert "CSV directory synchronization failed." in caplog.text


def test_staged_csv_publishes_on_exit(tmp_path: Path) -> None:
    target = tmp_path / "output.csv"
    config = CsvDestination(type="csv", path=str(target))
    batch = pa.record_batch([[1]], names=["id"])
    with stage_csv([batch], config) as rows:
        assert rows == 1
        assert not target.exists()
    assert target.exists()
    assert list(tmp_path.iterdir()) == [target]


def test_staged_csv_rolls_back_on_source_close_failure(tmp_path: Path) -> None:
    target = tmp_path / "output.csv"
    target.write_text("original")
    config = CsvDestination(type="csv", path=str(target), mode="overwrite")
    batch = pa.record_batch([[1]], names=["id"])
    failure = OSError("source close failed")
    with pytest.raises(OSError) as caught, stage_csv([batch], config):
        raise failure
    assert caught.value is failure
    assert target.read_text() == "original"
    assert list(tmp_path.iterdir()) == [target]


@pytest.mark.skipif(os.name != "posix", reason="POSIX permissions only.")
@pytest.mark.parametrize("mode", ["error", "overwrite"])
def test_new_file_respects_umask(
    tmp_path: Path, mode: Literal["error", "overwrite"]
) -> None:
    target = tmp_path / "output.csv"
    previous = os.umask(0o027)
    try:
        write_csv(
            [pa.record_batch({"id": [1]})],
            CsvDestination(type="csv", path=str(target), mode=mode),
        )
    finally:
        os.umask(previous)
    assert target.stat().st_mode & 0o777 == 0o640


@pytest.mark.skipif(os.name != "posix", reason="POSIX permissions only.")
@pytest.mark.parametrize("permissions", [0o600, 0o644, 0o664])
def test_overwrite_keeps_permissions(tmp_path: Path, permissions: int) -> None:
    target = tmp_path / "output.csv"
    target.write_text("original")
    target.chmod(permissions)
    write_csv(
        [pa.record_batch({"id": [1]})],
        CsvDestination(type="csv", path=str(target), mode="overwrite"),
    )
    assert target.read_text().splitlines() == ['"id"', "1"]
    assert target.stat().st_mode & 0o777 == permissions
