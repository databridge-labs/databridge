"""Parquet publication, typing and rollback tests."""

from collections.abc import Iterator
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from databridge.config import ParquetDestination
from databridge.destinations import parquet
from databridge.destinations.base import DestinationError
from databridge.destinations.parquet import ParquetConnector


def _config(path: Path, **options: str) -> ParquetDestination:
    return ParquetDestination.model_validate(
        {"type": "parquet", "path": str(path), **options}
    )


def _write(batches: list[pa.RecordBatch], config: ParquetDestination) -> int:
    with ParquetConnector(config).stage(batches) as rows:
        return rows


def test_types_survive(tmp_path: Path) -> None:
    batch = pa.record_batch(
        {
            "id": [1, None],
            "text": ["", None],
            "raw": [b"\xff\x00", None],
            "day": [date(2026, 1, 1), None],
            "at": pa.array(
                [datetime(2026, 1, 1, tzinfo=UTC), None], pa.timestamp("us", tz="UTC")
            ),
            "price": [Decimal("1.25"), None],
            "tags": [["a", "b"], None],
        }
    )
    target = tmp_path / "output.parquet"
    assert _write([batch], _config(target)) == 2
    table = pq.read_table(target)
    assert table.schema.equals(batch.schema)
    assert table.to_pylist() == batch.to_pylist()


def test_empty_result_keeps_schema(tmp_path: Path) -> None:
    target = tmp_path / "output.parquet"
    batch = pa.record_batch({"id": pa.array([], pa.int64())})
    assert _write([batch], _config(target)) == 0
    assert pq.read_table(target).schema.equals(batch.schema)


def test_small_batches_share_row_groups(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(parquet, "_GROUP_ROWS", 100)
    target = tmp_path / "output.parquet"
    batches = [
        pa.record_batch({"id": list(range(start, start + 10))})
        for start in range(0, 250, 10)
    ]
    assert _write(batches, _config(target)) == 250
    metadata = pq.read_metadata(target)
    groups = [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)]
    assert groups == [100, 100, 50]
    assert pq.read_table(target).column("id").to_pylist() == list(range(250))


@pytest.mark.parametrize(
    "compression, codec",
    [("snappy", "SNAPPY"), ("zstd", "ZSTD"), ("none", "UNCOMPRESSED")],
)
def test_compression(tmp_path: Path, compression: str, codec: str) -> None:
    target = tmp_path / "output.parquet"
    _write([pa.record_batch({"id": [1]})], _config(target, compression=compression))
    assert pq.read_metadata(target).row_group(0).column(0).compression == codec


def test_late_failure_preserves_output(tmp_path: Path) -> None:
    target = tmp_path / "output.parquet"
    target.write_bytes(b"original")
    failure = RuntimeError("upstream")

    def batches() -> Iterator[pa.RecordBatch]:
        yield pa.record_batch({"id": [1]})
        raise failure

    connector = ParquetConnector(_config(target, mode="overwrite"))
    with pytest.raises(RuntimeError) as caught, connector.stage(batches()):
        pytest.fail("Staging should fail.")
    assert caught.value is failure
    assert target.read_bytes() == b"original"
    assert list(tmp_path.iterdir()) == [target]


def test_no_clobber(tmp_path: Path) -> None:
    target = tmp_path / "output.parquet"
    target.write_bytes(b"original")
    with pytest.raises(DestinationError) as caught:
        _write([pa.record_batch({"id": [1]})], _config(target))
    assert caught.value.code == "destination_exists"
    assert target.read_bytes() == b"original"


def test_unsupported_column_is_named(tmp_path: Path) -> None:
    union = pa.UnionArray.from_sparse(pa.array([0], pa.int8()), [pa.array([1])])
    batch = pa.record_batch([pa.array([1]), union], names=["id", "mixed"])
    with pytest.raises(DestinationError, match="Parquet.*'mixed'") as caught:
        _write([batch], _config(tmp_path / "output.parquet"))
    assert caught.value.code == "serialization_failed"
    assert not list(tmp_path.iterdir())
