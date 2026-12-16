import pyarrow as pa
import pytest

from databridge.quality.completeness import QualityError, check_completeness


def test_completeness():
    batch = pa.record_batch({"id": [1, 2], "email": ["a", None]})
    result = check_completeness(batch, ["email", "id"])
    assert result.rows == 2
    assert result.null_counts == {"email": 1, "id": 0}
    assert not result.passed
    assert check_completeness(batch, ["id"]).passed


def test_missing_column():
    batch = pa.record_batch({"id": [1]})
    with pytest.raises(QualityError, match="missing"):
        check_completeness(batch, ["email"])


def test_duplicate_names():
    batch = pa.RecordBatch.from_arrays([pa.array([1]), pa.array([2])], ["id", "id"])
    with pytest.raises(QualityError, match="Duplicate"):
        check_completeness(batch, ["id"])



def test_sliced_and_empty_batches():
    batch = pa.record_batch({"id": [None, 1, None]})
    assert check_completeness(batch.slice(1, 2), ["id"]).null_counts == {"id": 1}
    assert check_completeness(batch.slice(0, 0), ["id"]).passed
