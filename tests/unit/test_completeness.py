import sys
from types import SimpleNamespace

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


def test_native_unavailable(monkeypatch):
    monkeypatch.setitem(sys.modules, "_databridge_arrow", None)
    with pytest.raises(QualityError, match="Native"):
        check_completeness(pa.record_batch({"id": [1]}), ["id"], native=True)


def test_invalid_native_result(monkeypatch):
    monkeypatch.setitem(
        sys.modules,
        "_databridge_arrow",
        SimpleNamespace(column_null_counts=lambda batch: [2]),
    )
    with pytest.raises(QualityError, match="Invalid"):
        check_completeness(pa.record_batch({"id": [1]}), ["id"], native=True)
