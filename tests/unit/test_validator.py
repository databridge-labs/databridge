import pyarrow as pa
import pytest

from databridge.config import QualityConfig
from databridge.engine.validator import validate_batches
from databridge.quality.completeness import QualityError


def test_valid_batches_preserve_identity():
    batch = pa.record_batch({"id": [1, 2]})
    result = list(
        validate_batches([batch, batch], QualityConfig(required_columns=["id"]))
    )
    assert result[0] is batch
    assert result[1] is batch


def test_late_null_fails():
    first = pa.record_batch({"id": [1]})
    second = pa.record_batch({"id": pa.array([None], type=pa.int64())})
    stream = validate_batches([first, second], QualityConfig(required_columns=["id"]))
    assert next(stream) is first
    with pytest.raises(QualityError, match="null"):
        next(stream)


def test_schema_drift():
    batches = [pa.record_batch({"id": [1]}), pa.record_batch({"id": ["a"]})]
    with pytest.raises(QualityError, match="schema changed"):
        list(validate_batches(batches, QualityConfig()))


def test_empty_stream():
    with pytest.raises(QualityError, match="schema"):
        list(validate_batches([], QualityConfig()))


def test_empty_batch():
    batch = pa.record_batch({"id": pa.array([], type=pa.int64())})
    assert list(validate_batches([batch], QualityConfig(required_columns=["id"]))) == [
        batch
    ]


def test_missing_required_column():
    batch = pa.record_batch({"id": [1]})
    with pytest.raises(QualityError, match="missing"):
        list(validate_batches([batch], QualityConfig(required_columns=["email"])))
