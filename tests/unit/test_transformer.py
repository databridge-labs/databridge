import pyarrow as pa
import pytest

from databridge.config import TransformationConfig
from databridge.engine.transformer import TransformationError, transform_batches


def test_projection_and_rename():
    batch = pa.record_batch({"id": [1, 2], "email": ["a", None]})
    config = TransformationConfig(select=["email", "id"], rename={"id": "uid"})
    result = next(transform_batches([batch], config))
    assert result.schema.names == ["email", "uid"]
    assert result.to_pydict() == {"email": ["a", None], "uid": [1, 2]}
    assert result.column(1).buffers()[1].address == batch.column(0).buffers()[1].address


def test_identity():
    batch = pa.record_batch({"id": [1]})
    assert next(transform_batches([batch], TransformationConfig())) is batch


@pytest.mark.parametrize(
    "config",
    [
        TransformationConfig(select=[]),
        TransformationConfig(select=["id", "id"]),
        TransformationConfig(select=["missing"]),
        TransformationConfig(rename={"missing": "x"}),
        TransformationConfig(rename={"id": "email"}),
        TransformationConfig(rename={"id": " "}),
    ],
)
def test_invalid_transform(config):
    batch = pa.record_batch({"id": [1], "email": ["a"]})
    with pytest.raises(TransformationError):
        list(transform_batches([batch], config))


def test_preserves_field_metadata():
    schema = pa.schema(
        [pa.field("id", pa.int64(), nullable=False, metadata={b"key": b"value"})],
        metadata={b"source": b"test"},
    )
    batch = pa.RecordBatch.from_arrays([pa.array([1])], schema=schema)
    config = TransformationConfig(rename={"id": "uid"})
    result = next(transform_batches([batch], config))
    assert result.schema.metadata == schema.metadata
    assert result.schema.field(0).metadata == schema.field(0).metadata
    assert not result.schema.field(0).nullable
