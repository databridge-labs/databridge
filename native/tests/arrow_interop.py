"""Exercise the native Arrow capsule boundary in the development build."""

import importlib
import sys

import pyarrow as pa

from databridge.quality.completeness import check_completeness

sys.path.insert(0, sys.argv[1])
bridge = importlib.import_module("_databridge_arrow")

batch = pa.record_batch({"id": [1, 2, 3], "name": ["a", None, "c"]})
assert bridge.batch_shape(batch) == (3, 2)
assert bridge.batch_shape(batch.slice(1, 1)) == (1, 2)
assert bridge.batch_shape(batch.slice(0, 0)) == (0, 2)
for _ in range(100):
    assert bridge.batch_shape(batch) == (3, 2)
assert batch.column(1).to_pylist() == ["a", None, "c"]
for invalid in (object(), pa.array([1, 2])):
    try:
        bridge.batch_shape(invalid)
    except (AttributeError, ValueError):
        pass
    else:
        raise AssertionError("Expected invalid input to fail")

assert bridge.column_null_counts(batch) == [0, 1]
assert bridge.column_null_counts(batch.slice(1, 1)) == [0, 1]
assert bridge.column_null_counts(batch.slice(0, 0)) == [0, 0]
mixed = pa.record_batch({"nulls": pa.nulls(3), "ints": [None, 2, None]})
assert bridge.column_null_counts(mixed) == [3, 2]
assert bridge.column_null_counts(mixed.slice(1, 2)) == [2, 1]
dictionary = pa.record_batch({"encoded": pa.array(["a", None]).dictionary_encode()})
try:
    bridge.column_null_counts(dictionary)
except ValueError:
    pass
else:
    raise AssertionError("Unsupported dictionary column must fail explicitly")


for candidate in (batch, batch.slice(1, 1), batch.slice(0, 0), mixed):
    names = candidate.schema.names
    assert check_completeness(candidate, names, native=True) == check_completeness(
        candidate, names
    )
