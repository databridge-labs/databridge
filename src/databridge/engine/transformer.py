"""Metadata-only Arrow projection and renaming."""

from collections.abc import Iterable, Iterator

import pyarrow as pa

from databridge.config import TransformationConfig
from databridge.exceptions import DataBridgeError


class TransformationError(DataBridgeError):
    """A transformation cannot be applied safely."""


def transform_batches(
    batches: Iterable[pa.RecordBatch], config: TransformationConfig
) -> Iterator[pa.RecordBatch]:
    """Select columns in requested order, then rename selected columns."""
    for batch in batches:
        names = batch.schema.names
        selected = names if config.select is None else config.select
        if len(set(names)) != len(names):
            raise TransformationError("Duplicate input column names.")
        if not selected or len(set(selected)) != len(selected):
            raise TransformationError("Selection must contain unique columns.")
        if any(name not in names for name in selected):
            raise TransformationError("Selected column is missing.")
        if any(name not in selected for name in config.rename):
            raise TransformationError("Rename source is missing from selection.")
        output_names = [config.rename.get(name, name) for name in selected]
        if any(not name.strip() for name in output_names):
            raise TransformationError("Output column names must not be blank.")
        if len(set(output_names)) != len(output_names):
            raise TransformationError("Duplicate output column names.")
        if selected == names and output_names == names:
            yield batch
            continue
        indices = [names.index(name) for name in selected]
        schema = pa.schema(
            [
                batch.schema.field(index).with_name(name)
                for index, name in zip(indices, output_names, strict=True)
            ],
            metadata=batch.schema.metadata,
        )
        yield pa.RecordBatch.from_arrays(
            [batch.column(index) for index in indices], schema=schema
        )
