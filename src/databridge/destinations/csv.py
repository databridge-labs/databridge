"""Streaming CSV output with atomic publication."""

import os
import tempfile
from collections.abc import Iterable
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as csv

from databridge.config import CsvDestination
from databridge.exceptions import DataBridgeError


class DestinationError(DataBridgeError):
    """Destination staging or publication failed."""


def write_csv(batches: Iterable[pa.RecordBatch], config: CsvDestination) -> int:
    """Publish only after all batches succeed; return the number of rows."""
    target = Path(config.path)
    temporary: Path | None = None
    rows = 0
    schema: pa.Schema | None = None
    writer: csv.CSVWriter | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=target.parent, prefix=".databridge-", delete=False
        ) as stream:
            temporary = Path(stream.name)
            try:
                for batch in batches:
                    if schema is None:
                        schema = batch.schema
                        writer = csv.CSVWriter(stream, schema)
                    elif not schema.equals(batch.schema, check_metadata=True):
                        raise DestinationError("Destination schema changed.")
                    assert writer is not None
                    writer.write_batch(batch)
                    rows += batch.num_rows
                if writer is None:
                    raise DestinationError("No destination schema was provided.")
            finally:
                if writer is not None:
                    writer.close()
            stream.flush()
            os.fsync(stream.fileno())
        if config.mode == "overwrite":
            os.replace(temporary, target)
        else:
            os.link(temporary, target)
        return rows
    except (OSError, pa.ArrowException):
        raise DestinationError("Unable to write or publish CSV destination.") from None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
