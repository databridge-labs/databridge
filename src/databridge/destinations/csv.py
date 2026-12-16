"""Streaming CSV output with atomic publication."""

import errno
import logging
import os
import tempfile
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path

import pyarrow as pa
from pyarrow import csv

from databridge.config import CsvDestination
from databridge.exceptions import DataBridgeError


class DestinationError(DataBridgeError):
    """Destination staging or publication failed."""

    def __init__(self, message: str, *, code: str = "destination_failed") -> None:
        super().__init__(message)
        self.code = code


class _UpstreamFailure(Exception):
    def __init__(self, error: Exception) -> None:
        super().__init__("Upstream batch iteration failed.")
        self.error = error


def _upstream_batches(
    batches: Iterable[pa.RecordBatch],
) -> Iterator[pa.RecordBatch]:
    try:
        yield from batches
    except (OSError, pa.ArrowException) as exc:
        raise _UpstreamFailure(exc) from None


@contextmanager
def stage_csv(
    batches: Iterable[pa.RecordBatch], config: CsvDestination
) -> Iterator[int]:
    """Stage CSV and publish only on successful context exit."""
    target = Path(config.path)
    temporary: Path | None = None
    published = False
    rows = 0
    schema: pa.Schema | None = None
    writer: csv.CSVWriter | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=target.parent, prefix=".databridge-", delete=False
        ) as stream:
            temporary = Path(stream.name)
            try:
                for batch in _upstream_batches(batches):
                    if schema is None:
                        schema = batch.schema
                        writer = csv.CSVWriter(stream, schema)
                    elif not schema.equals(batch.schema, check_metadata=True):
                        raise DestinationError(
                            "Destination schema changed.", code="schema_changed"
                        )
                    if writer is None:
                        raise DestinationError("CSV writer was not initialized.")
                    writer.write_batch(batch)
                    rows += batch.num_rows
                if writer is None:
                    raise DestinationError(
                        "No destination schema was provided.", code="missing_schema"
                    )
            except BaseException:
                if writer is not None:
                    try:
                        writer.close()
                    except (OSError, pa.ArrowException):
                        logging.getLogger(__name__).warning(
                            "CSV writer cleanup failed."
                        )
                raise
            else:
                if writer is not None:
                    writer.close()
            stream.flush()
            os.fsync(stream.fileno())
        try:
            yield rows
        except (OSError, pa.ArrowException) as exc:
            raise _UpstreamFailure(exc) from None
        if config.mode == "overwrite":
            os.replace(temporary, target)
        else:
            try:
                os.link(temporary, target)
            except OSError as exc:
                if exc.errno in {errno.ENOTSUP, errno.ENOSYS, errno.EXDEV}:
                    raise DestinationError(
                        "Filesystem does not support atomic no-clobber publication.",
                        code="atomic_publish_unsupported",
                    ) from None
                raise
        published = True
    except _UpstreamFailure as exc:
        raise exc.error from None
    except FileExistsError:
        raise DestinationError(
            "Destination already exists.", code="destination_exists"
        ) from None
    except FileNotFoundError:
        raise DestinationError(
            "Destination path or staging file is missing.", code="path_missing"
        ) from None
    except PermissionError:
        raise DestinationError(
            "Destination access denied.", code="permission_denied"
        ) from None
    except pa.ArrowException:
        raise DestinationError(
            "CSV serialization failed.", code="serialization_failed"
        ) from None
    except OSError:
        raise DestinationError("Destination filesystem operation failed.") from None
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                logging.getLogger(__name__).warning("CSV staging cleanup failed.")
        if published:
            _sync_directory(target.parent)


def write_csv(batches: Iterable[pa.RecordBatch], config: CsvDestination) -> int:
    """Stage and publish CSV in one operation."""
    with stage_csv(batches, config) as rows:
        return rows


def _sync_directory(path: Path) -> None:
    """Best-effort directory durability after successful publication."""
    if os.name != "posix":
        return
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    except OSError:
        logging.getLogger(__name__).warning("CSV directory synchronization failed.")
