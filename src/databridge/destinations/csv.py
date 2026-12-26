"""Streaming CSV output with atomic publication."""

import errno
import logging
import os
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from secrets import token_hex
from stat import S_IMODE
from typing import BinaryIO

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
        staging = target.with_name(f".databridge-{token_hex(8)}")
        with _open_staging(staging, target) as stream:
            temporary = staging
            if config.mode == "overwrite":
                _copy_permissions(target, staging)
            try:
                for batch in _upstream_batches(batches):
                    if schema is None:
                        schema = batch.schema
                        try:
                            writer = csv.CSVWriter(stream, schema)
                        except pa.ArrowException:
                            raise _serialization_error(batch) from None
                    elif not schema.equals(batch.schema, check_metadata=True):
                        raise DestinationError(
                            "Destination schema changed.", code="schema_changed"
                        )
                    if writer is None:
                        raise DestinationError("CSV writer was not initialized.")
                    try:
                        writer.write_batch(batch)
                    except pa.ArrowException:
                        raise _serialization_error(batch) from None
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


def _open_staging(staging: Path, target: Path) -> BinaryIO:
    """Create a staging file with the permissions a new file would have.

    When a target exists, stay private until its own permissions are copied.
    """
    mode = 0o600 if target.exists() else 0o666  # The umask still applies.
    return open(staging, "xb", opener=lambda path, flags: os.open(path, flags, mode))


def _copy_permissions(target: Path, staging: Path) -> None:
    try:
        mode = S_IMODE(target.stat().st_mode)
    except FileNotFoundError:
        return
    staging.chmod(mode)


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


def _serialization_error(batch: pa.RecordBatch) -> DestinationError:
    """Name the columns that CSV cannot represent."""
    rejected = []
    for field, column in zip(batch.schema, batch.columns, strict=True):
        single = pa.RecordBatch.from_arrays([column], schema=pa.schema([field]))
        try:
            csv.write_csv(single, pa.BufferOutputStream())
        except pa.ArrowException:
            rejected.append(f"{field.name!r} ({field.type})")
    detail = f" Unsupported columns: {', '.join(rejected)}." if rejected else ""
    return DestinationError(
        f"CSV serialization failed.{detail}", code="serialization_failed"
    )
