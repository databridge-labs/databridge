"""Private staging and atomic publication of local files."""

import errno
import logging
import os
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from secrets import token_hex
from stat import S_IMODE
from typing import Any, BinaryIO, Protocol

import pyarrow as pa

from databridge.config import FileDestination
from databridge.destinations.base import DestinationError

_LOGGER = logging.getLogger(__name__)


class BatchWriter(Protocol):
    """The part of the PyArrow writers that staging relies on."""

    def write_batch(self, batch: pa.RecordBatch) -> None: ...

    def close(self) -> None: ...


type WriterFactory = Callable[[Any, pa.Schema], BatchWriter]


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
def stage_file(
    batches: Iterable[pa.RecordBatch],
    config: FileDestination,
    label: str,
    open_writer: WriterFactory,
) -> Iterator[int]:
    """Stage one local file and publish only on successful context exit."""
    target = Path(config.path)
    temporary: Path | None = None
    published = False
    rows = 0
    schema: pa.Schema | None = None
    writer: BatchWriter | None = None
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
                            writer = open_writer(stream, schema)
                        except pa.ArrowException:
                            raise _serialization_error(
                                batch, label, open_writer
                            ) from None
                    elif not schema.equals(batch.schema, check_metadata=True):
                        raise DestinationError(
                            "Destination schema changed.", code="schema_changed"
                        )
                    if writer is None:
                        raise DestinationError(f"{label} writer was not initialized.")
                    try:
                        writer.write_batch(batch)
                    except pa.ArrowException:
                        raise _serialization_error(batch, label, open_writer) from None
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
                        _LOGGER.warning("%s writer cleanup failed.", label)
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
            f"{label} serialization failed.", code="serialization_failed"
        ) from None
    except OSError:
        raise DestinationError("Destination filesystem operation failed.") from None
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                _LOGGER.warning("%s staging cleanup failed.", label)
        if published:
            _sync_directory(target.parent, label)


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


def _sync_directory(path: Path, label: str) -> None:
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
        _LOGGER.warning("%s directory synchronization failed.", label)


def _serialization_error(
    batch: pa.RecordBatch, label: str, open_writer: WriterFactory
) -> DestinationError:
    """Name the columns that the format cannot represent."""
    rejected = []
    for field, column in zip(batch.schema, batch.columns, strict=True):
        single = pa.RecordBatch.from_arrays([column], schema=pa.schema([field]))
        try:
            writer = open_writer(pa.BufferOutputStream(), single.schema)
            writer.write_batch(single)
            writer.close()
        except pa.ArrowException:
            rejected.append(f"{field.name!r} ({field.type})")
    detail = f" Unsupported columns: {', '.join(rejected)}." if rejected else ""
    return DestinationError(
        f"{label} serialization failed.{detail}", code="serialization_failed"
    )
