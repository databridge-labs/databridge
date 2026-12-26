"""Protect SQLite source files from destination publication."""

from pathlib import Path

from databridge.config import FileDestination, PipelineConfig, SQLiteSource
from databridge.exceptions import ConfigurationError


def validate_paths(config: PipelineConfig) -> None:
    """Reject source aliases and SQLite companion files before execution."""
    if not isinstance(config.source, SQLiteSource) or not isinstance(
        config.destination, FileDestination
    ):
        return
    try:
        source = Path(config.source.path).resolve()
        target = Path(config.destination.path).resolve()
        protected = [source]
        protected.extend(
            Path(str(source) + suffix) for suffix in ("-wal", "-shm", "-journal")
        )
        for path in protected:
            if target == path or (
                target.exists() and path.exists() and target.samefile(path)
            ):
                raise ConfigurationError("Destination overlaps a SQLite source file.")
    except (OSError, RuntimeError):
        raise ConfigurationError("Unable to verify pipeline paths.") from None
