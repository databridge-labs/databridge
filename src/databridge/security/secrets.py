"""Resolve explicit environment references without logging their values."""

import os
import re

from databridge.exceptions import ConfigurationError

_REFERENCE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def resolve_environment(value: object, depth: int = 0) -> object:
    """Resolve references in scalar values only; bound nested expansion."""
    if depth > 32:
        raise ConfigurationError("Configuration nesting exceeds 32 levels.")
    if isinstance(value, str):

        def replace(match: re.Match[str]) -> str:
            name = match.group(1)
            if name not in os.environ:
                raise ConfigurationError(f"Environment variable {name!r} is not set.")
            return os.environ[name]

        return _REFERENCE.sub(replace, value)
    if isinstance(value, dict):
        return {
            key: resolve_environment(item, depth + 1) for key, item in value.items()
        }
    if isinstance(value, list):
        return [resolve_environment(item, depth + 1) for item in value]
    return value
