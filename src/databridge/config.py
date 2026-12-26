"""Validated pipeline configuration."""

import re
from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
)

from databridge.exceptions import ConfigurationError
from databridge.security.secrets import resolve_environment

_MAX_VALUES = 100_000


def _parse_integer(value: object) -> object:
    """Accept decimal text, because environment references resolve to strings."""
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,18}", value):
        return int(value)
    return value


def _parse_boolean(value: object) -> object:
    if isinstance(value, str):
        return {"true": True, "false": False}.get(value.lower(), value)
    return value


type Integer = Annotated[int, BeforeValidator(_parse_integer)]
type Boolean = Annotated[bool, BeforeValidator(_parse_boolean)]


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class PipelineInfo(StrictModel):
    name: str = Field(min_length=1)
    description: str = ""


SQLiteType = Literal["int64", "float64", "string", "binary"]


class ConnectorConfig(StrictModel):
    type: str


class SourceConfig(ConnectorConfig):
    pass


class SQLiteSource(SourceConfig):
    type: Literal["sqlite"]
    path: str = Field(min_length=1)
    query: str = Field(min_length=1)
    parameters: dict[str, str | int | float | bool | None] = Field(default_factory=dict)
    column_types: dict[str, SQLiteType] | None = Field(default=None, alias="schema")


class ClickHouseSource(SourceConfig):
    type: Literal["clickhouse"]
    host: str = Field(min_length=1)
    port: Integer = Field(default=8443, ge=1, le=65535)
    secure: Boolean = True
    username: str = Field(min_length=1)
    password: SecretStr
    database: str = Field(default="default", min_length=1)
    query: str = Field(min_length=1)


class PostgreSQLSource(SourceConfig):
    type: Literal["postgresql"]
    host: str = Field(min_length=1)
    port: Integer = Field(default=5432, ge=1, le=65535)
    username: str = Field(min_length=1)
    password: SecretStr
    database: str = Field(min_length=1)
    query: str = Field(min_length=1)
    sslmode: Literal["verify-full", "require", "disable"] = "verify-full"
    sslrootcert: str | None = Field(default=None, min_length=1)


type PipelineSource = Annotated[
    SQLiteSource | ClickHouseSource | PostgreSQLSource, Field(discriminator="type")
]


class DestinationConfig(ConnectorConfig):
    pass


class FileDestination(DestinationConfig):
    """Settings shared by destinations that publish one local file."""

    path: str = Field(min_length=1)
    mode: Literal["overwrite", "error"] = "error"


class CsvDestination(FileDestination):
    type: Literal["csv"]


class ParquetDestination(FileDestination):
    type: Literal["parquet"]
    compression: Literal["snappy", "zstd", "none"] = "snappy"


type PipelineDestination = Annotated[
    CsvDestination | ParquetDestination, Field(discriminator="type")
]


class Execution(StrictModel):
    batch_size: Integer = Field(default=50_000, ge=1, le=1_000_000)


class TransformationConfig(StrictModel):
    select: list[str] | None = None
    rename: dict[str, str] = Field(default_factory=dict)


class QualityConfig(StrictModel):
    required_columns: list[str] = Field(default_factory=list)
    backend: Literal["pyarrow"] = "pyarrow"


class PipelineConfig(StrictModel):
    version: Literal[1]
    pipeline: PipelineInfo
    source: PipelineSource
    destination: PipelineDestination
    execution: Execution = Field(default_factory=Execution)
    transformations: TransformationConfig = Field(default_factory=TransformationConfig)
    quality: QualityConfig = Field(default_factory=QualityConfig)


class UniqueKeyLoader(yaml.SafeLoader):
    """Reject duplicate mapping keys rather than silently replacing values."""


def _construct_mapping(
    loader: UniqueKeyLoader, node: yaml.MappingNode
) -> dict[object, object]:
    result: dict[object, object] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node)
        if not isinstance(key, str) or key in result:
            raise ConfigurationError("YAML mapping keys must be unique strings.")
        result[key] = loader.construct_object(value_node)
    return result


UniqueKeyLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_mapping
)


def _count_values(value: object, seen: dict[int, int | None]) -> int:
    """Count values after alias expansion, visiting each shared node once."""
    if not isinstance(value, dict | list):
        return 1
    if id(value) in seen:
        known = seen[id(value)]
        if known is None:
            raise ConfigurationError("YAML aliases must not be recursive.")
        return known
    seen[id(value)] = None
    items = value.values() if isinstance(value, dict) else value
    total = 1 + sum(_count_values(item, seen) for item in items)
    seen[id(value)] = total
    return total


def load_config(path: Path) -> PipelineConfig:
    """Load a bounded YAML document without exposing configuration values."""
    try:
        with path.open("rb") as stream:
            raw = stream.read(1_048_577)
        if len(raw) > 1_048_576:
            raise ConfigurationError("Configuration exceeds 1 MiB.")
        data = yaml.load(raw.decode("utf-8"), Loader=UniqueKeyLoader)
        if _count_values(data, {}) > _MAX_VALUES:
            raise ConfigurationError("Configuration contains too many values.")
        return PipelineConfig.model_validate(resolve_environment(data))
    except (OSError, UnicodeError, yaml.YAMLError, RecursionError):
        raise ConfigurationError("Unable to read a valid YAML configuration.") from None
    except ValidationError as exc:
        raise ConfigurationError(_describe(exc)) from None


def _describe(exc: ValidationError) -> str:
    """List each invalid field and the reason, never the rejected value."""
    lines = [f"Configuration failed validation ({exc.error_count()} error(s))."]
    for error in exc.errors(include_url=False, include_input=False):
        parts = [str(part) for part in error["loc"]]
        if parts[0:1] in (["source"], ["destination"]):
            del parts[1:2]  # Pydantic inserts the connector type here.
        location = ".".join(parts) or "document"
        reason = error["msg"]
        if error["type"] == "union_tag_invalid":  # Its message repeats the value.
            reason = f"Expected one of {error['ctx']['expected_tags']}"
        lines.append(f"  {location}: {reason}")
    return "\n".join(lines)
