"""Parse pipeline YAML without requiring Spark or AWS credentials."""

import re
from dataclasses import dataclass
from difflib import get_close_matches
from pathlib import Path

import yaml


class ConfigError(ValueError):
    """The pipeline configuration is invalid."""


class UniqueMappingLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        result = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            line = key_node.start_mark.line + 1
            if not isinstance(key, str):
                raise ConfigError(f"YAML mapping keys must be strings (line {line})")
            if key in result:
                raise ConfigError(f"Duplicate YAML key {key!r} (line {line})")
            result[key] = self.construct_object(value_node, deep=deep)
        return result


COLUMN_TYPES = {
    "boolean",
    "int",
    "bigint",
    "float",
    "double",
    "string",
    "date",
    "timestamp",
}


def identifier(value, where="Identifiers"):
    if not isinstance(value, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ConfigError(
            f"{where} must start with a lowercase letter and use a-z, 0-9 or _ (got {value!r})"
        )
    return value


def unknown(names, allowed):
    """Describe unexpected keys, suggesting the closest allowed key for likely typos."""
    parts = []
    for name in sorted(names, key=str):
        match = get_close_matches(str(name), allowed, n=1)
        parts.append(f"{name} (did you mean {match[0]}?)" if match else str(name))
    return ", ".join(parts)


def mapping(value, *, required, optional=(), where="configuration"):
    if not isinstance(value, dict):
        raise ConfigError(f"{where} must be a mapping with keys: {', '.join(required)}")
    allowed = (*required, *optional)
    extra = value.keys() - set(allowed)
    if extra:
        raise ConfigError(f"Unknown keys in {where}: {unknown(extra, allowed)}")
    missing = [name for name in required if name not in value]
    if missing:
        raise ConfigError(f"Missing required keys in {where}: {', '.join(missing)}")
    return value


def columns(value, known, where):
    if not isinstance(value, list):
        raise ConfigError(f"{where} must be a list of column names")
    for col in value:
        if identifier(col, f"{where} entries") not in known:
            raise ConfigError(f"{where} names {col!r}, which is not declared in schema")
    duplicates = sorted({col for col in value if value.count(col) > 1})
    if duplicates:
        raise ConfigError(f"{where} lists {', '.join(duplicates)} more than once")
    return tuple(value)


@dataclass(frozen=True)
class Pipeline:
    source_path: str
    source_format: str
    table: tuple[str, str, str]
    schema: dict[str, str]
    keys: tuple[str, ...]
    not_null: tuple[str, ...]
    watermark: str | None
    partitions: tuple[str, ...]
    add_columns: bool
    compact_bytes: int

    @property
    def table_name(self):
        return ".".join(f"`{part}`" for part in self.table)

    @property
    def label(self):
        return ".".join(self.table)


def parse(raw):
    cfg = mapping(
        raw,
        required=("source", "target", "schema", "keys"),
        optional=(
            "not_null",
            "watermark",
            "partitions",
            "add_columns",
            "compact_bytes",
        ),
    )
    source = mapping(cfg["source"], required=("path", "format"), where="source")
    if not isinstance(source["path"], str) or not source["path"].strip():
        raise ConfigError("source.path must be a nonempty string")
    if source["format"] not in ("json", "parquet"):
        raise ConfigError(f"source.format must be json or parquet (got {source['format']!r})")
    if not isinstance(cfg["target"], str) or len(cfg["target"].split(".")) != 3:
        raise ConfigError("target must be catalog.namespace.table")
    table = tuple(map(identifier, cfg["target"].split(".")))
    schema = cfg["schema"]
    if not isinstance(schema, dict) or not schema:
        raise ConfigError("schema must be a nonempty mapping of columns to types")
    for name, dtype in schema.items():
        identifier(name, "schema column names")
        if not isinstance(dtype, str) or dtype not in COLUMN_TYPES:
            raise ConfigError(
                f"Unsupported type {dtype!r} for column {name}; "
                f"use one of: {', '.join(sorted(COLUMN_TYPES))}"
            )
    keys = columns(cfg["keys"], schema, "keys")
    if not keys:
        raise ConfigError("At least one merge key is required")
    not_null = columns(cfg.get("not_null", []), schema, "not_null")
    partitions = columns(cfg.get("partitions", []), schema, "partitions")
    watermark = cfg.get("watermark")
    if watermark is not None and schema.get(identifier(watermark, "watermark")) != "bigint":
        raise ConfigError(
            f"watermark must name a bigint column in schema (got {watermark!r}, "
            f"declared as {schema.get(watermark, 'missing')!r})"
        )
    add_columns = cfg.get("add_columns", False)
    if type(add_columns) is not bool:
        raise ConfigError("add_columns must be a boolean")
    compact_bytes = cfg.get("compact_bytes", 128 * 1024**2)
    if type(compact_bytes) is not int or not 1024**2 <= compact_bytes <= 1024**3:
        raise ConfigError("compact_bytes must be between 1 MiB and 1 GiB")
    return Pipeline(
        source["path"],
        source["format"],
        table,
        schema.copy(),
        keys,
        not_null,
        watermark,
        partitions,
        add_columns,
        compact_bytes,
    )


def load(path):
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError(f"Could not read pipeline YAML {path}: {exc.strerror}") from exc
    except UnicodeError as exc:
        raise ConfigError(f"Pipeline YAML {path} is not valid UTF-8") from exc
    try:
        return parse(yaml.load(text, Loader=UniqueMappingLoader))
    except yaml.YAMLError as exc:
        raise ConfigError(f"Invalid YAML in {path}{yaml_location(exc)}") from exc


def yaml_location(exc):
    """Point at the broken line without echoing file contents."""
    mark = getattr(exc, "problem_mark", None)
    problem = getattr(exc, "problem", None)
    where = f" at line {mark.line + 1}, column {mark.column + 1}" if mark else ""
    return f"{where}: {problem}" if problem else where
