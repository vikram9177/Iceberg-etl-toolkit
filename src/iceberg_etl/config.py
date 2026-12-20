"""Parse pipeline YAML without requiring Spark or AWS credentials."""

import re
from dataclasses import dataclass
from pathlib import Path

import yaml


class ConfigError(ValueError):
    """The pipeline configuration is invalid."""


class UniqueMappingLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        result = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            if not isinstance(key, str) or key in result:
                raise ConfigError("YAML mapping keys must be unique strings")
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


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", value):
        raise ConfigError("Identifiers must start with a lowercase letter and use a-z, 0-9 or _")
    return value


def mapping(value, *, required, optional=()):
    if not isinstance(value, dict) or not set(required) <= value.keys():
        raise ConfigError(f"Expected a mapping containing {', '.join(required)}")
    if value.keys() - set(required) - set(optional):
        raise ConfigError(
            f"Unknown configuration keys: {', '.join(sorted(value.keys() - set(required) - set(optional)))}"
        )
    return value


def columns(value, known):
    if not isinstance(value, list) or any(identifier(col) not in known for col in value):
        raise ConfigError("Expected a list of declared column names")
    if len(value) != len(set(value)):
        raise ConfigError("Column lists cannot contain duplicates")
    return tuple(value)


@dataclass(frozen=True)
class Quarantine:
    """Where rows that fail quality checks go instead of failing the run."""

    table: tuple[str, str, str]
    max_fraction: float

    @property
    def table_name(self):
        return ".".join(f"`{part}`" for part in self.table)

    @property
    def label(self):
        return ".".join(self.table)


def target(value, name):
    if not isinstance(value, str) or len(value.split(".")) != 3:
        raise ConfigError(f"{name} must be catalog.namespace.table")
    return tuple(map(identifier, value.split(".")))


def quarantine(value, table):
    cfg = mapping(value, required=("target",), optional=("max_fraction",))
    q_table = target(cfg["target"], "quarantine.target")
    if q_table[0] != table[0]:
        raise ConfigError("quarantine.target must use the same catalog as target")
    if q_table == table:
        raise ConfigError("quarantine.target must be a different table from target")
    max_fraction = cfg.get("max_fraction", 0.1)
    if type(max_fraction) not in (int, float) or not 0 < max_fraction <= 1:
        raise ConfigError("quarantine.max_fraction must be a number above 0 and at most 1")
    return Quarantine(q_table, float(max_fraction))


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
    quarantine: Quarantine | None = None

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
            "quarantine",
        ),
    )
    source = mapping(cfg["source"], required=("path", "format"))
    if not isinstance(source["path"], str) or not source["path"].strip():
        raise ConfigError("source.path must be a nonempty string")
    if source["format"] not in ("json", "parquet"):
        raise ConfigError("source.format must be json or parquet")
    table = target(cfg["target"], "target")
    schema = cfg["schema"]
    if not isinstance(schema, dict) or not schema:
        raise ConfigError("schema must be a nonempty mapping of columns to types")
    for name, dtype in schema.items():
        identifier(name)
        if not isinstance(dtype, str) or dtype not in COLUMN_TYPES:
            raise ConfigError(f"Unsupported type for {name}")
    keys = columns(cfg["keys"], schema)
    if not keys:
        raise ConfigError("At least one merge key is required")
    not_null = columns(cfg.get("not_null", []), schema)
    partitions = columns(cfg.get("partitions", []), schema)
    watermark = cfg.get("watermark")
    if watermark is not None and schema.get(identifier(watermark)) != "bigint":
        raise ConfigError("watermark must name a bigint column")
    add_columns = cfg.get("add_columns", False)
    if type(add_columns) is not bool:
        raise ConfigError("add_columns must be a boolean")
    compact_bytes = cfg.get("compact_bytes", 128 * 1024**2)
    if type(compact_bytes) is not int or not 1024**2 <= compact_bytes <= 1024**3:
        raise ConfigError("compact_bytes must be between 1 MiB and 1 GiB")
    quarantined = None
    if cfg.get("quarantine") is not None:
        quarantined = quarantine(cfg["quarantine"], table)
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
        quarantined,
    )


def load(path):
    try:
        return parse(yaml.load(Path(path).read_text(encoding="utf-8"), Loader=UniqueMappingLoader))
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise ConfigError("Could not read pipeline YAML") from exc
