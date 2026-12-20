from copy import deepcopy
from pathlib import Path

import pytest

from iceberg_etl.cli import main
from iceberg_etl.config import ConfigError, load, parse

EXAMPLE = Path(__file__).resolve().parents[1] / "examples/orders.yaml"


def raw():
    return {
        "source": {"path": "input.jsonl", "format": "json"},
        "target": "lake.demo.orders",
        "schema": {"id": "bigint", "sequence": "bigint"},
        "keys": ["id"],
        "watermark": "sequence",
    }


@pytest.mark.parametrize(
    "change",
    [
        {"target": "lake.demo.orders;drop"},
        {"target": "demo.orders"},
        {"keys": []},
        {"keys": ["id", "id"]},
        {"not_null": ["missing"]},
        {"watermark": "missing"},
        {"watermark": ["sequence"]},
        {"partitions": "id"},
        {"add_columns": 1},
        {"compact_bytes": False},
        {"schema": {"id": "string); DROP TABLE orders"}},
        {"source": {"path": "", "format": "json"}},
        {"unknown": "option"},
        {"quarantine": "lake.demo.rejects"},
        {"quarantine": {"target": "other.demo.rejects"}},
        {"quarantine": {"target": "lake.demo.orders"}},
        {"quarantine": {"target": "lake.demo.rejects", "max_fraction": 0}},
        {"quarantine": {"target": "lake.demo.rejects", "max_fraction": 1.5}},
        {"quarantine": {"target": "lake.demo.rejects", "max_fraction": True}},
        {"quarantine": {"target": "lake.demo.rejects", "unknown": 1}},
    ],
)
def test_reject_invalid_config(change):
    with pytest.raises(ConfigError):
        parse({**raw(), **change})


def test_config_has_semantic_defaults_and_copies_schema():
    data = raw()
    original = deepcopy(data)
    config = parse(data)
    assert data == original
    data["schema"]["new"] = "string"
    assert "new" not in config.schema
    assert config.table_name == "`lake`.`demo`.`orders`"
    assert config.compact_bytes == 128 * 1024**2


def test_quarantine_is_optional_with_a_safe_default_limit():
    assert parse(raw()).quarantine is None
    config = parse({**raw(), "quarantine": {"target": "lake.demo.rejects"}})
    assert config.quarantine.table_name == "`lake`.`demo`.`rejects`"
    assert config.quarantine.max_fraction == 0.1
    relaxed = parse({**raw(), "quarantine": {"target": "lake.demo.rejects", "max_fraction": 1}})
    assert relaxed.quarantine.max_fraction == 1.0


def test_quarantine_example_is_valid():
    config = load(EXAMPLE.with_name("orders-quarantine.yaml"))
    assert config.quarantine.label == "lake.demo.orders_rejected"


def test_reject_duplicate_yaml_key(tmp_path):
    duplicate = tmp_path / "duplicate.yaml"
    duplicate.write_text("source: first\nsource: second\n")
    with pytest.raises(ConfigError, match="unique"):
        load(duplicate)


def test_validate_cli(capsys):
    assert main(["validate", "--config", str(EXAMPLE)]) == 0
    assert '"event": "configuration_valid"' in capsys.readouterr().out


def test_cli_requires_warehouse(capsys):
    assert main(["run", "--config", str(EXAMPLE)]) == 1
    assert '"error": "ConfigError"' in capsys.readouterr().err
