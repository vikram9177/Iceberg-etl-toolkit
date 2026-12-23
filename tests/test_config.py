import json
from copy import deepcopy
from pathlib import Path

import pytest

from iceberg_etl.cli import failure, main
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


def test_reject_duplicate_yaml_key(tmp_path):
    duplicate = tmp_path / "duplicate.yaml"
    duplicate.write_text("source: first\nsource: second\n")
    with pytest.raises(ConfigError, match=r"Duplicate YAML key 'source' \(line 2\)"):
        load(duplicate)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"sourc": {}}, r"Unknown keys in configuration: sourc \(did you mean source\?\)"),
        ({"not_nul": ["id"]}, r"not_nul \(did you mean not_null\?\)"),
        ({"source": {"path": "x"}}, "Missing required keys in source: format"),
        ({"source": "x"}, "source must be a mapping"),
        ({"source": {"path": "x", "format": "csv"}}, r"json or parquet \(got 'csv'\)"),
        ({"keys": ["order_id"]}, "keys names 'order_id', which is not declared in schema"),
        ({"keys": "id"}, "keys must be a list"),
        ({"not_null": ["id", "id"]}, "not_null lists id more than once"),
        ({"partitions": ["Id"]}, r"partitions entries must start with a lowercase letter.*'Id'"),
        (
            {"schema": {"id": "long"}},
            r"Unsupported type 'long' for column id; use one of: .*bigint",
        ),
        ({"watermark": "id_text"}, r"got 'id_text', declared as 'missing'"),
    ],
)
def test_config_errors_name_the_problem(change, message):
    with pytest.raises(ConfigError, match=message):
        parse({**raw(), **change})


def test_missing_and_malformed_yaml_say_why(tmp_path):
    with pytest.raises(ConfigError, match="No such file or directory"):
        load(tmp_path / "missing.yaml")
    broken = tmp_path / "broken.yaml"
    broken.write_text("source:\n  path: [unclosed\n")
    with pytest.raises(ConfigError, match=r"Invalid YAML in .*broken.yaml at line \d+"):
        load(broken)
    empty = tmp_path / "empty.yaml"
    empty.write_text("")
    with pytest.raises(ConfigError, match="configuration must be a mapping"):
        load(empty)


def test_validate_cli(capsys):
    assert main(["validate", "--config", str(EXAMPLE)]) == 0
    assert '"event": "configuration_valid"' in capsys.readouterr().out


def test_cli_requires_warehouse(capsys):
    assert main(["run", "--config", str(EXAMPLE)]) == 1
    error = json.loads(capsys.readouterr().err)
    assert error["error"] == "ConfigError"
    assert error["message"] == "--warehouse is required for Spark commands"


def test_cli_prints_config_error_message(tmp_path, capsys):
    bad = tmp_path / "bad.yaml"
    bad.write_text(EXAMPLE.read_text().replace("keys:", "key:", 1))
    assert main(["validate", "--config", str(bad)]) == 1
    error = json.loads(capsys.readouterr().err)
    assert error["event"] == "failed"
    assert "did you mean keys?" in error["message"]


def test_unexpected_errors_report_class_only():
    assert failure(RuntimeError("row 7: secret@example.com")) == {"error": "RuntimeError"}
