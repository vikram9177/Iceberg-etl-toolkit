import json
import os
from dataclasses import replace

import pytest

from iceberg_etl.config import parse

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from iceberg_etl.spark import session

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    warehouse = tmp_path_factory.mktemp("warehouse")
    active = session("lake", str(warehouse), master="local[2]", jar=os.getenv("ICEBERG_TEST_JAR"))
    active.sparkContext.setLogLevel("ERROR")
    yield active
    active.stop()


def write(path, *records):
    path.write_text("".join(f"{json.dumps(record)}\n" for record in records))


def config(path, table, **changes):
    return parse(
        {
            "source": {"path": str(path), "format": "json"},
            "target": f"lake.demo.{table}",
            "schema": {"id": "bigint", "seq": "bigint", "category": "string"},
            "keys": ["id"],
            "watermark": "seq",
            "not_null": ["category"],
            "partitions": ["category"],
            **changes,
        }
    )


def test_incremental_merge_replay_schema_evolution_and_compaction(spark, tmp_path):
    from iceberg_etl import tables
    from iceberg_etl.pipeline import run
    from iceberg_etl.quality import QualityError

    source = tmp_path / "batch.jsonl"
    cfg = config(source, "incremental")
    write(source, {"id": 1, "seq": 0, "category": "a"}, {"id": 2, "seq": 2, "category": "a"})
    assert tables.checkpoint(spark, cfg) is None
    assert run(spark, cfg) == {"rows": 2, "checkpoint": 2}
    assert run(spark, cfg) == {"rows": 0, "checkpoint": 2}
    write(source, {"id": 1, "seq": 3, "category": "b", "note": "new"})
    evolved = replace(cfg, schema={**cfg.schema, "note": "string"})
    with pytest.raises(QualityError, match="add_columns"):
        run(spark, evolved)
    assert tables.checkpoint(spark, cfg) == 2
    assert run(spark, replace(evolved, add_columns=True)) == {"rows": 1, "checkpoint": 3}
    assert [tuple(row) for row in spark.table(cfg.table_name).orderBy("id").collect()] == [
        (1, 3, "b", "new"),
        (2, 2, "a", None),
    ]
    assert tables.compact(spark, cfg)
    assert tables.checkpoint(spark, cfg) == 3


def test_bad_batches_leave_checkpoint_unchanged(spark, tmp_path):
    from iceberg_etl import tables
    from iceberg_etl.pipeline import run
    from iceberg_etl.quality import QualityError

    source = tmp_path / "batch.jsonl"
    cfg = config(source, "quality")
    write(source, {"id": 1, "seq": 1, "category": "a"})
    run(spark, cfg)

    for invalid_rows, message in [
        ([{"id": 1, "seq": 2}], "Null value"),
        ([{"id": 1, "category": "a"}], "Null value"),
        ([{"id": 1, "seq": 2, "category": "a"}] * 2, "Duplicate merge key"),
    ]:
        write(source, *invalid_rows)
        with pytest.raises(QualityError, match=message):
            run(spark, cfg)
        assert tables.checkpoint(spark, cfg) == 1

    write(source, {"id": "bad-id", "seq": 2, "category": "a"})
    with pytest.raises(Exception, match="MALFORMED_RECORD_IN_PARSING"):
        run(spark, cfg)
    assert tables.checkpoint(spark, cfg) == 1


def test_parquet_full_replay_transform_and_type_validation(spark, tmp_path):
    from pyspark.sql import functions as F

    from iceberg_etl.pipeline import run
    from iceberg_etl.quality import QualityError

    source = tmp_path / "batch.parquet"
    cfg = replace(config(source, "parquet", watermark=None), source_format="parquet")
    spark.createDataFrame([(1, 1, "a")], "id bigint, seq int, category string").write.parquet(
        str(source)
    )
    with pytest.raises(QualityError, match=r"types=\['seq'\]"):
        run(spark, cfg)
    spark.createDataFrame([(1, 1, "a")], "id bigint, seq bigint, category string").write.mode(
        "overwrite"
    ).parquet(str(source))
    assert run(
        spark, cfg, transform=lambda batch: batch.withColumn("category", F.upper("category"))
    ) == {"rows": 1, "checkpoint": None}
    assert spark.table(cfg.table_name).first().category == "A"


def test_compaction_rewrites_small_files_within_a_partition(spark, tmp_path):
    from iceberg_etl import tables
    from iceberg_etl.pipeline import run

    source = tmp_path / "batch.jsonl"
    cfg = config(source, "small_files")
    for sequence in range(1, 6):
        write(source, {"id": sequence, "seq": sequence, "category": "a"})
        run(spark, cfg)

    rewrites = tables.compact(spark, cfg)
    assert rewrites[0]["rewritten_data_files_count"] == 5
    assert rewrites[0]["added_data_files_count"] == 1
    assert tables.checkpoint(spark, cfg) == 5
    assert spark.table(cfg.table_name).count() == 5


def test_classify_flags_null_and_duplicate_rows(spark):
    from iceberg_etl.quality import REASONS, classify, summarize

    frame = spark.createDataFrame(
        [(1, 1, "a"), (2, 2, None), (3, 3, "a"), (3, 4, "b"), (None, 5, "a"), (4, None, None)],
        "id bigint, seq bigint, category string",
    )
    classified = classify(frame, ("id", "category", "seq"), ("id",))
    assert {row.seq: row[REASONS] for row in classified.collect()} == {
        1: [],
        2: ["null:category"],
        3: ["duplicate_key"],
        4: ["duplicate_key"],
        5: ["null:id"],
        None: ["null:category", "null:seq"],
    }
    assert summarize(classified) == (
        6,
        5,
        {"duplicate_key": 2, "null:category": 2, "null:id": 1, "null:seq": 1},
    )


def test_quarantine_diverts_bad_rows_and_is_idempotent(spark, tmp_path):
    from iceberg_etl import tables
    from iceberg_etl.pipeline import run
    from iceberg_etl.quality import QualityError

    source = tmp_path / "batch.jsonl"
    cfg = config(
        source,
        "quarantined",
        quarantine={"target": "lake.demo.quarantined_rejects", "max_fraction": 0.5},
    )
    rejects = cfg.quarantine.table_name
    write(
        source,
        {"id": 1, "seq": 1, "category": "a"},
        {"id": 2, "seq": 2, "category": "a"},
        {"id": 3, "seq": 3},
        {"id": 4, "seq": 4, "category": "b"},
        {"id": 5, "seq": 5, "category": "b"},
        {"id": 5, "seq": 6, "category": "c"},
    )
    assert run(spark, cfg) == {
        "rows": 3,
        "checkpoint": 4,
        "quarantined": 3,
        "quality": {"duplicate_key": 2, "null:category": 1},
    }
    assert sorted(row.id for row in spark.table(cfg.table_name).collect()) == [1, 2, 4]
    assert sorted((row.id, row.seq, row._etl_reason) for row in spark.table(rejects).collect()) == [
        (3, 3, "null:category"),
        (5, 5, "duplicate_key"),
        (5, 6, "duplicate_key"),
    ]

    # The duplicates sit above the checkpoint, but rows already quarantined are skipped.
    assert run(spark, cfg) == {"rows": 0, "checkpoint": 4, "quarantined": 0, "quality": {}}
    assert spark.table(rejects).count() == 3

    # Deleting a row from quarantine makes the next run consider it again.
    spark.sql(f"DELETE FROM {rejects} WHERE seq = 6")
    write(source, {"id": 5, "seq": 6, "category": "c"})
    assert run(spark, cfg)["rows"] == 1
    assert tables.checkpoint(spark, cfg) == 6

    write(source, {"id": 6, "seq": 7}, {"id": 7, "seq": 8}, {"id": 8, "seq": 9, "category": "a"})
    with pytest.raises(QualityError, match="above quarantine.max_fraction"):
        run(spark, cfg)
    assert tables.checkpoint(spark, cfg) == 6
    assert spark.table(rejects).count() == 2


def test_quarantine_captures_null_watermarks(spark, tmp_path):
    from iceberg_etl.pipeline import run

    source = tmp_path / "batch.jsonl"
    cfg = config(
        source,
        "null_watermark",
        quarantine={"target": "lake.demo.null_watermark_rejects", "max_fraction": 1},
    )
    write(source, {"id": 1, "seq": 1, "category": "a"})
    run(spark, cfg)
    write(source, {"id": 2, "category": "a"}, {"id": 3, "seq": 2, "category": "a"})
    assert run(spark, cfg) == {
        "rows": 1,
        "checkpoint": 2,
        "quarantined": 1,
        "quality": {"null:seq": 1},
    }
    assert [row.id for row in spark.table(cfg.quarantine.table_name).collect()] == [2]
