# Pipeline configuration and operation

See [orders.yaml](../examples/orders.yaml) for a complete configuration. Run commands from the repository root. Relative input and warehouse paths resolve against the current working directory.

| Setting | Behavior |
| --- | --- |
| `source.path` | File or directory readable by Spark. Glue jobs can override it with a managed S3 input prefix. |
| `source.format` | `json` for one object per line or `parquet`. |
| `target` | Three lowercase identifiers in `catalog.namespace.table` form. The local CLI configures that catalog as a Hadoop catalog. |
| `schema` | Column-to-Spark-type map. Types are `boolean`, `int`, `bigint`, `float`, `double`, `string`, `date`, and `timestamp`. Spark uses UTC. |
| `keys` | One or more non-null columns. The selected batch must contain at most one row per composite key. |
| `not_null` | Additional columns to reject when null in the selected batch. |
| `watermark` | Optional non-null `bigint` source sequence used for incremental reads. |
| `partitions` | Optional identity partition columns used when creating a table. Existing partition specs are managed through Iceberg DDL. |
| `add_columns` | Allows adding new nullable columns to existing tables. Defaults to false. |
| `compact_bytes` | Compaction target file size in bytes. Defaults to 128 MiB, with a range of 1 MiB to 1 GiB. |
| `quarantine` | Optional. Sends rows that fail null or key checks to a separate Iceberg table instead of failing the run. See [Row quarantine](#row-quarantine). |

NDJSON is read with an explicit schema in Spark's fail-fast mode. Unexpected JSON fields are ignored by Spark and absent fields become null. Use `not_null` for required values. The Parquet dataset schema must match the configured columns and types. Use bounded batches whose files share one physical schema. Schema evolution adds optional top-level fields. Historical rows read null for fields added later.

## Incremental ingestion

Publish immutable, complete batches in sequence order. Every row that becomes visible after a run must have a watermark strictly above that run's committed checkpoint. Rows sharing a watermark must become visible together before a run starts. Keep files stable for the duration of a run, and consolidate multiple updates to one key before publishing a batch.

The checkpoint is `MAX(watermark)` in the current Iceberg target. The runner filters incoming rows to values above that checkpoint and merges the selected batch in one Iceberg data commit. For an empty or missing target, it processes all available rows. Re-running after an uncertain commit reads the current target and skips committed data. Validation failures prevent the merge. Table creation and additive DDL use separate transactions after batch validation.

Run one writer per target and schedule compaction outside ingestion windows. The local CLI relies on the scheduler or operator to serialize runs, while the example Glue job limits itself to one concurrent run. External writers, deletions, and changes to keys or checkpoint columns can violate the ingestion contract. For backfills or a checkpoint reset, build and validate a new target from a complete input before switching readers. An Iceberg rollback moves the visible checkpoint with the table, so a replay also needs the corresponding source batches.

Without `watermark`, the pipeline upserts every source row on every run. Keys absent from the source remain in the target. Library callers can pass a Spark DataFrame transform in this mode.

```python
from pyspark.sql import functions as F

from iceberg_etl.config import load
from iceberg_etl.pipeline import run
from iceberg_etl.spark import session

config = load("full-replay.yaml")  # Copy orders.yaml and remove its watermark setting.
spark = session(config.table[0], ".state/full-replay", master="local[2]")
try:
    result = run(spark, config, transform=lambda df: df.withColumn("status", F.upper("status")))
    print(result)
finally:
    spark.stop()
```

## Row quarantine

By default, one bad row fails the whole run and nothing is written. Add a `quarantine` block to keep good rows flowing and set bad rows aside for review. See [orders-quarantine.yaml](../examples/orders-quarantine.yaml).

```yaml
quarantine:
  target: lake.demo.orders_rejected  # same catalog as target, different table
  max_fraction: 0.1                  # optional, default 0.1
```

- A row is quarantined when a key, `not_null` column or the watermark is null, or when its key appears more than once in the selected batch. Every row of a duplicate key group is quarantined, because the pipeline cannot tell which copy is correct.
- The quarantine table has the configured columns plus `_etl_reason` (comma-separated reasons such as `null:status` or `duplicate_key`), `_etl_row_hash` and `_etl_quarantined_at`. It is created on the first run and gains new columns together with the target when `add_columns` is true.
- If more than `max_fraction` of the rows being considered fail, the run fails and writes nothing. This stops a broken file from being quietly quarantined in full. Raise the limit to `1` to always quarantine.
- Schema mismatches and unparseable JSON still fail the run, because they usually mean the whole file is wrong.
- Rejected rows are committed to the quarantine table before the good rows are merged into the target. These are two Iceberg commits. If the target merge fails, a retry skips rows already quarantined.
- A row already in the quarantine table, matched by `_etl_row_hash`, is skipped on later runs. Quarantined rows with a watermark above the checkpoint are therefore not counted again. To retry a row, delete it from the quarantine table, publish the fix, and run again.
- The `run` result adds `quarantined`, the number of rows newly quarantined, and `quality`, a count of rows per reason. A row with two reasons counts once under each. `rows` is the number of good rows merged.

```bash
iceberg-etl run --config examples/orders-quarantine.yaml --warehouse .state/warehouse
```

In a fresh warehouse this merges orders `201`, `204` and `205`, reports checkpoint `6`, and quarantines order `202` for a missing status and both copies of order `203` as duplicates.

## Operational commands

- `validate` checks YAML without starting Spark.
- `run` reports selected rows and the resulting checkpoint as JSON.
- `checkpoint` reads the committed high watermark without modifying the table.
- `compact` runs Iceberg's `rewrite_data_files` in bin-pack mode. Compaction rewrites eligible small files without changing logical rows or the checkpoint. Snapshot expiration and orphan cleanup are separate Iceberg operations.

CLI failures return a nonzero exit code and an error class. Use `--debug` in a restricted environment to see the traceback. Spark and service logs can contain source paths or data parsing details. Iceberg retries eligible optimistic commit failures internally. A failed data-quality check requires a corrected batch before retry.

The source prefix may be scanned on each run, and checkpoint reads use a target aggregation. For high-volume pipelines, measure both scans, keep input batches bounded, and choose partition columns that fit your read and write patterns. The local Hadoop catalog requires atomic rename. Use the Glue catalog for S3 warehouses.
