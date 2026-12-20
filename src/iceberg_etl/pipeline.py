"""Read a file batch, validate it, and commit a keyed Iceberg MERGE."""

from uuid import uuid4

from pyspark.sql import functions as F

from . import tables
from .config import ConfigError
from .quality import (
    REASONS,
    QualityError,
    classify,
    require_non_null,
    require_schema,
    require_unique,
    summarize,
    types,
)

HASH = "_etl_row_hash"


def run(spark, config, transform=None):
    """Run a pipeline, optionally applying a callable to the selected batch.

    Transforms are supported in full replay mode and must preserve the configured schema.
    """
    if transform is not None and config.watermark:
        raise ConfigError("Transforms are supported only in full replay mode")
    existing = tables.exists(spark, config)
    if existing and config.watermark:
        if types(spark.table(config.table_name)).get(config.watermark) != "bigint":
            raise QualityError("Existing target must contain the configured bigint watermark")
    previous = tables.checkpoint(spark, config)
    if config.source_path.startswith("s3://") and not spark.conf.get(
        f"spark.sql.catalog.{config.table[0]}.catalog-impl", ""
    ).endswith(".GlueCatalog"):
        raise ConfigError("Use the Glue runtime for s3:// sources or configure Hadoop s3a://")
    reader = spark.read.format(config.source_format)
    if config.source_format == "json":
        reader = reader.option("mode", "FAILFAST").schema(tables.definition(config.schema))
    source = reader.load(config.source_path)
    require_schema(source, config.schema)

    if config.watermark:
        watermark = F.col(config.watermark)
        if config.quarantine is None:
            # Reject null watermarks before the filter can silently remove them.
            require_non_null(source, (config.watermark,))
        if previous is not None:
            # Keep null watermarks so quarantine mode can capture them.
            source = source.where(watermark.isNull() | (watermark > previous))

    if transform is not None:
        source = transform(source)
        require_schema(source, config.schema)
    required = tuple(
        dict.fromkeys(
            (*config.keys, *config.not_null, *((config.watermark,) if config.watermark else ()))
        )
    )
    if config.quarantine is not None:
        return _run_with_quarantine(spark, config, source, required)

    batch = source.persist()
    try:
        require_non_null(batch, required)
        require_unique(batch, config.keys)
        count = batch.count()
        tables.prepare(spark, config)
        _merge(spark, count, batch, lambda view: tables.merge(spark, config, view))
        return {"rows": count, "checkpoint": tables.checkpoint(spark, config)}
    finally:
        batch.unpersist()


def _run_with_quarantine(spark, config, source, required):
    row_hash = F.sha2(F.to_json(F.struct(*(F.col(name) for name in config.schema))), 256)
    source = source.withColumn(HASH, row_hash)
    if spark.catalog.tableExists(config.quarantine.table_name):
        # A row already in quarantine is never reconsidered. Delete it there to retry it.
        known = spark.table(config.quarantine.table_name).select(HASH)
        source = source.join(known, HASH, "left_anti")
    batch = classify(source, required, config.keys).persist()
    try:
        total, rejected, reasons = summarize(batch)
        if total and rejected / total > config.quarantine.max_fraction:
            raise QualityError(
                f"{rejected} of {total} rows failed quality checks, above "
                f"quarantine.max_fraction {config.quarantine.max_fraction}"
            )
        valid = batch.where(F.size(REASONS) == 0).drop(REASONS, HASH)
        bad = (
            batch.where(F.size(REASONS) > 0)
            .withColumn("_etl_reason", F.array_join(REASONS, ","))
            .withColumn("_etl_quarantined_at", F.current_timestamp())
            .drop(REASONS)
            .dropDuplicates([HASH])
        )
        tables.prepare(spark, config)
        # Commit rejects first. If the target merge then fails, a retry skips them.
        _merge(spark, rejected, bad, lambda view: tables.quarantine(spark, config, view))
        _merge(spark, total - rejected, valid, lambda view: tables.merge(spark, config, view))
        return {
            "rows": total - rejected,
            "checkpoint": tables.checkpoint(spark, config),
            "quarantined": rejected,
            "quality": reasons,
        }
    finally:
        batch.unpersist()


def _merge(spark, count, frame, write):
    if not count:
        return
    view = f"iceberg_etl_{uuid4().hex}"
    frame.createOrReplaceTempView(view)
    try:
        write(view)
    finally:
        spark.catalog.dropTempView(view)
