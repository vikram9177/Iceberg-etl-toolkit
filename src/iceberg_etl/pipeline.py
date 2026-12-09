"""Read a file batch, validate it, and commit a keyed Iceberg MERGE."""

from uuid import uuid4

from pyspark.sql import functions as F

from . import tables
from .config import ConfigError
from .quality import QualityError, require_non_null, require_schema, require_unique, types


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
        # Reject null watermarks before the filter can silently remove them.
        require_non_null(source, (config.watermark,))
        if previous is not None:
            source = source.where(F.col(config.watermark) > previous)

    if transform is not None:
        source = transform(source)
        require_schema(source, config.schema)
    required = tuple(
        dict.fromkeys(
            (*config.keys, *config.not_null, *((config.watermark,) if config.watermark else ()))
        )
    )
    batch = source.persist()
    view = f"iceberg_etl_{uuid4().hex}"
    registered = False
    try:
        require_non_null(batch, required)
        require_unique(batch, config.keys)
        count = batch.count()
        tables.prepare(spark, config)
        if count:
            batch.createOrReplaceTempView(view)
            registered = True
            tables.merge(spark, config, view)
        return {"rows": count, "checkpoint": tables.checkpoint(spark, config)}
    finally:
        if registered:
            spark.catalog.dropTempView(view)
        batch.unpersist()
