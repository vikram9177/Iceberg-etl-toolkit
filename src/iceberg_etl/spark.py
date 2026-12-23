"""Create Spark sessions with an Iceberg Hadoop or AWS Glue catalog."""

from pyspark.sql import SparkSession

from .config import ConfigError, identifier

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.1"


def session(catalog, warehouse, backend="hadoop", master=None, jar=None, glue_catalog_id=None):
    identifier(catalog)
    prefix = f"spark.sql.catalog.{catalog}"
    builder = (
        SparkSession.builder.appName("iceberg-etl")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.caseSensitive", "true")
        .config(prefix, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{prefix}.warehouse", warehouse)
    )
    if backend == "hadoop":
        if not warehouse or "://" in warehouse and not warehouse.startswith(("file://", "hdfs://")):
            raise ConfigError(
                "Hadoop catalog requires a filesystem with atomic rename; use a local path, "
                "file:// or hdfs:// warehouse, or the Glue catalog for S3"
            )
        builder = builder.config(f"{prefix}.type", "hadoop")
        if jar:
            builder = builder.config("spark.jars", jar)
        else:
            builder = builder.config("spark.jars.packages", ICEBERG_PACKAGE)
        if master:
            builder = builder.master(master).config("spark.sql.shuffle.partitions", "4")
    elif backend == "glue":
        if not warehouse.startswith("s3://"):
            raise ConfigError("Glue warehouse must be an s3:// URI")
        builder = builder.config(
            f"{prefix}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog"
        ).config(f"{prefix}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        if glue_catalog_id:
            builder = builder.config(f"{prefix}.glue.id", glue_catalog_id)
    else:
        raise ConfigError("Unknown catalog backend")
    return builder.getOrCreate()
