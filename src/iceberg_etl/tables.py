"""Iceberg table operations using identifiers validated by the configuration parser."""

from pyspark.sql import functions as F

from .quality import QualityError, types


def quoted(name):
    return f"`{name}`"


def definition(schema):
    return ", ".join(f"{quoted(name)} {dtype}" for name, dtype in schema.items())


def exists(spark, config):
    return spark.catalog.tableExists(config.table_name)


def checkpoint(spark, config):
    if config.watermark is None or not exists(spark, config):
        return None
    return spark.table(config.table_name).agg(F.max(config.watermark)).first()[0]


QUARANTINE_COLUMNS = {
    "_etl_reason": "string",
    "_etl_row_hash": "string",
    "_etl_quarantined_at": "timestamp",
}


def ensure(spark, parts, schema, partitions, add_columns):
    """Create a format v2 table or add new optional columns."""
    table = ".".join(map(quoted, parts))
    if not spark.catalog.tableExists(table):
        catalog, namespace, _ = parts
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {quoted(catalog)}.{quoted(namespace)}")
        partition_sql = ""
        if partitions:
            partition_sql = "PARTITIONED BY (" + ", ".join(map(quoted, partitions)) + ")"
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {table} ({definition(schema)}) USING iceberg "
            f"{partition_sql} TBLPROPERTIES ('format-version'='2', "
            "'write.distribution-mode'='hash', 'commit.retry.num-retries'='4')"
        )
    actual = types(spark.table(table))
    incompatible = sorted(name for name, dtype in actual.items() if schema.get(name) != dtype)
    if incompatible:
        raise QualityError(
            f"Columns removed or changed in {'.'.join(parts)}: {', '.join(incompatible)}"
        )
    additions = {name: dtype for name, dtype in schema.items() if name not in actual}
    if additions:
        if not add_columns:
            raise QualityError("New columns require add_columns: true")
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({definition(additions)})")


def prepare(spark, config):
    """Create or evolve the target table, and the quarantine table when configured."""
    ensure(spark, config.table, config.schema, config.partitions, config.add_columns)
    if config.quarantine is not None:
        ensure(
            spark,
            config.quarantine.table,
            {**config.schema, **QUARANTINE_COLUMNS},
            (),
            config.add_columns,
        )


def quarantine(spark, config, view):
    """Insert rejected rows, skipping rows already quarantined.

    The view must hold at most one row per _etl_row_hash.
    """
    columns = {**config.schema, **QUARANTINE_COLUMNS}
    names = ", ".join(map(quoted, columns))
    values = ", ".join(f"s.{quoted(name)}" for name in columns)
    spark.sql(
        f"MERGE INTO {config.quarantine.table_name} t USING {quoted(view)} s "
        "ON t.`_etl_row_hash` = s.`_etl_row_hash` "
        f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
    )


def merge(spark, config, view):
    on = " AND ".join(f"t.{quoted(name)} = s.{quoted(name)}" for name in config.keys)
    condition = ""
    if config.watermark:
        watermark = quoted(config.watermark)
        condition = f" AND (t.{watermark} IS NULL OR s.{watermark} > t.{watermark})"
    names = ", ".join(map(quoted, config.schema))
    values = ", ".join(f"s.{quoted(name)}" for name in config.schema)
    assignments = ", ".join(f"t.{quoted(name)} = s.{quoted(name)}" for name in config.schema)
    spark.sql(
        f"MERGE INTO {config.table_name} t USING {quoted(view)} s ON {on} "
        f"WHEN MATCHED{condition} THEN UPDATE SET {assignments} "
        f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
    )


def compact(spark, config):
    catalog, namespace, table = config.table
    return spark.sql(
        f"CALL {quoted(catalog)}.system.rewrite_data_files("
        f"table => '{namespace}.{table}', strategy => 'binpack', "
        f"options => map('target-file-size-bytes', '{config.compact_bytes}'))"
    ).collect()
