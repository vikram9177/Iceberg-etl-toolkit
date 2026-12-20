"""Validate Spark schemas and reject invalid batches before writes."""

from functools import reduce
from operator import or_

from pyspark.sql import functions as F


class QualityError(ValueError):
    """A schema or data quality check failed."""


def types(frame):
    return {field.name: field.dataType.simpleString() for field in frame.schema.fields}


def require_schema(frame, expected):
    actual = types(frame)
    missing = sorted(expected.keys() - actual.keys())
    extra = sorted(actual.keys() - expected.keys())
    incompatible = sorted(
        name for name in expected.keys() & actual.keys() if expected[name] != actual[name]
    )
    if missing or extra or incompatible:
        raise QualityError(
            f"Schema mismatch (missing={missing}, extra={extra}, types={incompatible})"
        )


def require_non_null(frame, names):
    if names and frame.where(reduce(or_, (F.col(name).isNull() for name in names))).take(1):
        raise QualityError(f"Null value in required columns {', '.join(names)}")


def require_unique(frame, keys):
    groups = frame.groupBy(*keys).agg(F.count(F.lit(1)).alias("_etl_key_count"))
    if groups.where(F.col("_etl_key_count") > 1).take(1):
        raise QualityError(f"Duplicate merge key in batch ({', '.join(keys)})")


REASONS = "_etl_reasons"


def classify(frame, required, keys):
    """Add an array column listing why each row fails the null and key checks.

    Valid rows get an empty array. Every row in a duplicate key group is flagged, because the
    pipeline cannot know which copy is correct. Rows with a null key are flagged as null only.
    """
    from pyspark.sql import Window

    key_present = reduce(lambda left, right: left & right, (F.col(k).isNotNull() for k in keys))
    duplicates = F.count(F.lit(1)).over(Window.partitionBy(*keys)) > 1
    checks = [F.when(F.col(name).isNull(), F.lit(f"null:{name}")) for name in required]
    checks.append(F.when(key_present & duplicates, F.lit("duplicate_key")))
    return frame.withColumn(REASONS, F.filter(F.array(*checks), lambda item: item.isNotNull()))


def summarize(classified):
    """Count total rows, rejected rows and rows per failure reason."""
    reasons = classified.select(F.explode(REASONS).alias("reason")).groupBy("reason").count()
    totals = classified.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(F.size(REASONS) > 0, 1).otherwise(0)).alias("rejected"),
    ).first()
    return (
        totals["rows"],
        totals["rejected"] or 0,
        {row["reason"]: row["count"] for row in reasons.orderBy("reason").collect()},
    )
