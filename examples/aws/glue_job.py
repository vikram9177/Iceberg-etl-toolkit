"""AWS Glue 5.0 entry point for file-to-Iceberg ingestion."""

import sys
from dataclasses import replace

import boto3
import yaml
from awsglue.utils import getResolvedOptions
from botocore.config import Config

from iceberg_etl.cli import event, execute
from iceberg_etl.config import UniqueMappingLoader, parse
from iceberg_etl.spark import session


def main():
    args = getResolvedOptions(sys.argv, ["CONFIG_BUCKET", "CONFIG_KEY", "SOURCE_PATH", "WAREHOUSE"])
    s3 = boto3.client("s3", config=Config(retries={"mode": "standard", "total_max_attempts": 5}))
    obj = s3.get_object(Bucket=args["CONFIG_BUCKET"], Key=args["CONFIG_KEY"])
    with obj["Body"] as body:
        raw = body.read(65_537)
    if len(raw) > 65_536:
        raise ValueError("Pipeline configuration exceeds 64 KiB")
    config = replace(
        parse(yaml.load(raw.decode(), Loader=UniqueMappingLoader)),
        source_path=args["SOURCE_PATH"],
    )
    spark = session(config.table[0], args["WAREHOUSE"], backend="glue")
    try:
        event("info", "started", table=config.label, command="run")
        result = execute(spark, config, "run")
        event("info", "completed", table=config.label, command="run", **result)
    except Exception as exc:
        event("error", "failed", table=config.label, error=type(exc).__name__)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
