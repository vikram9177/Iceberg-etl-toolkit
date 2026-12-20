# Iceberg ETL Toolkit

A new MIT-licensed open-source initiative for small data teams building batch data lakes with Apache Iceberg, PySpark, and AWS. Define a file-to-table pipeline in YAML, run it locally, and deploy the same pipeline to AWS Glue when you need a shared catalog and managed compute.

- Keyed Iceberg `MERGE` from NDJSON or Parquet, with validation before each write and optional quarantine of rows that fail null or key checks.
- Incremental ingestion with a checkpoint derived from the committed target table.
- Iceberg v2 table creation, identity partitioning, opt-in nullable column additions, and bin-pack compaction.
- JSON application events, Iceberg commit retries, and AWS SDK retries.
- A Glue ETL entry point, S3 and Glue Data Catalog integration, and a CDK construct with a Lambda launcher and a Standard Step Functions workflow.

```mermaid
flowchart LR
    Config["Pipeline YAML"] --> Job["PySpark ETL"]
    Input["NDJSON or Parquet · local files or S3"] --> Job
    Job --> Quality["Schema, null and key checks"]
    Quality --> Merge["Iceberg MERGE"]
    Merge --> Table["Iceberg v2 table"]
    Table --> Checkpoint["MAX(sequence) in committed rows"]
    Checkpoint --> Job
    Lambda["AWS Lambda"] --> Workflow["Step Functions"]
    Workflow --> Job
    Table --> Catalog["Local Hadoop catalog or AWS Glue Data Catalog"]
```

## Local quick start

From the repository root, use Python 3.10–3.12 and Java 17. The first Spark run downloads the Iceberg 1.10.1 runtime for Spark 3.5 and Scala 2.12 from Maven. For offline use, supply the matching runtime with `--iceberg-jar /path/to/iceberg-runtime.jar`.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[local,dev]'
export SPARK_LOCAL_IP=127.0.0.1

iceberg-etl validate --config examples/orders.yaml
iceberg-etl run --config examples/orders.yaml --warehouse .state/warehouse
iceberg-etl run --config examples/orders.yaml --warehouse .state/warehouse
iceberg-etl checkpoint --config examples/orders.yaml --warehouse .state/warehouse
```

In a fresh warehouse, the first run writes two rows and reports checkpoint `2`. The second writes zero rows. To apply the next synthetic batch, change the source path in a copy of the configuration and keep the same target.

```bash
mkdir -p .state
sed 's|examples/orders.jsonl|examples/orders-next.jsonl|' examples/orders.yaml > .state/orders-next.yaml
iceberg-etl run --config .state/orders-next.yaml --warehouse .state/warehouse
iceberg-etl compact --config examples/orders.yaml --warehouse .state/warehouse
```

The second batch updates order `101`, inserts order `103`, and advances the checkpoint to `4`. Compaction may rewrite zero files if the table has too few small files in each partition.

## Docker quick start

The image includes Java, PySpark, and the checksum-verified Iceberg runtime.

```bash
docker build -t iceberg-etl .
docker volume create iceberg-etl-data
docker run --rm -v iceberg-etl-data:/state iceberg-etl run \
  --config examples/orders.yaml --warehouse /state/warehouse
docker run --rm -v iceberg-etl-data:/state iceberg-etl checkpoint \
  --config examples/orders.yaml --warehouse /state/warehouse
```

## Repository guide

| Path | Contents |
| --- | --- |
| `src/iceberg_etl/` | YAML parsing, Spark sessions, ETL, quality checks, catalog operations, and CLI |
| `examples/` | Synthetic orders, sample configuration, and AWS entry points |
| `infra/` | TypeScript CDK construct and example stack |
| `tests/` | Configuration unit tests and local Spark and Iceberg integration tests |
| `docs/` | Pipeline contract, AWS deployment guide, and roadmap |

- [Pipeline configuration and operating contract](docs/usage.md)
- [AWS deployment and orchestration](docs/aws.md)
- [Roadmap](docs/roadmap.md)
- [Contributing](CONTRIBUTING.md) · [Code of conduct](CODE_OF_CONDUCT.md) · [Security](SECURITY.md) · [Changelog](CHANGELOG.md) · [License](LICENSE)
