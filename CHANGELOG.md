# Changelog

## Unreleased

- Added optional row quarantine. Rows with null required values or duplicate keys go to a separate Iceberg table instead of failing the run, with a `max_fraction` safety limit and per-reason counts in the `run` result.
- Added the first configuration-driven PySpark and Iceberg batch pipeline, including schema checks, target-derived checkpoints, keyed merge, and compaction.
- Added Docker and synthetic local examples, plus an AWS Glue job, Lambda launcher, and CDK infrastructure.
- Added tests, GitHub Actions CI, and documentation for local and AWS operation.
