# Changelog

## Unreleased

- CLI and Glue `failed` events now include a `message` for configuration and data-quality errors, so users can see what to fix without `--debug`. Other errors still report only their class.
- Configuration errors now name the setting and value at fault, suggest the closest key for typos, and give the line for duplicate keys and YAML syntax errors.
- Added the first configuration-driven PySpark and Iceberg batch pipeline, including schema checks, target-derived checkpoints, keyed merge, and compaction.
- Added Docker and synthetic local examples, plus an AWS Glue job, Lambda launcher, and CDK infrastructure.
- Added tests, GitHub Actions CI, and documentation for local and AWS operation.
