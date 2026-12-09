# Contributing

Open an issue for a substantial behavior change and describe the source and sink contract it would affect. Use synthetic fixtures and reproduce bugs with a small batch where possible.

Set up the Python environment in the [quick start](README.md#local-quick-start), then run:

```bash
ruff check .
ruff format --check .
pytest -q
```

Run `pytest -q -m 'not integration'` for configuration tests without Spark. Set `ICEBERG_TEST_JAR` to a local Iceberg runtime JAR to skip Maven resolution in the integration suite. For changes to the AWS examples, build the Glue wheel bundle and synthesize the stack using the [AWS guide](docs/aws.md). Run the resulting pipeline against synthetic data before proposing any changes to its checkpoint semantics.

Document limitations and deployment implications in the pull request. By contributing, you agree to license your changes under the repository's MIT license.
