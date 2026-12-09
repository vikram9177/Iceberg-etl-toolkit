# Security policy

This new project has no long-term support branches. The maintainers prioritize vulnerabilities affecting the current main branch and the latest release when one exists.

Use [GitHub private vulnerability reporting](https://github.com/vikram9177/Iceberg-etl-toolkit/security) if enabled. If unavailable, use a private maintainer contact if listed on GitHub. Share affected versions, impact, and reproduction steps with synthetic inputs. Keep credentials, production row data, and confidential logs out of public issues.

Deploy with IAM roles or short-lived credentials from standard AWS providers. Treat pipeline configuration and input prefixes as trusted operator inputs, restrict write access to them, and review S3, Glue, Lake Formation, Spark logging, and retention settings for your environment.
