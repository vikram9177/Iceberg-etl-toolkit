"""Command-line entry point and JSON event output."""

import argparse
import json
import os
import sys
from datetime import datetime, timezone

from .config import ConfigError, load


def event(level, name, **fields):
    record = {
        "time": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "event": name,
        **fields,
    }
    print(json.dumps(record), file=sys.stderr if level == "error" else sys.stdout, flush=True)


def failure(exc):
    """Describe an exception for the failed event.

    The toolkit's own errors name settings and columns, never row values, so their messages
    are printed. Other errors (Spark, AWS) can echo source data and are reported by class only.
    """
    explained = [ConfigError]
    # quality imports Spark; it is only loaded if a quality check could have raised.
    quality = sys.modules.get(f"{__package__}.quality")
    if quality is not None:
        explained.append(quality.QualityError)
    fields = {"error": type(exc).__name__}
    if isinstance(exc, tuple(explained)):
        fields["message"] = str(exc)
    return fields


def execute(spark, config, command):
    from . import tables
    from .pipeline import run

    if command == "run":
        return run(spark, config)
    if command == "checkpoint":
        return {"checkpoint": tables.checkpoint(spark, config)}
    return {"rewrites": [row.asDict() for row in tables.compact(spark, config)]}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("validate", "run", "checkpoint", "compact"))
    parser.add_argument("--config", required=True)
    parser.add_argument("--warehouse")
    parser.add_argument("--master", default="local[2]")
    parser.add_argument(
        "--iceberg-jar",
        default=os.getenv("ICEBERG_RUNTIME_JAR"),
        help="Use an existing Iceberg runtime JAR (also set via ICEBERG_RUNTIME_JAR)",
    )
    parser.add_argument("--debug", action="store_true", help="Show full exception tracebacks")
    args = parser.parse_args(argv)
    spark = None
    try:
        config = load(args.config)
        fields = {"table": config.label, "command": args.command}
        if args.command == "validate":
            event("info", "configuration_valid", **fields)
            return 0
        if not args.warehouse:
            raise ConfigError("--warehouse is required for Spark commands")

        from .spark import session

        spark = session(config.table[0], args.warehouse, master=args.master, jar=args.iceberg_jar)
        event("info", "started", **fields)
        event("info", "completed", **fields, **execute(spark, config, args.command))
        return 0
    except Exception as exc:
        if args.debug:
            raise
        event("error", "failed", **failure(exc), command=args.command)
        return 1
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
