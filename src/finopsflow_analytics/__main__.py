"""Command line entry point for the analytics foundation."""

import argparse
from collections.abc import Sequence
from pathlib import Path

from .billing_schema import migrate_database
from .database import AnalyticsError, initialize_database, load_config


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="FinOpsFlow Analytics DuckDB foundation")
    subcommands = parser.add_subparsers(dest="command", required=True)
    init = subcommands.add_parser("init", help="initialize the five analytics schemas")
    init.add_argument(
        "--config",
        type=Path,
        default=Path("config/analytics.toml"),
        help="TOML config path, relative to the working directory by default",
    )
    migrate = subcommands.add_parser("migrate", help="apply the billing schema to an existing database")
    migrate.add_argument(
        "--config",
        type=Path,
        required=True,
        help="TOML config selecting the database to migrate",
    )
    migrate.add_argument(
        "--target-version", type=int, choices=(1, 2), default=1,
        help="billing schema target (default: 1; select 2 explicitly for artifact evidence)",
    )
    args = parser.parse_args(argv)

    try:
        config = load_config(args.config, project_root=Path.cwd())
        if args.command == "init":
            initialize_database(config)
            message = "Analytics schemas ready"
        else:
            applied = migrate_database(config, target_version=args.target_version)
            status = "applied" if applied else "already current"
            message = f"Billing schema v{args.target_version} {status}"
    except AnalyticsError as exc:
        operation = "initialization" if args.command == "init" else "migration"
        parser.exit(1, f"Analytics {operation} failed: {exc}\n")

    print(f"{message} in {config.path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
