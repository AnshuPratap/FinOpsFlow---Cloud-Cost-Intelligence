"""Regenerate a disposable, populated Unit Economics integration snapshot."""

import argparse
from contextlib import closing
import csv
from dataclasses import asdict
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
from tempfile import mkdtemp

import duckdb

from .billing_schema import FOCUS_SOURCE_FIELDS, migrate_database
from .database import DatabaseConfig, connect_database, initialize_database
from .ingestion import ingest_fixture
from .manifest_validation import ManifestEntry
from .unit_economics_billing import install_billing_input_view


SNAPSHOT = "finopsflow-ue-synthetic.duckdb"
# Currency, EffectiveCost, BilledCost, resource, fixture date day, exclusion.
_CHARGES = (
    ("USD", "100", "110", "cpu", 1, False),
    ("USD", "-20", "-20", "cpu", 1, False),
    ("USD", "0", "0", "cpu", 1, False),
    ("USD", "120", "124", "cpu", 2, False),
    ("USD", "10", "11", "unmapped", 2, False),
    ("USD", None, "7", "cpu", 2, False),
    (None, "0", "0", "cpu", 2, False),
    ("USD", "3", "4", "cpu", None, False),
    ("USD", "2", "2.5", "cpu", 2, True),
    ("EUR", "40", "42", "storage", 1, False),
    ("EUR", "-5", "-5", "storage", 1, False),
    ("EUR", "45", "46", "storage", 2, False),
    ("EUR", "0", "0", "storage", 2, False),
    (None, None, None, "cpu", None, False),
)


def _write_source(source: Path) -> None:
    with source.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, FOCUS_SOURCE_FIELDS, quoting=csv.QUOTE_NOTNULL, restval=None)
        writer.writeheader()
        for currency, effective, billed, resource, day, _ in _CHARGES:
            european = currency == "EUR"
            writer.writerow({
                "BillingCurrency": currency, "EffectiveCost": effective, "BilledCost": billed,
                "ResourceId": resource, "ProviderName": "Example Cloud EU" if european else "Example Cloud US",
                "BillingAccountId": "demo-eu" if european else "demo-us",
                "ServiceName": "Object Storage" if european else "Compute",
                "ServiceCategory": "Storage" if european else "Compute",
                "RegionId": "demo-eur" if european else "demo-usa",
                "ChargeCategory": "Credit" if effective and effective.startswith("-") else "Usage",
                "ChargePeriodStart": f"2026-12-{day:02d} 00:00:00" if day else "2026-12-01 23:59:59",
                "BillingPeriodStart": "2026-12-01 00:00:00", "BillingPeriodEnd": "2027-01-01 00:00:00",
                "ConsumedQuantity": "1.00000000000000001", "ConsumedUnit": "GB" if european else "hour",
                "PricingQuantity": "1.25", "PricingUnit": "GB" if european else "hour",
            })


def build_snapshot(output_parent: Path) -> Path:
    """Create a new build directory and publish a closed snapshot within it."""
    parent = output_parent.resolve(strict=True)
    work = Path(mkdtemp(prefix="finopsflow-ue-", dir=parent)).resolve(strict=True)
    if work.parent != parent:
        raise ValueError("Unexpected fixture build directory")
    landing = work / "landing"
    scratch = work / "scratch"
    landing.mkdir()
    scratch.mkdir()
    source = work / "synthetic-source.csv"
    artifact = landing / "synthetic-charges.parquet"
    config = DatabaseConfig(scratch / "fixture.duckdb", scratch / "spill", 1, "256MB", "2GB")
    _write_source(source)
    with source.open(encoding="utf-8", newline="") as stream:
        records = list(csv.reader(stream, quoting=csv.QUOTE_NOTNULL))
    if tuple(records[0]) != FOCUS_SOURCE_FIELDS or len(records) != len(_CHARGES) + 1:
        raise ValueError("Synthetic source shape mismatch")

    with closing(duckdb.connect(config={
        "threads": 1, "memory_limit": "256MB", "max_temp_directory_size": "2GB",
        "temp_directory": str(config.temp_directory),
        "autoinstall_known_extensions": False, "autoload_known_extensions": False,
    })) as writer:
        columns = ", ".join(f'"{column}" VARCHAR' for column in FOCUS_SOURCE_FIELDS)
        writer.execute(f"CREATE TABLE fixture ({columns}, logical_csv_record_ordinal BIGINT)")
        placeholders = ", ".join("?" for _ in range(len(FOCUS_SOURCE_FIELDS) + 1))
        writer.executemany(f"INSERT INTO fixture VALUES ({placeholders})", [
            (*row, ordinal) for ordinal, row in enumerate(records[1:], start=1)
        ])
        writer.execute("COPY fixture TO ? (FORMAT PARQUET)", [artifact.as_posix()])

    entry = ManifestEntry(
        artifact.name, "ue-synthetic-preview", sha256(source.read_bytes()).hexdigest(),
        sha256(artifact.read_bytes()).hexdigest(), artifact.stat().st_size,
    )
    manifest = json.dumps({"version": 1, "entries": [asdict(entry)]}).encode()
    (work / "synthetic-manifest.json").write_bytes(manifest)
    initialize_database(config)
    if not migrate_database(config):
        raise RuntimeError("Expected to apply canonical v1 to a fresh fixture")
    published, = ingest_fixture(config, landing, scratch, manifest)
    policy = [
        (published.source_file_id, ordinal, date(2026, 12, day) if day else None, excluded)
        for ordinal, (_, _, _, _, day, excluded) in enumerate(_CHARGES, start=1)
    ]
    with connect_database(config) as connection:
        install_billing_input_view(connection, fixture_policy=policy)
        connection.execute("CHECKPOINT")

    if config.path.with_suffix(".duckdb.wal").exists():
        raise RuntimeError("Unexpected WAL after closing the synthetic database")
    return config.path.rename(work / SNAPSHOT)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output_parent", type=Path, help="existing private disposable parent directory")
    args = parser.parse_args()
    print(build_snapshot(args.output_parent))


if __name__ == "__main__":
    main()
