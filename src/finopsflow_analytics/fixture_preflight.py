"""Read-only preflight for one bounded billing fixture and its v1 manifest."""

import argparse
from collections.abc import Sequence
from decimal import Context
import json
from pathlib import Path

from .ingestion import FixtureIngestionError, ValidationRejected, _MAX_FIXTURE_BYTES, _MAX_ROWS, _prepare
from .manifest_validation import ManifestError, _MAX_JSON, parse_manifest
from .parquet_validation import ParquetValidationError


_COST_FIELDS = ("BilledCost", "EffectiveCost")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path, help="version 1 manifest for one artifact")
    parser.add_argument("--landing", required=True, type=Path, help="approved fixture directory")
    parser.add_argument("--scratch", required=True, type=Path, help="separate disposable scratch directory")
    parser.add_argument("--expected-rows", required=True, type=int, help="independently established logical row count")
    args = parser.parse_args(argv)
    if not 0 <= args.expected_rows <= _MAX_ROWS:
        parser.error(f"expected rows must be between 0 and {_MAX_ROWS}")

    try:
        try:
            with args.manifest.open("rb") as stream:
                entries = parse_manifest(stream.read(_MAX_JSON + 1))
        except OSError:
            raise ManifestError("could not read the specified manifest") from None
        if len(entries) != 1:
            raise ManifestError("preflight requires exactly one artifact")
        (entry, records), = _prepare(args.landing, args.scratch, entries, _MAX_FIXTURE_BYTES)
        if len(records) != args.expected_rows:
            raise FixtureIngestionError(f"row count mismatch: expected {args.expected_rows}, read {len(records)}")
    except ValidationRejected as exc:
        issue = exc.issues[0]
        parser.exit(1, f"Fixture preflight failed: {exc}; first issue at ordinal {issue.ordinal}, "
                       f"{issue.result.source_field}: {issue.result.classification}\n")
    except (ManifestError, ParquetValidationError, FixtureIngestionError) as exc:
        parser.exit(1, f"Fixture preflight failed: {exc}\n")
    except OSError:
        parser.exit(1, "Fixture preflight failed: could not access landing or scratch\n")

    # DECIMAL(24,13) times the fixture row cap fits exactly at precision 38.
    context = Context(prec=38)
    groups: dict[str | None, list] = {}
    for record in records:
        currency = dict(record.source_text)["BillingCurrency"]
        bucket = groups.setdefault(currency, [0, None, None])
        bucket[0] += 1
        fields = {field.source_field: field.value for field in record.fields}
        for index, name in enumerate(_COST_FIELDS, 1):
            value = fields[name]
            if value is not None:
                prior = bucket[index]
                bucket[index] = value if prior is None else context.add(prior, value)

    totals = []
    for currency in sorted(groups, key=lambda value: (value is None, value or "")):
        count, billed, effective = groups[currency]
        totals.append({
            "billing_currency": currency,
            "row_count": count,
            "billed_cost": format(billed, "f") if billed is not None else None,
            "effective_cost": format(effective, "f") if effective is not None else None,
        })
    print(json.dumps({
        "status": "fixture_preflight_passed",
        "artifact": entry.path,
        "row_count": len(records),
        "totals_by_currency": totals,
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
