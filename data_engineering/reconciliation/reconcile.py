"""Exact Decimal financial and row-count reconciliation across pipeline stages."""

import argparse
from collections import defaultdict
import csv
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Dict, Iterator, List, Tuple

import pandas as pd
import pyarrow.parquet as pq

from data_engineering.ingestion.load_billing_files import discover_csv_files
from data_engineering.schema.focus_schema import MISSING_TOKENS
from data_engineering.utils.io_utils import atomic_staged_file, atomic_write_json

MISSING_CURRENCY_BUCKET = "<MISSING>"


def _normalize_currency_key(value) -> str:
    if value is None:
        return MISSING_CURRENCY_BUCKET
    text = str(value).strip()
    if text in MISSING_TOKENS:
        return MISSING_CURRENCY_BUCKET
    return text


def _to_decimal_or_zero_if_missing(value) -> Tuple[Decimal, bool, bool]:
    """
    Parse a Decimal for reconciliation.
    Returns (value_or_zero_for_sum, is_missing, is_invalid).
    Note: Missing values do NOT mutate records; they contribute 0 to aggregate
    sums while remaining tracked in missing counts.
    """
    if isinstance(value, Decimal):
        return value, False, False
    if value is None:
        return Decimal("0"), True, False
    text = str(value).strip()
    if text in MISSING_TOKENS:
        return Decimal("0"), True, False
    try:
        dec = Decimal(text)
        if not dec.is_finite():
            return Decimal("0"), False, True
        return dec, False, False
    except (InvalidOperation, ValueError):
        return Decimal("0"), False, True


def _iter_reconciliation_batches(
    source_path: Path,
    batch_size: int = 100_000,
) -> Iterator[Tuple[List, List, List]]:
    """Yield (currencies, billed_costs, effective_costs) lists."""
    cols = ["BillingCurrency", "BilledCost", "EffectiveCost"]
    if source_path.is_dir():
        for file in discover_csv_files(source_path):
            reader = pd.read_csv(
                file,
                compression="infer",
                chunksize=batch_size,
                usecols=cols,
                dtype="string",
                keep_default_na=False,
                na_filter=False,
            )
            for chunk in reader:
                yield (
                    chunk["BillingCurrency"].tolist(),
                    chunk["BilledCost"].tolist(),
                    chunk["EffectiveCost"].tolist(),
                )
        return

    name = source_path.name.lower()
    if name.endswith(".parquet"):
        with pq.ParquetFile(source_path) as pf:
            for batch in pf.iter_batches(batch_size=batch_size, columns=cols):
                data = batch.to_pydict()
                yield (
                    data["BillingCurrency"],
                    data["BilledCost"],
                    data["EffectiveCost"],
                )
    elif name.endswith((".csv", ".csv.gz")):
        reader = pd.read_csv(
            source_path,
            compression="infer",
            chunksize=batch_size,
            usecols=cols,
            dtype="string",
            keep_default_na=False,
            na_filter=False,
        )
        for chunk in reader:
            yield (
                chunk["BillingCurrency"].tolist(),
                chunk["BilledCost"].tolist(),
                chunk["EffectiveCost"].tolist(),
            )
    else:
        raise ValueError(f"Unsupported reconciliation source: {source_path}")


def _aggregate_dataset(
    source_path: Path,
    batch_size: int = 100_000,
) -> Dict:
    total_rows = 0
    missing_billed = 0
    invalid_billed = 0
    missing_effective = 0
    invalid_effective = 0

    by_currency: Dict[str, Dict] = defaultdict(
        lambda: {
            "rows": 0,
            "billed_cost": Decimal("0"),
            "effective_cost": Decimal("0"),
        }
    )

    for currencies, billed_list, effective_list in _iter_reconciliation_batches(
        source_path,
        batch_size=batch_size,
    ):
        for curr, billed, effective in zip(currencies, billed_list, effective_list):
            total_rows += 1
            curr_key = _normalize_currency_key(curr)

            b_dec, b_miss, b_inv = _to_decimal_or_zero_if_missing(billed)
            if b_miss:
                missing_billed += 1
            if b_inv:
                invalid_billed += 1

            e_dec, e_miss, e_inv = _to_decimal_or_zero_if_missing(effective)
            if e_miss:
                missing_effective += 1
            if e_inv:
                invalid_effective += 1

            bucket = by_currency[curr_key]
            bucket["rows"] += 1
            bucket["billed_cost"] += b_dec
            bucket["effective_cost"] += e_dec

    return {
        "total_rows": total_rows,
        "missing_billed_cost_rows": missing_billed,
        "invalid_billed_cost_rows": invalid_billed,
        "missing_effective_cost_rows": missing_effective,
        "invalid_effective_cost_rows": invalid_effective,
        "by_currency": dict(by_currency),
    }


def reconcile_datasets(
    raw_path,
    curated_path,
    quarantine_path,
    report_json_path="data/reports/reconciliation_report.json",
    report_csv_path="data/reports/reconciliation_report.csv",
    batch_size: int = 100_000,
) -> Dict:
    """
    Reconcile raw, curated, and quarantined row counts and currency-wise
    BilledCost / EffectiveCost using exact Decimal arithmetic.
    """
    raw_path = Path(raw_path)
    curated_path = Path(curated_path)
    quarantine_path = Path(quarantine_path)
    report_json_path = Path(report_json_path)
    report_csv_path = Path(report_csv_path)

    for p in (raw_path, curated_path, quarantine_path):
        if not p.exists():
            raise FileNotFoundError(f"Reconciliation input not found: {p}")

    raw_stats = _aggregate_dataset(raw_path, batch_size=batch_size)
    curated_stats = _aggregate_dataset(curated_path, batch_size=batch_size)
    quarantine_stats = _aggregate_dataset(quarantine_path, batch_size=batch_size)

    raw_rows = raw_stats["total_rows"]
    curated_rows = curated_stats["total_rows"]
    quarantined_rows = quarantine_stats["total_rows"]
    row_diff = raw_rows - (curated_rows + quarantined_rows)
    row_reconciled = row_diff == 0

    all_currencies = sorted(
        set(raw_stats["by_currency"].keys())
        | set(curated_stats["by_currency"].keys())
        | set(quarantine_stats["by_currency"].keys())
    )

    currency_results = []
    all_currencies_reconciled = True

    for curr in all_currencies:
        r_b = raw_stats["by_currency"].get(
            curr, {"rows": 0, "billed_cost": Decimal("0"), "effective_cost": Decimal("0")}
        )
        c_b = curated_stats["by_currency"].get(
            curr, {"rows": 0, "billed_cost": Decimal("0"), "effective_cost": Decimal("0")}
        )
        q_b = quarantine_stats["by_currency"].get(
            curr, {"rows": 0, "billed_cost": Decimal("0"), "effective_cost": Decimal("0")}
        )

        curr_row_diff = r_b["rows"] - (c_b["rows"] + q_b["rows"])
        billed_diff = r_b["billed_cost"] - (c_b["billed_cost"] + q_b["billed_cost"])
        effective_diff = r_b["effective_cost"] - (
            c_b["effective_cost"] + q_b["effective_cost"]
        )

        curr_ok = (
            curr_row_diff == 0
            and billed_diff == Decimal("0")
            and effective_diff == Decimal("0")
        )
        if not curr_ok:
            all_currencies_reconciled = False

        currency_results.append(
            {
                "currency": curr,
                "raw_rows": r_b["rows"],
                "curated_rows": c_b["rows"],
                "quarantined_rows": q_b["rows"],
                "row_difference": curr_row_diff,
                "raw_billed_cost": str(r_b["billed_cost"]),
                "curated_billed_cost": str(c_b["billed_cost"]),
                "quarantined_billed_cost": str(q_b["billed_cost"]),
                "billed_cost_difference": str(billed_diff),
                "raw_effective_cost": str(r_b["effective_cost"]),
                "curated_effective_cost": str(c_b["effective_cost"]),
                "quarantined_effective_cost": str(q_b["effective_cost"]),
                "effective_cost_difference": str(effective_diff),
                "reconciled": curr_ok,
            }
        )

    passed = row_reconciled and all_currencies_reconciled

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "inputs": {
            "raw_path": str(raw_path),
            "curated_path": str(curated_path),
            "quarantine_path": str(quarantine_path),
        },
        "row_reconciliation": {
            "raw_rows": raw_rows,
            "curated_rows": curated_rows,
            "quarantined_rows": quarantined_rows,
            "curated_plus_quarantined": curated_rows + quarantined_rows,
            "difference": row_diff,
            "reconciled": row_reconciled,
        },
        "data_notes": {
            "missing_currency_bucket": MISSING_CURRENCY_BUCKET,
            "raw_invalid_billed_cost_rows": raw_stats["invalid_billed_cost_rows"],
            "raw_invalid_effective_cost_rows": raw_stats["invalid_effective_cost_rows"],
            "raw_missing_billed_cost_rows": raw_stats["missing_billed_cost_rows"],
            "raw_missing_effective_cost_rows": raw_stats["missing_effective_cost_rows"],
        },
        "currency_reconciliation": currency_results,
        "reconciliation_passed": passed,
    }

    atomic_write_json(report_json_path, report, indent=4)

    with atomic_staged_file(report_csv_path, suffix=".csv.tmp") as tmp_csv:
        fields = [
            "currency",
            "raw_rows",
            "curated_rows",
            "quarantined_rows",
            "row_difference",
            "raw_billed_cost",
            "curated_billed_cost",
            "quarantined_billed_cost",
            "billed_cost_difference",
            "raw_effective_cost",
            "curated_effective_cost",
            "quarantined_effective_cost",
            "effective_cost_difference",
            "reconciled",
        ]
        with tmp_csv.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            writer.writerows(currency_results)

    return report


def main():
    parser = argparse.ArgumentParser(
        description="Reconcile raw, curated, and quarantined billing datasets."
    )
    parser.add_argument("--raw", required=True)
    parser.add_argument("--curated", required=True)
    parser.add_argument("--quarantine", required=True)
    parser.add_argument(
        "--report-json",
        default="data/reports/reconciliation_report.json",
    )
    parser.add_argument(
        "--report-csv",
        default="data/reports/reconciliation_report.csv",
    )
    parser.add_argument("--batch-size", type=int, default=100_000)
    args = parser.parse_args()

    report = reconcile_datasets(
        raw_path=args.raw,
        curated_path=args.curated,
        quarantine_path=args.quarantine,
        report_json_path=args.report_json,
        report_csv_path=args.report_csv,
        batch_size=args.batch_size,
    )
    row_rec = report["row_reconciliation"]
    print("FINANCIAL RECONCILIATION")
    print(f"Raw rows:         {row_rec['raw_rows']:,}")
    print(f"Curated rows:     {row_rec['curated_rows']:,}")
    print(f"Quarantined rows: {row_rec['quarantined_rows']:,}")
    print(f"Passed:           {report['reconciliation_passed']}")

    if not report["reconciliation_passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
