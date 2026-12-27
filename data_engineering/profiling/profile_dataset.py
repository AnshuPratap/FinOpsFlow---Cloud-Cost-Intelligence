"""Reusable, streaming data-quality profiler for large billing datasets."""

import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
from typing import Dict, Iterator, List, Tuple

import duckdb
import pandas as pd
import pyarrow.parquet as pq

from data_engineering.schema.focus_schema import (
    DECIMAL_COLUMNS,
    MISSING_TOKENS,
    SOURCE_ID_COLUMN,
    TIMESTAMP_COLUMNS,
)
from data_engineering.utils.io_utils import (
    atomic_staged_file,
    atomic_write_json,
    atomic_write_text,
)

CATEGORICAL_COLUMNS = (
    "ChargeCategory",
    "ChargeClass",
    "ChargeFrequency",
    "PricingCategory",
    "ServiceCategory",
    "BillingCurrency",
    "ProviderName",
)


def _iter_source_batches(
    input_path: Path,
    batch_size: int = 100_000,
) -> Iterator[Tuple[List[str], Dict[str, List]]]:
    """Yield (column_names, column_dict) batches from Parquet or CSV/CSV.GZ."""
    suffix = input_path.name.lower()
    if suffix.endswith(".parquet"):
        with pq.ParquetFile(input_path) as parquet_file:
            columns = list(parquet_file.schema.names)
            for batch in parquet_file.iter_batches(batch_size=batch_size):
                yield columns, batch.to_pydict()
    elif suffix.endswith((".csv", ".csv.gz")):
        reader = pd.read_csv(
            input_path,
            compression="infer",
            chunksize=batch_size,
            dtype="string",
            keep_default_na=False,
            na_filter=False,
        )
        for chunk in reader:
            columns = list(chunk.columns)
            data = {col: chunk[col].tolist() for col in columns}
            yield columns, data
    else:
        raise ValueError(f"Unsupported input format for profiling: {input_path}")


def _analyze_duplicate_ids(input_path: Path, id_column: str) -> Dict[str, int]:
    """Compute exact row and distinct ID counts via DuckDB without OOM."""
    suffix = input_path.name.lower()
    con = duckdb.connect()
    try:
        if suffix.endswith(".parquet"):
            relation_sql = "read_parquet(?)"
        else:
            relation_sql = (
                "read_csv(?, header=true, all_varchar=true, "
                "nullstr='', auto_detect=true)"
            )

        columns_info = con.execute(
            f"DESCRIBE SELECT * FROM {relation_sql}",
            [str(input_path)],
        ).fetchall()
        available_cols = {row[0] for row in columns_info}
        if id_column not in available_cols:
            total = con.execute(
                f"SELECT COUNT(*) FROM {relation_sql}",
                [str(input_path)],
            ).fetchone()[0]
            return {
                "id_column": id_column,
                "id_column_present": False,
                "total_rows": int(total),
                "non_missing_ids": 0,
                "distinct_ids": 0,
                "duplicate_row_count": 0,
                "duplicate_id_values": 0,
            }

        row = con.execute(
            f"""
            SELECT
                COUNT(*) AS total_rows,
                COUNT(
                    CASE
                        WHEN "{id_column}" IS NOT NULL
                         AND TRIM("{id_column}") NOT IN ('', 'NULL', 'null', 'NaN')
                        THEN 1
                    END
                ) AS non_missing_ids,
                COUNT(DISTINCT
                    CASE
                        WHEN "{id_column}" IS NOT NULL
                         AND TRIM("{id_column}") NOT IN ('', 'NULL', 'null', 'NaN')
                        THEN "{id_column}"
                    END
                ) AS distinct_ids
            FROM {relation_sql}
            """,
            [str(input_path)],
        ).fetchone()

        dup_values = con.execute(
            f"""
            SELECT COUNT(*) FROM (
                SELECT "{id_column}"
                FROM {relation_sql}
                WHERE "{id_column}" IS NOT NULL
                  AND TRIM("{id_column}") NOT IN ('', 'NULL', 'null', 'NaN')
                GROUP BY "{id_column}"
                HAVING COUNT(*) > 1
            )
            """,
            [str(input_path)],
        ).fetchone()[0]

        total_rows, non_missing_ids, distinct_ids = (
            int(row[0]),
            int(row[1]),
            int(row[2]),
        )
        return {
            "id_column": id_column,
            "id_column_present": True,
            "total_rows": total_rows,
            "non_missing_ids": non_missing_ids,
            "distinct_ids": distinct_ids,
            "duplicate_row_count": non_missing_ids - distinct_ids,
            "duplicate_id_values": int(dup_values),
        }
    finally:
        con.close()


def _write_csv_atomically(
    output_path: Path,
    fieldnames: List[str],
    rows: List[Dict],
) -> None:
    with atomic_staged_file(output_path, suffix=".csv.tmp") as temp_path:
        with temp_path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)


def profile_dataset(
    input_path,
    reports_dir="data/reports",
    batch_size: int = 100_000,
    id_column: str = SOURCE_ID_COLUMN,
) -> Dict:
    """
    Run streaming profiling on a Parquet or CSV/CSV.GZ billing dataset.
    Writes missing-value, numeric/timestamp, categorical, tags, and duplicate-ID
    reports atomically into reports_dir.
    """
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    input_path = Path(input_path)
    if not input_path.exists():
        raise FileNotFoundError(f"Input dataset not found: {input_path}")

    reports_path = Path(reports_dir)
    reports_path.mkdir(parents=True, exist_ok=True)

    missing_counts: Dict[str, Dict[str, int]] = {}
    numeric_ts_stats: Dict[str, Dict] = {}
    category_counters: Dict[str, Counter] = {}
    tags_counts: Counter = Counter()
    tags_issues: List[Dict] = []

    total_rows = 0
    columns_seen: List[str] = []

    for cols, data in _iter_source_batches(input_path, batch_size=batch_size):
        if not columns_seen:
            columns_seen = cols
            missing_counts = {
                col: {
                    "blank": 0,
                    "NULL": 0,
                    "null": 0,
                    "NaN": 0,
                    "actual_null": 0,
                }
                for col in cols
            }
            for col in DECIMAL_COLUMNS:
                if col in cols:
                    numeric_ts_stats[col] = {
                        "type": "decimal",
                        "values": 0,
                        "missing": 0,
                        "invalid": 0,
                        "max_integer_digits": 0,
                        "max_fractional_digits": 0,
                        "max_precision": 0,
                    }
            for col in TIMESTAMP_COLUMNS:
                if col in cols:
                    numeric_ts_stats[col] = {
                        "type": "timestamp",
                        "values": 0,
                        "missing": 0,
                        "invalid": 0,
                        "offset_bearing": 0,
                        "offset_free": 0,
                        "min_timestamp": None,
                        "max_timestamp": None,
                    }
            for col in CATEGORICAL_COLUMNS:
                if col in cols:
                    category_counters[col] = Counter()

        batch_len = len(data[cols[0]]) if cols else 0
        total_rows += batch_len

        for col in cols:
            values = data[col]
            blank_c = 0
            upper_null_c = 0
            lower_null_c = 0
            nan_c = 0
            actual_null_c = 0
            for v in values:
                if v is None:
                    actual_null_c += 1
                elif v == "":
                    blank_c += 1
                elif v == "NULL":
                    upper_null_c += 1
                elif v == "null":
                    lower_null_c += 1
                elif v == "NaN":
                    nan_c += 1
            missing_counts[col]["blank"] += blank_c
            missing_counts[col]["NULL"] += upper_null_c
            missing_counts[col]["null"] += lower_null_c
            missing_counts[col]["NaN"] += nan_c
            missing_counts[col]["actual_null"] += actual_null_c

        for col in DECIMAL_COLUMNS:
            if col not in data:
                continue
            st = numeric_ts_stats[col]
            for val in data[col]:
                if val is None or val in MISSING_TOKENS:
                    st["missing"] += 1
                    continue
                try:
                    num = Decimal(str(val).strip())
                    if not num.is_finite():
                        raise InvalidOperation
                    parts = num.as_tuple()
                    scale = max(0, -parts.exponent)
                    integer_digits = (
                        max(0, num.copy_abs().adjusted() + 1) if num else 0
                    )
                    precision = integer_digits + scale
                    st["values"] += 1
                    if integer_digits > st["max_integer_digits"]:
                        st["max_integer_digits"] = integer_digits
                    if scale > st["max_fractional_digits"]:
                        st["max_fractional_digits"] = scale
                    if precision > st["max_precision"]:
                        st["max_precision"] = precision
                except (InvalidOperation, ValueError):
                    st["invalid"] += 1

        for col in TIMESTAMP_COLUMNS:
            if col not in data:
                continue
            st = numeric_ts_stats[col]
            for val in data[col]:
                if val is None or val in MISSING_TOKENS:
                    st["missing"] += 1
                    continue
                try:
                    text = str(val).strip()
                    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
                    st["values"] += 1
                    if parsed.utcoffset() is None:
                        st["offset_free"] += 1
                    else:
                        st["offset_bearing"] += 1
                    iso = parsed.isoformat()
                    if st["min_timestamp"] is None or iso < st["min_timestamp"]:
                        st["min_timestamp"] = iso
                    if st["max_timestamp"] is None or iso > st["max_timestamp"]:
                        st["max_timestamp"] = iso
                except ValueError:
                    st["invalid"] += 1

        for col, counter in category_counters.items():
            counter.update(
                val if val is not None else "<ACTUAL_NULL>"
                for val in data[col]
            )

        if "Tags" in data:
            id_values = data.get(id_column, [None] * batch_len)
            for rec_id, val in zip(id_values, data["Tags"]):
                if val is None or val in MISSING_TOKENS:
                    tags_counts["missing"] += 1
                    continue

                duplicate_keys = []

                def _hook(pairs):
                    obj = {}
                    for k, item in pairs:
                        if k in obj:
                            duplicate_keys.append(k)
                        obj[k] = item
                    return obj

                issue = None
                try:
                    parsed = json.loads(val, object_pairs_hook=_hook)
                    if not isinstance(parsed, dict):
                        tags_counts["valid_non_object_json"] += 1
                        issue = "Valid JSON, but not an object"
                    elif duplicate_keys:
                        tags_counts["valid_object_with_duplicate_keys"] += 1
                        issue = "Duplicate JSON object keys"
                    else:
                        tags_counts["valid_object"] += 1
                except (json.JSONDecodeError, TypeError):
                    tags_counts["invalid_json"] += 1
                    issue = "Invalid JSON"

                if issue and len(tags_issues) < 100:
                    tags_issues.append(
                        {
                            "Id": rec_id,
                            "issue": issue,
                            "Tags_sample": str(val)[:200],
                        }
                    )

    duplicate_summary = _analyze_duplicate_ids(input_path, id_column)

    # 1. Missing value report
    missing_rows = []
    for col, vals in missing_counts.items():
        total_missing = sum(vals.values())
        pct = (total_missing / total_rows * 100) if total_rows else 0.0
        missing_rows.append(
            {
                "column": col,
                "total_rows": total_rows,
                "blank_count": vals["blank"],
                "NULL_count": vals["NULL"],
                "null_count": vals["null"],
                "NaN_count": vals["NaN"],
                "actual_null_count": vals["actual_null"],
                "total_missing": total_missing,
                "missing_percentage": round(pct, 4),
            }
        )
    missing_report = reports_path / "focus_missing_value_profile.csv"
    _write_csv_atomically(
        missing_report,
        [
            "column",
            "total_rows",
            "blank_count",
            "NULL_count",
            "null_count",
            "NaN_count",
            "actual_null_count",
            "total_missing",
            "missing_percentage",
        ],
        missing_rows,
    )

    # 2. Numeric & timestamp report
    num_ts_rows = []
    for col, vals in numeric_ts_stats.items():
        num_ts_rows.append(
            {
                "column": col,
                "type": vals["type"],
                "valid_values": vals["values"],
                "missing": vals["missing"],
                "invalid": vals["invalid"],
                "max_integer_digits": vals.get("max_integer_digits", ""),
                "max_fractional_digits": vals.get("max_fractional_digits", ""),
                "max_precision": vals.get("max_precision", ""),
                "offset_bearing": vals.get("offset_bearing", ""),
                "offset_free": vals.get("offset_free", ""),
                "min_timestamp": vals.get("min_timestamp", "") or "",
                "max_timestamp": vals.get("max_timestamp", "") or "",
            }
        )
    num_ts_report = reports_path / "focus_numeric_timestamp_profile.csv"
    _write_csv_atomically(
        num_ts_report,
        [
            "column",
            "type",
            "valid_values",
            "missing",
            "invalid",
            "max_integer_digits",
            "max_fractional_digits",
            "max_precision",
            "offset_bearing",
            "offset_free",
            "min_timestamp",
            "max_timestamp",
        ],
        num_ts_rows,
    )

    # 3. Category report
    cat_rows = []
    for col, counter in category_counters.items():
        for value, count in counter.most_common():
            cat_rows.append({"column": col, "value": value, "count": count})
    cat_report = reports_path / "focus_category_profile.csv"
    _write_csv_atomically(cat_report, ["column", "value", "count"], cat_rows)

    # 4. Tags reports
    tags_rows = [
        {"classification": k, "count": v}
        for k, v in tags_counts.items()
    ]
    tags_report = reports_path / "focus_tags_profile.csv"
    _write_csv_atomically(tags_report, ["classification", "count"], tags_rows)

    tags_issues_report = reports_path / "focus_tags_issues.csv"
    _write_csv_atomically(
        tags_issues_report,
        ["Id", "issue", "Tags_sample"],
        tags_issues,
    )

    # 5. JSON summary (including duplicate ID analysis)
    summary_payload = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "input_file": str(input_path),
        "total_rows": total_rows,
        "total_columns": len(columns_seen),
        "columns": columns_seen,
        "duplicate_id_analysis": duplicate_summary,
        "numeric_and_timestamps": numeric_ts_stats,
        "tags_summary": dict(tags_counts),
        "category_distinct_counts": {
            col: len(counter) for col, counter in category_counters.items()
        },
        "reports": {
            "missing_value_profile": str(missing_report),
            "numeric_timestamp_profile": str(num_ts_report),
            "category_profile": str(cat_report),
            "tags_profile": str(tags_report),
            "tags_issues": str(tags_issues_report),
        },
    }
    summary_json_path = reports_path / "focus_data_quality_profile.json"
    atomic_write_json(summary_json_path, summary_payload, indent=4)

    md_lines = [
        "# FinOpsFlow - Automated Data Profiling Report",
        "",
        f"- **Input**: `{input_path}`",
        f"- **Generated (UTC)**: `{summary_payload['generated_at_utc']}`",
        f"- **Total rows**: {total_rows:,}",
        f"- **Total columns**: {len(columns_seen)}",
        f"- **Duplicate IDs (`{id_column}`)**: "
        f"{duplicate_summary['duplicate_row_count']:,} duplicate rows "
        f"({duplicate_summary['distinct_ids']:,} distinct IDs)",
        f"- **Tags summary**: {dict(tags_counts)}",
        "",
        "## Generated Artifacts",
        f"- Missing value profile: `{missing_report}`",
        f"- Numeric & timestamp profile: `{num_ts_report}`",
        f"- Category profile: `{cat_report}`",
        f"- Tags profile & issues: `{tags_report}`, `{tags_issues_report}`",
        f"- JSON profile summary: `{summary_json_path}`",
    ]
    md_path = reports_path / "focus_data_quality_profile.md"
    atomic_write_text(md_path, "\n".join(md_lines) + "\n")

    return summary_payload


def main():
    parser = argparse.ArgumentParser(
        description="Run streaming data profiling on a Parquet or CSV dataset."
    )
    parser.add_argument("--input", required=True, help="Path to Parquet or CSV/CSV.GZ")
    parser.add_argument(
        "--reports-dir",
        default="data/reports",
        help="Directory for profiling outputs",
    )
    parser.add_argument("--batch-size", type=int, default=100_000)
    parser.add_argument("--id-column", default=SOURCE_ID_COLUMN)
    args = parser.parse_args()

    result = profile_dataset(
        input_path=args.input,
        reports_dir=args.reports_dir,
        batch_size=args.batch_size,
        id_column=args.id_column,
    )
    print(f"Profiled {result['total_rows']:,} rows across {result['total_columns']} columns.")
    print(
        f"Duplicate rows for {args.id_column}: "
        f"{result['duplicate_id_analysis']['duplicate_row_count']:,}"
    )


if __name__ == "__main__":
    main()
