"""Streaming FOCUS 1.0 cleaning, normalization, validation, and quarantine pipeline."""

import argparse
from collections import Counter
import csv
from datetime import datetime, timezone
from decimal import Decimal
import os
from pathlib import Path
import tempfile
from typing import Dict, Iterator, List, Optional, Set, Tuple

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from data_engineering.ingestion.load_billing_files import discover_csv_files
from data_engineering.quarantine.quarantine_manager import (
    rows_to_quarantine_table,
    write_quarantine_manifest,
)
from data_engineering.schema.focus_schema import (
    CHARGE_CATEGORY_NORMALIZATION,
    CHARGE_FREQUENCY_NORMALIZATION,
    CURATED_FOCUS_COLUMNS,
    CURATED_ID_COLUMN,
    DECIMAL_COLUMNS,
    DEFAULT_ROUNDING_POLICY,
    FOCUS_CORE_COLUMNS,
    LINEAGE_COLUMNS,
    MANDATORY_RAW_COLUMNS,
    MISSING_TOKENS,
    PRICING_CATEGORY_NORMALIZATION,
    PROVENANCE_COLUMNS,
    RAW_FOCUS_COLUMNS,
    RECORD_ORDINAL_COLUMN,
    SOURCE_ID_COLUMN,
    TIMESTAMP_COLUMNS,
    UNRESOLVED_DECISIONS,
    build_curated_arrow_schema,
    build_quarantine_arrow_schema,
)
from data_engineering.transformation.focus_normalizer import (
    clean_optional_string,
    normalize_tags_value,
    parse_decimal_value,
    parse_timestamp_value,
)
from data_engineering.utils.csv_utils import (
    count_csv_logical_records,
    count_parquet_records_independent,
    validate_csv_header,
)
from data_engineering.utils.io_utils import (
    atomic_staged_file,
    atomic_write_json,
    ensure_distinct_paths,
)
from data_engineering.utils.manifest_utils import describe_parquet_artifact
from data_engineering.validation.focus_validator import (
    validate_curated_parquet_schema,
    validate_focus_row,
)


def _iter_input_batches(
    input_path: Path,
    provider: str,
    batch_size: int,
) -> Iterator[Tuple[str, Dict[str, List]]]:
    """Yield (source_file_label, batch_dict) from Parquet or CSV/CSV.GZ."""
    if input_path.is_dir():
        files = discover_csv_files(input_path)
        for file in files:
            rel_name = file.relative_to(input_path).as_posix()
            reader = pd.read_csv(
                file,
                compression="infer",
                chunksize=batch_size,
                dtype="string",
                keep_default_na=False,
                na_filter=False,
            )
            for chunk in reader:
                data = {col: chunk[col].tolist() for col in chunk.columns}
                yield rel_name, data
        return

    suffix = input_path.name.lower()
    if suffix.endswith(".parquet"):
        with pq.ParquetFile(input_path) as pf:
            for batch in pf.iter_batches(batch_size=batch_size):
                yield input_path.name, batch.to_pydict()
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
            data = {col: chunk[col].tolist() for col in chunk.columns}
            yield input_path.name, data
    else:
        raise ValueError(f"Unsupported input path: {input_path}")


def _find_duplicate_ids(input_path: Path) -> Set[str]:
    """Identify any duplicate non-missing Id values in low memory via DuckDB."""
    con = duckdb.connect()
    try:
        if input_path.is_dir():
            files = [str(f) for f in discover_csv_files(input_path)]
            rows = con.execute(
                """
                SELECT Id
                FROM read_csv(?, header=true, all_varchar=true, nullstr='', union_by_name=true)
                WHERE Id IS NOT NULL AND TRIM(Id) NOT IN ('', 'NULL', 'null', 'NaN')
                GROUP BY Id
                HAVING COUNT(*) > 1
                """,
                [files],
            ).fetchall()
        elif input_path.name.lower().endswith(".parquet"):
            rows = con.execute(
                """
                SELECT Id
                FROM read_parquet(?)
                WHERE Id IS NOT NULL AND TRIM(Id) NOT IN ('', 'NULL', 'null', 'NaN')
                GROUP BY Id
                HAVING COUNT(*) > 1
                """,
                [str(input_path)],
            ).fetchall()
        else:
            rows = con.execute(
                """
                SELECT Id
                FROM read_csv(?, header=true, all_varchar=true, nullstr='')
                WHERE Id IS NOT NULL AND TRIM(Id) NOT IN ('', 'NULL', 'null', 'NaN')
                GROUP BY Id
                HAVING COUNT(*) > 1
                """,
                [str(input_path)],
            ).fetchall()
        return {str(r[0]) for r in rows}
    finally:
        con.close()


def _check_input_schema(columns: List[str]) -> None:
    allowed = set(RAW_FOCUS_COLUMNS) | set(PROVENANCE_COLUMNS)
    missing = sorted(set(RAW_FOCUS_COLUMNS) - set(columns))
    extra = sorted(set(columns) - allowed)
    if missing:
        raise ValueError(
            f"Input is missing required FOCUS 1.0 raw columns: {missing}"
        )
    if extra:
        raise ValueError(
            f"Input contains unexpected columns outside FOCUS 1.0 schema: {extra}"
        )


def _validate_and_count_inputs(input_path: Path) -> int:
    """Validate input headers and return independent logical record count."""
    if input_path.is_dir():
        total = 0
        for src in discover_csv_files(input_path):
            validate_csv_header(
                src,
                expected_columns=RAW_FOCUS_COLUMNS,
                allow_extra_columns=PROVENANCE_COLUMNS,
            )
            total += count_csv_logical_records(src)
        return total

    suffix = input_path.name.lower()
    if suffix.endswith(".parquet"):
        with pq.ParquetFile(input_path) as pf:
            _check_input_schema(list(pf.schema_arrow.names))
        return count_parquet_records_independent(input_path)

    if suffix.endswith((".csv", ".csv.gz")):
        validate_csv_header(
            input_path,
            expected_columns=RAW_FOCUS_COLUMNS,
            allow_extra_columns=PROVENANCE_COLUMNS,
        )
        return count_csv_logical_records(input_path)

    raise ValueError(f"Unsupported input path: {input_path}")


def curate_focus_dataset(
    input_path,
    curated_output="data/processed/focus_curated.parquet",
    quarantine_output="data/quarantine/focus_quarantine.parquet",
    quarantine_manifest_path="data/quarantine/quarantine_manifest.json",
    validation_report_path="data/reports/focus_validation_report.json",
    validation_issues_csv_path="data/reports/focus_validation_issues.csv",
    provider: str = "FOCUS",
    batch_size: int = 100_000,
    rounding_policy: str = DEFAULT_ROUNDING_POLICY,
    normalize_exceptional_tags: bool = True,
) -> Dict:
    """
    Stream raw billing data through cleaning, FOCUS 1.0 normalization,
    validation, quarantine splitting, and typed Parquet conversion.
    """
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    input_path = Path(input_path)
    curated_output = Path(curated_output)
    quarantine_output = Path(quarantine_output)
    quarantine_manifest_path = Path(quarantine_manifest_path)
    validation_report_path = Path(validation_report_path)
    validation_issues_csv_path = Path(validation_issues_csv_path)

    if not input_path.exists():
        raise FileNotFoundError(f"Input path not found: {input_path}")

    ensure_distinct_paths(curated_output, quarantine_output)
    if input_path.is_file():
        ensure_distinct_paths(input_path, curated_output)
        ensure_distinct_paths(input_path, quarantine_output)
    else:
        for src_file in discover_csv_files(input_path):
            ensure_distinct_paths(src_file, curated_output)
            ensure_distinct_paths(src_file, quarantine_output)

    curated_output.parent.mkdir(parents=True, exist_ok=True)
    quarantine_output.parent.mkdir(parents=True, exist_ok=True)

    expected_logical_rows = _validate_and_count_inputs(input_path)
    if expected_logical_rows == 0:
        raise ValueError("Input dataset contains no data rows")

    curated_schema = build_curated_arrow_schema(include_lineage=True)
    quarantine_schema = build_quarantine_arrow_schema(
        raw_columns=RAW_FOCUS_COLUMNS,
        include_lineage=True,
    )

    duplicate_id_candidates = _find_duplicate_ids(input_path)
    seen_duplicate_ids: Set[str] = set()

    # Caches accelerate repeated timestamp / tag values across 5.49M rows.
    ts_cache: Dict[str, Tuple[Optional[datetime], Optional[str]]] = {}
    tags_cache: Dict[str, Tuple[Optional[str], bool, Optional[str]]] = {}

    curated_fd, curated_tmp_name = tempfile.mkstemp(
        prefix=f".{curated_output.stem}.",
        suffix=".parquet.tmp",
        dir=curated_output.parent,
    )
    os.close(curated_fd)
    curated_tmp = Path(curated_tmp_name)

    quarantine_fd, quarantine_tmp_name = tempfile.mkstemp(
        prefix=f".{quarantine_output.stem}.",
        suffix=".parquet.tmp",
        dir=quarantine_output.parent,
    )
    os.close(quarantine_fd)
    quarantine_tmp = Path(quarantine_tmp_name)

    curated_writer: Optional[pq.ParquetWriter] = None
    quarantine_writer: Optional[pq.ParquetWriter] = None

    total_raw_rows = 0
    total_curated_rows = 0
    total_quarantined_rows = 0
    total_batches = 0
    next_ordinal = 1
    min_ordinal: Optional[int] = None
    max_ordinal: Optional[int] = None
    exceptional_tags_converted = 0
    normalized_counts = Counter()
    reason_counts = Counter()
    quarantine_provider_counts = Counter()
    quarantine_file_counts = Counter()
    issue_samples: List[Dict[str, str]] = []
    timestamp_iso = datetime.now(timezone.utc).isoformat()

    optional_string_cols = tuple(
        col
        for col in FOCUS_CORE_COLUMNS
        if col not in DECIMAL_COLUMNS
        and col not in TIMESTAMP_COLUMNS
        and col not in {"ChargeCategory", "ChargeFrequency", "PricingCategory", "Tags"}
    )

    try:
        try:
            curated_writer = pq.ParquetWriter(
                curated_tmp,
                curated_schema,
                compression="snappy",
            )
            quarantine_writer = pq.ParquetWriter(
                quarantine_tmp,
                quarantine_schema,
                compression="snappy",
            )

            for source_label, data in _iter_input_batches(
                input_path,
                provider=provider,
                batch_size=batch_size,
            ):
                if not data:
                    continue

                _check_input_schema(list(data.keys()))
                first_col = RAW_FOCUS_COLUMNS[0]
                batch_len = len(data[first_col])
                if batch_len == 0:
                    continue

                total_batches += 1
                total_raw_rows += batch_len

                source_providers = data.get("_source_provider") or [
                    provider.upper()
                ] * batch_len
                source_files = data.get("_source_file") or [
                    source_label
                ] * batch_len
                raw_ordinals = data.get(RECORD_ORDINAL_COLUMN)

                valid_columns: Dict[str, List] = {
                    col: [] for col in curated_schema.names
                }
                quarantine_rows: List[Dict] = []

                for i in range(batch_len):
                    if raw_ordinals is not None and raw_ordinals[i] not in (None, ""):
                        record_ordinal = int(raw_ordinals[i])
                    else:
                        record_ordinal = next_ordinal
                    next_ordinal += 1
                    if min_ordinal is None or record_ordinal < min_ordinal:
                        min_ordinal = record_ordinal
                    if max_ordinal is None or record_ordinal > max_ordinal:
                        max_ordinal = record_ordinal

                    raw_id = data[SOURCE_ID_COLUMN][i]
                    cleaned_id = clean_optional_string(raw_id)

                    is_dup_id = False
                    if cleaned_id is not None and cleaned_id in duplicate_id_candidates:
                        if cleaned_id in seen_duplicate_ids:
                            is_dup_id = True
                        else:
                            seen_duplicate_ids.add(cleaned_id)

                    # Mandatory raw values (keep raw token to distinguish "" vs "NULL")
                    raw_mandatory = {
                        col: data[col][i] for col in MANDATORY_RAW_COLUMNS
                    }

                    # Parse Decimals
                    parsed_decimals: Dict[str, Optional[Decimal]] = {}
                    decimal_errors: Dict[str, Optional[str]] = {}
                    for col in DECIMAL_COLUMNS:
                        val = data[col][i]
                        dec_val, dec_err = parse_decimal_value(
                            val,
                            col,
                            rounding_policy=rounding_policy,
                        )
                        parsed_decimals[col] = dec_val
                        if dec_err is not None:
                            decimal_errors[col] = dec_err

                    # Parse Timestamps (cached)
                    parsed_timestamps: Dict[str, Optional[datetime]] = {}
                    timestamp_errors: Dict[str, Optional[str]] = {}
                    for col in TIMESTAMP_COLUMNS:
                        raw_ts = data[col][i]
                        if raw_ts is None or raw_ts in MISSING_TOKENS:
                            parsed_timestamps[col] = None
                        else:
                            key = str(raw_ts)
                            cached = ts_cache.get(key)
                            if cached is None:
                                cached = parse_timestamp_value(key)
                                if len(ts_cache) > 50_000:
                                    ts_cache.clear()
                                ts_cache[key] = cached
                            ts_val, ts_err = cached
                            parsed_timestamps[col] = ts_val
                            if ts_err is not None:
                                timestamp_errors[col] = ts_err

                    # Category normalization (approved case-insensitive mappings only)
                    raw_cat = clean_optional_string(data["ChargeCategory"][i])
                    if raw_cat is not None:
                        norm_cat = CHARGE_CATEGORY_NORMALIZATION.get(
                            raw_cat.casefold(), raw_cat
                        )
                        if norm_cat != raw_cat:
                            normalized_counts["ChargeCategory"] += 1
                    else:
                        norm_cat = None

                    raw_freq = clean_optional_string(data["ChargeFrequency"][i])
                    if raw_freq is not None:
                        norm_freq = CHARGE_FREQUENCY_NORMALIZATION.get(
                            raw_freq.casefold(), raw_freq
                        )
                        if norm_freq != raw_freq:
                            normalized_counts["ChargeFrequency"] += 1
                    else:
                        norm_freq = None

                    raw_pricing = clean_optional_string(data["PricingCategory"][i])
                    if raw_pricing is not None:
                        norm_pricing = PRICING_CATEGORY_NORMALIZATION.get(
                            raw_pricing.casefold(), raw_pricing
                        )
                        if norm_pricing != raw_pricing:
                            normalized_counts["PricingCategory"] += 1
                    else:
                        norm_pricing = None

                    charge_class = clean_optional_string(data["ChargeClass"][i])
                    commitment_id = clean_optional_string(data["CommitmentDiscountId"][i])
                    commitment_cat = clean_optional_string(
                        data["CommitmentDiscountCategory"][i]
                    )
                    commitment_status = clean_optional_string(
                        data["CommitmentDiscountStatus"][i]
                    )

                    # Tags normalization & validation (cached)
                    raw_tags = data["Tags"][i]
                    if raw_tags is None or raw_tags in MISSING_TOKENS:
                        norm_tags, tags_converted, tags_err = None, False, None
                    else:
                        t_key = str(raw_tags)
                        t_cached = tags_cache.get(t_key)
                        if t_cached is None:
                            t_cached = normalize_tags_value(
                                t_key,
                                convert_exceptional=normalize_exceptional_tags,
                            )
                            if len(tags_cache) > 50_000:
                                tags_cache.clear()
                            tags_cache[t_key] = t_cached
                        norm_tags, tags_converted, tags_err = t_cached
                        if tags_converted:
                            exceptional_tags_converted += 1

                    reasons, details = validate_focus_row(
                        raw_mandatory=raw_mandatory,
                        parsed_decimals=parsed_decimals,
                        decimal_errors=decimal_errors,
                        parsed_timestamps=parsed_timestamps,
                        timestamp_errors=timestamp_errors,
                        charge_category=norm_cat,
                        charge_class=charge_class,
                        charge_frequency=norm_freq,
                        pricing_category=norm_pricing,
                        commitment_id=commitment_id,
                        commitment_category=commitment_cat,
                        commitment_status=commitment_status,
                        tags_error=tags_err,
                        is_duplicate_id=is_dup_id,
                    )

                    src_prov = source_providers[i]
                    src_file = source_files[i]

                    if reasons:
                        for reason in reasons:
                            reason_counts[reason] += 1
                        quarantine_provider_counts[str(data["ProviderName"][i])] += 1
                        quarantine_file_counts[str(src_file)] += 1

                        if len(issue_samples) < 200:
                            issue_samples.append(
                                {
                                    "_record_ordinal": record_ordinal,
                                    "Id": str(raw_id),
                                    "ProviderName": str(data["ProviderName"][i]),
                                    "source_file": str(src_file),
                                    "reasons": "|".join(reasons),
                                    "details": "; ".join(details),
                                }
                            )

                        q_row = {
                            col: (
                                None
                                if data[col][i] is None
                                else str(data[col][i])
                            )
                            for col in RAW_FOCUS_COLUMNS
                        }
                        q_row["_source_provider"] = None if src_prov is None else str(src_prov)
                        q_row["_source_file"] = None if src_file is None else str(src_file)
                        q_row[RECORD_ORDINAL_COLUMN] = record_ordinal
                        q_row["_quarantine_reasons"] = "|".join(reasons)
                        q_row["_quarantine_details"] = "; ".join(details)
                        q_row["_quarantined_at_utc"] = timestamp_iso
                        quarantine_rows.append(q_row)
                    else:
                        valid_columns[CURATED_ID_COLUMN].append(cleaned_id)
                        for col in DECIMAL_COLUMNS:
                            valid_columns[col].append(parsed_decimals[col])
                        for col in TIMESTAMP_COLUMNS:
                            valid_columns[col].append(parsed_timestamps[col])
                        valid_columns["ChargeCategory"].append(norm_cat)
                        valid_columns["ChargeFrequency"].append(norm_freq)
                        valid_columns["PricingCategory"].append(norm_pricing)
                        valid_columns["Tags"].append(norm_tags)
                        for col in optional_string_cols:
                            valid_columns[col].append(
                                clean_optional_string(data[col][i])
                            )
                        valid_columns["_source_provider"].append(
                            None if src_prov is None else str(src_prov)
                        )
                        valid_columns["_source_file"].append(
                            None if src_file is None else str(src_file)
                        )
                        valid_columns[RECORD_ORDINAL_COLUMN].append(record_ordinal)

                if valid_columns[CURATED_ID_COLUMN]:
                    arrays = [
                        pa.array(valid_columns[field.name], type=field.type)
                        for field in curated_schema
                    ]
                    curated_table = pa.Table.from_arrays(
                        arrays, schema=curated_schema
                    )
                    curated_writer.write_table(curated_table)
                    total_curated_rows += curated_table.num_rows

                if quarantine_rows:
                    q_table = rows_to_quarantine_table(
                        quarantine_rows,
                        raw_columns=RAW_FOCUS_COLUMNS,
                        include_lineage=True,
                    )
                    quarantine_writer.write_table(q_table)
                    total_quarantined_rows += q_table.num_rows

            if total_raw_rows == 0:
                raise ValueError("Input dataset contains no data rows")

        finally:
            if curated_writer is not None:
                curated_writer.close()
                curated_writer = None
            if quarantine_writer is not None:
                quarantine_writer.close()
                quarantine_writer = None

        # Post-write verification on staged files before atomic publishing
        staged_curated_rows = count_parquet_records_independent(curated_tmp)
        staged_quarantine_rows = count_parquet_records_independent(quarantine_tmp)

        if staged_curated_rows != total_curated_rows:
            raise RuntimeError("Curated Parquet row count verification failed")
        if staged_quarantine_rows != total_quarantined_rows:
            raise RuntimeError("Quarantine Parquet row count verification failed")
        if total_curated_rows + total_quarantined_rows != total_raw_rows:
            raise RuntimeError(
                "Row conservation failed: curated + quarantined != raw"
            )
        if total_raw_rows != expected_logical_rows:
            raise RuntimeError(
                f"Independent logical count mismatch: expected={expected_logical_rows}, "
                f"processed={total_raw_rows}"
            )

        schema_check = validate_curated_parquet_schema(
            curated_tmp,
            include_lineage=True,
        )
        if not schema_check["passed"]:
            raise RuntimeError(
                f"Curated Parquet schema check failed: {schema_check}"
            )

        os.replace(curated_tmp, curated_output)
        os.replace(quarantine_tmp, quarantine_output)
    finally:
        if curated_tmp.exists():
            curated_tmp.unlink()
        if quarantine_tmp.exists():
            quarantine_tmp.unlink()

    # Publish validation report, issue samples, and quarantine manifest atomically.
    with atomic_staged_file(validation_issues_csv_path, suffix=".csv.tmp") as tmp_csv:
        with tmp_csv.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(
                handle,
                fieldnames=[
                    "_record_ordinal",
                    "Id",
                    "ProviderName",
                    "source_file",
                    "reasons",
                    "details",
                ],
            )
            writer.writeheader()
            writer.writerows(issue_samples)

    quarantine_manifest = write_quarantine_manifest(
        manifest_path=quarantine_manifest_path,
        quarantine_parquet_path=quarantine_output,
        input_source=str(input_path),
        total_raw_rows=total_raw_rows,
        quarantined_rows=total_quarantined_rows,
        reason_counts=reason_counts,
        provider_counts=quarantine_provider_counts,
        source_file_counts=quarantine_file_counts,
    )

    curated_artifact = describe_parquet_artifact(curated_output)
    quarantine_artifact = describe_parquet_artifact(quarantine_output)

    validation_summary = {
        "generated_at_utc": timestamp_iso,
        "input_source": str(input_path),
        "curated_parquet": str(curated_output),
        "quarantine_parquet": str(quarantine_output),
        "rounding_policy": rounding_policy,
        "normalize_exceptional_tags": normalize_exceptional_tags,
        "summary": {
            "expected_logical_rows": expected_logical_rows,
            "total_raw_rows": total_raw_rows,
            "total_curated_rows": total_curated_rows,
            "total_quarantined_rows": total_quarantined_rows,
            "batches_processed": total_batches,
            "exceptional_tags_converted": exceptional_tags_converted,
            "normalized_value_counts": dict(normalized_counts),
            "ordinal_range": {"min": min_ordinal, "max": max_ordinal},
        },
        "validation_rule_counts": dict(reason_counts.most_common()),
        "curated_schema_check": {
            **schema_check,
            "parquet_file": str(curated_output),
        },
        "artifacts": {
            "curated_parquet": curated_artifact,
            "quarantine_parquet": quarantine_artifact,
        },
        "quarantine_manifest": str(quarantine_manifest_path),
        "unresolved_decisions": UNRESOLVED_DECISIONS,
    }
    atomic_write_json(validation_report_path, validation_summary, indent=4)

    return {
        "validation_summary": validation_summary,
        "quarantine_manifest": quarantine_manifest,
    }


def main():
    parser = argparse.ArgumentParser(
        description="Clean, normalize, validate, quarantine, and convert FOCUS data to typed Parquet."
    )
    parser.add_argument("--input", required=True)
    parser.add_argument(
        "--curated-output",
        default="data/processed/focus_curated.parquet",
    )
    parser.add_argument(
        "--quarantine-output",
        default="data/quarantine/focus_quarantine.parquet",
    )
    parser.add_argument(
        "--quarantine-manifest",
        default="data/quarantine/quarantine_manifest.json",
    )
    parser.add_argument(
        "--validation-report",
        default="data/reports/focus_validation_report.json",
    )
    parser.add_argument(
        "--validation-issues-csv",
        default="data/reports/focus_validation_issues.csv",
    )
    parser.add_argument("--provider", default="FOCUS")
    parser.add_argument("--batch-size", type=int, default=100_000)
    parser.add_argument(
        "--rounding-policy",
        default=DEFAULT_ROUNDING_POLICY,
    )
    parser.add_argument(
        "--no-convert-exceptional-tags",
        action="store_true",
    )
    args = parser.parse_args()

    result = curate_focus_dataset(
        input_path=args.input,
        curated_output=args.curated_output,
        quarantine_output=args.quarantine_output,
        quarantine_manifest_path=args.quarantine_manifest,
        validation_report_path=args.validation_report,
        validation_issues_csv_path=args.validation_issues_csv,
        provider=args.provider,
        batch_size=args.batch_size,
        rounding_policy=args.rounding_policy,
        normalize_exceptional_tags=not args.no_convert_exceptional_tags,
    )
    summary = result["validation_summary"]["summary"]
    print("CURATION COMPLETED")
    print(f"Raw rows:         {summary['total_raw_rows']:,}")
    print(f"Curated rows:     {summary['total_curated_rows']:,}")
    print(f"Quarantined rows: {summary['total_quarantined_rows']:,}")


if __name__ == "__main__":
    main()
