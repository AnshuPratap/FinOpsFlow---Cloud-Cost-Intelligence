# Data Engineering Architecture

## Overview

The FinOpsFlow Data Engineering module (`data_engineering/`) processes multi-cloud billing datasets using chunked, streaming execution (`pandas`, `pyarrow`, `duckdb`) so multi-gigabyte inputs are processed without loading entire datasets into memory.

## Package Structure

- `data_engineering/schema/focus_schema.py` — Centralized FOCUS 1.0 schema, Decimal precision/scale specs, timestamp configuration, approved case-normalization maps, and unresolved team decisions.
- `data_engineering/utils/io_utils.py` — Path-alias protection (`ensure_distinct_paths`), staged atomic file publishing (`atomic_staged_file`, `atomic_write_json`, `atomic_write_text`), and streaming SHA-256 (`compute_sha256`).
- `data_engineering/utils/csv_utils.py` — Exact raw CSV header validation (`validate_csv_header` checking missing, extra, reordered, and duplicate headers) and independent streaming `csv.reader` logical record counting (`count_csv_logical_records`, `count_parquet_records_independent`).
- `data_engineering/utils/manifest_utils.py` — Unified artifact manifest builder recording source/artifact SHA-256 hashes, file sizes, record counts, and Arrow schemas.
- `data_engineering/ingestion/` — Recursive `.csv`/`.csv.gz` discovery, chunked reading, duplicate-content detection, and JSON ingestion manifest generation (`load_billing_files.py`, `create_manifest.py`).
- `data_engineering/profiling/` — Streaming data profiling across missing tokens, Decimal precision, naive/offset timestamps, categories, `Tags` JSON validity, and DuckDB duplicate-ID analysis (`profile_dataset.py`).
- `data_engineering/transformation/` —
  - `convert_large_dataset.py`: Streaming raw CSV/CSV.GZ-to-Parquet converter with source/output alias protection and atomic staging.
  - `focus_normalizer.py`: Missing-token distinction, `Decimal` parsing/rounding, timestamp parsing, approved category normalization, and safe `Tags` literal conversion.
  - `curate_focus_dataset.py`: Streaming validation, normalization, quarantine splitting, and typed curated Parquet conversion.
- `data_engineering/validation/` — FOCUS 1.0 business-rule and Parquet schema validation (`focus_validator.py`).
- `data_engineering/quarantine/` — Quarantine Arrow table builder and manifest generator (`quarantine_manager.py`).
- `data_engineering/reconciliation/` — Exact `Decimal` row-count and currency-wise `BilledCost` / `EffectiveCost` reconciliation (`reconcile.py`).
- `data_engineering/pipeline.py` — End-to-end orchestrator (`run_pipeline`) tying all stages together.

## Data Safety & Failure Guarantees

1. **Raw Input Immutability**: Source files are read-only. Both `convert_large_dataset.py` and `curate_focus_dataset.py` reject source/output path aliases (including relative traversals, case-variant Windows paths, symlinks, and hard links).
2. **Atomic Publishing**: Parquet files, manifests, and reports are written to temporary `.tmp` files in the target directory and atomically promoted via `os.replace` only after post-write validation succeeds. Any failure deletes temporary files and leaves existing final outputs untouched.
3. **Lineage & Stable Ordinals**: `_source_provider`, `_source_file`, and deterministic 1-based `int64` `_record_ordinal` are attached during ingestion and preserved across `focus_raw_ingested.parquet`, `focus_curated.parquet`, `focus_quarantine.parquet`, and `focus_validation_issues.csv`.
4. **No Silent Record Drops or Zero-Coercion**: Missing numeric values remain `NULL` (never coerced to `0`), `float64` is never used for financial columns, and invalid records are routed to `focus_quarantine.parquet` with reason codes.

## Unresolved Decisions Requiring Team Confirmation

All open business/schema decisions are recorded in `UNRESOLVED_DECISIONS` inside `data_engineering/schema/focus_schema.py` and `data/reports/focus_validation_report.json`:
- **Decimal precision & rounding**: Defaulting to lossless `Decimal128(38, 11/15/17)` with `EXACT_NO_ROUNDING`; team sign-off needed if narrower scale or rounding is preferred.
- **Timestamp timezone**: Source timestamps are timezone-naive (`YYYY-MM-DD HH:MM:SS`); stored as naive `timestamp[us]` without assuming UTC pending confirmation.
- **ServiceCategory variants**: Observed `'Others'` (333), `'GCP'` (115), and `''` (1,545); preserved without inventing mappings.
- **Quarantined vendor anomalies**: Oracle missing `PricingCategory` on `Usage` rows (23,676), Oracle missing `BillingCurrency` (227, $0.00 cost), AWS `Tax` rows with `PricingCategory` (515), and Google Cloud literal `'NULL'` `ChargeFrequency` (115).
- **Native AWS CUR / Azure exports**: Current repository datasets are pre-formatted FOCUS 1.0 multi-cloud sample files; provider-specific column mappers will be needed once raw native AWS/Azure exports are supplied.
