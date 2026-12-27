"""End-to-end Data Engineering pipeline orchestrator for FinOpsFlow."""

import argparse
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from data_engineering.ingestion.create_manifest import create_manifest
from data_engineering.profiling.profile_dataset import profile_dataset
from data_engineering.reconciliation.reconcile import reconcile_datasets
from data_engineering.schema.focus_schema import (
    DEFAULT_ROUNDING_POLICY,
    RAW_FOCUS_COLUMNS,
    RECORD_ORDINAL_COLUMN,
)
from data_engineering.transformation.curate_focus_dataset import (
    curate_focus_dataset,
)
from data_engineering.utils.csv_utils import (
    count_csv_logical_records,
    count_parquet_records_independent,
    validate_csv_header,
)
from data_engineering.utils.io_utils import (
    atomic_staged_file,
    atomic_write_json,
    compute_sha256,
    ensure_distinct_paths,
)
from data_engineering.utils.manifest_utils import (
    describe_csv_source,
    describe_parquet_artifact,
)


def _stage_single_file_manifest(
    input_file: Path,
    provider: str,
    chunksize: int,
    manifest_path: Path,
) -> Dict:
    """Generate an ingestion manifest for a single CSV or CSV.GZ file."""
    file_hash = compute_sha256(input_file)
    record = {
        "provider": provider.upper(),
        "source_file": input_file.name,
        "file_size_bytes": input_file.stat().st_size,
        "file_sha256": file_hash,
        "is_duplicate_content": False,
        "duplicate_of": None,
        "rows_read": 0,
        "chunks_read": 0,
        "source_columns": [],
        "status": "success",
        "error": None,
    }
    try:
        columns = set()
        reader = pd.read_csv(
            input_file,
            compression="infer",
            low_memory=False,
            chunksize=chunksize,
            dtype="string",
            keep_default_na=False,
            na_filter=False,
        )
        for chunk in reader:
            record["rows_read"] += len(chunk)
            record["chunks_read"] += 1
            columns.update(chunk.columns)
        record["source_columns"] = sorted(columns)
    except Exception as error:
        record["status"] = "failed"
        record["error"] = str(error)

    manifest = {
        "provider": provider.upper(),
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "input_directory": str(input_file.parent),
        "chunksize": chunksize,
        "summary": {
            "files_discovered": 1,
            "files_succeeded": 1 if record["status"] == "success" else 0,
            "files_skipped_duplicate": 0,
            "files_failed": 1 if record["status"] == "failed" else 0,
            "duplicate_files_detected": 0,
            "total_rows": record["rows_read"],
            "total_chunks": record["chunks_read"],
        },
        "files": [record],
    }
    atomic_write_json(manifest_path, manifest, indent=4)
    return manifest


def _ingest_files_to_raw_parquet(
    files: List[Path],
    root_dir: Path,
    provider: str,
    raw_parquet_path: Path,
    chunksize: int,
) -> Dict:
    """
    Validate exact CSV headers, count logical records independently, and
    stream CSV/CSV.GZ files to raw-preserving Parquet with deterministic
    1-based int64 _record_ordinal and lineage columns.
    """
    for src in files:
        ensure_distinct_paths(src, raw_parquet_path)

    source_summaries = []
    expected_logical_total = 0
    for src in files:
        validate_csv_header(src, expected_columns=RAW_FOCUS_COLUMNS)
        logical_count = count_csv_logical_records(src)
        expected_logical_total += logical_count
        source_summaries.append(
            describe_csv_source(src, logical_record_count=logical_count)
        )

    if expected_logical_total == 0:
        raise ValueError("No rows ingested from input files")

    total_rows = 0
    next_ordinal = 1
    expected_columns = None

    with atomic_staged_file(raw_parquet_path, suffix=".parquet.tmp") as tmp_parquet:
        writer: Optional[pq.ParquetWriter] = None
        try:
            for src in files:
                rel_name = (
                    src.relative_to(root_dir).as_posix()
                    if src != root_dir
                    else src.name
                )
                reader = pd.read_csv(
                    src,
                    compression="infer",
                    chunksize=chunksize,
                    dtype="string",
                    keep_default_na=False,
                    na_filter=False,
                )
                for chunk in reader:
                    cols = list(chunk.columns)
                    if expected_columns is None:
                        expected_columns = cols
                    elif cols != expected_columns:
                        raise ValueError(
                            f"Schema mismatch across files/chunks in {src}"
                        )
                    chunk_len = len(chunk)
                    ordinals = list(range(next_ordinal, next_ordinal + chunk_len))
                    next_ordinal += chunk_len

                    chunk["_source_provider"] = provider.upper()
                    chunk["_source_file"] = rel_name
                    chunk[RECORD_ORDINAL_COLUMN] = pd.Series(
                        ordinals,
                        index=chunk.index,
                        dtype="int64",
                    )

                    table = pa.Table.from_pandas(chunk, preserve_index=False)
                    if writer is None:
                        writer = pq.ParquetWriter(
                            tmp_parquet,
                            table.schema,
                            compression="snappy",
                        )
                    writer.write_table(table)
                    total_rows += chunk_len
        finally:
            if writer is not None:
                writer.close()

        if total_rows == 0:
            raise ValueError("No rows ingested from input files")

        if total_rows != expected_logical_total:
            raise RuntimeError(
                f"Independent logical record count mismatch: "
                f"csv_reader={expected_logical_total}, ingested={total_rows}"
            )

        staged_rows = count_parquet_records_independent(tmp_parquet)
        if staged_rows != expected_logical_total:
            raise RuntimeError("Raw staged Parquet row verification failed")

    return {
        "total_rows": total_rows,
        "expected_logical_total": expected_logical_total,
        "sources": source_summaries,
    }


def _verify_record_ordinals(
    raw_parquet: Path,
    curated_parquet: Path,
    quarantine_parquet: Path,
    expected_total: int,
) -> Dict:
    """Verify deterministic 1..N int64 _record_ordinal coverage across outputs."""
    con = duckdb.connect()
    try:
        raw_min, raw_max, raw_cnt, raw_distinct = con.execute(
            f"""
            SELECT
                MIN("{RECORD_ORDINAL_COLUMN}"),
                MAX("{RECORD_ORDINAL_COLUMN}"),
                COUNT(*),
                COUNT(DISTINCT "{RECORD_ORDINAL_COLUMN}")
            FROM read_parquet(?)
            """,
            [str(raw_parquet)],
        ).fetchone()

        cur_cnt, cur_distinct = con.execute(
            f"""
            SELECT COUNT(*), COUNT(DISTINCT "{RECORD_ORDINAL_COLUMN}")
            FROM read_parquet(?)
            """,
            [str(curated_parquet)],
        ).fetchone()

        q_cnt, q_distinct = con.execute(
            f"""
            SELECT COUNT(*), COUNT(DISTINCT "{RECORD_ORDINAL_COLUMN}")
            FROM read_parquet(?)
            """,
            [str(quarantine_parquet)],
        ).fetchone()

        combined_distinct = con.execute(
            f"""
            SELECT COUNT(DISTINCT "{RECORD_ORDINAL_COLUMN}") FROM (
                SELECT "{RECORD_ORDINAL_COLUMN}" FROM read_parquet(?)
                UNION ALL
                SELECT "{RECORD_ORDINAL_COLUMN}" FROM read_parquet(?)
            )
            """,
            [str(curated_parquet), str(quarantine_parquet)],
        ).fetchone()[0]
    finally:
        con.close()

    verified = (
        raw_cnt == expected_total
        and raw_distinct == expected_total
        and raw_min == 1
        and raw_max == expected_total
        and cur_cnt == cur_distinct
        and q_cnt == q_distinct
        and (cur_cnt + q_cnt) == expected_total
        and combined_distinct == expected_total
    )
    if not verified:
        raise RuntimeError(
            "Stable _record_ordinal verification failed across raw/curated/quarantine"
        )

    return {
        "column": RECORD_ORDINAL_COLUMN,
        "arrow_type": "int64",
        "min_ordinal": int(raw_min),
        "max_ordinal": int(raw_max),
        "raw_distinct_count": int(raw_distinct),
        "curated_count": int(cur_cnt),
        "quarantined_count": int(q_cnt),
        "combined_distinct_count": int(combined_distinct),
        "verified": verified,
    }


def run_pipeline(
    input_path,
    provider: str = "FOCUS",
    output_dir="data/processed",
    quarantine_dir="data/quarantine",
    reports_dir="data/reports",
    manifests_dir="data_engineering/data/manifests",
    chunksize: int = 100_000,
    rounding_policy: str = DEFAULT_ROUNDING_POLICY,
    normalize_exceptional_tags: bool = True,
    skip_duplicates: bool = True,
    run_profiling: bool = True,
) -> Dict:
    """
    Execute the full FinOpsFlow Data Engineering pipeline:
    Raw Files -> Manifest -> Raw Parquet -> Profiling -> Curation + Quarantine
    -> Financial Reconciliation -> Pipeline Run Manifest.
    """
    if chunksize <= 0:
        raise ValueError("chunksize must be positive")

    input_path = Path(input_path)
    if not input_path.exists():
        raise FileNotFoundError(f"Input path not found: {input_path}")

    output_dir = Path(output_dir)
    quarantine_dir = Path(quarantine_dir)
    reports_dir = Path(reports_dir)
    manifests_dir = Path(manifests_dir)

    raw_parquet_path = output_dir / "focus_raw_ingested.parquet"
    curated_parquet_path = output_dir / "focus_curated.parquet"
    quarantine_parquet_path = quarantine_dir / "focus_quarantine.parquet"
    ingestion_manifest_path = manifests_dir / f"{provider.lower()}_ingestion_manifest.json"
    quarantine_manifest_path = quarantine_dir / "quarantine_manifest.json"
    validation_report_path = reports_dir / "focus_validation_report.json"
    validation_issues_csv_path = reports_dir / "focus_validation_issues.csv"
    reconciliation_json_path = reports_dir / "reconciliation_report.json"
    reconciliation_csv_path = reports_dir / "reconciliation_report.csv"
    pipeline_manifest_path = manifests_dir / "pipeline_run_manifest.json"

    # 1. Ingestion & Manifest Generation
    if input_path.is_dir():
        ingestion_manifest = create_manifest(
            input_dir=input_path,
            provider=provider,
            chunksize=chunksize,
            output_path=ingestion_manifest_path,
            skip_duplicates=skip_duplicates,
        )
        if ingestion_manifest["summary"]["files_failed"] > 0:
            raise RuntimeError("One or more input files failed during ingestion")

        files = [
            input_path / rec["source_file"]
            for rec in ingestion_manifest["files"]
            if rec["status"] == "success"
        ]
        if not files:
            raise RuntimeError("No active non-duplicate files to ingest")
        root_dir = input_path
    else:
        ingestion_manifest = _stage_single_file_manifest(
            input_file=input_path,
            provider=provider,
            chunksize=chunksize,
            manifest_path=ingestion_manifest_path,
        )
        if ingestion_manifest["summary"]["files_failed"] > 0:
            raise RuntimeError("Input file failed during ingestion manifest creation")
        files = [input_path]
        root_dir = input_path

    # 2. Raw-Preserving Parquet Staging (with lineage and 1-based _record_ordinal)
    ingest_info = _ingest_files_to_raw_parquet(
        files=files,
        root_dir=root_dir,
        provider=provider,
        raw_parquet_path=raw_parquet_path,
        chunksize=chunksize,
    )
    raw_rows = ingest_info["total_rows"]

    # 3. Data Profiling (streaming)
    profile_summary = None
    if run_profiling:
        profile_summary = profile_dataset(
            input_path=raw_parquet_path,
            reports_dir=reports_dir,
            batch_size=chunksize,
        )

    # 4. Cleaning, Normalization, Validation, Quarantine & Typed Parquet
    curation_result = curate_focus_dataset(
        input_path=raw_parquet_path,
        curated_output=curated_parquet_path,
        quarantine_output=quarantine_parquet_path,
        quarantine_manifest_path=quarantine_manifest_path,
        validation_report_path=validation_report_path,
        validation_issues_csv_path=validation_issues_csv_path,
        provider=provider,
        batch_size=chunksize,
        rounding_policy=rounding_policy,
        normalize_exceptional_tags=normalize_exceptional_tags,
    )

    # 5. Financial Reconciliation (exact Decimal)
    reconciliation_report = reconcile_datasets(
        raw_path=raw_parquet_path,
        curated_path=curated_parquet_path,
        quarantine_path=quarantine_parquet_path,
        report_json_path=reconciliation_json_path,
        report_csv_path=reconciliation_csv_path,
        batch_size=chunksize,
    )
    if not reconciliation_report["reconciliation_passed"]:
        raise RuntimeError(
            "Financial reconciliation failed! Inspect reconciliation_report.json."
        )

    # 6. Verify stable 1-based _record_ordinal coverage across raw/curated/quarantine
    ordinal_validation = _verify_record_ordinals(
        raw_parquet=raw_parquet_path,
        curated_parquet=curated_parquet_path,
        quarantine_parquet=quarantine_parquet_path,
        expected_total=raw_rows,
    )

    # 7. Unified artifact manifest with SHA256 hashes, sizes, counts, schema & reconciliation
    artifacts_metadata = {
        "raw_staged_parquet": describe_parquet_artifact(raw_parquet_path),
        "curated_parquet": describe_parquet_artifact(curated_parquet_path),
        "quarantine_parquet": describe_parquet_artifact(quarantine_parquet_path),
    }

    pipeline_manifest = {
        "manifest_version": "1.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "provider": provider.upper(),
        "input_source": str(input_path),
        "chunksize": chunksize,
        "rounding_policy": rounding_policy,
        "outputs": {
            "ingestion_manifest": str(ingestion_manifest_path),
            "raw_staged_parquet": str(raw_parquet_path),
            "curated_parquet": str(curated_parquet_path),
            "quarantine_parquet": str(quarantine_parquet_path),
            "quarantine_manifest": str(quarantine_manifest_path),
            "validation_report": str(validation_report_path),
            "validation_issues_csv": str(validation_issues_csv_path),
            "reconciliation_json": str(reconciliation_json_path),
            "reconciliation_csv": str(reconciliation_csv_path),
        },
        "sources": ingest_info["sources"],
        "artifacts": artifacts_metadata,
        "row_counts": {
            "raw_ingested": raw_rows,
            "curated": curation_result["validation_summary"]["summary"]["total_curated_rows"],
            "quarantined": curation_result["validation_summary"]["summary"]["total_quarantined_rows"],
        },
        "record_counts": {
            "source_logical_records": ingest_info["expected_logical_total"],
            "raw_ingested": raw_rows,
            "curated": curation_result["validation_summary"]["summary"]["total_curated_rows"],
            "quarantined": curation_result["validation_summary"]["summary"]["total_quarantined_rows"],
            "curated_plus_quarantined": (
                curation_result["validation_summary"]["summary"]["total_curated_rows"]
                + curation_result["validation_summary"]["summary"]["total_quarantined_rows"]
            ),
        },
        "ordinal_validation": ordinal_validation,
        "reconciliation_passed": reconciliation_report["reconciliation_passed"],
        "reconciliation": {
            "row_reconciliation": reconciliation_report["row_reconciliation"],
            "currency_reconciliation": reconciliation_report["currency_reconciliation"],
        },
        "profiling_executed": run_profiling,
    }
    atomic_write_json(pipeline_manifest_path, pipeline_manifest, indent=4)

    return {
        "pipeline_manifest": pipeline_manifest,
        "ingestion_manifest": ingestion_manifest,
        "profile_summary": profile_summary,
        "curation_result": curation_result,
        "reconciliation_report": reconciliation_report,
    }


def main():
    parser = argparse.ArgumentParser(
        description="Run the complete FinOpsFlow Data Engineering pipeline."
    )
    parser.add_argument(
        "--input",
        required=True,
        help="Input CSV/CSV.GZ file or directory of CSV/CSV.GZ files",
    )
    parser.add_argument("--provider", default="FOCUS")
    parser.add_argument("--output-dir", default="data/processed")
    parser.add_argument("--quarantine-dir", default="data/quarantine")
    parser.add_argument("--reports-dir", default="data/reports")
    parser.add_argument("--manifests-dir", default="data_engineering/data/manifests")
    parser.add_argument("--chunksize", type=int, default=100_000)
    parser.add_argument("--rounding-policy", default=DEFAULT_ROUNDING_POLICY)
    parser.add_argument("--skip-profiling", action="store_true")
    parser.add_argument("--no-skip-duplicates", action="store_true")
    args = parser.parse_args()

    result = run_pipeline(
        input_path=args.input,
        provider=args.provider,
        output_dir=args.output_dir,
        quarantine_dir=args.quarantine_dir,
        reports_dir=args.reports_dir,
        manifests_dir=args.manifests_dir,
        chunksize=args.chunksize,
        rounding_policy=args.rounding_policy,
        skip_duplicates=not args.no_skip_duplicates,
        run_profiling=not args.skip_profiling,
    )
    counts = result["pipeline_manifest"]["row_counts"]
    print("\nPIPELINE EXECUTION COMPLETED")
    print(f"Raw rows:         {counts['raw_ingested']:,}")
    print(f"Curated rows:     {counts['curated']:,}")
    print(f"Quarantined rows: {counts['quarantined']:,}")
    print(f"Reconciled:       {result['pipeline_manifest']['reconciliation_passed']}")


if __name__ == "__main__":
    main()
