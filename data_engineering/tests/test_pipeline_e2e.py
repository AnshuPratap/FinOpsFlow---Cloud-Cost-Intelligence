import csv
from decimal import Decimal
import gzip

import duckdb
import pyarrow.parquet as pq

from data_engineering.pipeline import run_pipeline
from data_engineering.tests.test_convert_large_dataset import (
    FOCUS_44_COLUMNS,
    _build_synthetic_focus_rows,
)


def test_end_to_end_pipeline_with_duplicates_and_duckdb(tmp_path):
    input_dir = tmp_path / "raw_inputs"
    input_dir.mkdir()

    # File 1: AWS CSV (3 rows, 1 invalid Tax with PricingCategory)
    aws_rows = _build_synthetic_focus_rows(num_rows=3)
    aws_rows[2]["ChargeCategory"] = "Tax"
    aws_rows[2]["PricingCategory"] = "Other"
    aws_csv = input_dir / "aws_billing.csv"
    with aws_csv.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FOCUS_44_COLUMNS)
        writer.writeheader()
        writer.writerows(aws_rows)

    # File 2: Azure CSV.GZ (2 rows, unique IDs 4 and 5)
    azure_rows = _build_synthetic_focus_rows(num_rows=5)[3:]
    azure_gz = input_dir / "azure_billing.csv.gz"
    with gzip.open(azure_gz, "wt", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FOCUS_44_COLUMNS)
        writer.writeheader()
        writer.writerows(azure_rows)

    # File 3: Exact byte duplicate of aws_billing.csv (should be skipped by checksum)
    dup_csv = input_dir / "z_duplicate_aws.csv"
    dup_csv.write_bytes(aws_csv.read_bytes())

    aws_bytes_before = aws_csv.read_bytes()
    azure_bytes_before = azure_gz.read_bytes()

    result = run_pipeline(
        input_path=input_dir,
        provider="MULTI",
        output_dir=tmp_path / "processed",
        quarantine_dir=tmp_path / "quarantine",
        reports_dir=tmp_path / "reports",
        manifests_dir=tmp_path / "manifests",
        chunksize=2,
        skip_duplicates=True,
        run_profiling=True,
    )

    manifest = result["pipeline_manifest"]
    assert manifest["row_counts"] == {
        "raw_ingested": 5,
        "curated": 4,
        "quarantined": 1,
    }
    assert manifest["reconciliation_passed"] is True
    assert result["ingestion_manifest"]["summary"]["files_skipped_duplicate"] == 1

    # Verify original raw files were untouched.
    assert aws_csv.read_bytes() == aws_bytes_before
    assert azure_gz.read_bytes() == azure_bytes_before

    # Verify DuckDB analytics query on curated Parquet works with exact Decimal sums.
    curated_parquet = tmp_path / "processed" / "focus_curated.parquet"
    con = duckdb.connect()
    try:
        count, billed_sum = con.execute(
            "SELECT COUNT(*), SUM(BilledCost) FROM read_parquet(?)",
            [str(curated_parquet)],
        ).fetchone()
    finally:
        con.close()

    assert count == 4
    # Rows 1, 2, 4, 5 have BilledCost 1.25, 2.25, 4.25, 5.25 -> 13.00
    assert billed_sum == Decimal("13.00000000000")

    # Verify lineage columns exist in curated and quarantine Parquets.
    curated_tbl = pq.read_table(curated_parquet)
    assert "_source_file" in curated_tbl.column_names
    assert "_source_provider" in curated_tbl.column_names
    assert set(curated_tbl.column("_source_file").to_pylist()) == {
        "aws_billing.csv",
        "azure_billing.csv.gz",
    }
