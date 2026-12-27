import csv
import gzip
import hashlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from data_engineering.pipeline import run_pipeline
from data_engineering.schema.focus_schema import (
    RAW_FOCUS_COLUMNS,
    RECORD_ORDINAL_COLUMN,
)
from data_engineering.tests.test_convert_large_dataset import (
    FOCUS_44_COLUMNS,
    _build_synthetic_focus_rows,
)
from data_engineering.transformation.convert_large_dataset import (
    convert_csv_to_parquet,
)
from data_engineering.transformation.curate_focus_dataset import (
    curate_focus_dataset,
)
from data_engineering.utils.csv_utils import (
    count_csv_logical_records,
    count_parquet_records_independent,
    validate_csv_header,
)


def _sha256_file(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_csv(path, columns, rows, compressed=False):
    opener = (
        (lambda p: gzip.open(p, "wt", encoding="utf-8", newline=""))
        if compressed
        else (lambda p: p.open("w", encoding="utf-8", newline=""))
    )
    with opener(path) as handle:
        writer = csv.writer(handle)
        writer.writerow(columns)
        for row in rows:
            writer.writerow([row.get(col, "") for col in columns])


def test_exact_header_validation_rejects_missing_extra_reordered_duplicate(tmp_path):
    rows = _build_synthetic_focus_rows(num_rows=2)

    # 1. Missing column (43 cols)
    missing_csv = tmp_path / "missing.csv"
    _write_csv(missing_csv, FOCUS_44_COLUMNS[:-1], rows)
    with pytest.raises(RuntimeError, match="Expected 44 columns"):
        validate_csv_header(missing_csv)

    # 2. Extra unexpected column (45 cols)
    extra_csv = tmp_path / "extra.csv"
    _write_csv(extra_csv, FOCUS_44_COLUMNS + ["UnexpectedCol"], rows)
    with pytest.raises(RuntimeError, match="Expected 44 columns"):
        validate_csv_header(extra_csv)

    # 3. Wrong column name with 44 cols
    wrong_name_cols = list(FOCUS_44_COLUMNS)
    wrong_name_cols[1] = "WrongBilledCost"
    wrong_name_csv = tmp_path / "wrong_name.csv"
    _write_csv(wrong_name_csv, wrong_name_cols, rows)
    with pytest.raises(ValueError, match="CSV header mismatch"):
        convert_csv_to_parquet(wrong_name_csv, tmp_path / "out1.parquet")

    # 4. Reordered header columns (still 44 valid names, wrong order)
    reordered_cols = list(FOCUS_44_COLUMNS)
    reordered_cols[0], reordered_cols[1] = reordered_cols[1], reordered_cols[0]
    reordered_csv = tmp_path / "reordered.csv"
    _write_csv(reordered_csv, reordered_cols, rows)
    with pytest.raises(ValueError, match="order"):
        convert_csv_to_parquet(reordered_csv, tmp_path / "out2.parquet")

    # 5. Duplicate header column
    dup_cols = list(FOCUS_44_COLUMNS)
    dup_cols[-1] = dup_cols[0]
    dup_csv = tmp_path / "duplicate_header.csv"
    with dup_csv.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(dup_cols)
        writer.writerow(["x"] * len(dup_cols))
    with pytest.raises(ValueError, match="Duplicate CSV header"):
        validate_csv_header(dup_csv)


def test_independent_logical_counting_handles_multiline_quoted_records(tmp_path):
    rows = _build_synthetic_focus_rows(num_rows=3)
    # Embed newlines inside quoted fields so physical line count > logical record count.
    rows[0]["ChargeDescription"] = "Compute usage\nRegion us-east-1\nTier 1"
    rows[1]["Tags"] = '{"note":"line1\\nline2"}'
    rows[2]["ChargeDescription"] = "Storage\nMulti\nLine\nEntry"

    csv_path = tmp_path / "multiline.csv"
    gz_path = tmp_path / "multiline.csv.gz"
    _write_csv(csv_path, FOCUS_44_COLUMNS, rows, compressed=False)
    _write_csv(gz_path, FOCUS_44_COLUMNS, rows, compressed=True)

    # Physical newline count in csv_path is greater than 4 (1 header + 3 records).
    physical_lines = len(csv_path.read_text(encoding="utf-8").splitlines())
    assert physical_lines > 4

    assert count_csv_logical_records(csv_path) == 3
    assert count_csv_logical_records(gz_path) == 3

    out_parquet = tmp_path / "multiline.parquet"
    manifest_path = tmp_path / "converter_manifest.json"
    convert_csv_to_parquet(
        gz_path,
        out_parquet,
        chunksize=2,
        include_record_ordinal=True,
        manifest_path=manifest_path,
    )

    assert count_parquet_records_independent(out_parquet) == 3
    table = pq.read_table(out_parquet)
    assert table.schema.field(RECORD_ORDINAL_COLUMN).type == pa.int64()
    assert table.column(RECORD_ORDINAL_COLUMN).to_pylist() == [1, 2, 3]

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["source"]["sha256"] == _sha256_file(gz_path)
    assert manifest["source"]["logical_record_count"] == 3
    assert manifest["artifact"]["sha256"] == _sha256_file(out_parquet)
    assert manifest["artifact"]["file_size_bytes"] == out_parquet.stat().st_size
    assert manifest["artifact"]["record_count"] == 3
    assert manifest["header_validation"]["validated"] is True


def test_record_ordinals_and_unified_manifest_across_pipeline(tmp_path):
    input_dir = tmp_path / "inputs"
    input_dir.mkdir()

    # File 1: 3 rows (row 2 invalid: missing ChargeFrequency)
    rows1 = _build_synthetic_focus_rows(num_rows=3)
    rows1[1]["ChargeFrequency"] = "NULL"
    f1 = input_dir / "part1.csv"
    _write_csv(f1, FOCUS_44_COLUMNS, rows1)

    # File 2: 2 rows (row 1 invalid: Tax with PricingCategory; row 2 valid)
    rows2 = _build_synthetic_focus_rows(num_rows=5)[3:]
    rows2[0]["ChargeCategory"] = "Tax"
    rows2[0]["PricingCategory"] = "Other"
    f2 = input_dir / "part2.csv.gz"
    _write_csv(f2, FOCUS_44_COLUMNS, rows2, compressed=True)

    result = run_pipeline(
        input_path=input_dir,
        provider="FOCUS",
        output_dir=tmp_path / "processed",
        quarantine_dir=tmp_path / "quarantine",
        reports_dir=tmp_path / "reports",
        manifests_dir=tmp_path / "manifests",
        chunksize=2,
        run_profiling=True,
    )

    manifest = result["pipeline_manifest"]
    assert manifest["record_counts"] == {
        "source_logical_records": 5,
        "raw_ingested": 5,
        "curated": 3,
        "quarantined": 2,
        "curated_plus_quarantined": 5,
    }
    assert manifest["ordinal_validation"]["verified"] is True
    assert manifest["ordinal_validation"]["min_ordinal"] == 1
    assert manifest["ordinal_validation"]["max_ordinal"] == 5

    # Verify SHA256 hashes & sizes in unified manifest match files on disk.
    raw_pq = tmp_path / "processed" / "focus_raw_ingested.parquet"
    cur_pq = tmp_path / "processed" / "focus_curated.parquet"
    quar_pq = tmp_path / "quarantine" / "focus_quarantine.parquet"

    assert manifest["sources"][0]["sha256"] == _sha256_file(f1)
    assert manifest["sources"][1]["sha256"] == _sha256_file(f2)
    assert manifest["artifacts"]["raw_staged_parquet"]["sha256"] == _sha256_file(raw_pq)
    assert manifest["artifacts"]["curated_parquet"]["sha256"] == _sha256_file(cur_pq)
    assert manifest["artifacts"]["quarantine_parquet"]["sha256"] == _sha256_file(quar_pq)
    assert manifest["artifacts"]["curated_parquet"]["file_size_bytes"] == cur_pq.stat().st_size

    # Verify ordinals: rows 1, 3, 5 curated; rows 2, 4 quarantined.
    cur_tbl = pq.read_table(cur_pq)
    quar_tbl = pq.read_table(quar_pq)
    assert cur_tbl.schema.field(RECORD_ORDINAL_COLUMN).type == pa.int64()
    assert quar_tbl.schema.field(RECORD_ORDINAL_COLUMN).type == pa.int64()
    assert cur_tbl.column(RECORD_ORDINAL_COLUMN).to_pylist() == [1, 3, 5]
    assert quar_tbl.column(RECORD_ORDINAL_COLUMN).to_pylist() == [2, 4]

    # Verify validation issues CSV records exact _record_ordinal values.
    issues_csv = tmp_path / "reports" / "focus_validation_issues.csv"
    with issues_csv.open("r", encoding="utf-8", newline="") as handle:
        issue_rows = list(csv.DictReader(handle))
    assert [int(r["_record_ordinal"]) for r in issue_rows] == [2, 4]


def test_curate_direct_csv_rejects_bad_header(tmp_path):
    bad_csv = tmp_path / "bad.csv"
    rows = _build_synthetic_focus_rows(num_rows=1)
    reordered = list(RAW_FOCUS_COLUMNS)
    reordered[0], reordered[2] = reordered[2], reordered[0]
    _write_csv(bad_csv, reordered, rows)

    with pytest.raises(ValueError, match="order"):
        curate_focus_dataset(
            input_path=bad_csv,
            curated_output=tmp_path / "c.parquet",
            quarantine_output=tmp_path / "q.parquet",
            quarantine_manifest_path=tmp_path / "qm.json",
            validation_report_path=tmp_path / "vr.json",
            validation_issues_csv_path=tmp_path / "vi.csv",
        )
