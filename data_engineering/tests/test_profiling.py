import csv
import json
from pathlib import Path

import pytest

from data_engineering.profiling.profile_dataset import profile_dataset
from data_engineering.tests.test_convert_large_dataset import (
    FOCUS_44_COLUMNS,
    _build_synthetic_focus_rows,
)


def test_profile_dataset_csv_all_dimensions(tmp_path):
    csv_path = tmp_path / "profile_input.csv"
    reports_dir = tmp_path / "reports"

    rows = _build_synthetic_focus_rows(num_rows=4)
    # Row 1: blank AvailabilityZone, high-precision ListUnitPrice, duplicate Id="1"
    rows[0]["AvailabilityZone"] = ""
    rows[0]["ListUnitPrice"] = "1.12345678901234567"
    rows[0]["Tags"] = '{"env":"prod"}'
    # Row 2: duplicate Id="1", literal "NULL" in ChargeClass, offset-bearing timestamp
    rows[1]["Id"] = "1"
    rows[1]["ChargeClass"] = "NULL"
    rows[1]["ChargePeriodStart"] = "2026-01-01 00:00:00+00:00"
    rows[1]["Tags"] = '["not","an_object"]'
    # Row 3: invalid JSON Tags, literal "null" in ResourceName
    rows[2]["ResourceName"] = "null"
    rows[2]["Tags"] = "{bad json"
    # Row 4: duplicate keys in Tags JSON, literal "NaN" in RegionName
    rows[3]["RegionName"] = "NaN"
    rows[3]["Tags"] = '{"k":"1","k":"2"}'

    with csv_path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FOCUS_44_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    summary = profile_dataset(
        input_path=csv_path,
        reports_dir=reports_dir,
        batch_size=2,
    )

    assert summary["total_rows"] == 4
    assert summary["total_columns"] == 44

    # Duplicate ID analysis
    dup = summary["duplicate_id_analysis"]
    assert dup["distinct_ids"] == 3
    assert dup["duplicate_row_count"] == 1
    assert dup["duplicate_id_values"] == 1

    # Numeric precision & timestamp offset detection
    assert summary["numeric_and_timestamps"]["ListUnitPrice"]["max_fractional_digits"] == 17
    assert summary["numeric_and_timestamps"]["ChargePeriodStart"]["offset_bearing"] == 1
    assert summary["numeric_and_timestamps"]["ChargePeriodStart"]["offset_free"] == 3

    # Tags breakdown
    assert summary["tags_summary"]["valid_object"] == 1
    assert summary["tags_summary"]["valid_non_object_json"] == 1
    assert summary["tags_summary"]["invalid_json"] == 1
    assert summary["tags_summary"]["valid_object_with_duplicate_keys"] == 1

    # Missing token distinction in CSV report
    missing_csv = (reports_dir / "focus_missing_value_profile.csv").read_text(
        encoding="utf-8"
    )
    assert "AvailabilityZone" in missing_csv
    assert (reports_dir / "focus_category_profile.csv").exists()
    assert (reports_dir / "focus_data_quality_profile.json").exists()
    assert (reports_dir / "focus_data_quality_profile.md").exists()


def test_profile_dataset_missing_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        profile_dataset(tmp_path / "missing.parquet", reports_dir=tmp_path / "reports")
