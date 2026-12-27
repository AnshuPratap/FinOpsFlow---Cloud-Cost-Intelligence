import csv
import gzip
import os
from pathlib import Path

import pyarrow.parquet as pq
import pytest

import data_engineering.transformation.convert_large_dataset as converter_module
from data_engineering.schema.focus_schema import RAW_FOCUS_COLUMNS
from data_engineering.transformation.convert_large_dataset import (
    convert_csv_to_parquet,
)


FOCUS_44_COLUMNS = list(RAW_FOCUS_COLUMNS)


def _build_synthetic_focus_rows(num_rows=5):
    """Build synthetic 44-column FOCUS rows for testing."""
    rows = []
    for idx in range(1, num_rows + 1):
        row = {col: f"val_{col}_{idx}" for col in FOCUS_44_COLUMNS}
        row.update(
            {
                "Id": str(idx),
                "AvailabilityZone": "" if idx % 2 == 0 else "NULL",
                "BilledCost": f"{idx}.2500",
                "EffectiveCost": f"{idx}.1000",
                "ContractedCost": f"{idx}.2000",
                "ListCost": f"{idx}.5000",
                "ContractedUnitPrice": "0.1000",
                "ListUnitPrice": "0.1500",
                "ConsumedQuantity": "10.0",
                "PricingQuantity": "10.0",
                "BillingCurrency": "USD",
                "BillingPeriodStart": "2026-01-01 00:00:00",
                "BillingPeriodEnd": "2026-02-01 00:00:00",
                "ChargePeriodStart": "2026-01-01 00:00:00",
                "ChargePeriodEnd": "2026-01-01 01:00:00",
                "ChargeCategory": "Usage",
                "ChargeClass": "NULL",
                "ChargeFrequency": "Usage-Based",
                "CommitmentDiscountCategory": "NULL",
                "CommitmentDiscountId": "NULL",
                "CommitmentDiscountName": "NULL",
                "CommitmentDiscountStatus": "NULL",
                "CommitmentDiscountType": "NULL",
                "PricingCategory": "Standard",
                "ProviderName": "AWS" if idx % 2 else "Microsoft",
                "ServiceCategory": "Compute",
                "ServiceName": "Compute Service",
                "Tags": '{"env":"test"}' if idx % 2 else "NULL",
            }
        )
        rows.append(row)
    return rows


@pytest.fixture
def focus_csv_factory(tmp_path):
    """Create synthetic 44-column FOCUS CSV or CSV.GZ test files."""

    def _create_file(filename="focus_input.csv", num_rows=5, compressed=False):
        target = tmp_path / filename
        target.parent.mkdir(parents=True, exist_ok=True)
        rows = _build_synthetic_focus_rows(num_rows=num_rows)

        opener = (
            (lambda p: gzip.open(p, "wt", encoding="utf-8", newline=""))
            if compressed
            else (lambda p: p.open("w", encoding="utf-8", newline=""))
        )

        with opener(target) as handle:
            writer = csv.DictWriter(handle, fieldnames=FOCUS_44_COLUMNS)
            writer.writeheader()
            writer.writerows(rows)

        return target

    return _create_file


@pytest.fixture
def sample_focus_csv(focus_csv_factory):
    """Provide a default 5-row, 44-column FOCUS CSV fixture."""
    return focus_csv_factory()


def _temp_files_in(directory: Path):
    return list(directory.glob("*.tmp"))


def test_successful_conversion_multi_chunk(sample_focus_csv, tmp_path):
    output_file = tmp_path / "out" / "focus_raw.parquet"

    convert_csv_to_parquet(
        sample_focus_csv,
        output_file,
        chunksize=2,
    )

    assert output_file.exists()
    assert _temp_files_in(output_file.parent) == []

    table = pq.read_table(output_file)
    assert table.num_rows == 5
    assert table.num_columns == 44
    assert table.column_names == FOCUS_44_COLUMNS

    # Verify empty string and literal "NULL" remain distinct strings.
    availability = table.column("AvailabilityZone").to_pylist()
    assert availability == ["NULL", "", "NULL", "", "NULL"]


def test_successful_conversion_compressed_csv_gz(focus_csv_factory, tmp_path):
    gz_input = focus_csv_factory(
        filename="focus_input.csv.gz",
        num_rows=5,
        compressed=True,
    )
    output_file = tmp_path / "out" / "focus_gz.parquet"

    convert_csv_to_parquet(gz_input, output_file, chunksize=2)

    assert output_file.exists()
    assert _temp_files_in(output_file.parent) == []

    table = pq.read_table(output_file)
    assert table.num_rows == 5
    assert table.num_columns == 44


def test_alias_same_path_rejected_and_input_preserved(sample_focus_csv):
    original_bytes = sample_focus_csv.read_bytes()

    with pytest.raises(ValueError, match="same file"):
        convert_csv_to_parquet(
            sample_focus_csv,
            sample_focus_csv,
            chunksize=2,
        )

    assert sample_focus_csv.read_bytes() == original_bytes
    assert _temp_files_in(sample_focus_csv.parent) == []


def test_alias_relative_traversal_rejected_and_input_preserved(sample_focus_csv):
    original_bytes = sample_focus_csv.read_bytes()
    aliased_output = (
        sample_focus_csv.parent / "nonexistent_subdir" / ".." / sample_focus_csv.name
    )

    with pytest.raises(ValueError, match="same file"):
        convert_csv_to_parquet(
            sample_focus_csv,
            aliased_output,
            chunksize=2,
        )

    assert sample_focus_csv.read_bytes() == original_bytes
    assert not (sample_focus_csv.parent / "nonexistent_subdir").exists()
    assert _temp_files_in(sample_focus_csv.parent) == []


def test_alias_hardlink_or_samefile_rejected(sample_focus_csv, tmp_path, monkeypatch):
    original_bytes = sample_focus_csv.read_bytes()
    alias_path = tmp_path / "hardlink_alias.parquet"
    alias_path.write_bytes(b"SENTINEL")

    monkeypatch.setattr(
        converter_module.os.path,
        "samefile",
        lambda a, b: True,
    )

    with pytest.raises(ValueError, match="same file"):
        convert_csv_to_parquet(
            sample_focus_csv,
            alias_path,
            chunksize=2,
        )

    assert sample_focus_csv.read_bytes() == original_bytes
    assert alias_path.read_bytes() == b"SENTINEL"


def test_alias_case_insensitive_windows_path_rejected(sample_focus_csv):
    if os.name != "nt":
        pytest.skip("Case-insensitive path test applies to Windows filesystems")

    original_bytes = sample_focus_csv.read_bytes()
    upper_alias = sample_focus_csv.parent / sample_focus_csv.name.upper()

    with pytest.raises(ValueError, match="same file"):
        convert_csv_to_parquet(
            sample_focus_csv,
            upper_alias,
            chunksize=2,
        )

    assert sample_focus_csv.read_bytes() == original_bytes


def test_simulated_failure_mid_stream_leaves_no_partial_output(
    sample_focus_csv,
    tmp_path,
    monkeypatch,
):
    output_file = tmp_path / "out" / "focus_failed.parquet"
    original_write_table = converter_module.pq.ParquetWriter.write_table
    call_count = 0

    def fail_on_second_chunk(self, table, row_group_size=None):
        nonlocal call_count
        call_count += 1
        if call_count == 2:
            raise OSError("Simulated write error on chunk 2")
        return original_write_table(self, table, row_group_size=row_group_size)

    monkeypatch.setattr(
        converter_module.pq.ParquetWriter,
        "write_table",
        fail_on_second_chunk,
    )

    with pytest.raises(OSError, match="Simulated write error"):
        convert_csv_to_parquet(
            sample_focus_csv,
            output_file,
            chunksize=2,
        )

    assert not output_file.exists()
    assert _temp_files_in(output_file.parent) == []


def test_simulated_failure_preserves_existing_output_file(
    sample_focus_csv,
    tmp_path,
    monkeypatch,
):
    output_file = tmp_path / "out" / "existing.parquet"
    output_file.parent.mkdir(parents=True, exist_ok=True)
    sentinel_bytes = b"ORIGINAL_VALID_PARQUET_BYTES"
    output_file.write_bytes(sentinel_bytes)

    original_write_table = converter_module.pq.ParquetWriter.write_table
    call_count = 0

    def fail_on_second_chunk(self, table, row_group_size=None):
        nonlocal call_count
        call_count += 1
        if call_count == 2:
            raise RuntimeError("Simulated mid-conversion failure")
        return original_write_table(self, table, row_group_size=row_group_size)

    monkeypatch.setattr(
        converter_module.pq.ParquetWriter,
        "write_table",
        fail_on_second_chunk,
    )

    with pytest.raises(RuntimeError, match="Simulated mid-conversion failure"):
        convert_csv_to_parquet(
            sample_focus_csv,
            output_file,
            chunksize=2,
        )

    assert output_file.exists()
    assert output_file.read_bytes() == sentinel_bytes
    assert _temp_files_in(output_file.parent) == []


def test_atomic_replace_failure_preserves_existing_output(
    sample_focus_csv,
    tmp_path,
    monkeypatch,
):
    output_file = tmp_path / "out" / "existing.parquet"
    output_file.parent.mkdir(parents=True, exist_ok=True)
    sentinel_bytes = b"EXISTING_OUTPUT_DO_NOT_CORRUPT"
    output_file.write_bytes(sentinel_bytes)

    def fail_replace(src, dst):
        raise PermissionError("Simulated atomic replace failure")

    monkeypatch.setattr(converter_module.os, "replace", fail_replace)

    with pytest.raises(PermissionError, match="Simulated atomic replace failure"):
        convert_csv_to_parquet(
            sample_focus_csv,
            output_file,
            chunksize=2,
        )

    assert output_file.read_bytes() == sentinel_bytes
    assert _temp_files_in(output_file.parent) == []


def test_invalid_column_count_preserves_existing_output(tmp_path):
    bad_input = tmp_path / "two_cols.csv"
    bad_input.write_text("Id,BilledCost\n1,10.00\n", encoding="utf-8")

    output_file = tmp_path / "out" / "existing.parquet"
    output_file.parent.mkdir(parents=True, exist_ok=True)
    sentinel_bytes = b"PREVIOUS_GOOD_PARQUET"
    output_file.write_bytes(sentinel_bytes)

    with pytest.raises(RuntimeError, match="Expected 44 columns"):
        convert_csv_to_parquet(bad_input, output_file, chunksize=10)

    assert output_file.read_bytes() == sentinel_bytes
    assert _temp_files_in(output_file.parent) == []


def test_empty_csv_raises_and_leaves_no_output(tmp_path):
    empty_csv = tmp_path / "empty.csv"
    empty_csv.write_text(",".join(FOCUS_44_COLUMNS) + "\n", encoding="utf-8")
    output_file = tmp_path / "out" / "empty.parquet"

    with pytest.raises(ValueError, match="contains no data"):
        convert_csv_to_parquet(empty_csv, output_file, chunksize=10)

    assert not output_file.exists()
    assert _temp_files_in(output_file.parent) == []


def test_missing_input_and_invalid_chunksize(tmp_path, sample_focus_csv):
    with pytest.raises(FileNotFoundError):
        convert_csv_to_parquet(
            tmp_path / "does_not_exist.csv",
            tmp_path / "out.parquet",
        )

    with pytest.raises(ValueError, match="positive"):
        convert_csv_to_parquet(
            sample_focus_csv,
            tmp_path / "out.parquet",
            chunksize=0,
        )
