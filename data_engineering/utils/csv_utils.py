"""CSV header validation and independent streaming logical record counting."""

from collections import Counter
import csv
import gzip
from pathlib import Path
from typing import List, Sequence

import pyarrow.parquet as pq

from data_engineering.schema.focus_schema import RAW_FOCUS_COLUMNS

# Allow wide fields (such as large JSON Tags) in Python csv.reader.
_MIN_FIELD_LIMIT = 10 * 1024 * 1024
if csv.field_size_limit() < _MIN_FIELD_LIMIT:
    csv.field_size_limit(_MIN_FIELD_LIMIT)


def _open_csv_text(csv_path: Path):
    """Open plain .csv or gzipped .csv.gz in UTF-8 text mode."""
    if csv_path.name.lower().endswith(".gz"):
        return gzip.open(csv_path, mode="rt", encoding="utf-8", newline="")
    return csv_path.open(mode="r", encoding="utf-8", newline="")


def read_csv_header(csv_path: Path) -> List[str]:
    """Read the exact raw header row using Python's csv.reader."""
    csv_path = Path(csv_path)
    with _open_csv_text(csv_path) as handle:
        reader = csv.reader(handle)
        try:
            header = next(reader)
        except StopIteration as error:
            raise ValueError(f"Input CSV is empty (no header row): {csv_path}") from error
    return header


def validate_csv_header(
    csv_path: Path,
    expected_columns: Sequence[str] = RAW_FOCUS_COLUMNS,
    allow_extra_columns: Sequence[str] = (),
) -> List[str]:
    """
    Strictly validate raw CSV header against expected_columns:
    - rejects empty files
    - rejects duplicate column names
    - rejects missing, extra, or reordered columns
    """
    header = read_csv_header(Path(csv_path))

    counts = Counter(header)
    duplicates = sorted(col for col, cnt in counts.items() if cnt > 1)
    if duplicates:
        raise ValueError(f"Duplicate CSV header columns found: {duplicates}")

    expected_list = list(expected_columns)
    allowed_extras = set(allow_extra_columns)
    core_header = [col for col in header if col not in allowed_extras]

    missing = sorted(set(expected_list) - set(core_header))
    extra = sorted(set(core_header) - set(expected_list))

    if len(core_header) != len(expected_list):
        raise RuntimeError(
            f"Expected {len(expected_list)} columns, found {len(core_header)} "
            f"(missing={missing}, extra={extra})"
        )

    if missing or extra:
        raise ValueError(
            f"CSV header mismatch (missing={missing}, extra={extra})"
        )

    if core_header != expected_list:
        raise ValueError(
            "CSV header column order does not match expected FOCUS 1.0 schema"
        )

    return header


def count_csv_logical_records(csv_path: Path) -> int:
    """
    Count logical data records independently using streaming csv.reader.
    Handles multiline quoted CSV fields accurately without loading into memory.
    """
    csv_path = Path(csv_path)
    with _open_csv_text(csv_path) as handle:
        reader = csv.reader(handle)
        try:
            next(reader)  # Skip header row
        except StopIteration as error:
            raise ValueError(f"Input CSV is empty (no header row): {csv_path}") from error

        count = 0
        for _ in reader:
            count += 1
    return count


def count_parquet_records_independent(parquet_path: Path) -> int:
    """Independently verify Parquet logical record count across all row groups."""
    parquet_path = Path(parquet_path)
    with pq.ParquetFile(parquet_path) as pf:
        metadata_rows = pf.metadata.num_rows
        row_group_rows = sum(
            pf.metadata.row_group(idx).num_rows
            for idx in range(pf.metadata.num_row_groups)
        )
        scanned_rows = 0
        for batch in pf.iter_batches(batch_size=100_000, columns=[]):
            scanned_rows += batch.num_rows

    if metadata_rows != row_group_rows or metadata_rows != scanned_rows:
        raise RuntimeError(
            f"Parquet row count inconsistency in {parquet_path}: "
            f"metadata={metadata_rows}, row_groups={row_group_rows}, scanned={scanned_rows}"
        )
    return scanned_rows
