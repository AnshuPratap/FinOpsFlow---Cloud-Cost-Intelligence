"""Unified artifact manifest builder with SHA256, schema, and reconciliation."""

from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Sequence

import pyarrow.parquet as pq

from data_engineering.utils.csv_utils import (
    count_csv_logical_records,
    count_parquet_records_independent,
)
from data_engineering.utils.io_utils import atomic_write_json, compute_sha256


def describe_parquet_artifact(parquet_path: Path) -> Dict:
    """Collect SHA256, file size, logical record count, and Arrow schema."""
    parquet_path = Path(parquet_path)
    record_count = count_parquet_records_independent(parquet_path)
    with pq.ParquetFile(parquet_path) as pf:
        schema = pf.schema_arrow
        fields = [
            {
                "name": field.name,
                "arrow_type": str(field.type),
                "nullable": field.nullable,
            }
            for field in schema
        ]

    return {
        "path": parquet_path.as_posix(),
        "file_size_bytes": parquet_path.stat().st_size,
        "sha256": compute_sha256(parquet_path),
        "record_count": record_count,
        "column_count": len(fields),
        "schema": fields,
    }


def describe_csv_source(
    source_path: Path,
    logical_record_count: Optional[int] = None,
) -> Dict:
    """Collect source CSV/CSV.GZ SHA256, size, and logical record count."""
    source_path = Path(source_path)
    count = (
        logical_record_count
        if logical_record_count is not None
        else count_csv_logical_records(source_path)
    )
    return {
        "path": source_path.as_posix(),
        "file_size_bytes": source_path.stat().st_size,
        "sha256": compute_sha256(source_path),
        "logical_record_count": count,
    }


def write_converter_manifest(
    manifest_path: Path,
    source_file: Path,
    artifact_file: Path,
    logical_record_count: int,
    header_columns: Sequence[str],
) -> Dict:
    """Write a unified manifest for standalone CSV-to-Parquet conversion."""
    payload = {
        "manifest_version": "1.0",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": describe_csv_source(
            source_file,
            logical_record_count=logical_record_count,
        ),
        "header_validation": {
            "validated": True,
            "column_count": len(header_columns),
            "columns": list(header_columns),
        },
        "artifact": describe_parquet_artifact(artifact_file),
    }
    atomic_write_json(Path(manifest_path), payload, indent=4)
    return payload
