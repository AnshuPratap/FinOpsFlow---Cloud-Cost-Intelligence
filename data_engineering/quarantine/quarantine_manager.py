"""Quarantine writer and manifest builder for FinOpsFlow."""

from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List

import pyarrow as pa

from data_engineering.schema.focus_schema import (
    LINEAGE_COLUMNS,
    QUARANTINE_META_COLUMNS,
    RAW_FOCUS_COLUMNS,
    RECORD_ORDINAL_COLUMN,
    build_quarantine_arrow_schema,
)
from data_engineering.utils.io_utils import atomic_write_json, compute_sha256


def rows_to_quarantine_table(
    rows: List[Dict],
    raw_columns=RAW_FOCUS_COLUMNS,
    include_lineage: bool = True,
) -> pa.Table:
    """Convert a batch of quarantined raw record dicts into an Arrow table."""
    schema = build_quarantine_arrow_schema(
        raw_columns=raw_columns,
        include_lineage=include_lineage,
    )
    if not rows:
        empty_arrays = [pa.array([], type=field.type) for field in schema]
        return pa.Table.from_arrays(empty_arrays, schema=schema)

    arrays = []
    for field in schema:
        name = field.name
        arrays.append(pa.array([row.get(name) for row in rows], type=field.type))
    return pa.Table.from_arrays(arrays, schema=schema)


def write_quarantine_manifest(
    manifest_path: Path,
    quarantine_parquet_path: Path,
    input_source: str,
    total_raw_rows: int,
    quarantined_rows: int,
    reason_counts: Counter,
    provider_counts: Counter,
    source_file_counts: Counter,
) -> Dict:
    """Atomically write the quarantine manifest summarizing rejected rows."""
    q_path = Path(quarantine_parquet_path)
    artifact_sha256 = compute_sha256(q_path) if q_path.exists() else None
    artifact_size = q_path.stat().st_size if q_path.exists() else None

    manifest = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "input_source": str(input_source),
        "quarantine_parquet": str(quarantine_parquet_path),
        "quarantine_parquet_sha256": artifact_sha256,
        "quarantine_parquet_size_bytes": artifact_size,
        "summary": {
            "total_raw_rows": total_raw_rows,
            "quarantined_rows": quarantined_rows,
            "quarantine_rate_percent": round(
                (quarantined_rows / total_raw_rows * 100) if total_raw_rows else 0.0,
                6,
            ),
        },
        "reason_counts": dict(reason_counts.most_common()),
        "provider_counts": dict(provider_counts.most_common()),
        "source_file_counts": dict(source_file_counts.most_common()),
        "schema_columns": list(RAW_FOCUS_COLUMNS)
        + list(LINEAGE_COLUMNS)
        + [RECORD_ORDINAL_COLUMN]
        + list(QUARANTINE_META_COLUMNS),
    }
    atomic_write_json(Path(manifest_path), manifest, indent=4)
    return manifest
