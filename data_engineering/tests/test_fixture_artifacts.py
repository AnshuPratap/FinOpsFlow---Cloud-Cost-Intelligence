import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from data_engineering.schema.focus_schema import RECORD_ORDINAL_COLUMN
from data_engineering.utils.csv_utils import count_parquet_records_independent
from data_engineering.validation.focus_validator import validate_curated_parquet_schema

FIXTURE_ROOT = Path("data_engineering/data/fixtures/focus_sample")


def test_small_native_parquet_fixture_and_manifest_integrity():
    manifest_path = FIXTURE_ROOT / "manifests" / "pipeline_run_manifest.json"
    assert manifest_path.exists()

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["manifest_version"] == "1.0"
    assert manifest["reconciliation_passed"] is True
    assert manifest["ordinal_validation"]["verified"] is True

    # Verify source SHA256
    src_info = manifest["sources"][0]
    src_path = Path(src_info["path"])
    assert src_path.exists()
    assert hashlib.sha256(src_path.read_bytes()).hexdigest() == src_info["sha256"]
    assert src_info["logical_record_count"] == 1000

    # Verify generated Parquet artifacts (SHA256, byte size, independent count)
    for role in ("raw_staged_parquet", "curated_parquet", "quarantine_parquet"):
        art = manifest["artifacts"][role]
        art_path = Path(art["path"])
        assert art_path.exists()
        assert art_path.stat().st_size == art["file_size_bytes"]
        assert hashlib.sha256(art_path.read_bytes()).hexdigest() == art["sha256"]
        assert count_parquet_records_independent(art_path) == art["record_count"]

    curated_path = Path(manifest["artifacts"]["curated_parquet"]["path"])
    quarantine_path = Path(manifest["artifacts"]["quarantine_parquet"]["path"])

    schema_check = validate_curated_parquet_schema(curated_path, include_lineage=True)
    assert schema_check["passed"] is True
    assert schema_check["actual_column_count"] == 47

    cur_tbl = pq.read_table(curated_path)
    quar_tbl = pq.read_table(quarantine_path)
    assert cur_tbl.schema.field(RECORD_ORDINAL_COLUMN).type == pa.int64()
    assert quar_tbl.schema.field(RECORD_ORDINAL_COLUMN).type == pa.int64()

    cur_ordinals = set(cur_tbl.column(RECORD_ORDINAL_COLUMN).to_pylist())
    quar_ordinals = set(quar_tbl.column(RECORD_ORDINAL_COLUMN).to_pylist())
    assert len(cur_ordinals) == 995
    assert len(quar_ordinals) == 5
    assert cur_ordinals.isdisjoint(quar_ordinals)
    assert cur_ordinals | quar_ordinals == set(range(1, 1001))
