"""Review source identity and period boundaries in one pinned native sample."""

import csv
from datetime import datetime
from hashlib import sha256
import io
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

from finopsflow_analytics.billing_schema import REFERENCE_SOURCE_FIELDS
from finopsflow_analytics.manifest_validation import verified_artifacts
from finopsflow_analytics.parquet_validation import _SPILL_BYTES, _staged_reader
from finopsflow_analytics.producer_handoff import parse_producer_handoff, verify_producer_ordinals


PRODUCER = "473711cf0464bdb34bd9548e12c2e5a92a102ca1"
MANIFEST = "data_engineering/data/fixtures/focus_sample/manifests/pipeline_run_manifest.json"
PERIODS = ("BillingPeriodStart", "BillingPeriodEnd", "ChargePeriodStart", "ChargePeriodEnd")
LOCAL_TIME = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?")


def read_source(payload, expected_rows):
    reader = csv.reader(io.StringIO(payload.decode("utf-8-sig"), newline=""), strict=True)
    if tuple(next(reader, ())) != REFERENCE_SOURCE_FIELDS:
        raise ValueError("source CSV header mismatch")
    columns = [REFERENCE_SOURCE_FIELDS.index(field) for field in ("Id", *PERIODS)]
    source = {}
    for ordinal, row in enumerate(reader, 1):
        if ordinal > expected_rows or len(row) != len(REFERENCE_SOURCE_FIELDS):
            raise ValueError("source CSV count or width mismatch")
        source[ordinal] = tuple(row[index] for index in columns)
    if len(source) != expected_rows:
        raise ValueError("source CSV count mismatch")
    return source


def compare_record(source, ordinal, source_id, times, *, curated):
    """Match by logical CSV position; compare raw text literally and typed values at microsecond precision."""
    if ordinal not in source:
        raise ValueError("ordinal outside source CSV")
    expected_id, *tokens = source[ordinal]
    if source_id != expected_id:
        raise ValueError(f"source ID mismatch at ordinal {ordinal}")
    for field, token, actual in zip(PERIODS, tokens, times, strict=True):
        if curated:
            if not LOCAL_TIME.fullmatch(token):
                raise ValueError(f"{field} outside sample timestamp contract at ordinal {ordinal}")
            expected = datetime.fromisoformat(token)
        else:
            expected = token
        if actual != expected:
            raise ValueError(f"{field} differs from source at ordinal {ordinal}")


def pinned_bytes(path):
    obj = f"{PRODUCER}:{path}"
    size = int(subprocess.check_output(["git", "cat-file", "-s", obj]))
    if not 0 < size <= 8 << 20:
        raise ValueError("pinned sample blob exceeds size limit")
    return subprocess.check_output(["git", "cat-file", "blob", obj])


def review(folder):
    handoff = parse_producer_handoff(pinned_bytes(MANIFEST), source_namespace="focus-sample-review")
    source_bytes = pinned_bytes(handoff.source_path)
    if (len(source_bytes) != handoff.source_size or
            sha256(source_bytes).hexdigest() != handoff.artifacts[0].proof.original_file_sha256):
        raise ValueError("pinned source CSV differs from manifest")
    source = read_source(source_bytes, handoff.source_count)
    landing, scratch = folder / "landing", folder / "scratch"
    scratch.mkdir()
    for artifact in handoff.artifacts:
        path = landing / artifact.proof.path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(pinned_bytes(artifact.proof.path))
    counts = verify_producer_ordinals(handoff, landing, scratch)
    for artifact in handoff.artifacts:
        curated = artifact.role == "curated_parquet"
        id_field = "x_Id" if curated else "Id"
        with (
            verified_artifacts(
                landing, scratch, (artifact.proof,), max_total_bytes=8 << 20,
                min_free_bytes=(35 << 30) + _SPILL_BYTES,
            ) as (verified,),
            _staged_reader(verified.staged_path) as con,
        ):
            result = con.execute(
                f"SELECT _record_ordinal, {id_field}, {', '.join(PERIODS)} "
                "FROM read_parquet(?, hive_partitioning = false)", [verified.staged_path.as_posix()],
            )
            types = [str(column[1]) for column in result.description]
            period_type = "TIMESTAMP" if curated else "VARCHAR"
            if types != ["BIGINT", "VARCHAR"] + [period_type] * len(PERIODS):
                raise ValueError(f"unexpected evidence types in {artifact.role}")
            while batch := result.fetchmany(128):
                for ordinal, source_id, *times in batch:
                    compare_record(source, ordinal, source_id, times, curated=curated)
    return counts


if __name__ == "__main__":
    # Run from the Analytics repository with src on PYTHONPATH.
    root = Path(".local").resolve(strict=True)
    with TemporaryDirectory(prefix="native-lineage-", dir=root) as work:
        for role, count in review(Path(work)).items():
            print(f"{role}: {count} source IDs and {count * len(PERIODS)} period boundaries matched")
