"""Disposable v2 acceptance. Only this test process installs the proposed synthetic pins."""

from contextlib import closing, contextmanager, ExitStack
import csv
from dataclasses import asdict, dataclass, replace
from decimal import Decimal
from hashlib import sha256
import io
import json
from pathlib import Path
import shutil
from uuid import uuid4

import duckdb
import pytest

from finopsflow_analytics import ingestion as ingest
from finopsflow_analytics.billing_schema import BILLING_FIELDS, migrate_database
from finopsflow_analytics.database import DatabaseConfig, connect_database, initialize_database
from finopsflow_analytics.manifest_validation import ManifestEntry, ManifestError

NAMESPACE = "fixture-synthetic-8c"
POPULATED_SHA = "ba4037b1572561906430079572bfb604bf4c4287ae364655466e7edd47e71192"
ALPHA = ManifestEntry("alpha.parquet", NAMESPACE, "d7d6f64426e582fad14a45fdeb58094d0f969fa3b17c7edd9691909b2547b0b0",
                      POPULATED_SHA, 6094)
BETA = ManifestEntry("beta.parquet", NAMESPACE, "f74bb4c523aad217aface482abfe9ab02efdb7d2ff76e14ce16c330ddcde3fd0",
                     POPULATED_SHA, 6094)
EMPTY = ManifestEntry("empty.parquet", NAMESPACE, "df923dc9e13e5036665acfecc0bcacb1eaf4978cb908b0fc2f5089e0dd61b8d8",
                      "2d946084f3fbde4a866492ae1cd71b34d896ab25719caba110b530aee96bbeb4", 1254)
PINS = frozenset((1, entry) for entry in (ALPHA, BETA, EMPTY))


def build_vector(directory, filename, newline, empty=False):
    """Synthetic CSV profile: unquoted empty means NULL; other fields are literal UTF-8."""
    columns = tuple(name for name, _, _ in BILLING_FIELDS if name != "Id")
    values = {name: "0" if kind.startswith("DECIMAL") else "sample" for name, _, kind in BILLING_FIELDS}
    values.update(BilledCost="-1.2500", EffectiveCost="2.1234567890123", ListCost="", BillingCurrency="USD")
    lines = [",".join(columns)]
    if not empty:
        lines.append(",".join(values[name] for name in columns))
    raw = (newline.join(lines) + newline).encode("utf-8")
    rows = csv.reader(io.StringIO(raw.decode(), newline=""))
    assert tuple(next(rows)) == columns
    schema = ", ".join(f'"{name}" VARCHAR' for name in columns)
    path = directory / filename
    with closing(duckdb.connect(config={
        "threads": 1, "memory_limit": "256MB", "max_temp_directory_size": "2GB",
        "temp_directory": str(directory.parent / "vector-spill"),
    })) as writer:
        writer.execute(f"CREATE TABLE vector ({schema}, logical_csv_record_ordinal BIGINT)")
        for ordinal, row in enumerate(rows, start=1):
            writer.execute(f"INSERT INTO vector VALUES ({', '.join('?' for _ in range(len(columns) + 1))})",
                           [*(value or None for value in row), ordinal])
        writer.execute("COPY vector TO ? (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)", [str(path)])
    artifact = path.read_bytes()
    return ManifestEntry(filename, "fixture-synthetic-8c", sha256(raw).hexdigest(), sha256(artifact).hexdigest(), len(artifact))


@pytest.fixture(scope="module")
def vectors(tmp_path_factory):
    directory = tmp_path_factory.mktemp("pinned-vectors")
    assert build_vector(directory, ALPHA.path, "\n") == ALPHA
    assert build_vector(directory, BETA.path, "\r\n") == BETA
    assert build_vector(directory, EMPTY.path, "\n", empty=True) == EMPTY
    return directory


def payload(*entries, version=1):
    return json.dumps({"version": version, "entries": [asdict(entry) for entry in entries]}).encode()


@dataclass
class World:
    config: DatabaseConfig
    landing: Path
    scratch: Path

    def ingest(self, *entries):
        return ingest.ingest_fixture_v2(self.config, self.landing, self.scratch, payload(*entries))

    def snapshot(self):
        with connect_database(self.config, read_only=True) as reader:
            # Preserve instants without requiring the system reporting zone in Python.
            reader.execute("BEGIN TRANSACTION")
            return tuple(reader.execute(sql + " ORDER BY ALL").fetchall() for sql in (
                "SELECT * REPLACE (epoch_us(recorded_at) AS recorded_at) FROM meta.source_files",
                "SELECT run_id, source_file_id, status, epoch_us(started_at), epoch_us(finished_at) FROM meta.ingestion_runs",
                "SELECT * FROM stg.billing_charges", "SELECT * FROM stg.billing_issues",
                "SELECT * FROM meta.ingestion_run_artifacts",
            ))

    def ledger(self):
        with connect_database(self.config, read_only=True) as reader:
            return reader.execute("""
                SELECT version, migration_name, migration_sha256, epoch_us(applied_at)
                FROM meta.schema_migrations ORDER BY version
            """).fetchall()


@pytest.fixture
def base(tmp_path, vectors):
    landing = tmp_path / "landing"
    shutil.copytree(vectors, landing)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    config = DatabaseConfig(scratch / "fixture.duckdb", scratch / "spill", 1, "256MB", "2GB")
    initialize_database(config)
    return World(config, landing, scratch)


@pytest.fixture
def world(base):
    assert migrate_database(base.config, target_version=2)
    return base


@pytest.fixture
def pins(monkeypatch):
    assert ingest._APPROVED_SYNTHETIC_VECTORS == frozenset()
    monkeypatch.setattr(ingest, "_APPROVED_SYNTHETIC_VECTORS", PINS)


def test_runtime_catalog_closed_and_manifest_cannot_grant_trust(world):
    with pytest.raises(ingest.FixtureIngestionError, match="provenance"):
        world.ingest(ALPHA)
    envelope = json.loads(payload(ALPHA))
    envelope["entries"][0]["normalized_contract_version"] = "fixture-synthetic-v1"
    with pytest.raises(ManifestError):
        ingest.ingest_fixture_v2(world.config, world.landing, world.scratch, json.dumps(envelope).encode())
    with pytest.raises(TypeError):
        ingest.ingest_fixture_v2(world.config, world.landing, world.scratch, payload(ALPHA), trust=PINS)
    assert not any(world.snapshot())


def test_lookup_binds_wire_version_and_reserved_namespace(world, monkeypatch):
    outside = replace(ALPHA, source_namespace="producer")
    monkeypatch.setattr(ingest, "_APPROVED_SYNTHETIC_VECTORS", frozenset({(2, ALPHA), (1, outside)}))
    for entry in (ALPHA, outside):
        with pytest.raises(ingest.FixtureIngestionError, match="provenance"):
            world.ingest(entry)
    assert not any(world.snapshot())


@pytest.mark.parametrize("change", ["namespace", "original", "locator", "digest", "size", "valid_other_bytes", "wire"])
def test_unapproved_or_unverified_vector(world, pins, change):
    e = ALPHA
    version = 1
    if change == "namespace":
        e = replace(e, source_namespace="producer")
    elif change == "original":
        e = replace(e, original_file_sha256="f" * 64)
    elif change == "locator":
        e = replace(e, path="relocated.parquet")
        shutil.copyfile(world.landing / ALPHA.path, world.landing / e.path)
    elif change == "digest":
        e = replace(e, artifact_sha256="f" * 64)
    elif change == "size":
        e = replace(e, size_bytes=e.size_bytes + 1)
    elif change == "valid_other_bytes":
        shutil.copyfile(world.landing / EMPTY.path, world.landing / e.path)
        e = replace(e, artifact_sha256=EMPTY.artifact_sha256, size_bytes=EMPTY.size_bytes)
    else:
        version = 2
    with pytest.raises((ingest.FixtureIngestionError, ManifestError)):
        ingest.ingest_fixture_v2(world.config, world.landing, world.scratch, payload(e, version=version))
    assert not any(world.snapshot())


@pytest.mark.parametrize("target", ["foundation", "v1", "bad_checksum", "unknown", "altered", "extra_index"])
def test_v2_never_migrates_or_repairs(base, pins, target):
    if target != "foundation":
        migrate_database(base.config, target_version=1 if target == "v1" else 2)
    alterations = {
        "bad_checksum": "UPDATE meta.schema_migrations SET migration_sha256=repeat('a',64) WHERE version=2",
        "unknown": "UPDATE meta.schema_migrations SET version=3 WHERE version=2",
        "altered": "ALTER TABLE meta.ingestion_run_artifacts ADD COLUMN unexpected INTEGER",
        "extra_index": "CREATE UNIQUE INDEX unexpected ON meta.ingestion_run_artifacts(artifact_sha256)",
    }
    with connect_database(base.config) as c:
        if target in alterations:
            c.execute(alterations[target])

    def catalog():
        with connect_database(base.config, read_only=True) as c:
            ddl = c.execute("SELECT sql FROM duckdb_tables() ORDER BY sql").fetchall()
            ledger = [] if target == "foundation" else c.execute(
                "SELECT version,migration_name,migration_sha256,epoch_us(applied_at) FROM meta.schema_migrations ORDER BY version"
            ).fetchall()
            sources = [] if target == "foundation" else c.execute("SELECT source_file_id FROM meta.source_files").fetchall()
            return ddl, ledger, sources
    before = catalog()
    with pytest.raises(ingest.FixtureIngestionError):
        base.ingest(ALPHA)
    assert catalog() == before


@pytest.mark.parametrize("entries", [(ALPHA,), (BETA, EMPTY, ALPHA)])
def test_verified_publication(world, pins, entries):
    published = world.ingest(*entries)
    assert [p.entry for p in published] == sorted(entries, key=lambda e: e.path)
    files, runs, charges, issues, evidence = world.snapshot()
    expected_nonempty = len([p for p in published if p.entry != EMPTY])
    assert [len(x) for x in (files, runs, charges, issues, evidence)] == [
        len(entries), len(entries), expected_nonempty, expected_nonempty, len(entries)]
    with connect_database(world.config, read_only=True) as c:
        for p in published:
            sid, rid, e = p.source_file_id, p.run_id, p.entry
            assert (rid, sid, e.artifact_sha256, e.size_bytes, e.path, 1, "fixture-synthetic-v1") in evidence
            assert any(row[:3] == (rid, sid, "succeeded") and row[3] == row[4] for row in runs)
            assert any(row[:5] == (sid, NAMESPACE, e.original_file_sha256, e.path, "fixture-parquet-manifest-v1") for row in files)
            assert len(p.records) == p.issue_count == (0 if e == EMPTY else 1)
            if e != EMPTY:
                assert (rid, sid, 1, "ListCost", "sql_null", "exact_decimal_v1", "info", "fixture_ingestion", "sql_null") in issues
                row = c.execute("SELECT * FROM stg.billing_charges WHERE source_file_id=? AND run_id=?", [sid, rid])
                data = dict(zip([d[0] for d in row.description], row.fetchone(), strict=True))
                assert data.pop("source_file_id") == sid and data.pop("run_id") == rid
                assert data.pop("logical_record_ordinal") == 1
                for name, column, kind in BILLING_FIELDS:
                    if kind.startswith("DECIMAL"):
                        expected = {"BilledCost": Decimal("-1.25"), "EffectiveCost": Decimal("2.1234567890123"),
                                    "ListCost": None}.get(name, Decimal(0))
                    elif kind in ("JSON", "TIMESTAMP"):
                        expected = None
                    else:
                        expected = {"Id": None, "BillingCurrency": "USD"}.get(name, "sample")
                    assert data.pop(column) == expected
                assert all(value == ("sample" if col.endswith("_raw") else None) for col, value in data.items())


def test_legacy_original_refuses_entire_batch(base, pins, monkeypatch):
    migrate_database(base.config)
    ingest.ingest_fixture(base.config, base.landing, base.scratch, payload(BETA))
    migrate_database(base.config, target_version=2)
    before = base.snapshot()
    assert not before[-1]
    monkeypatch.setattr(ingest, "_write_v2_member", lambda *args: pytest.fail("legacy conflict reached publication"))
    with pytest.raises(ingest.FixtureIngestionError, match="legacy"):
        base.ingest(ALPHA, BETA)
    assert base.snapshot() == before


@pytest.mark.parametrize("swapped", [False, True])
def test_allocated_run_collision_detected_before_writes(world, pins, monkeypatch, swapped):
    prior, = world.ingest(EMPTY)
    before = world.snapshot()
    ids = iter((prior.run_id, ingest.uuid4()) if swapped else (ingest.uuid4(), prior.run_id))
    monkeypatch.setattr(ingest, "uuid4", lambda: next(ids))
    monkeypatch.setattr(ingest, "_register_source", lambda *args: pytest.fail("collision reached source insert"))
    with pytest.raises(ingest.FixtureIngestionError, match="occupied"):
        world.ingest(ALPHA)
    assert world.snapshot() == before


@pytest.mark.parametrize("entries", [(EMPTY,), (ALPHA, EMPTY)])
def test_replay_rejects_stored_source_run_uuid_collision(world, pins, monkeypatch, entries):
    # Keep a populated source in the fixture to check that charges and issues survive.
    world.ingest(BETA)
    shared_id = uuid4()
    with connect_database(world.config) as connection:
        connection.execute("BEGIN TRANSACTION")
        ingest._register_source(connection, EMPTY, shared_id)
        ingest._register_run(connection, shared_id, shared_id)
        ingest._finish_run(connection, shared_id, shared_id)
        connection.execute("""
            INSERT INTO meta.ingestion_run_artifacts
                (run_id, source_file_id, artifact_sha256, artifact_size_bytes, artifact_locator,
                 manifest_version, normalized_contract_version)
            VALUES (?, ?, ?, ?, ?, 1, 'fixture-synthetic-v1')
        """, [shared_id, shared_id, EMPTY.artifact_sha256, EMPTY.size_bytes, EMPTY.path])
        connection.execute("COMMIT")

    before = world.snapshot(), world.ledger()
    attempted = []
    original = ingest._write_v2_member

    def track(connection, member, instant):
        attempted.append(member.publication.entry)
        original(connection, member, instant)

    monkeypatch.setattr(ingest, "_write_v2_member", track)
    with pytest.raises(ingest.FixtureIngestionError, match="distinct source and run UUIDs"):
        world.ingest(*entries)
    assert attempted == []
    assert (world.snapshot(), world.ledger()) == before


@pytest.mark.parametrize("step", [
    "_plan_v2_batch", "_register_source", "_register_run", "_insert_charges", "_insert_issues",
    "_finish_run", "_write_v2_member", "_verify_batch",
])
def test_late_fault_restores_all_five_relations(world, pins, monkeypatch, step):
    world.ingest(EMPTY)
    before = world.snapshot()
    original = getattr(ingest, step)
    calls = 0

    def interrupted(*args):
        nonlocal calls
        result = original(*args)
        calls += 1
        if calls == (1 if step in ("_plan_v2_batch", "_verify_batch") else 2):
            raise RuntimeError("injected after " + step)
        return result
    monkeypatch.setattr(ingest, step, interrupted)
    with pytest.raises(RuntimeError, match="injected after"):
        world.ingest(BETA, EMPTY, ALPHA)
    assert world.snapshot() == before


@pytest.mark.parametrize("corrupt", ["charge", "issue", "failed_parent", "evidence", "first_member_after_last"])
def test_invariant_mismatch_rolls_back(world, pins, monkeypatch, corrupt):
    step, damage = {
        "charge": ("_insert_charges", "UPDATE stg.billing_charges SET billed_cost=999"),
        "issue": ("_insert_issues", "UPDATE stg.billing_issues SET severity='wrong'"),
        "failed_parent": ("_finish_run", "UPDATE meta.ingestion_runs SET status='failed'"),
        "evidence": ("_write_v2_member", "UPDATE meta.ingestion_run_artifacts SET artifact_size_bytes=2"),
        "first_member_after_last": ("_write_v2_member", "UPDATE stg.billing_charges SET effective_cost=99"),
    }[corrupt]
    original = getattr(ingest, step)

    def alter(c, *args):
        result = original(c, *args)
        if corrupt != "first_member_after_last" or args[0].publication.entry == BETA:
            c.execute(damage)
        return result
    monkeypatch.setattr(ingest, step, alter)
    with pytest.raises(ingest.FixtureIngestionError):
        world.ingest(ALPHA, BETA)
    assert not any(world.snapshot())


@pytest.mark.parametrize(("fault", "stage", "state"), [
    ("before_commit", "commit", "original"), ("after_commit", "commit", "complete"),
    ("rollback", "rollback", "original"), ("close", "writer close", "complete"),
    ("close_after_rollback", "writer close", "original"),
    ("partial", "commit", "inconsistent"), ("bad_value", "commit", "inconsistent"),
    ("inspection_open", "commit", "unresolved"), ("inspection_close", "commit", "unresolved"),
    ("retained_writer", "writer close", "unresolved"),
    ("replay_changed", "commit", "inconsistent"),
])
def test_independent_inspection_without_retry_or_repair(world, pins, monkeypatch, fault, stage, state):
    replay, = world.ingest(EMPTY)
    prior = world.snapshot()
    events = []
    writes = []
    publication_failure = RuntimeError("injected before commit")
    close_failure = RuntimeError("writer closure failed after successful rollback")

    class Writer:
        def __init__(self, connection):
            self.c = connection

        def execute(self, sql, *args):
            command = sql.strip().split()[0].upper()
            writes.append(command)
            if command == "COMMIT" and fault == "before_commit":
                raise OSError("before commit")
            if command == "ROLLBACK" and fault == "rollback":
                raise OSError("rollback unavailable")
            result = self.c.execute(sql, *args)
            if command == "INSERT" and fault in ("rollback", "close_after_rollback"):
                raise publication_failure
            if command == "COMMIT" and fault not in ("close", "retained_writer"):
                if fault == "partial":
                    self.c.execute("DELETE FROM meta.ingestion_run_artifacts WHERE artifact_locator='beta.parquet'")
                elif fault == "bad_value":
                    self.c.execute("UPDATE stg.billing_charges SET billed_cost=0")
                elif fault == "replay_changed":
                    self.c.execute("UPDATE meta.ingestion_run_artifacts SET artifact_size_bytes=2 WHERE run_id=?",
                                   [replay.run_id])
                raise OSError("lost acknowledgment")
            return result

        def executemany(self, sql, rows):
            writes.append(sql.strip().split()[0].upper())
            return self.c.executemany(sql, rows)

    held = ExitStack()

    @contextmanager
    def instrumented(config, *, read_only=False):
        if read_only:
            events.append("inspect")
            if fault == "inspection_open":
                raise OSError("reader unavailable")
            with connect_database(config, read_only=True) as c:
                yield c
            if fault == "inspection_close":
                raise OSError("reader close failed")
        else:
            events.append("writer")
            try:
                with connect_database(config) as c:
                    yield Writer(c)
            finally:
                events.append("released")
            if fault == "retained_writer":
                held.enter_context(connect_database(config))
            if fault == "close_after_rollback":
                raise close_failure
            if fault in ("close", "retained_writer"):
                raise OSError("writer close acknowledgment lost")
    monkeypatch.setattr(ingest, "connect_database", instrumented)
    with held, pytest.raises(ingest.PublicationUncertain) as exc:
        world.ingest(ALPHA, EMPTY, BETA)
    assert (exc.value.stage, exc.value.observed) == (stage, state)
    assert len(set(exc.value.identities)) == 3
    assert (replay.source_file_id, replay.run_id) in exc.value.identities
    assert events == ["writer", "released", "inspect"]
    rolled_back = fault in ("rollback", "close_after_rollback")
    assert writes.count("BEGIN") == 1 and writes.count("COMMIT") == int(not rolled_back)
    assert writes.count("ROLLBACK") == int(rolled_back)
    if fault == "close_after_rollback":
        assert exc.value.publication_error is publication_failure
        assert exc.value.__cause__ is close_failure
    assert set(writes).isdisjoint({"DROP", "ALTER", "DELETE"})
    after = world.snapshot()
    if state == "original":
        assert after == prior
    else:
        assert len(after[0]) == 3 and len(after[-1]) == (2 if fault == "partial" else 3)
        if fault == "replay_changed":
            assert prior[-1][0] not in after[-1]
        else:
            assert all(row in actual for old, actual in zip(prior, after, strict=True) for row in old)


def test_exact_replays_preserve_every_row_and_need_no_write_connection(world, pins, monkeypatch):
    published = world.ingest(BETA, EMPTY, ALPHA)
    before = world.snapshot(), world.ledger()

    with monkeypatch.context() as patch:
        def reader_only(config):
            return connect_database(config, read_only=True)

        patch.setattr(ingest, "connect_database", reader_only)
        assert world.ingest(EMPTY, ALPHA, BETA) == published
        assert world.ingest(EMPTY) == (published[-1],)
        assert world.ingest(BETA, ALPHA, EMPTY) == published

    assert (world.snapshot(), world.ledger()) == before


def test_mixed_batch_keeps_replays_and_publishes_only_new_originals(world, pins, monkeypatch):
    beta, = world.ingest(BETA)
    prior = world.snapshot()
    ledger = world.ledger()
    writes = []
    original = ingest._write_v2_member

    def track(connection, member, instant):
        writes.append(member.publication.entry)
        original(connection, member, instant)

    monkeypatch.setattr(ingest, "_write_v2_member", track)
    results = world.ingest(EMPTY, BETA, ALPHA)
    assert [p.entry for p in results] == [ALPHA, BETA, EMPTY]
    assert results[1] == beta
    assert writes == [ALPHA, EMPTY]
    assert results[0].source_file_id != beta.source_file_id and results[0].run_id != beta.run_id
    after = world.snapshot()
    assert [len(rows) for rows in after] == [3, 3, 2, 2, 3]
    assert all(set(old) <= set(current) for old, current in zip(prior, after, strict=True))
    assert world.ledger() == ledger


@pytest.mark.parametrize("mutation", [
    "digest", "size", "locator", "case", "wire", "contract", "missing_evidence",
    "duplicate_association", "pending", "failed", "wrong_source_locator",
    "changed_charge", "derived_charge", "missing_charge", "extra_charge", "detached_charge",
    "changed_issue", "missing_issue", "extra_issue", "detached_issue",
])
def test_conflict_on_last_artifact_blocks_all_publication(world, pins, monkeypatch, mutation):
    beta, = world.ingest(BETA)
    sid, rid = beta.source_file_id, beta.run_id
    alterations = {
        "digest": ("UPDATE meta.ingestion_run_artifacts SET artifact_sha256=repeat('a',64)", []),
        "size": ("UPDATE meta.ingestion_run_artifacts SET artifact_size_bytes=2", []),
        "locator": ("UPDATE meta.ingestion_run_artifacts SET artifact_locator='moved.parquet'", []),
        "case": ("UPDATE meta.ingestion_run_artifacts SET artifact_locator='BETA.parquet'", []),
        "wire": ("UPDATE meta.ingestion_run_artifacts SET manifest_version=2", []),
        "contract": ("UPDATE meta.ingestion_run_artifacts SET normalized_contract_version='unknown-v1'", []),
        "missing_evidence": ("DELETE FROM meta.ingestion_run_artifacts", []),
        "pending": ("UPDATE meta.ingestion_runs SET status='pending', finished_at=NULL", []),
        "failed": ("UPDATE meta.ingestion_runs SET status='failed'", []),
        "wrong_source_locator": ("UPDATE meta.source_files SET source_locator='moved.parquet'", []),
        "changed_charge": ("UPDATE stg.billing_charges SET billed_cost=0", []),
        "derived_charge": ("UPDATE stg.billing_charges SET charge_period_start_local=TIMESTAMP '2026-12-14'", []),
        "missing_charge": ("DELETE FROM stg.billing_charges", []),
        "extra_charge": ("INSERT INTO stg.billing_charges SELECT * REPLACE (2 AS logical_record_ordinal) FROM stg.billing_charges", []),
        "detached_charge": ("UPDATE stg.billing_charges SET run_id=?", [uuid4()]),
        "changed_issue": ("UPDATE stg.billing_issues SET severity='different'", []),
        "missing_issue": ("DELETE FROM stg.billing_issues", []),
        "extra_issue": ("INSERT INTO stg.billing_issues SELECT * REPLACE (2 AS logical_record_ordinal) FROM stg.billing_issues", []),
        "detached_issue": ("UPDATE stg.billing_issues SET source_file_id=?", [uuid4()]),
    }
    with connect_database(world.config) as c:
        if mutation == "duplicate_association":
            extra = uuid4()
            c.execute("""
                INSERT INTO meta.ingestion_runs (run_id, source_file_id, status, finished_at)
                VALUES (?, ?, 'succeeded', current_timestamp)
            """, [extra, sid])
            c.execute("""
                INSERT INTO meta.ingestion_run_artifacts
                SELECT * REPLACE (?::UUID AS run_id) FROM meta.ingestion_run_artifacts WHERE run_id=?
            """, [extra, rid])
        else:
            c.execute(*alterations[mutation])

    before = world.snapshot(), world.ledger()
    monkeypatch.setattr(ingest, "_write_v2_member", lambda *args: pytest.fail("late conflict reached publication"))
    with pytest.raises(ingest.FixtureIngestionError, match="exact replay"):
        world.ingest(BETA, ALPHA)
    assert (world.snapshot(), world.ledger()) == before


def test_existing_identity_does_not_bypass_incoming_bytes_or_provenance(world, pins, monkeypatch):
    world.ingest(ALPHA)
    before = world.snapshot()
    artifact = world.landing / ALPHA.path
    good = artifact.read_bytes()
    artifact.write_bytes(bytes([good[0] ^ 1]) + good[1:])
    with pytest.raises(ManifestError, match="SHA-256"):
        world.ingest(ALPHA)
    artifact.write_bytes(good)
    monkeypatch.setattr(ingest, "_APPROVED_SYNTHETIC_VECTORS", frozenset())
    with pytest.raises(ingest.FixtureIngestionError, match="provenance"):
        world.ingest(ALPHA)
    assert world.snapshot() == before
