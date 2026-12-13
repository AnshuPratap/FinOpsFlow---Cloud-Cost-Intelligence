"""Disposable acceptance for explicit billing schema v2."""

from contextlib import contextmanager
from decimal import Decimal
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from uuid import uuid4

import duckdb
import pytest

from finopsflow_analytics import billing_schema as billing
from finopsflow_analytics.database import AnalyticsError, DatabaseConfig, connect_database, initialize_database
from finopsflow_analytics.ingestion import FixtureIngestionError, ingest_fixture
from finopsflow_analytics.ue_synthetic_fixture import build_snapshot


V1 = (1, "physical_billing_schema", "9dd499d37821fbc2380a8e3afebf8624be9564e8c12010d78ae6d3c77cdaefdc")
V2 = (2, "ingestion_run_artifact_evidence", "46f6cade32106e0a27b47aa46a1ad38f5acb87c2e0a430a83efc761c85ca440d")
TABLE = "meta.ingestion_run_artifacts"
VIEW = "mart.unit_economics_billing_input"
LEDGER = """
    SELECT version, migration_name, migration_sha256, epoch_us(applied_at)
    FROM meta.schema_migrations ORDER BY version
"""


def _config(scratch):
    return DatabaseConfig(scratch / "fixture.duckdb", scratch / "spill", 1, "256MB", "2GB")


@pytest.fixture
def config(tmp_path):
    config = _config(tmp_path / "scratch")
    initialize_database(config)
    return config


def _ledger(config):
    with connect_database(config, read_only=True) as con:
        return con.execute(LEDGER).fetchall()


def test_fresh_explicit_v2_and_reopen(config):
    assert billing._v1_checksum() == V1[2]
    assert billing._v2_checksum() == V2[2]
    with connect_database(config, read_only=True) as con:
        assert billing._catalog_tables(con) == {}
    assert billing.migrate_database(config, target_version=2)
    ledger = _ledger(config)
    assert [row[:3] for row in ledger] == [V1, V2]
    assert all(row[3] > 0 for row in ledger)
    with connect_database(config, read_only=True) as con:
        assert con.execute(f"SELECT * FROM {TABLE}").fetchall() == []
        assert [(row[0], row[1], row[2]) for row in con.execute(f"DESCRIBE {TABLE}").fetchall()] == [
            ("run_id", "UUID", "NO"),
            ("source_file_id", "UUID", "NO"),
            ("artifact_sha256", "VARCHAR", "NO"),
            ("artifact_size_bytes", "BIGINT", "NO"),
            ("artifact_locator", "VARCHAR", "NO"),
            ("manifest_version", "INTEGER", "NO"),
            ("normalized_contract_version", "VARCHAR", "NO"),
        ]
    for _ in range(2):
        assert not billing.migrate_database(config, target_version=2)
    with pytest.raises(AnalyticsError, match="Cannot downgrade"):
        billing.migrate_database(config)
    assert _ledger(config) == ledger


@pytest.mark.parametrize("target", [0, 3, True, "2"])
def test_reject_unsupported_target(config, target):
    with pytest.raises(AnalyticsError, match="Unsupported billing schema target"):
        billing.migrate_database(config, target_version=target)
    with connect_database(config, read_only=True) as con:
        assert con.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'meta'").fetchone() == (0,)


@pytest.mark.parametrize(("start", "alteration", "message"), [
    (1, "DELETE FROM meta.schema_migrations", "ledger is empty"),
    (1, "UPDATE meta.schema_migrations SET migration_name = 'wrong'", "v1 migration name or checksum"),
    (1, "UPDATE meta.schema_migrations SET migration_sha256 = repeat('0', 64)", "v1 migration name or checksum"),
    (1, "UPDATE meta.schema_migrations SET version = 3", "Unsupported billing schema migration version 3"),
    (1, "CREATE TABLE meta.ingestion_run_artifacts (run_id UUID)", "Unregistered v2 billing relation"),
    (1, "CREATE VIEW meta.INGESTION_RUN_ARTIFACTS AS SELECT 42 AS run_id", "Unregistered v2 billing relation"),
    (2, "DELETE FROM meta.schema_migrations WHERE version = 1", "version gap"),
    (2, "UPDATE meta.schema_migrations SET migration_sha256 = repeat('0', 64) WHERE version = 2",
     "v2 migration name or checksum"),
    (2, "UPDATE meta.schema_migrations SET migration_name = 'wrong' WHERE version = 2",
     "v2 migration name or checksum"),
    (2, f"DROP TABLE {TABLE}", "Incompatible or missing v2"),
    (2, f"ALTER TABLE {TABLE} ALTER COLUMN manifest_version SET DEFAULT 1", "Incompatible or missing v2"),
    (2, f"ALTER TABLE {TABLE} ALTER COLUMN artifact_locator DROP NOT NULL", "Incompatible or missing v2"),
    (2, f"CREATE UNIQUE INDEX globally_unique_hash ON {TABLE}(artifact_sha256)", "Unexpected unique index"),
    (2, f"CREATE OR REPLACE TABLE {TABLE} AS SELECT * FROM {TABLE}", "Incompatible or missing v2"),
    (2, f"DROP TABLE {TABLE}; CREATE VIEW {TABLE} AS SELECT NULL::UUID AS run_id", "Incompatible or missing v2"),
])
def test_reject_ledger_and_catalog_drift(config, start, alteration, message):
    assert billing.migrate_database(config, target_version=start)
    with connect_database(config) as con:
        con.execute(alteration)
        signature = billing._catalog_tables(con)
    ledger = _ledger(config)
    with pytest.raises(AnalyticsError, match=message):
        billing.migrate_database(config, target_version=2)
    assert _ledger(config) == ledger
    with connect_database(config, read_only=True) as con:
        assert billing._catalog_tables(con) == signature


def test_sql_constraints_and_application_boundary(config, subtests):
    assert billing.migrate_database(config, target_version=2)
    one, two, three = uuid4(), uuid4(), uuid4()
    source_a, source_b = uuid4(), uuid4()
    with connect_database(config) as con:
        for source, namespace in ((source_a, "fixture-a"), (source_b, "fixture-b")):
            con.execute("""
                INSERT INTO meta.source_files
                (source_file_id, source_namespace, original_file_sha256, source_locator, source_schema_version)
                VALUES (?, ?, repeat('b',64), 'source.parquet', 'fixture')
            """, [source, namespace])
        for run, source, status in ((one, source_a, "succeeded"), (two, source_b, "pending"), (three, source_b, "failed")):
            con.execute("""
                INSERT INTO meta.ingestion_runs (run_id, source_file_id, status, finished_at)
                VALUES (?, ?, ?, CASE WHEN ? = 'pending' THEN NULL ELSE current_timestamp END)
            """, [run, source, status, status])
        insert = f"INSERT INTO {TABLE} VALUES (?, ?, ?, ?, ?, ?, ?)"
        valid = (one, source_a, "a" * 64, 4096, "normalized/sample.parquet", 1, "focus-1.0-fixture")
        bad_values = {
            0: [None, uuid4()],
            1: [None, source_b, uuid4()],
            2: [None, "A" * 64, "g" * 64, "a" * 63, "a" * 65],
            3: [None, 0, -1, 2**63],
            4: [None, "", "a" * 513, "a/../x", "a/./x", "a/x.", ".", "..", "C:/x",
                r"\\server\share", r"a\x", "/a", "a//x"],
            5: [None, 0, -1],
            6: [None, "", "a" * 65, "Unapproved", "a..b"],
        }
        for index, values in bad_values.items():
            for value in values:
                with subtests.test(column=index, invalid=value), pytest.raises(duckdb.Error):
                    con.execute(insert, (*valid[:index], value, *valid[index + 1:]))
        con.execute(insert, (*valid[:4], "a" * 512, valid[5], "a" * 64))
        with pytest.raises(duckdb.ConstraintException, match="Duplicate key"):
            con.execute(insert, valid)
        # Positive, SQL-shape-valid values are not proof of provenance, safe
        # file paths, registered versions or a successful parent run.
        con.execute(insert, [two, source_b, valid[2], 10, "normalized/CON.parquet", 999, "unknown-contract"])
        con.execute(insert, [three, source_b, valid[2], 10, "normalized/sample.csv", 1, "unknown"])
        assert con.execute(f"SELECT count(*), count(DISTINCT artifact_sha256) FROM {TABLE}").fetchone() == (3, 1)


@pytest.mark.parametrize(("original", "replacement"), [
    ("artifact_size_bytes BIGINT", "artifact_size_bytes INTEGER"),
    ("CHECK (artifact_size_bytes > 0)", "CHECK (artifact_size_bytes >= 0)"),
    ("manifest_version INTEGER NOT NULL CHECK (manifest_version > 0),\n    normalized_contract_version",
     "test_marker INTEGER,\n    manifest_version INTEGER NOT NULL CHECK (manifest_version > 0),\n    normalized_contract_version"),
    (",\n    FOREIGN KEY (source_file_id, run_id)\n        REFERENCES meta.ingestion_runs (source_file_id, run_id)", ""),
])
def test_reject_specific_v2_catalog_drift(config, original, replacement):
    assert billing.migrate_database(config, target_version=2)
    drifted = billing._V2_DDL.replace(original, replacement)
    assert drifted != billing._V2_DDL
    with connect_database(config) as con:
        con.execute(f"DROP TABLE {TABLE}")
        con.execute(drifted)
        before = billing._catalog_tables(con)
    ledger = _ledger(config)
    with pytest.raises(AnalyticsError, match="Incompatible or missing v2"):
        billing.migrate_database(config, target_version=2)
    assert _ledger(config) == ledger
    with connect_database(config, read_only=True) as con:
        assert billing._catalog_tables(con) == before


def test_duplicate_version_leaves_canonical_ledger_intact(config):
    assert billing.migrate_database(config, target_version=2)
    before = _ledger(config)
    with connect_database(config) as con, pytest.raises(duckdb.ConstraintException, match="Duplicate key"):
        con.execute(billing._INSERT_LEDGER, V2)
    assert _ledger(config) == before
    assert not billing.migrate_database(config, target_version=2)


@pytest.mark.parametrize(("upgrade", "boundary"), [
    (False, "after_v1_ddl"),
    (False, "before_v2_ledger"),
    (True, "before_v2_ledger"),
    (False, "after_v2_ledger"),
    (True, "after_v2_ledger"),
])
def test_failure_rolls_back_to_reopened_preattempt_state(config, tmp_path, monkeypatch, upgrade, boundary):
    if upgrade:
        snapshot = build_snapshot(tmp_path)
        # Replace the pristine test configuration with a separate new synthetic copy.
        config = _config(tmp_path / "rollback-scratch")
        config.path.parent.mkdir()
        shutil.copyfile(snapshot, config.path)
    charges = "SELECT * FROM stg.billing_charges ORDER BY source_file_id, logical_record_ordinal"
    with connect_database(config) as con:
        con.execute("CREATE TABLE raw.sentinel AS SELECT 42 AS value")
        before = billing._catalog_tables(con)
        before_charges = con.execute(charges).fetchall() if upgrade else []
    before_ledger = _ledger(config) if upgrade else []

    class FailAfterStatement:
        def __init__(self, con):
            self.con = con

        def execute(self, sql, parameters=None):
            result = self.con.execute(sql) if parameters is None else self.con.execute(sql, parameters)
            hit = (
                boundary == "after_v1_ddl" and sql == billing._V1_TABLES["stg.billing_issues"]
                or boundary == "before_v2_ledger" and sql == billing._V2_DDL
                or boundary == "after_v2_ledger" and sql == billing._INSERT_LEDGER and parameters == V2
            )
            if hit:
                raise duckdb.InvalidInputException(f"injected {boundary}")
            return result

    @contextmanager
    def faulty_connection(config, **options):
        with connect_database(config, **options) as con:
            yield FailAfterStatement(con)

    with monkeypatch.context() as patch:
        patch.setattr(billing, "connect_database", faulty_connection)
        with pytest.raises(AnalyticsError, match=f"injected {boundary}"):
            billing.migrate_database(config, target_version=2)
    with connect_database(config, read_only=True) as con:
        assert billing._catalog_tables(con) == before
        assert con.execute("SELECT value FROM raw.sentinel").fetchall() == [(42,)]
        if upgrade:
            assert con.execute(LEDGER).fetchall() == before_ledger
            assert con.execute(charges).fetchall() == before_charges


@pytest.mark.parametrize(("fault", "outcome", "observed", "committed"), [
    ("before_commit", "commit was not confirmed", "canonical v1", False),
    ("after_commit", "commit was not confirmed", "canonical v2; evidence rows absent", True),
    ("rollback", "rollback failed", "canonical v1", False),
    ("inspection", "commit was not confirmed", "inspection could not establish a canonical state", True),
])
def test_uncertain_migration_reports_reopened_state_without_retry(
    config, monkeypatch, fault, outcome, observed, committed,
):
    assert billing.migrate_database(config)
    before = _ledger(config)
    with connect_database(config) as con:
        con.execute("CREATE TABLE raw.sentinel AS SELECT 42 AS value")
        before_catalog = billing._catalog_tables(con)
    events = []
    writer_sql = []
    writer = None

    class Writer:
        def __init__(self, con):
            self.con = con

        def execute(self, sql, parameters=None):
            writer_sql.append(sql)
            if sql == "COMMIT":
                if fault in ("after_commit", "inspection"):
                    self.con.execute(sql)
                raise duckdb.InvalidInputException("simulated loss of commit confirmation")
            if fault == "rollback" and sql in (billing._INSERT_LEDGER, "ROLLBACK"):
                raise duckdb.InvalidInputException("simulated ledger failure or loss of rollback confirmation")
            return self.con.execute(sql) if parameters is None else self.con.execute(sql, parameters)

    @contextmanager
    def fault_connection(config, *, read_only=False):
        nonlocal writer
        if read_only:
            events.append("inspection attempted")
            with pytest.raises(duckdb.ConnectionException, match="closed"):
                writer.execute("SELECT 1")
            if fault == "inspection":
                raise AnalyticsError("simulated read-only connection failure")
            with connect_database(config, read_only=True) as con:
                yield con
            events.append("inspection closed")
        else:
            events.append("writer opened")
            try:
                with connect_database(config) as con:
                    writer = con
                    yield Writer(con)
            finally:
                events.append("writer closed")

    with monkeypatch.context() as patch:
        patch.setattr(billing, "connect_database", fault_connection)
        with pytest.raises(AnalyticsError) as error:
            billing.migrate_database(config, target_version=2)
    message = str(error.value)
    assert outcome in message and observed in message and "Do not retry automatically" in message
    if fault == "inspection":
        assert "simulated read-only connection failure" in message
    assert events == ["writer opened", "writer closed", "inspection attempted"] + (
        [] if fault == "inspection" else ["inspection closed"]
    )
    assert writer_sql.count("BEGIN TRANSACTION") == writer_sql.count(billing._V2_DDL) == 1
    assert writer_sql.count("COMMIT") == (0 if fault == "rollback" else 1)
    assert writer_sql.count("ROLLBACK") == (1 if fault == "rollback" else 0)
    assert not any(sql.lstrip().upper().startswith(("DROP ", "DELETE ", "ALTER ")) for sql in writer_sql)

    with connect_database(config, read_only=True) as con:
        ledger = con.execute(LEDGER).fetchall()
        assert ledger[:1] == before
        assert [row[:3] for row in ledger] == ([V1, V2] if committed else [V1])
        assert con.execute("SELECT value FROM raw.sentinel").fetchall() == [(42,)]
        catalog = billing._catalog_tables(con)
        assert all(catalog[name] == signature for name, signature in before_catalog.items())
        assert set(catalog) - set(before_catalog) == ({TABLE} if committed else set())
        if committed:
            assert con.execute(f"SELECT count(*) FROM {TABLE}").fetchone() == (0,)


def test_regenerated_billing_preview_and_legacy_writer_guard(tmp_path):
    snapshot = build_snapshot(tmp_path)
    assert snapshot.resolve().is_relative_to(tmp_path.resolve())
    config = _config(tmp_path / "upgrade-scratch")
    config.path.parent.mkdir()
    shutil.copyfile(snapshot, config.path)
    data = {
        "files": "SELECT * EXCLUDE(recorded_at), epoch_us(recorded_at) FROM meta.source_files ORDER BY source_file_id",
        "runs": """SELECT * EXCLUDE(started_at, finished_at), epoch_us(started_at), epoch_us(finished_at)
                   FROM meta.ingestion_runs ORDER BY run_id""",
        "charges": "SELECT * FROM stg.billing_charges ORDER BY source_file_id, logical_record_ordinal",
        "issues": "SELECT * FROM stg.billing_issues ORDER BY ALL",
        "policy": 'SELECT * FROM "int".ue_fixture_date_policy ORDER BY source_file_id, logical_record_ordinal',
        "view": f"SELECT * FROM {VIEW} ORDER BY source_file_id, logical_record_ordinal",
        "view_schema": f"DESCRIBE {VIEW}",
        "legacy_ledger": f"SELECT * FROM ({LEDGER}) WHERE version = 1",
        "totals": f"""
            SELECT billing_currency, count(*), count(effective_cost), count(billed_cost),
                   sum(effective_cost), sum(billed_cost)
            FROM {VIEW} GROUP BY 1 ORDER BY 1 NULLS LAST
        """,
    }
    with connect_database(config, read_only=True) as con:
        start = {name: con.execute(sql).fetchall() for name, sql in data.items()}
        start_catalog = billing._catalog_tables(con)
        assert con.execute("SELECT version FROM meta.schema_migrations").fetchall() == [(1,)]
        assert con.execute(f"""
            SELECT count(*), count(DISTINCT (source_file_id, logical_record_ordinal)),
                   count(*) FILTER (WHERE eligibility_status = 'ready') FROM {VIEW}
        """).fetchone() == (14, 14, 9)
    assert len(start["view_schema"]) == 25
    assert start["totals"] == [
        ("EUR", 4, 4, 4, Decimal("80"), Decimal("83")),
        ("USD", 8, 7, 8, Decimal("215"), Decimal("238.5")),
        (None, 2, 1, 1, Decimal("0"), Decimal("0")),
    ]

    assert billing.migrate_database(config, target_version=2)
    manifest = json.loads((snapshot.parent / "synthetic-manifest.json").read_bytes())
    manifest["entries"][0]["source_namespace"] = "new-fixture"
    with pytest.raises(FixtureIngestionError, match="accepted billing v1 migration"):
        ingest_fixture(config, snapshot.parent / "landing", config.path.parent, json.dumps(manifest).encode())
    with connect_database(config, read_only=True) as con:
        assert con.execute(f"SELECT count(*) FROM {TABLE}").fetchone() == (0,)
        after_catalog = billing._catalog_tables(con)
        assert set(after_catalog) - set(start_catalog) == {TABLE}
        assert all(after_catalog[name] == signature for name, signature in start_catalog.items())
        assert {name: con.execute(sql).fetchall() for name, sql in data.items()} == start
        assert [row[:3] for row in con.execute(LEDGER).fetchall()] == [V1, V2]


def test_cli_requires_explicit_v2_target(config, tmp_path):
    settings = tmp_path / "fixture.toml"
    settings.write_text("""
[database]
path = "scratch/fixture.duckdb"
temp_directory = "scratch/spill"
threads = 1
memory_limit = "256MB"
max_temp_directory_size = "2GB"
""", encoding="utf-8")
    env = os.environ | {"PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")}
    command = [sys.executable, "-B", "-m", "finopsflow_analytics", "migrate", "--config", str(settings)]
    for options, message in [
        ([], "Billing schema v1 applied"),
        (["--target-version", "2"], "Billing schema v2 applied"),
        (["--target-version", "2"], "Billing schema v2 already current"),
    ]:
        result = subprocess.run(command + options, cwd=tmp_path, env=env, check=True, capture_output=True, text=True)
        assert message in result.stdout
    assert [row[:3] for row in _ledger(config)] == [V1, V2]
