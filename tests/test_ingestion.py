"""Acceptance for transactional fixture ingest and v1 lineage."""

from contextlib import closing
from dataclasses import asdict, replace
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
from uuid import uuid4

import duckdb
import pytest

from finopsflow_analytics import fixture_preflight
from finopsflow_analytics import ingestion as ingest
from finopsflow_analytics.billing_schema import BILLING_FIELDS, migrate_database
from finopsflow_analytics.database import connect_database, initialize_database, load_config
from finopsflow_analytics.decimal_validation import FinancialRecord
from finopsflow_analytics.manifest_validation import ManifestEntry
from finopsflow_analytics.parquet_validation import ParquetValidationError


class FixtureWorld:
    def __init__(self, root):
        self.landing = root / "landing"
        self.scratch = root / "scratch"
        self.landing.mkdir()
        self.scratch.mkdir()
        default_config = Path(__file__).resolve().parents[1] / "config" / "analytics.toml"
        self.config = replace(
            load_config(default_config, project_root=root),
            path=self.scratch / "fixture.duckdb",
            temp_directory=self.scratch / "spill",
        )
        initialize_database(self.config)
        assert migrate_database(self.config)

    def artifact(self, name, *, currency="USD", omit_id=False, overrides=None, omit=(), count=2):
        fields = {source: f"'{source} fixture'" for source, _, _ in BILLING_FIELDS}
        cost = "CASE WHEN i=0 THEN '-2.00' ELSE '+0009.00000000000000' END" if currency == "EUR" else (
            "CASE WHEN i=0 THEN '-1.25' ELSE '+00010.00000000000000' END"
        )
        fields.update({
            "Id": "'same-id'",
            "BilledCost": cost,
            "EffectiveCost": "-0.0000000000001::DECIMAL(24,13)",
            "ListCost": "NULL::VARCHAR",
            "ContractedCost": "'-0'",
            "PricingQuantity": "'2.5'",
            "ContractedUnitPrice": "'-0.000000000001'",
            "ListUnitPrice": "'0.1234567890123456789'",
            "ConsumedQuantity": "'-999999999999999999.99999999999999999'::DECIMAL(35,17)",
            "BillingCurrency": f"'{currency}'",
            "BillingPeriodStart": "'unknown-zone start'",
            "BillingPeriodEnd": "'unknown-zone end'",
            "ChargePeriodStart": "'2026-12-08 04:00:00'",
            "ChargePeriodEnd": "'NULL'",
            "Tags": "'{broken'",
            "logical_csv_record_ordinal": "(20 - 10*i)::BIGINT",
            **(overrides or {}),
        })
        if omit_id:
            fields.pop("Id")
        projection = ", ".join(f'{expression} AS "{source}"' for source, expression in fields.items() if source not in omit)
        path = self.landing / name
        with closing(duckdb.connect(config={"threads": 1, "memory_limit": "256MB"})) as writer:
            writer.execute(f"COPY (SELECT {projection} FROM range(?) r(i)) TO ? (FORMAT PARQUET)", [count, path.as_posix()])
        return self.entry(name)

    def entry(self, name, *, namespace="fixture", original=None):
        data = (self.landing / name).read_bytes()
        return ManifestEntry(name, namespace, original or sha256(("original:" + name).encode()).hexdigest(),
                             sha256(data).hexdigest(), len(data))

    def ingest(self, *entries):
        payload = json.dumps({"version": 1, "entries": [asdict(entry) for entry in entries]}).encode()
        return ingest.ingest_fixture(self.config, self.landing, self.scratch, payload)

    def query(self, sql):
        with connect_database(self.config, read_only=True) as c:
            return c.execute(sql).fetchall()

    def counts(self):
        return self.query("""
            SELECT (SELECT count(*) FROM meta.source_files), (SELECT count(*) FROM meta.ingestion_runs),
                   (SELECT count(*) FROM stg.billing_charges), (SELECT count(*) FROM stg.billing_issues)
        """)[0]

    def totals(self):
        return self.query("""
            SELECT billing_currency, sum(billed_cost), typeof(sum(billed_cost))
            FROM stg.billing_charges GROUP BY billing_currency ORDER BY billing_currency
        """)

    def assert_clean(self):
        assert not list(self.scratch.glob("finops-manifest-*"))


@pytest.fixture
def world(tmp_path):
    return FixtureWorld(tmp_path)


def test_end_to_end_publishes_all_source_fields_and_exact_currency_totals(world):
    usd = world.artifact("a-usd.parquet")
    eur = world.artifact("b-eur.parquet", currency="EUR", omit_id=True)
    a, b = world.ingest(eur, usd)
    assert [a.entry, b.entry] == [usd, eur]
    assert world.counts() == (2, 2, 4, 4)
    assert world.totals() == [("EUR", Decimal("7.00"), "DECIMAL(38,13)"), ("USD", Decimal("8.75"), "DECIMAL(38,13)")]

    with connect_database(world.config, read_only=True) as c:
        files = c.execute("""
            SELECT source_file_id, source_namespace, original_file_sha256, source_locator,
                   source_schema_version, source_timezone FROM meta.source_files ORDER BY source_locator
        """).fetchall()
        assert files == [
            (published.source_file_id, entry.source_namespace, entry.original_file_sha256, entry.path,
             "fixture-parquet-manifest-v1", None) for published, entry in ((a, usd), (b, eur))
        ]
        runs = c.execute("""
            SELECT run_id, source_file_id, status, finished_at >= started_at
            FROM meta.ingestion_runs
        """).fetchall()
        assert set(runs) == {(outcome.run_id, outcome.source_file_id, "succeeded", True) for outcome in (a, b)}
        physical = []
        for source, column, kind in BILLING_FIELDS:
            if kind == "TIMESTAMP":
                physical.append(source.replace("Period", "_period_").lower() + "_raw")
            else:
                physical.append("tags_raw" if source == "Tags" else column)
        assert len(physical) == 44
        for outcome in (a, b):
            cursor = c.execute(f"""
                SELECT logical_record_ordinal, {", ".join(physical)}, billing_period_start_local,
                       charge_period_start_utc, tags_json
                FROM stg.billing_charges WHERE source_file_id=? AND run_id=? ORDER BY logical_record_ordinal
            """, [outcome.source_file_id, outcome.run_id])
            for sql_row, evidence in zip(cursor.fetchall(), outcome.records, strict=True):
                expected = dict(evidence.source_text) | {result.source_field: result.value for result in evidence.fields}
                assert sql_row == (evidence.ordinal, *(expected[source] for source, _, _ in BILLING_FIELDS),
                                   None, None, None)
            assert [record.ordinal for record in outcome.records] == [10, 20]
        issue = c.execute("""
            SELECT run_id, source_file_id, logical_record_ordinal, field_name, rule_code,
                   rule_version, severity, affected_output, token_state FROM stg.billing_issues
        """).fetchall()
        assert set(issue) == {
            (outcome.run_id, outcome.source_file_id, ordinal, "ListCost", "sql_null",
             "exact_decimal_v1", "info", "fixture_ingestion", "sql_null")
            for outcome in (a, b) for ordinal in (10, 20)
        }
    assert a.records[0].fields[0].raw_token == "+00010.00000000000000"
    assert usd.artifact_sha256 != files[0][2]
    assert world.query("""
        SELECT billing_currency, list(source_id ORDER BY logical_record_ordinal)
        FROM stg.billing_charges GROUP BY billing_currency ORDER BY billing_currency
    """) == [("EUR", [None, None]), ("USD", ["same-id", "same-id"])]
    world.assert_clean()


def test_invalid_values_reject_entire_batch_before_transaction(world, monkeypatch):
    good = world.artifact("a.parquet")
    bad = world.artifact("b.parquet", overrides={"BilledCost": "'0.00000000000001'", "ListCost": "'NULL'"})
    with monkeypatch.context() as patch:
        patch.setattr(ingest, "connect_database", lambda *_: pytest.fail("invalid tokens reached the writer"))
        with pytest.raises(ingest.ValidationRejected) as exc:
            world.ingest(good, bad)
    assert [(issue.ordinal, issue.result.source_field, issue.result.classification, issue.result.raw_token)
            for issue in exc.value.issues] == [
        (10, "BilledCost", "excess_fractional_scale", "0.00000000000001"),
        (10, "ListCost", "literal_null_upper", "NULL"),
        (20, "BilledCost", "excess_fractional_scale", "0.00000000000001"),
        (20, "ListCost", "literal_null_upper", "NULL"),
    ]
    assert all(issue.source == bad and issue.result.value is None for issue in exc.value.issues)
    assert world.counts() == (0, 0, 0, 0)
    world.assert_clean()


@pytest.mark.parametrize("problem", ["unknown_file", "unknown_run", "mismatched_run"])
def test_transaction_rejects_unknown_or_mismatched_file_run(world, monkeypatch, problem):
    entry = world.artifact("a.parquet")
    register_file, register_run = ingest._register_source, ingest._register_run
    if problem == "unknown_file":
        def wrong_file(connection, source):
            register_file(connection, source)
            return uuid4()
        # The run must exist, but the source ID returned for staging is fabricated.
        def run_for_real_file(connection, _):
            real_file = connection.execute("SELECT source_file_id FROM meta.source_files").fetchone()[0]
            return register_run(connection, real_file)
        monkeypatch.setattr(ingest, "_register_source", wrong_file)
        monkeypatch.setattr(ingest, "_register_run", run_for_real_file)
    elif problem == "unknown_run":
        monkeypatch.setattr(ingest, "_register_run", lambda *_: uuid4())
    else:
        def wrong_run(connection, _):
            other = register_file(connection, replace(entry, source_namespace="another-source"))
            return register_run(connection, other)
        monkeypatch.setattr(ingest, "_register_run", wrong_run)

    with pytest.raises(ingest.FixtureIngestionError, match="lineage"):
        world.ingest(entry)
    assert world.counts() == (0, 0, 0, 0)
    world.assert_clean()


@pytest.mark.parametrize("problem", ["wrong_source", "invalid_ordinal", "duplicate_ordinal", "issue_ordinal"])
def test_transaction_rejects_wrong_record_or_issue_identity(world, monkeypatch, problem):
    entry = world.artifact("a.parquet")
    if problem == "issue_ordinal":
        issues = FinancialRecord.issues.fget
        monkeypatch.setattr(FinancialRecord, "issues", property(
            lambda record: tuple(replace(issue, ordinal=999) for issue in issues(record))
        ))
    else:
        original = ingest._financial_records

        def corrupted(artifacts):
            for record in original(artifacts):
                if problem == "wrong_source":
                    yield replace(record, source=replace(record.source, source_namespace="another-source"))
                else:
                    yield replace(record, ordinal=0 if problem == "invalid_ordinal" else 10)

        monkeypatch.setattr(ingest, "_financial_records", corrupted)
    with pytest.raises(ingest.FixtureIngestionError, match="record identity|quality issue lineage"):
        world.ingest(entry)
    assert world.counts() == (0, 0, 0, 0)
    world.assert_clean()


def test_duplicate_source_ordinal_is_rejected_by_actual_parquet_validation(world):
    entry = world.artifact("a.parquet", overrides={"logical_csv_record_ordinal": "1::BIGINT"})
    with pytest.raises(ParquetValidationError, match="duplicate logical record ordinal"):
        world.ingest(entry)
    assert world.counts() == (0, 0, 0, 0)
    world.assert_clean()


def test_transaction_failure_preserves_prior_and_rolls_back_new_files(world, monkeypatch):
    prior = world.artifact("prior.parquet")
    world.ingest(prior)
    before = world.counts(), world.totals()
    a, b = world.artifact("a.parquet"), world.artifact("b.parquet")
    original = ingest._insert_issues

    def fail_after_second_issue_write(connection, rows):
        original(connection, rows)
        if connection.execute("SELECT count(*) FROM meta.source_files").fetchone()[0] == 3:
            raise RuntimeError("injected later artifact failure")

    monkeypatch.setattr(ingest, "_insert_issues", fail_after_second_issue_write)
    with pytest.raises(RuntimeError, match="later artifact"):
        world.ingest(a, b)
    assert (world.counts(), world.totals()) == before
    world.assert_clean()


def test_fixture_writer_gates_target_and_resource_limits(world, monkeypatch):
    with pytest.raises(ingest.FixtureIngestionError, match="private scratch"):
        ingest.ingest_fixture(replace(world.config, path=world.scratch / "finopsflow.duckdb"),
                              world.landing, world.scratch, b"{}")
    entry = world.artifact("a.parquet")
    monkeypatch.setattr(ingest, "_MAX_ROWS", 1)
    with pytest.raises(ParquetValidationError, match="row limits exceeded"):
        world.ingest(entry)
    assert world.counts() == (0, 0, 0, 0)
    world.assert_clean()


def test_exact_repeat_is_refused_without_changing_committed_totals(world):
    entry = world.artifact("a.parquet")
    (published,) = world.ingest(entry)
    before = world.counts(), world.totals()
    with pytest.raises(ingest.ReplayRefused, match="cannot verify") as exc:
        world.ingest(entry)
    assert exc.value.reason == "unverifiable_replay"
    assert exc.value.incoming == published.entry
    assert (world.counts(), world.totals()) == before
    world.assert_clean()


def test_replay_conflicting_bytes_or_locator_fail_closed(world):
    from shutil import copyfile

    original = world.artifact("a.parquet")
    world.ingest(original)
    before = world.counts(), world.totals()
    replacement = world.artifact("a.parquet", currency="EUR")
    assert replacement.original_file_sha256 == original.original_file_sha256
    assert replacement.artifact_sha256 != original.artifact_sha256
    with pytest.raises(ingest.ReplayRefused) as exc:
        world.ingest(replacement)
    assert exc.value.reason == "unverifiable_replay"

    renamed = world.landing / "renamed.parquet"
    copyfile(world.landing / replacement.path, renamed)
    other = world.entry(renamed.name, original=original.original_file_sha256)
    fresh = world.artifact("b-new.parquet")
    with pytest.raises(ingest.ReplayRefused, match="different artifact locator") as exc:
        world.ingest(fresh, other)
    assert exc.value.reason == "conflicting_artifact_locator"
    assert (world.counts(), world.totals()) == before
    world.assert_clean()


def test_replay_identity_does_not_deduplicate_by_artifact_digest_or_hash_alone(world):
    from shutil import copyfile

    first = world.artifact("a.parquet")
    copyfile(world.landing / first.path, world.landing / "b.parquet")
    copyfile(world.landing / first.path, world.landing / "c.parquet")
    other_namespace = world.entry("b.parquet", namespace="different", original=first.original_file_sha256)
    different_original = world.entry("c.parquet")
    assert first.artifact_sha256 == other_namespace.artifact_sha256 == different_original.artifact_sha256
    assert different_original.original_file_sha256 != first.original_file_sha256

    world.ingest(first)
    published = world.ingest(other_namespace, different_original)
    assert len(published) == 2
    assert world.counts() == (3, 3, 6, 6)
    assert world.totals() == [("USD", Decimal("26.25"), "DECIMAL(38,13)")]
    world.assert_clean()


@pytest.mark.parametrize("step", [
    "_register_source", "_register_run", "_insert_charges", "_insert_issues", "_verify_lineage", "_publish",
])
def test_recovery_rollback_and_retry_at_transaction_boundaries(world, monkeypatch, step):
    original = getattr(ingest, step)
    prior, first, second = world.artifact("prior.parquet"), world.artifact("a.parquet"), world.artifact("b.parquet", currency="EUR")
    world.ingest(prior)
    before = world.counts(), world.totals()

    def fail_during_step(*args):
        if step in ("_insert_charges", "_insert_issues"):
            partial_input = (*args[:-1], args[-1][:1])
            original(*partial_input)
            original(*partial_input)  # actual DuckDB duplicate-key error after a partial write
        else:
            original(*args)
            raise RuntimeError(f"injected failure after {step}")

    with monkeypatch.context() as patch:
        patch.setattr(ingest, step, fail_during_step)
        error = ingest.FixtureIngestionError if step in ("_insert_charges", "_insert_issues") else RuntimeError
        with pytest.raises(error, match="rolled back|injected failure"):
            world.ingest(first, second)
    assert (world.counts(), world.totals()) == before
    world.assert_clean()
    world.ingest(first, second)
    after = world.counts(), world.totals()
    assert after == ((3, 3, 6, 6), [("EUR", Decimal("7.00"), "DECIMAL(38,13)"), ("USD", Decimal("17.50"), "DECIMAL(38,13)")])
    with pytest.raises(ingest.ReplayRefused):
        world.ingest(first, second)
    assert (world.counts(), world.totals()) == after
    world.assert_clean()


def test_recovery_detects_detached_issue_added_during_publication(world, monkeypatch):
    entry = world.artifact("a.parquet")
    original = ingest._insert_issues
    # Simulate a faulty writer passing an ordinal absent from the verified record set.
    def detached(connection, rows):
        first, *rest = rows
        original(connection, ((*first[:2], 999, *first[3:]), *rest))

    monkeypatch.setattr(ingest, "_insert_issues", detached)
    with pytest.raises(ingest.FixtureIngestionError, match="transactional quality issue lineage"):
        world.ingest(entry)
    assert world.counts() == (0, 0, 0, 0)
    world.assert_clean()


def test_recovery_closes_snapshots_on_consumer_failure_before_transaction(world, monkeypatch):
    entry = world.artifact("a.parquet")
    original = ingest._financial_records

    def failing(artifacts):
        with closing(original(artifacts)) as reader:
            yield next(reader)
            raise RuntimeError("injected staged consumer failure")

    monkeypatch.setattr(ingest, "_financial_records", failing)
    with pytest.raises(RuntimeError, match="staged consumer"):
        world.ingest(entry)
    assert world.counts() == (0, 0, 0, 0)
    world.assert_clean()


def test_recovery_reports_uncertain_commit_without_blind_retry(world, monkeypatch):
    from contextlib import contextmanager

    entry = world.artifact("a.parquet")
    original = ingest.connect_database

    class InterruptedCommit:
        def __init__(self, connection):
            self.connection = connection

        def execute(self, statement, *args):
            result = self.connection.execute(statement, *args)
            if statement == "COMMIT":
                raise duckdb.IOException("injected lost commit acknowledgement")
            return result

        def __getattr__(self, name):
            return getattr(self.connection, name)

    @contextmanager
    def interrupted(config):
        with original(config) as connection:
            yield InterruptedCommit(connection)

    with monkeypatch.context() as patch:
        patch.setattr(ingest, "connect_database", interrupted)
        with pytest.raises(ingest.FixtureIngestionError, match="commit outcome is uncertain"):
            world.ingest(entry)
    # Independent inspection shows that the transaction was durable in this simulation.
    assert world.counts() == (1, 1, 2, 2)
    assert world.totals() == [("USD", Decimal("8.75"), "DECIMAL(38,13)")]
    with pytest.raises(ingest.ReplayRefused):
        world.ingest(entry)
    world.assert_clean()


def test_fixture_preflight_reports_exact_totals_without_database_writes(world, capsys):
    entry = world.artifact("sample.parquet", count=3, overrides={
        "BillingCurrency": "CASE WHEN i<2 THEN 'USD' ELSE 'EUR' END",
        "logical_csv_record_ordinal": "(30 - 10*i)::BIGINT",
        "BilledCost": "CASE i WHEN 0 THEN '-1.2500000000000' WHEN 1 THEN '1.0000000000001' ELSE NULL END",
        "EffectiveCost": "CASE WHEN i=0 THEN '-0.0000000000001' ELSE '0.0000000000000' END",
    })
    manifest = world.landing / "manifest.json"
    manifest.write_text(json.dumps({"version": 1, "entries": [asdict(entry)]}), encoding="utf-8")
    artifact = world.landing / entry.path
    original = artifact.read_bytes()
    database = world.config.path.read_bytes()
    assert fixture_preflight.main([
        "--manifest", str(manifest), "--landing", str(world.landing),
        "--scratch", str(world.scratch), "--expected-rows", "3",
    ]) == 0

    report = json.loads(capsys.readouterr().out)
    assert report == {
        "status": "fixture_preflight_passed", "artifact": entry.path, "row_count": 3,
        "totals_by_currency": [
            {"billing_currency": "EUR", "row_count": 1, "billed_cost": None,
             "effective_cost": "0.0000000000000"},
            {"billing_currency": "USD", "row_count": 2, "billed_cost": "-0.2499999999999",
             "effective_cost": "-0.0000000000001"},
        ],
    }
    assert artifact.read_bytes() == original
    assert world.config.path.read_bytes() == database
    world.assert_clean()


@pytest.mark.parametrize(("defect", "message"), [
    ("count", "row count mismatch"),
    ("hash", "SHA-256"),
    ("size", "size"),
    ("type", "incompatible Parquet type for BilledCost"),
    ("missing", "missing required column BilledCost"),
    ("ordinal", "duplicate logical record ordinal"),
    ("amount", "BilledCost:"),
])
def test_fixture_preflight_rejects_invalid_handoff(world, capsys, defect, message):
    overrides = {
        "ordinal": {"logical_csv_record_ordinal": "1::BIGINT"},
        "amount": {"BilledCost": "'1.12345678901234'"},
        "type": {"BilledCost": "NULL::DOUBLE"},
    }.get(defect)
    entry = world.artifact("sample.parquet", overrides=overrides, omit=("BilledCost",) if defect == "missing" else ())
    if defect == "hash":
        entry = replace(entry, artifact_sha256="f" * 64)
    if defect == "size":
        entry = replace(entry, size_bytes=entry.size_bytes + 1)
    manifest = world.landing / "manifest.json"
    manifest.write_text(json.dumps({"version": 1, "entries": [asdict(entry)]}), encoding="utf-8")
    with pytest.raises(SystemExit) as error:
        fixture_preflight.main([
            "--manifest", str(manifest), "--landing", str(world.landing),
            "--scratch", str(world.scratch), "--expected-rows", "3" if defect == "count" else "2",
        ])
    assert error.value.code == 1
    output = capsys.readouterr()
    assert output.out == ""
    assert message.lower() in output.err.lower()
    world.assert_clean()
