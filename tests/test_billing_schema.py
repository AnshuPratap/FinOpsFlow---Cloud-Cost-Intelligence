import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import duckdb
import pytest

from finopsflow_analytics import billing_schema
from finopsflow_analytics.database import AnalyticsError, connect_database, initialize_database, load_config

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = PROJECT_ROOT / "config" / "analytics.toml"
EXPECTED_REFERENCE_FIELDS = (
    "AvailabilityZone BilledCost BillingAccountId BillingAccountName BillingCurrency "
    "BillingPeriodEnd BillingPeriodStart ChargeCategory ChargeClass ChargeDescription ChargeFrequency "
    "ChargePeriodEnd ChargePeriodStart CommitmentDiscountCategory CommitmentDiscountId "
    "CommitmentDiscountName CommitmentDiscountStatus CommitmentDiscountType ConsumedQuantity "
    "ConsumedUnit ContractedCost ContractedUnitPrice EffectiveCost InvoiceIssuerName ListCost "
    "ListUnitPrice PricingCategory PricingQuantity PricingUnit ProviderName PublisherName RegionId "
    "RegionName ResourceId ResourceName ResourceType ServiceCategory Id ServiceName SkuId "
    "SkuPriceId SubAccountId SubAccountName Tags"
).split()
EXPECTED_DECIMALS = {
    "billed_cost": "DECIMAL(24,13)",
    "effective_cost": "DECIMAL(24,13)",
    "list_cost": "DECIMAL(24,13)",
    "contracted_cost": "DECIMAL(24,13)",
    "pricing_quantity": "DECIMAL(24,13)",
    "contracted_unit_price": "DECIMAL(18,12)",
    "list_unit_price": "DECIMAL(26,19)",
    "consumed_quantity": "DECIMAL(35,17)",
}
FILE = UUID(int=1)
RUN = UUID(int=2)
CHECKSUM = "a" * 64


@pytest.fixture
def config(tmp_path):
    return load_config(DEFAULT_CONFIG, project_root=tmp_path)


@pytest.fixture
def migrated(config):
    initialize_database(config)
    assert billing_schema.migrate_database(config)
    with connect_database(config) as connection:
        yield connection


def add_file(connection, file_id=FILE, namespace="billing-a", checksum=CHECKSUM):
    connection.execute(
        "INSERT INTO meta.source_files "
        "(source_file_id, source_namespace, original_file_sha256, source_locator, source_schema_version) "
        "VALUES (?, ?, ?, 'exports/sample.csv.gz', 'focus-1.0')",
        [file_id, namespace, checksum],
    )


def add_run(connection, run_id=RUN, file_id=FILE):
    connection.execute(
        "INSERT INTO meta.ingestion_runs (run_id, source_file_id, status) VALUES (?, ?, 'pending')",
        [run_id, file_id],
    )


def add_charge(connection, ordinal, file_id=FILE, run_id=RUN):
    connection.execute(
        "INSERT INTO stg.billing_charges (source_file_id, logical_record_ordinal, run_id, source_id) "
        "VALUES (?, ?, ?, '01')",
        [file_id, ordinal, run_id],
    )


def test_source_mapping_and_catalog(migrated):
    assert list(billing_schema.REFERENCE_SOURCE_FIELDS) == EXPECTED_REFERENCE_FIELDS
    assert billing_schema.SAMPLE_ID_FIELD == "Id"
    assert billing_schema.FOCUS_SOURCE_FIELDS == tuple(field for field in EXPECTED_REFERENCE_FIELDS if field != "Id")
    assert len(billing_schema.FOCUS_SOURCE_FIELDS) == 43
    assert len({name for _, name, _ in billing_schema.BILLING_FIELDS}) == 44

    tables = migrated.execute(
        "SELECT schema_name || '.' || table_name FROM duckdb_tables() WHERE database_name = current_database()"
    ).fetchall()
    assert {table for (table,) in tables} == {
        "meta.schema_migrations", "meta.source_files", "meta.ingestion_runs",
        "stg.billing_charges", "stg.billing_issues",
    }
    assert migrated.execute("""
        SELECT schema_name, table_name, constraint_column_names, referenced_table, referenced_column_names
        FROM duckdb_constraints()
        WHERE database_name = current_database() AND constraint_type = 'FOREIGN KEY'
    """).fetchall() == [
        ("meta", "ingestion_runs", ["source_file_id"], "source_files", ["source_file_id"]),
    ]
    assert migrated.execute(
        "SELECT count(*) FROM duckdb_views() WHERE database_name = current_database() AND NOT internal"
    ).fetchone() == (0,)

    columns = migrated.execute("""
        SELECT column_name, data_type, is_nullable
        FROM duckdb_columns() WHERE schema_name = 'stg' AND table_name = 'billing_charges'
        ORDER BY column_index
    """).fetchall()
    assert columns[:44] == [(name, kind, True) for _, name, kind in billing_schema.BILLING_FIELDS]
    assert {name: kind for name, kind, _ in columns if kind.startswith("DECIMAL")} == EXPECTED_DECIMALS
    assert columns[44:] == [
        ("billing_period_start_raw", "VARCHAR", True),
        ("billing_period_end_raw", "VARCHAR", True),
        ("charge_period_start_raw", "VARCHAR", True),
        ("charge_period_end_raw", "VARCHAR", True),
        ("billing_period_start_utc", "TIMESTAMP WITH TIME ZONE", True),
        ("billing_period_end_utc", "TIMESTAMP WITH TIME ZONE", True),
        ("charge_period_start_utc", "TIMESTAMP WITH TIME ZONE", True),
        ("charge_period_end_utc", "TIMESTAMP WITH TIME ZONE", True),
        ("tags_raw", "VARCHAR", True),
        ("source_file_id", "UUID", False),
        ("logical_record_ordinal", "BIGINT", False),
        ("run_id", "UUID", False),
    ]


def test_exact_signed_decimal_values_and_currency_sums(migrated):
    add_file(migrated)
    add_run(migrated)
    values = tuple(map(Decimal, (
        "99999999999.9999999999999", "-10000000000.0000000000001",
        "0", "-0.0000000000001", "12345678.0000000000001",
        "-999999.999999999999", "9999999.9999999999999999999",
        "-999999999999999999.99999999999999999",
    )))
    columns = ", ".join(EXPECTED_DECIMALS)
    migrated.execute(
        f"INSERT INTO stg.billing_charges "
        f"(source_file_id, run_id, logical_record_ordinal, billing_currency, {columns}) "
        "VALUES (?, ?, 1, 'USD', ?, ?, ?, ?, ?, ?, ?, ?)",
        [FILE, RUN, *values],
    )
    assert migrated.execute(f"SELECT {columns} FROM stg.billing_charges").fetchone() == values

    migrated.execute("""
        INSERT INTO stg.billing_charges
            (source_file_id, run_id, logical_record_ordinal, billing_currency, billed_cost)
        VALUES (?, ?, 2, 'USD', -0.0000000000001), (?, ?, 3, 'EUR', 0)
    """, [FILE, RUN, FILE, RUN])
    sums = migrated.execute("""
        SELECT billing_currency, sum(billed_cost), typeof(sum(billed_cost))
        FROM stg.billing_charges GROUP BY billing_currency ORDER BY billing_currency
    """).fetchall()
    assert sums == [
        ("EUR", Decimal("0"), "DECIMAL(38,13)"),
        ("USD", Decimal("99999999999.9999999999998"), "DECIMAL(38,13)"),
    ]
    assert billing_schema.MONETARY_ACCUMULATION_TYPE == sums[0][2]
    zero = Decimal("0")
    for column, kind in EXPECTED_DECIMALS.items():
        precision, scale = map(int, kind.removeprefix("DECIMAL(").removesuffix(")").split(","))
        limit = "9" * (precision - scale) + "." + "9" * scale
        unit = "0." + "0" * (scale - 1) + "1"
        excess_scale = "0." + "0" * scale + "9"
        for token, expected in ((limit, Decimal(limit)), ("-" + limit, Decimal("-" + limit)),
                                ("0", zero), (unit, Decimal(unit)), (None, None)):
            assert migrated.execute(f"SELECT CAST(? AS {kind})", [token]).fetchone() == (expected,), column
        # A future writer must validate precision and scale before using a cast.
        assert migrated.execute(f"SELECT CAST(? AS {kind})", [excess_scale]).fetchone() == (Decimal(unit),), column
        with pytest.raises(duckdb.ConversionException):
            migrated.execute(f"SELECT CAST(? AS {kind})", ["1" + "0" * (precision - scale)])


def test_temporal_envelope_retains_text_and_distinguishes_verified_instants(migrated):
    add_file(migrated)
    add_run(migrated)
    migrated.execute("""
        INSERT INTO stg.billing_charges
            (source_file_id, run_id, logical_record_ordinal, charge_period_start_raw,
             charge_period_start_local, charge_period_start_utc, charge_period_end_raw, charge_period_end_utc)
        VALUES (?, ?, 1, '2026-03-01 08:00:00', TIMESTAMP '2026-03-01 08:00:00', NULL, NULL, NULL),
               (?, ?, 2, '2026-03-01T08:00:00+05:30', TIMESTAMP '2026-03-01 08:00:00',
                TIMESTAMPTZ '2026-03-01T08:00:00+05:30',
                '2026-03-01T09:00:00+05:30', TIMESTAMPTZ '2026-03-01T09:00:00+05:30'),
               (?, ?, 3, 'invalid timestamp', NULL, NULL, 'NULL', NULL)
    """, [FILE, RUN, FILE, RUN, FILE, RUN])
    assert migrated.execute("""
        SELECT charge_period_start_raw, CAST(charge_period_start_local AS VARCHAR), charge_period_start_utc
        FROM stg.billing_charges WHERE logical_record_ordinal = 1
    """).fetchone() == ("2026-03-01 08:00:00", "2026-03-01 08:00:00", None)
    assert migrated.execute("""
        SELECT charge_period_start_raw, charge_period_end_raw,
               TIMESTAMPTZ '2026-03-01T02:30:00Z' = charge_period_start_utc,
               TIMESTAMPTZ '2026-03-01T03:30:00Z' = charge_period_end_utc,
               TIMESTAMPTZ '2026-03-01T02:30:00Z' >= charge_period_start_utc
                   AND TIMESTAMPTZ '2026-03-01T02:30:00Z' < charge_period_end_utc,
               TIMESTAMPTZ '2026-03-01T03:30:00Z' >= charge_period_start_utc
                   AND TIMESTAMPTZ '2026-03-01T03:30:00Z' < charge_period_end_utc
        FROM stg.billing_charges WHERE logical_record_ordinal = 2
    """).fetchone() == ("2026-03-01T08:00:00+05:30", "2026-03-01T09:00:00+05:30", True, True, True, False)
    assert migrated.execute("""
        SELECT charge_period_start_raw, charge_period_start_local, charge_period_start_utc, charge_period_end_raw
        FROM stg.billing_charges WHERE logical_record_ordinal = 3
    """).fetchone() == ("invalid timestamp", None, None, "NULL")


def test_tags_raw_values_and_nullable_candidates(migrated):
    add_file(migrated)
    add_run(migrated)
    object_text = '{ " key ": null, "count": 2, "flag": true }'
    cases = [
        (None, None), ("NULL", None), ("", None), ("{broken", None),
        ('"unexpected scalar"', None), (object_text, object_text),
    ]
    migrated.executemany("""
        INSERT INTO stg.billing_charges
            (source_file_id, run_id, logical_record_ordinal, tags_raw, tags_json)
        VALUES (?, ?, ?, ?, ?::JSON)
    """, [(FILE, RUN, ordinal, raw, typed) for ordinal, (raw, typed) in enumerate(cases, start=1)])
    assert migrated.execute("""
        SELECT tags_raw, tags_json, billing_currency, source_id
        FROM stg.billing_charges ORDER BY logical_record_ordinal
    """).fetchall() == [(raw, typed, None, None) for raw, typed in cases]


def test_file_namespace_checksum_and_run_constraints(migrated):
    add_file(migrated)
    with pytest.raises(duckdb.ConstraintException):
        add_file(migrated, UUID(int=3))
    add_file(migrated, UUID(int=3), namespace="billing-b")
    add_file(migrated, UUID(int=4), checksum="b" * 64)
    with pytest.raises(duckdb.ConstraintException):
        add_file(migrated, UUID(int=5), checksum="invalid")
    with pytest.raises(duckdb.ConstraintException):
        add_file(migrated, UUID(int=5), namespace=" \t")
    with pytest.raises(duckdb.ConstraintException):
        add_run(migrated, file_id=UUID(int=5))

    add_run(migrated)
    add_run(migrated, UUID(int=6))
    assert migrated.execute("SELECT count(*) FROM meta.ingestion_runs WHERE source_file_id = ?", [FILE]).fetchone() == (2,)
    with pytest.raises(duckdb.ConstraintException):
        migrated.execute("UPDATE meta.source_files SET source_timezone = 'Example/Zone' WHERE source_file_id = ?", [UUID(int=3)])
    migrated.execute("""
        UPDATE meta.source_files SET source_timezone = 'Example/Zone', timezone_evidence = 'fixture manifest'
        WHERE source_file_id = ?
    """, [UUID(int=3)])
    assert migrated.execute(
        "SELECT source_timezone, timezone_evidence FROM meta.source_files WHERE source_file_id = ?", [UUID(int=3)]
    ).fetchone() == ("Example/Zone", "fixture manifest")

    with pytest.raises(duckdb.ConstraintException):
        migrated.execute("UPDATE meta.ingestion_runs SET status = 'failed' WHERE run_id = ?", [RUN])
    with pytest.raises(duckdb.ConstraintException):
        migrated.execute("""
            UPDATE meta.ingestion_runs SET status = 'failed', finished_at = started_at - INTERVAL '1 minute'
            WHERE run_id = ?
        """, [RUN])
    migrated.execute("""
        UPDATE meta.ingestion_runs SET status = 'succeeded', finished_at = started_at WHERE run_id = ?
    """, [RUN])


def test_record_identity_and_issue_traceability(migrated):
    add_file(migrated)
    add_run(migrated)
    other_file, other_run = UUID(int=3), UUID(int=4)
    add_file(migrated, other_file, namespace="billing-b")
    add_run(migrated, other_run, other_file)
    add_charge(migrated, 1)
    add_charge(migrated, 2)
    add_charge(migrated, 1, other_file, other_run)
    with pytest.raises(duckdb.ConstraintException):
        add_charge(migrated, 1)
    with pytest.raises(duckdb.ConstraintException):
        add_charge(migrated, 0)
    assert migrated.execute("SELECT count(*), count(DISTINCT source_id) FROM stg.billing_charges").fetchone() == (3, 1)

    issue = """
        INSERT INTO stg.billing_issues
            (run_id, source_file_id, logical_record_ordinal, field_name, rule_code, rule_version,
             severity, affected_output, token_state)
        VALUES (?, ?, ?, 'Tags', 'tag_shape', 'fixture-v1', 'warning', 'enrichment', 'json_scalar')
    """
    migrated.execute(issue, [RUN, FILE, 5])
    with pytest.raises(duckdb.ConstraintException):
        migrated.execute(issue, [RUN, FILE, 5])
    with pytest.raises(duckdb.ConstraintException):
        migrated.execute(issue, [RUN, FILE, 0])
    assert migrated.execute("""
        SELECT f.source_namespace, f.original_file_sha256, r.status, i.logical_record_ordinal,
               i.field_name, i.rule_code, i.rule_version, i.severity, i.affected_output, i.token_state
        FROM stg.billing_issues i
        JOIN meta.ingestion_runs r USING (source_file_id, run_id)
        JOIN meta.source_files f USING (source_file_id)
    """).fetchone() == (
        "billing-a", CHECKSUM, "pending", 5, "Tags", "tag_shape", "fixture-v1", "warning", "enrichment", "json_scalar",
    )


def test_parquet_fixture_exposes_ordered_source_fields_and_separate_lineage(migrated, tmp_path):
    file = tmp_path / "manifest-member.parquet"
    # The fixture supplies source text for periods and tags. Typed decimals keep their Parquet logical types.
    samples = {"Id": "'001'", "Tags": "'{}'"}
    projection = ", ".join(
        f'{samples.get(source, "NULL")}::{EXPECTED_DECIMALS.get(column, "VARCHAR")} AS "{source}"'
        for source, column, _ in billing_schema.BILLING_FIELDS
    )
    migrated.execute(
        f"COPY (SELECT {projection}, 7::BIGINT AS logical_csv_record_ordinal) TO ? (FORMAT PARQUET)", [str(file)]
    )
    names = ", ".join(f'"{name}"' for name in billing_schema.REFERENCE_SOURCE_FIELDS)
    path_literal = "'" + file.as_posix().replace("'", "''") + "'"
    migrated.execute(
        f"CREATE VIEW raw.v_focus_charges AS SELECT {names}, logical_csv_record_ordinal FROM read_parquet({path_literal})"
    )
    result = migrated.execute("SELECT * FROM raw.v_focus_charges")
    assert [column[0] for column in result.description] == EXPECTED_REFERENCE_FIELDS + ["logical_csv_record_ordinal"]
    assert result.fetchone()[37:] == ("001", None, None, None, None, None, "{}", 7)


def test_parquet_fixture_exposes_missing_extra_and_incompatible_fields(migrated, tmp_path):
    edge_file = tmp_path / "manifest-variant.parquet"
    # This fixture is missing optional Id and standard ServiceName, and has an incompatible amount.
    migrated.execute("""
        COPY (SELECT 'not a decimal' AS BilledCost, 42 AS UnexpectedField) TO ? (FORMAT PARQUET)
    """, [str(edge_file)])
    columns = migrated.execute("SELECT * FROM read_parquet(?)", [str(edge_file)]).description
    types = {name: str(kind) for name, kind, *_ in columns}
    assert not {"Id", "ServiceName"}.intersection(types)
    assert set(types).difference(EXPECTED_REFERENCE_FIELDS) == {"UnexpectedField"}
    projection = migrated.execute("""
        SELECT BilledCost, CAST(NULL AS VARCHAR) AS Id FROM read_parquet(?)
    """, [str(edge_file)])
    assert [column[0] for column in projection.description] == ["BilledCost", "Id"]
    assert projection.fetchone() == ("not a decimal", None)
    assert types["BilledCost"] == "VARCHAR"
    with pytest.raises(duckdb.BinderException, match="ServiceName"):
        migrated.execute("SELECT ServiceName FROM read_parquet(?)", [str(edge_file)])
    with pytest.raises(duckdb.ConversionException):
        migrated.execute("SELECT BilledCost::DECIMAL(24,13) FROM read_parquet(?)", [str(edge_file)])


def test_migration_reopens_and_preserves_existing_rows(config):
    ledger = "SELECT version, migration_name, migration_sha256, epoch_us(applied_at) FROM meta.schema_migrations"
    initialize_database(config)
    with connect_database(config) as connection:
        connection.execute("CREATE TABLE raw.existing (value INTEGER)")
        connection.execute("INSERT INTO raw.existing VALUES (42)")
        connection.execute("CREATE SCHEMA unrelated")
        connection.execute("CREATE TABLE unrelated.sentinel AS SELECT 'keep' AS marker")
        connection.execute("CREATE UNIQUE INDEX unrelated_sentinel_idx ON unrelated.sentinel (marker)")
    assert billing_schema.migrate_database(config)
    with connect_database(config) as connection:
        add_file(connection)
        add_run(connection)
        add_charge(connection, 1)
        connection.execute("CREATE INDEX billing_source_lookup ON stg.billing_charges (source_id)")
        records = connection.execute(ledger).fetchall()
    assert len(records) == 1
    assert records[0][:3] == (1, "physical_billing_schema", billing_schema._v1_checksum())
    assert not billing_schema.migrate_database(config)
    initialize_database(config)
    with connect_database(config) as connection:
        assert connection.execute("SELECT * FROM raw.existing").fetchall() == [(42,)]
        assert connection.execute("SELECT marker FROM unrelated.sentinel").fetchall() == [("keep",)]
        assert connection.execute("SELECT source_id FROM stg.billing_charges").fetchall() == [("01",)]
        assert connection.execute(ledger).fetchall() == records


def test_migration_rolls_back_late_ddl_failure(config, monkeypatch):
    initialize_database(config)
    with connect_database(config) as connection:
        connection.execute("CREATE TABLE raw.existing AS SELECT 42 AS value")
    monkeypatch.setitem(billing_schema._V1_TABLES, "stg.billing_issues", "CREATE TABLE stg.billing_issues (")
    with pytest.raises(AnalyticsError, match="Billing schema v1 migration failed"):
        billing_schema.migrate_database(config)
    with connect_database(config) as connection:
        assert connection.execute("SELECT table_schema, table_name FROM information_schema.tables").fetchall() == [
            ("raw", "existing"),
        ]
        assert connection.execute("SELECT value FROM raw.existing").fetchone() == (42,)


@pytest.mark.parametrize(("sql", "message"), [
    ("UPDATE meta.schema_migrations SET migration_sha256 = repeat('0', 64)", "checksum mismatch"),
    ("UPDATE meta.schema_migrations SET version = 2", "ledger is empty or has a version gap"),
    ("ALTER TABLE stg.billing_charges ADD COLUMN drift VARCHAR", "Incompatible or missing v1 billing table"),
    ("DROP TABLE stg.billing_issues", "Incompatible or missing v1 billing table"),
    ("ALTER TABLE meta.schema_migrations ADD COLUMN drift VARCHAR", "Incompatible migration ledger"),
    ("CREATE UNIQUE INDEX unique_source_id ON stg.billing_charges (source_id)", "Unexpected unique index"),
    ("""CREATE OR REPLACE TABLE stg.billing_issues (
            run_id UUID NOT NULL, source_file_id UUID NOT NULL, logical_record_ordinal BIGINT NOT NULL,
            field_name VARCHAR NOT NULL, rule_code VARCHAR NOT NULL, rule_version VARCHAR NOT NULL,
            severity VARCHAR NOT NULL, affected_output VARCHAR NOT NULL, token_state VARCHAR,
            PRIMARY KEY (run_id, logical_record_ordinal, field_name, rule_code, rule_version, affected_output)
        )""", "Incompatible or missing v1 billing table"),
])
def test_migration_rejects_drift(config, sql, message):
    initialize_database(config)
    assert billing_schema.migrate_database(config)
    with connect_database(config) as connection:
        connection.execute(sql)
    with pytest.raises(AnalyticsError, match=message):
        billing_schema.migrate_database(config)


def test_migration_rejects_unversioned_name_collision(config):
    initialize_database(config)
    with connect_database(config) as connection:
        connection.execute("CREATE VIEW stg.billing_charges AS SELECT 42 AS value")
    with pytest.raises(AnalyticsError, match="Unversioned billing objects"):
        billing_schema.migrate_database(config)
    with connect_database(config) as connection:
        assert connection.execute("SELECT * FROM stg.billing_charges").fetchone() == (42,)
        assert connection.execute("SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'meta'").fetchone() == (0,)


def test_migration_requires_existing_foundation(config):
    with pytest.raises(AnalyticsError, match="Run init first"):
        billing_schema.migrate_database(config)
    assert not config.path.exists()
    with connect_database(config, create=True):
        pass
    with pytest.raises(AnalyticsError, match="Missing foundation schemas"):
        billing_schema.migrate_database(config)


def test_cli_applies_migration_only_to_explicit_disposable_database(config, tmp_path):
    initialize_database(config)
    local_config = tmp_path / "fixture.toml"
    local_config.write_text(DEFAULT_CONFIG.read_text(encoding="utf-8"), encoding="utf-8")
    command = [sys.executable, "-B", "-m", "finopsflow_analytics", "migrate"]
    options = dict(
        cwd=tmp_path, env={**os.environ, "PYTHONPATH": str(PROJECT_ROOT / "src")},
        capture_output=True, text=True, check=False,
    )
    missing_config = subprocess.run(command, **options)
    assert missing_config.returncode == 2
    assert "--config" in missing_config.stderr
    command.extend(["--config", local_config.name])
    for message in ("Billing schema v1 applied", "Billing schema v1 already current"):
        result = subprocess.run(command, **options)
        assert result.returncode == 0, result.stderr
        assert message in result.stdout

    with connect_database(config, read_only=True) as connection:
        assert connection.execute("SELECT version FROM meta.schema_migrations").fetchall() == [(1,)]
