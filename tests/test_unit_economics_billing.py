"""Acceptance checks for the portable charge-grain billing interface."""

from contextlib import closing
from datetime import date
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
import shutil
import subprocess
import sys
from uuid import uuid4

import duckdb
import pytest

from finopsflow_analytics.ue_synthetic_fixture import build_snapshot
from finopsflow_analytics.unit_economics_billing import install_billing_input_view


VIEW = "mart.unit_economics_billing_input"
SQL_EXAMPLES = (Path(__file__).resolve().parents[1] / "documentation" / "integration"
                / "unit_economics_preview" / "query_examples.sql")
D = Decimal
EXPECTED_SCHEMA = """
source_file_id UUID
logical_record_ordinal BIGINT
run_id UUID
usage_date DATE
billing_period_start_utc TIMESTAMP WITH TIME ZONE
billing_period_end_utc TIMESTAMP WITH TIME ZONE
charge_period_start_local TIMESTAMP
charge_period_start_utc TIMESTAMP WITH TIME ZONE
charge_period_start_raw VARCHAR
provider_name VARCHAR
billing_account_id VARCHAR
resource_id VARCHAR
service_name VARCHAR
service_category VARCHAR
region_id VARCHAR
charge_category VARCHAR
billing_currency VARCHAR
effective_cost DECIMAL(24,13)
billed_cost DECIMAL(24,13)
consumed_quantity DECIMAL(35,17)
consumed_unit VARCHAR
pricing_quantity DECIMAL(24,13)
pricing_unit VARCHAR
eligibility_status VARCHAR
eligibility_reason VARCHAR
"""


@pytest.fixture(scope="module")
def snapshot(tmp_path_factory):
    return build_snapshot(tmp_path_factory.mktemp("ue"))


def _rows(path, sql):
    with closing(duckdb.connect(str(path), read_only=True, config={"threads": 1, "memory_limit": "256MB"})) as con:
        return con.execute(sql).fetchall()


def test_v1_population_and_lineage(snapshot):
    assert _rows(snapshot, "SELECT version FROM meta.schema_migrations") == [(1,)]
    assert _rows(snapshot, "SELECT schema_name FROM information_schema.schemata WHERE schema_name IN "
                 "('meta', 'raw', 'stg', 'int', 'mart') ORDER BY 1") == [
        (name,) for name in ("int", "mart", "meta", "raw", "stg")
    ]
    assert _rows(snapshot, "SELECT status FROM meta.ingestion_runs") == [("succeeded",)]
    assert _rows(snapshot, f"""
        SELECT count(*), count(DISTINCT (v.source_file_id, v.logical_record_ordinal)),
               count(r.run_id), count(f.source_file_id)
        FROM {VIEW} AS v
        LEFT JOIN meta.ingestion_runs AS r
          ON v.source_file_id = r.source_file_id AND v.run_id = r.run_id AND r.status = 'succeeded'
        LEFT JOIN meta.source_files AS f ON v.source_file_id = f.source_file_id
    """) == [(14, 14, 14, 14)]
    assert _rows(snapshot, "SELECT count(*) FROM stg.billing_charges") == [(14,)]


def test_exact_view_schema(snapshot):
    assert [f"{row[0]} {row[1]}" for row in _rows(snapshot, f"DESCRIBE {VIEW}")] == EXPECTED_SCHEMA.strip().splitlines()


def test_independent_exact_financial_totals(snapshot):
    assert _rows(snapshot, f"""
        SELECT billing_currency, count(*), count(effective_cost), count(billed_cost),
               sum(effective_cost), sum(billed_cost)
        FROM {VIEW} GROUP BY 1 ORDER BY 1 NULLS LAST
    """) == [
        ("EUR", 4, 4, 4, D("80"), D("83")),
        ("USD", 8, 7, 8, D("215"), D("238.5")),
        (None, 2, 1, 1, D("0"), D("0")),
    ]
    assert _rows(snapshot, f"""
        SELECT logical_record_ordinal, billing_currency, effective_cost, billed_cost
        FROM {VIEW} WHERE logical_record_ordinal IN (2, 3, 6, 7, 14) ORDER BY 1
    """) == [
        (2, "USD", D("-20"), D("-20")), (3, "USD", D("0"), D("0")),
        (6, "USD", None, D("7")), (7, None, D("0"), D("0")), (14, None, None, None),
    ]


def test_published_sql_examples_reconcile_the_synthetic_snapshot(snapshot, tmp_path):
    before = sha256(snapshot.read_bytes()).digest()
    with closing(duckdb.connect(str(snapshot), read_only=True, config={
        "threads": 1,
        "memory_limit": "256MB",
        "max_temp_directory_size": "2GB",
        "temp_directory": str(tmp_path / "spill"),
    })) as con:
        statements = con.extract_statements(SQL_EXAMPLES.read_text(encoding="utf-8"))
        assert len(statements) == 4
        eligible, all_currency, eligibility, daily = (
            con.execute(statement).fetchall() for statement in statements
        )
        daily_types = [str(column[1]) for column in con.description]

    assert [row[1] for row in eligible] == [1, 2, 3, 4, 5, 10, 11, 12, 13]
    assert len({row[0] for row in eligible}) == 1
    assert all_currency == [
        ("EUR", 4, 4, D("80"), D("83")),
        ("USD", 8, 7, D("215"), D("238.5")),
        (None, 2, 1, D("0"), D("0")),
    ]
    assert sum(row[2] for row in eligibility) == 14
    assert [row[2] for row in eligibility if row[0] == "ready"] == [9]
    assert daily == [
        (date(2026, 12, 1), "Example Cloud EU", "demo-eu", "Object Storage", "EUR", 2, D("35"), D("37")),
        (date(2026, 12, 1), "Example Cloud US", "demo-us", "Compute", "USD", 3, D("80"), D("90")),
        (date(2026, 12, 2), "Example Cloud EU", "demo-eu", "Object Storage", "EUR", 2, D("45"), D("46")),
        (date(2026, 12, 2), "Example Cloud US", "demo-us", "Compute", "USD", 2, D("130"), D("135")),
    ]
    assert daily_types[-2:] == ["DECIMAL(38,13)", "DECIMAL(38,13)"]
    assert sha256(snapshot.read_bytes()).digest() == before
    assert not snapshot.with_suffix(".duckdb.wal").exists()


def test_published_daily_cost_preserves_missing_and_zero_billed_totals(snapshot, tmp_path):
    copied = shutil.copyfile(snapshot, tmp_path / "billed_cost.duckdb")
    config = {
        "threads": 1,
        "memory_limit": "256MB",
        "max_temp_directory_size": "2GB",
        "temp_directory": str(tmp_path / "spill"),
    }
    with closing(duckdb.connect(str(copied), config=config)) as con:
        con.execute("""
            UPDATE stg.billing_charges
            SET billed_cost = CASE WHEN logical_record_ordinal IN (1, 2, 3) THEN NULL ELSE 0 END
            WHERE logical_record_ordinal BETWEEN 1 AND 5
        """)

    with closing(duckdb.connect(str(copied), read_only=True, config=config)) as con:
        *_, daily_cost = con.extract_statements(SQL_EXAMPLES.read_text(encoding="utf-8"))
        daily = con.execute(daily_cost).fetchall()

    assert [(row[0], row[4], *row[5:]) for row in daily] == [
        (date(2026, 12, 1), "EUR", 2, D("35"), D("37")),
        (date(2026, 12, 1), "USD", 3, D("80"), None),
        (date(2026, 12, 2), "EUR", 2, D("45"), D("46")),
        (date(2026, 12, 2), "USD", 2, D("130"), D("0")),
    ]


def test_positive_bill_preserves_zero_effective_cost_and_excludes_missing_cost(snapshot, tmp_path):
    copied = shutil.copyfile(snapshot, tmp_path / "zero_effective.duckdb")
    config = {
        "threads": 1,
        "memory_limit": "256MB",
        "max_temp_directory_size": "2GB",
        "temp_directory": str(tmp_path / "spill"),
    }
    day = date(2026, 12, 3)
    with closing(duckdb.connect(str(copied), config=config)) as con:
        # Isolate the observed zero and the missing cost in the same reporting group.
        con.execute("""
            UPDATE "int".ue_fixture_date_policy SET usage_date = ?
            WHERE logical_record_ordinal IN (3, 6)
        """, [day])
        con.execute("UPDATE stg.billing_charges SET billed_cost = 25 WHERE logical_record_ordinal = 3")
        source_id = con.execute(
            "SELECT source_file_id FROM stg.billing_charges WHERE logical_record_ordinal = 3"
        ).fetchone()[0]

    with closing(duckdb.connect(str(copied), read_only=True, config=config)) as con:
        assert con.execute(f"""
            SELECT logical_record_ordinal, effective_cost, billed_cost, eligibility_status
            FROM {VIEW} WHERE usage_date = ? ORDER BY logical_record_ordinal
        """, [day]).fetchall() == [
            (3, D("0"), D("25"), "ready"),
            (6, None, D("7"), "cost_unavailable"),
        ]
        eligible, _, _, daily = con.extract_statements(SQL_EXAMPLES.read_text(encoding="utf-8"))
        assert [row for row in con.execute(eligible).fetchall() if row[2] == day] == [
            (source_id, 3, day, "Example Cloud US", "demo-us", "cpu", "USD", D("0")),
        ]
        assert [row for row in con.execute(daily).fetchall() if row[0] == day] == [
            (day, "Example Cloud US", "demo-us", "Compute", "USD", 1, D("0"), D("25")),
        ]
        monthly = SQL_EXAMPLES.with_name("monthly_cost_trends.sql").read_text(encoding="utf-8")
        window = {"date_start": day, "date_end_exclusive": date(2026, 12, 4)}
        assert con.execute(monthly, window).fetchall() == [
            (date(2026, 12, 1), date(2027, 1, 1), "Example Cloud US", "USD", 1, D("0"), D("25"), True),
        ]


def test_monthly_cost_trends_respect_billing_scope_and_calendar_boundaries(snapshot, tmp_path):
    copied = shutil.copyfile(snapshot, tmp_path / "monthly.duckdb")
    config = {
        "threads": 1,
        "memory_limit": "256MB",
        "max_temp_directory_size": "2GB",
        "temp_directory": str(tmp_path / "spill"),
    }
    with closing(duckdb.connect(str(copied), config=config)) as con:
        con.execute("""
            UPDATE "int".ue_fixture_date_policy
            SET usage_date = CASE WHEN logical_record_ordinal <= 3
                                  THEN DATE '2026-12-31' ELSE DATE '2027-01-01' END
            WHERE logical_record_ordinal BETWEEN 1 AND 5
        """)
        con.execute("""
            UPDATE stg.billing_charges SET billed_cost = NULL
            WHERE logical_record_ordinal IN (4, 5)
        """)

    query = SQL_EXAMPLES.with_name("monthly_cost_trends.sql").read_text(encoding="utf-8")
    dec, jan, feb = date(2026, 12, 1), date(2027, 1, 1), date(2027, 2, 1)
    december = [
        (dec, jan, "Example Cloud EU", "EUR", 4, D("80"), D("83"), False),
        (dec, jan, "Example Cloud US", "USD", 3, D("80"), D("90"), False),
    ]
    original = sha256(copied.read_bytes()).digest()
    with closing(duckdb.connect(str(copied), read_only=True, config=config)) as con:
        window = {"date_start": dec, "date_end_exclusive": jan}
        assert con.execute(query, window).fetchall() == december
        assert [str(column[1]) for column in con.description] == [
            "DATE", "DATE", "VARCHAR", "VARCHAR", "BIGINT",
            "DECIMAL(38,13)", "DECIMAL(38,13)", "BOOLEAN",
        ]
        assert con.execute(query, dict(window, date_end_exclusive=date(2027, 1, 2))).fetchall() == [
            *december,
            (jan, feb, "Example Cloud US", "USD", 2, D("130"), None, True),
        ]
        assert con.execute(query, {
            "date_start": date(2027, 1, 2), "date_end_exclusive": feb,
        }).fetchall() == []

    assert sha256(copied.read_bytes()).digest() == original
    assert not copied.with_suffix(".duckdb.wal").exists()


def test_policy_attribution_and_multiple_issues(snapshot):
    assert _rows(snapshot, f"""
        SELECT eligibility_status, list(logical_record_ordinal ORDER BY logical_record_ordinal)
        FROM {VIEW} GROUP BY 1 ORDER BY 1
    """) == [
        ("cost_unavailable", [6]), ("currency_missing", [7]), ("date_unresolved", [8, 14]),
        ("policy_excluded", [9]), ("ready", [1, 2, 3, 4, 5, 10, 11, 12, 13]),
    ]
    assert _rows(snapshot, f"""
        SELECT usage_date, charge_period_start_raw, charge_period_start_local,
               charge_period_start_utc, billing_period_start_utc, billing_period_end_utc,
               eligibility_reason FROM {VIEW} WHERE logical_record_ordinal = 14
    """) == [(None, "2026-12-01 23:59:59", None, None, None, None,
             "reporting_date_unresolved;billing_currency_missing;effective_cost_unavailable")]
    assert _rows(snapshot, f"""
        SELECT usage_date, provider_name, billing_account_id, resource_id, service_name,
               service_category, region_id, charge_category, consumed_quantity, consumed_unit,
               pricing_quantity, pricing_unit FROM {VIEW} WHERE logical_record_ordinal = 10
    """) == [(date(2026, 12, 1), "Example Cloud EU", "demo-eu", "storage", "Object Storage",
             "Storage", "demo-eur", "Usage", D("1.00000000000000001"), "GB", D("1.25"), "GB")]


def test_read_only_separate_process_and_regeneration(snapshot, tmp_path):
    generated = build_snapshot(tmp_path)
    assert generated.parent.parent == tmp_path.resolve()
    assert generated != snapshot and not generated.with_suffix(".duckdb.wal").exists()
    logical = f"SELECT * EXCLUDE (run_id, source_file_id) FROM {VIEW} ORDER BY logical_record_ordinal"
    assert _rows(generated, logical) == _rows(snapshot, logical)
    script = f"""
import sys
import duckdb
with duckdb.connect(sys.argv[1], read_only=True, config={{'threads': 1, 'memory_limit': '256MB'}}) as con:
    assert con.execute('SELECT count(*) FROM {VIEW}').fetchone() == (14,)
    try:
        con.execute('DELETE FROM stg.billing_charges')
    except duckdb.Error:
        pass
    else:
        raise AssertionError('read-only database accepted a write')
"""
    subprocess.run([sys.executable, "-I", "-c", script, str(generated)], check=True)
    with pytest.raises(FileNotFoundError):
        build_snapshot(Path(tmp_path / "absent-parent"))


def test_policy_invalid_and_default(snapshot, tmp_path):
    copied = shutil.copyfile(snapshot, tmp_path / "policy.duckdb")
    with closing(duckdb.connect(str(copied), config={"threads": 1, "memory_limit": "256MB"})) as con:
        key = con.execute(f"SELECT source_file_id FROM {VIEW} WHERE logical_record_ordinal = 1").fetchone()[0]
        entry = (key, 1, date(2026, 12, 1), False)
        with pytest.raises(duckdb.ConstraintException):
            install_billing_input_view(con, fixture_policy=[entry, entry])
        with pytest.raises(ValueError, match="cover every billing key"):
            install_billing_input_view(con, fixture_policy=[entry])
        assert con.execute(f"SELECT count(*) FROM {VIEW} WHERE eligibility_status = 'ready'").fetchone() == (9,)
        install_billing_input_view(con)
        assert con.execute(f"SELECT count(*) FROM {VIEW} WHERE usage_date IS NULL "
                           "AND eligibility_status = 'date_unresolved'").fetchone() == (14,)


def test_billing_lineage_is_scoped_to_source_when_ordinals_repeat(snapshot, tmp_path):
    copied = shutil.copyfile(snapshot, tmp_path / "two_sources.duckdb")
    second_source, second_run = uuid4(), uuid4()
    second_date = date(2026, 12, 3)
    credit = D("-0.0000000000001")
    config = {
        "threads": 1,
        "memory_limit": "256MB",
        "max_temp_directory_size": "2GB",
        "temp_directory": str(tmp_path / "spill"),
    }

    with closing(duckdb.connect(str(copied), config=config)) as con:
        first_source, first_run = con.execute(f"""
            SELECT source_file_id, run_id FROM {VIEW} WHERE logical_record_ordinal = 1
        """).fetchone()
        policy = con.execute('SELECT * FROM "int".ue_fixture_date_policy').fetchall()
        con.execute("""
            INSERT INTO meta.source_files
                (source_file_id, source_namespace, original_file_sha256, source_locator, source_schema_version)
            VALUES (?, 'second-synthetic-source', ?, 'second.parquet', '1')
        """, [second_source, sha256(b"second synthetic source").hexdigest()])
        con.execute("""
            INSERT INTO meta.ingestion_runs (run_id, source_file_id, finished_at, status)
            VALUES (?, ?, current_timestamp, 'succeeded')
        """, [second_run, second_source])
        con.execute("""
            INSERT INTO stg.billing_charges
            SELECT * REPLACE (?::UUID AS source_file_id, ?::UUID AS run_id,
                              ?::DECIMAL(24,13) AS effective_cost, 'Credit' AS charge_category)
            FROM stg.billing_charges
            WHERE source_file_id = ? AND logical_record_ordinal = 1
        """, [second_source, second_run, credit, first_source])

        policy.append((second_source, 1, second_date, False))
        install_billing_input_view(con, fixture_policy=policy)

    assert _rows(copied, f"""
        SELECT source_file_id, logical_record_ordinal, run_id, usage_date, billing_currency, effective_cost
        FROM {VIEW}
        WHERE logical_record_ordinal = 1 AND eligibility_status = 'ready'
        ORDER BY usage_date
    """) == [
        (first_source, 1, first_run, date(2026, 12, 1), "USD", D("100")),
        (second_source, 1, second_run, second_date, "USD", credit),
    ]

    with closing(duckdb.connect(str(copied), config=config)) as con:
        con.execute("""
            UPDATE stg.billing_charges SET run_id = ?
            WHERE source_file_id = ? AND logical_record_ordinal = 1
        """, [first_run, second_source])
        with pytest.raises(ValueError, match="invalid succeeded-run lineage"):
            install_billing_input_view(con, fixture_policy=policy)


@pytest.mark.parametrize("defect", ["orphan_source", "orphan_run", "non_succeeded_run"])
def test_install_rejects_defective_lineage(snapshot, tmp_path, defect):
    copied = shutil.copyfile(snapshot, tmp_path / "lineage.duckdb")
    with closing(duckdb.connect(str(copied), config={"threads": 1, "memory_limit": "256MB"})) as con:
        if defect == "non_succeeded_run":
            con.execute("UPDATE meta.ingestion_runs SET status = 'failed'")
        else:
            column = {"orphan_source": "source_file_id", "orphan_run": "run_id"}[defect]
            con.execute(f"UPDATE stg.billing_charges SET {column} = ? WHERE logical_record_ordinal = 1", [uuid4()])
        with pytest.raises(ValueError, match="invalid succeeded-run lineage"):
            install_billing_input_view(con)
