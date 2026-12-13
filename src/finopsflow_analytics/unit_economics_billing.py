"""Charge-grain analytical projection over canonical v1 billing staging."""

from collections.abc import Iterable
from datetime import date
from uuid import UUID

import duckdb


_POLICY = '"int".ue_fixture_date_policy'
_LINEAGE_DEFECT = """
    SELECT 1 FROM stg.billing_charges AS c
    LEFT JOIN meta.source_files AS f ON f.source_file_id = c.source_file_id
    LEFT JOIN meta.ingestion_runs AS r
      ON r.source_file_id = c.source_file_id AND r.run_id = c.run_id
    WHERE f.source_file_id IS NULL OR r.status IS DISTINCT FROM 'succeeded'
    LIMIT 1
"""


def install_billing_input_view(
    connection: duckdb.DuckDBPyConnection,
    *,
    fixture_policy: Iterable[tuple[UUID, int, date | None, bool]] | None = None,
) -> None:
    """Validate current lineage and install the view in its own transaction.

    Fixture policy entries must cover staging exactly once. A NULL policy date
    expresses unresolved attribution. Omitting the policy leaves all dates unresolved.
    """
    connection.execute("BEGIN TRANSACTION")
    try:
        if connection.execute(_LINEAGE_DEFECT).fetchone():
            raise ValueError("Billing staging has a missing source or invalid succeeded-run lineage")

        policy = """SELECT NULL::UUID AS source_file_id, NULL::BIGINT AS logical_record_ordinal,
                           NULL::DATE AS usage_date, false AS excluded WHERE false"""
        if fixture_policy is not None:
            connection.execute(f"""
                CREATE OR REPLACE TABLE {_POLICY} (
                    source_file_id UUID, logical_record_ordinal BIGINT, usage_date DATE,
                    excluded BOOLEAN NOT NULL,
                    PRIMARY KEY (source_file_id, logical_record_ordinal)
                )
            """)
            for entry in fixture_policy:
                connection.execute(f"INSERT INTO {_POLICY} VALUES (?, ?, ?, ?)", entry)
            if connection.execute(f"""
                SELECT 1 FROM stg.billing_charges AS c
                FULL JOIN {_POLICY} AS p USING (source_file_id, logical_record_ordinal)
                WHERE c.source_file_id IS NULL OR p.source_file_id IS NULL LIMIT 1
            """).fetchone():
                raise ValueError("Fixture date policy must cover every billing key exactly once")
            policy = f"SELECT * FROM {_POLICY}"

        connection.execute(f"""
            CREATE OR REPLACE VIEW mart.unit_economics_billing_input AS
            WITH policy AS ({policy}),
            assessed AS (
                SELECT c.*, p.usage_date,
                       p.excluded IS TRUE AS excluded,
                       p.usage_date IS NULL AS no_date,
                       c.billing_currency IS NULL OR
                           regexp_full_match(c.billing_currency, '[[:space:]]*') AS no_currency,
                       c.effective_cost IS NULL AS no_cost
                FROM stg.billing_charges AS c
                LEFT JOIN policy AS p USING (source_file_id, logical_record_ordinal)
            )
            SELECT source_file_id, logical_record_ordinal, run_id, usage_date,
                   billing_period_start_utc, billing_period_end_utc,
                   charge_period_start_local, charge_period_start_utc, charge_period_start_raw,
                   provider_name, billing_account_id, resource_id, service_name,
                   service_category, region_id, charge_category, billing_currency,
                   effective_cost, billed_cost, consumed_quantity, consumed_unit,
                   pricing_quantity, pricing_unit,
                   CASE WHEN excluded THEN 'policy_excluded'
                        WHEN no_date THEN 'date_unresolved'
                        WHEN no_currency THEN 'currency_missing'
                        WHEN no_cost THEN 'cost_unavailable'
                        ELSE 'ready' END AS eligibility_status,
                   NULLIF(concat_ws(';',
                       CASE WHEN excluded THEN 'fixture_policy_excluded' END,
                       CASE WHEN no_date THEN 'reporting_date_unresolved' END,
                       CASE WHEN no_currency THEN 'billing_currency_missing' END,
                       CASE WHEN no_cost THEN 'effective_cost_unavailable' END
                   ), '') AS eligibility_reason
            FROM assessed
        """)
    except Exception:
        connection.execute("ROLLBACK")
        raise
    connection.execute("COMMIT")
