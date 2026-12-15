"""DuckDB adapter for FinOpsFlow Unit Economics.

Reads billing records from the Analytics Engineering billing interface.
Keeps eligible and rejected records separate and preserves source lineage.
"""

from contextlib import closing
from pathlib import Path
from typing import Any

import duckdb


BILLING_VIEW = "mart.unit_economics_billing_input"

BILLING_COLUMNS = (
    "source_file_id",
    "logical_record_ordinal",
    "run_id",
    "usage_date",
    "provider_name",
    "billing_account_id",
    "resource_id",
    "service_name",
    "service_category",
    "region_id",
    "charge_category",
    "billing_currency",
    "effective_cost",
    "billed_cost",
    "eligibility_status",
    "eligibility_reason",
)


def load_billing_snapshot(database: str | Path) -> dict[str, list[dict[str, Any]]]:
    """Load eligible and rejected billing records from a DuckDB snapshot.

    Eligible records are returned in billing_rows.
    Non-ready records are returned separately in rejected_rows.

    Monetary values remain Decimal and dates retain their native types.
    Source lineage is preserved in both result collections.
    """

    query = f"""
        SELECT {", ".join(BILLING_COLUMNS)}
        FROM {BILLING_VIEW}
        ORDER BY source_file_id, logical_record_ordinal
    """

    config = {
        "threads": 1,
        "memory_limit": "256MB",
        "max_temp_directory_size": "2GB",
        "autoinstall_known_extensions": False,
        "autoload_known_extensions": False,
    }

    with closing(
        duckdb.connect(
            str(database),
            read_only=True,
            config=config,
        )
    ) as connection:

        cursor = connection.execute(query)
        columns = [column[0] for column in cursor.description]

        records = [
            dict(zip(columns, row, strict=True))
            for row in cursor.fetchall()
        ]

    billing_rows = [
        row for row in records
        if row["eligibility_status"] == "ready"
    ]

    rejected_rows = [
        row for row in records
        if row["eligibility_status"] != "ready"
    ]

    return {
        "billing_rows": billing_rows,
        "rejected_rows": rejected_rows,
    }