import sys
import tempfile
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from billing_adapter import load_billing_snapshot
from unit_economics import calculate_unit_economics


class BillingAdapterTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.temp_dir = tempfile.TemporaryDirectory()
        cls.database = Path(cls.temp_dir.name) / "test_billing.duckdb"

        connection = duckdb.connect(str(cls.database))

        connection.execute("""
            CREATE TABLE billing_data (
                source_file_id VARCHAR,
                logical_record_ordinal INTEGER,
                run_id VARCHAR,
                usage_date DATE,
                provider_name VARCHAR,
                billing_account_id VARCHAR,
                resource_id VARCHAR,
                service_name VARCHAR,
                service_category VARCHAR,
                region_id VARCHAR,
                charge_category VARCHAR,
                billing_currency VARCHAR,
                effective_cost DECIMAL(18, 6),
                billed_cost DECIMAL(18, 6),
                eligibility_status VARCHAR,
                eligibility_reason VARCHAR
            )
        """)

        records = []

        # Four allocated billing groups.
        groups = [
            (date(2026, 12, 1), "USD", "APP-USD-1", "R1", Decimal("80")),
            (date(2026, 12, 2), "USD", "APP-USD-2", "R2", Decimal("120")),
            (date(2026, 12, 1), "EUR", "APP-EUR-1", "R3", Decimal("35")),
            (date(2026, 12, 2), "EUR", "APP-EUR-2", "R4", Decimal("45")),
        ]

        for index, (usage_date, currency, app_id, resource, cost) in enumerate(groups):
            records.append((
                "source-1", index + 1, "run-1", usage_date,
                "AWS", "ACCOUNT-1", resource,
                "Compute", "Compute", "region-1", "Usage",
                currency, cost, cost, "ready", None,
            ))

            # A second zero-cost resource for the same group.
            records.append((
                "source-1", index + 5, "run-1", usage_date,
                "AWS", "ACCOUNT-1", f"{resource}-ZERO",
                "Compute", "Compute", "region-1", "Usage",
                currency, Decimal("0"), Decimal("0"), "ready", None,
            ))

        # One ready record without an allocation.
        records.append((
            "source-1", 9, "run-1", date(2026, 12, 1),
            "AWS", "ACCOUNT-1", "UNALLOCATED",
            "Compute", "Compute", "region-1", "Usage",
            "USD", Decimal("10"), Decimal("10"), "ready", None,
        ))

        # Five rejected records.
        rejected = [
            ("cost_unavailable", "effective_cost_unavailable"),
            ("currency_missing", "billing_currency_missing"),
            ("date_unresolved", "reporting_date_unresolved"),
            ("policy_excluded", "fixture_policy_excluded"),
            (
                "date_unresolved",
                "reporting_date_unresolved;billing_currency_missing;"
                "effective_cost_unavailable",
            ),
        ]

        for index, (status, reason) in enumerate(rejected, start=10):
            records.append((
                "source-1", index, "run-1", None,
                "AWS", "ACCOUNT-1", f"REJECTED-{index}",
                "Compute", "Compute", "region-1", "Usage",
                None, None, None, status, reason,
            ))

        connection.executemany(
            """
            INSERT INTO billing_data VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            records,
        )

        connection.execute("""
            CREATE SCHEMA mart
        """)

        connection.execute("""
            CREATE VIEW mart.unit_economics_billing_input AS
            SELECT * FROM billing_data
        """)

        connection.close()

        cls.snapshot = load_billing_snapshot(cls.database)

        cls.allocations = []
        cls.telemetry = []

        for usage_date, currency, app_id, resource, cost in groups:
            for resource_id in (resource, f"{resource}-ZERO"):
                cls.allocations.append({
                    "provider_name": "AWS",
                    "billing_account_id": "ACCOUNT-1",
                    "resource_id": resource_id,
                    "application_id": app_id,
                    "allocation_weight": Decimal("1"),
                })

            cls.telemetry.append({
                "usage_date": usage_date,
                "application_id": app_id,
                "active_users": 10,
                "api_calls": 100,
                "business_unit": "Engineering",
            })

        # Telemetry that has no matching billing allocation.
        cls.telemetry.append({
            "usage_date": date(2026, 12, 3),
            "application_id": "APP-NO-BILLING",
            "active_users": 5,
            "api_calls": 50,
            "business_unit": "Engineering",
        })

    @classmethod
    def tearDownClass(cls):
        cls.temp_dir.cleanup()

    def test_eligible_and_rejected_record_counts(self):
        self.assertEqual(len(self.snapshot["billing_rows"]), 9)
        self.assertEqual(len(self.snapshot["rejected_rows"]), 5)

    def test_eligibility_status_counts(self):
        statuses = {}

        for row in self.snapshot["rejected_rows"]:
            status = row["eligibility_status"]
            statuses[status] = statuses.get(status, 0) + 1

        self.assertEqual(
            statuses,
            {
                "cost_unavailable": 1,
                "currency_missing": 1,
                "date_unresolved": 2,
                "policy_excluded": 1,
            },
        )

    def test_lineage_is_preserved(self):
        for row in (
            self.snapshot["billing_rows"]
            + self.snapshot["rejected_rows"]
        ):
            self.assertIsNotNone(row["source_file_id"])
            self.assertIsNotNone(row["logical_record_ordinal"])

    def test_ready_records_have_exact_costs_and_dates(self):
        for row in self.snapshot["billing_rows"]:
            self.assertIsInstance(row["effective_cost"], Decimal)
            self.assertIsInstance(row["usage_date"], date)

    def test_rejected_reasons_are_preserved(self):
        rows = self.snapshot["rejected_rows"]

        combined_reason = next(
            row["eligibility_reason"]
            for row in rows
            if ";" in row["eligibility_reason"]
        )

        self.assertIn("reporting_date_unresolved", combined_reason)
        self.assertIn("billing_currency_missing", combined_reason)
        self.assertIn("effective_cost_unavailable", combined_reason)

    def test_end_to_end_unit_economics_calculation(self):
        result = calculate_unit_economics(
            self.snapshot["billing_rows"],
            self.allocations,
            self.telemetry,
        )

        self.assertEqual(len(result["metrics"]), 4)
        self.assertEqual(len(result["unallocated_costs"]), 1)
        self.assertEqual(len(result["unmatched_telemetry"]), 1)

        metrics = {
            (row["usage_date"], row["billing_currency"]): row
            for row in result["metrics"]
        }

        expected = {
            ("2026-12-01", "USD"): Decimal("80"),
            ("2026-12-02", "USD"): Decimal("120"),
            ("2026-12-01", "EUR"): Decimal("35"),
            ("2026-12-02", "EUR"): Decimal("45"),
        }

        for key, expected_cost in expected.items():
            self.assertEqual(
                metrics[key]["allocated_cost"],
                expected_cost,
            )


if __name__ == "__main__":
    unittest.main()