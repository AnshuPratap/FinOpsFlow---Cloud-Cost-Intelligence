import sys
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from unit_economics import UnitEconomicsInputError, calculate_unit_economics


def billing(day, cost, currency="INR", resource="R1", provider="AWS", account="A1"):
    return {
        "usage_date": day,
        "effective_cost": str(cost),
        "billing_currency": currency,
        "provider_name": provider,
        "billing_account_id": account,
        "resource_id": resource,
    }


def allocations():
    return [
        {
            "ProviderName": "AWS",
            "BillingAccountId": "A1",
            "ResourceId": "R1",
            "ApplicationId": "APP_A",
            "AllocationWeight": "0.6",
        },
        {
            "ProviderName": "AWS",
            "BillingAccountId": "A1",
            "ResourceId": "R1",
            "ApplicationId": "APP_B",
            "AllocationWeight": "0.4",
        },
    ]


def telemetry(day, app, users=10, calls=100):
    return {
        "UsageDate": day,
        "ApplicationId": app,
        "BusinessUnit": "Payments",
        "ActiveUsers": users,
        "ApiCalls": calls,
    }


class UnitEconomicsTests(unittest.TestCase):
    def test_allocates_before_dividing_and_calculates_daily_change(self):
        result = calculate_unit_economics(
            [
                billing("2026-12-04", "1000"),
                billing("2026-12-05", "1500"),
            ],
            allocations(),
            [
                telemetry("2026-12-04", "APP_A", 60, 30000),
                telemetry("2026-12-04", "APP_B", 40, 20000),
                telemetry("2026-12-05", "APP_A", 60, 30000),
                telemetry("2026-12-05", "APP_B", 40, 20000),
            ],
        )
        rows = {(r["usage_date"], r["application_id"]): r for r in result["metrics"]}
        app_a_previous = rows[("2026-12-04", "APP_A")]
        app_a_today = rows[("2026-12-05", "APP_A")]
        self.assertEqual(app_a_previous["allocated_cost"], Decimal("600.0"))
        self.assertEqual(app_a_previous["cost_per_active_user"], Decimal("10"))
        self.assertEqual(app_a_today["allocated_cost"], Decimal("900.0"))
        self.assertEqual(app_a_today["cost_per_active_user"], Decimal("15"))
        self.assertEqual(app_a_today["cost_per_api_call"], Decimal("0.03"))
        self.assertEqual(
            app_a_today["daily_cloud_cost_change_pct"], Decimal("50.0")
        )

    def test_missing_telemetry_is_unknown_not_zero(self):
        result = calculate_unit_economics(
            [billing("2026-12-05", "100")],
            [{"provider_name": "AWS", "billing_account_id": "A1",
              "resource_id": "R1", "application_id": "APP_A",
              "allocation_weight": "1"}],
            [],
        )
        row = result["metrics"][0]
        self.assertIsNone(row["active_users"])
        self.assertIsNone(row["api_calls"])
        self.assertIsNone(row["cost_per_active_user"])
        self.assertEqual(row["cost_per_active_user_status"], "missing_telemetry")
        self.assertEqual(row["cost_per_api_call_status"], "missing_telemetry")

    def test_missing_telemetry_counts_are_not_zero(self):
        result = calculate_unit_economics(
            [billing("2026-12-05", "100")],
            [{"provider_name": "AWS", "billing_account_id": "A1",
              "resource_id": "R1", "application_id": "APP_A",
              "allocation_weight": "1"}],
            [telemetry("2026-12-05", "APP_A", None, "")],
        )
        row = result["metrics"][0]
        self.assertIsNone(row["active_users"])
        self.assertIsNone(row["api_calls"])
        self.assertEqual(row["cost_per_active_user_status"], "missing_value")
        self.assertEqual(row["cost_per_api_call_status"], "missing_value")

    def test_zero_denominators_are_not_calculable(self):
        result = calculate_unit_economics(
            [billing("2026-12-05", "100")],
            [{"provider_name": "AWS", "billing_account_id": "A1",
              "resource_id": "R1", "application_id": "APP_A",
              "allocation_weight": "1"}],
            [telemetry("2026-12-05", "APP_A", 0, 0)],
        )
        row = result["metrics"][0]
        self.assertIsNone(row["cost_per_active_user"])
        self.assertIsNone(row["cost_per_api_call"])
        self.assertEqual(row["cost_per_active_user_status"], "zero_denominator")
        self.assertEqual(row["cost_per_api_call_status"], "zero_denominator")

    def test_duplicate_application_date_telemetry_is_rejected(self):
        rows = [
            telemetry("2026-12-05", "APP_A"),
            telemetry("2026-12-05", "APP_A", 12, 120),
        ]
        with self.assertRaisesRegex(UnitEconomicsInputError, "Duplicate telemetry"):
            calculate_unit_economics(
                [billing("2026-12-05", "100")], allocations(), rows
            )

    def test_currencies_are_kept_separate(self):
        direct = [{"provider_name": "AWS", "billing_account_id": "A1",
                   "resource_id": "R1", "application_id": "APP_A",
                   "allocation_weight": "1"}]
        result = calculate_unit_economics(
            [
                billing("2026-12-05", "100", "INR"),
                billing("2026-12-05", "10", "USD"),
            ],
            direct,
            [telemetry("2026-12-05", "APP_A", 10, 10)],
        )
        rows = {r["billing_currency"]: r for r in result["metrics"]}
        self.assertEqual(set(rows), {"INR", "USD"})
        self.assertEqual(rows["INR"]["allocated_cost"], Decimal("100"))
        self.assertEqual(rows["USD"]["allocated_cost"], Decimal("10"))

    def test_missing_allocation_keeps_cost_unallocated(self):
        result = calculate_unit_economics(
            [billing("2026-12-05", "123.45")],
            [],
            [telemetry("2026-12-05", "APP_A")],
        )
        self.assertEqual(result["metrics"], [])
        self.assertEqual(result["unallocated_costs"][0]["effective_cost"], Decimal("123.45"))
        self.assertEqual(result["unallocated_costs"][0]["reason"], "missing_allocation")
        self.assertEqual(result["unmatched_telemetry"][0]["reason"], "missing_allocated_cost")

    def test_allocation_weights_must_sum_to_one(self):
        rows = allocations()
        rows[1]["AllocationWeight"] = "0.3"
        with self.assertRaisesRegex(UnitEconomicsInputError, "must sum to 1"):
            calculate_unit_economics(
                [billing("2026-12-05", "100")],
                rows,
                [telemetry("2026-12-05", "APP_A")],
            )

    def test_previous_day_zero_cost_change_is_not_calculable(self):
        direct = [{"provider_name": "AWS", "billing_account_id": "A1",
                   "resource_id": "R1", "application_id": "APP_A",
                   "allocation_weight": "1"}]
        result = calculate_unit_economics(
            [
                billing("2026-12-04", "0"),
                billing("2026-12-05", "10"),
            ],
            direct,
            [
                telemetry("2026-12-04", "APP_A"),
                telemetry("2026-12-05", "APP_A"),
            ],
        )
        row = next(r for r in result["metrics"] if r["usage_date"] == "2026-12-05")
        self.assertIsNone(row["daily_cloud_cost_change_pct"])
        self.assertEqual(row["daily_cloud_cost_change_status"], "previous_day_cost_zero")


    def test_zero_effective_cost_is_not_replaced_by_positive_billed_cost(self):
        direct = [{
            "provider_name": "AWS",
            "billing_account_id": "A1",
            "resource_id": "R1",
            "application_id": "APP_A",
            "allocation_weight": "1",
        }]

        row = billing("2026-12-05", "0")
        row["billed_cost"] = Decimal("25.00")

        result = calculate_unit_economics(
            [row],
            direct,
            [telemetry("2026-12-05", "APP_A", 10, 100)],
        )

        self.assertEqual(len(result["metrics"]), 1)
        metric = result["metrics"][0]
        self.assertEqual(metric["allocated_cost"], Decimal("0"))
        self.assertEqual(metric["cost_per_active_user"], Decimal("0"))
        self.assertEqual(metric["cost_per_api_call"], Decimal("0"))

    def test_floating_point_costs_are_rejected(self):
        with self.assertRaisesRegex(UnitEconomicsInputError, "float is not accepted"):
            calculate_unit_economics(
                [billing("2026-12-05", "100") | {"effective_cost": 100.1}],
                [{"provider_name": "AWS", "billing_account_id": "A1",
                  "resource_id": "R1", "application_id": "APP_A",
                  "allocation_weight": "1"}],
                [telemetry("2026-12-05", "APP_A")],
            )
    def test_allocation_changes_between_effective_dates(self):
            rows = [
            {
                "provider_name": "AWS", "billing_account_id": "A1",
                "resource_id": "R1", "application_id": "APP_A",
                "allocation_weight": "1",
                "effective_from": "2026-12-01",
                "effective_to": "2026-12-06",
            },
            {
                "provider_name": "AWS", "billing_account_id": "A1",
                "resource_id": "R1", "application_id": "APP_B",
                "allocation_weight": "1",
                "effective_from": "2026-12-06",
                "effective_to": "2026-12-10",
            },
        ]
            result = calculate_unit_economics(
            [
                billing("2026-12-05", "100"),
                billing("2026-12-06", "200"),
            ],
            rows,
            [
                telemetry("2026-12-05", "APP_A"),
                telemetry("2026-12-06", "APP_B"),
            ],
        )
            self.assertEqual(
                [(r["application_id"], r["allocated_cost"]) for r in result["metrics"]],
                [("APP_A", Decimal("100")), ("APP_B", Decimal("200"))],
        )

    def test_effective_date_end_is_exclusive(self):
        rows = [{
            "provider_name": "AWS", "billing_account_id": "A1",
            "resource_id": "R1", "application_id": "APP_A",
            "allocation_weight": "1",
            "effective_from": "2026-12-05",
            "effective_to": "2026-12-06",
        }]
        result = calculate_unit_economics(
            [
                billing("2026-12-05", "100"),
                billing("2026-12-06", "200"),
            ],
            rows,
            [
                telemetry("2026-12-05", "APP_A"),
                telemetry("2026-12-06", "APP_A"),
            ],
        )
        self.assertEqual(len(result["metrics"]), 1)

        self.assertEqual(
            result["metrics"][0]["usage_date"],
            "2026-12-05",
        )

        self.assertEqual(len(result["unallocated_costs"]),
            1,
        )

        self.assertEqual(result["unallocated_costs"][0]["effective_cost"],
            Decimal("200"),
        )

    def test_date_gap_keeps_cost_unallocated(self):
        rows = [
            {
                "provider_name": "AWS", "billing_account_id": "A1",
                "resource_id": "R1", "application_id": "APP_A",
                "allocation_weight": "1",
                "effective_from": "2026-12-01",
                "effective_to": "2026-12-04",
            },
            {
                "provider_name": "AWS", "billing_account_id": "A1",
                "resource_id": "R1", "application_id": "APP_B",
                "allocation_weight": "1",
                "effective_from": "2026-12-06",
                "effective_to": "2026-12-10",
            },
        ]
        result = calculate_unit_economics(
            [billing("2026-12-05", "150")],
            rows,
            [],
        )
        self.assertEqual(result["metrics"], [])
        self.assertEqual(len(result["unallocated_costs"]), 1)
        self.assertEqual(
            result["unallocated_costs"][0]["reason"],
            "missing_allocation",
        )

    def test_overlapping_allocation_periods_are_rejected(self):
        rows = [
            {
                "provider_name": "AWS", "billing_account_id": "A1",
                "resource_id": "R1", "application_id": "APP_A",
                "allocation_weight": "1",
                "effective_from": "2026-12-01",
                "effective_to": "2026-12-07",
            },
            {
                "provider_name": "AWS", "billing_account_id": "A1",
                "resource_id": "R1", "application_id": "APP_B",
                "allocation_weight": "1",
                "effective_from": "2026-12-06",
                "effective_to": "2026-12-10",
            },
        ]
        with self.assertRaisesRegex(
            UnitEconomicsInputError, "Overlapping allocation effective dates"
        ):
            calculate_unit_economics(
                [billing("2026-12-06", "100")],
                rows,
                [],
            )

if __name__ == "__main__":
    unittest.main()