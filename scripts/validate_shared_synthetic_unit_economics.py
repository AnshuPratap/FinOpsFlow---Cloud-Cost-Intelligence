
from collections import defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path
import hashlib
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from billing_adapter import load_billing_snapshot
from unit_economics import calculate_unit_economics


DATABASE = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(
    r"C:\Users\DELL\Documents\GitHub\FinOpsFlow"
    r"\integration\finopsflow-ue-synthetic.duckdb"
)

REPORT = ROOT / "reports/shared_synthetic_unit_economics_validation.md"


def sha256(path):
    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def main():
    if not DATABASE.is_file():
        raise FileNotFoundError(DATABASE)

    checks = []

    def check(name, passed, detail):
        checks.append((name, bool(passed), str(detail)))
        print(f"[{'PASS' if passed else 'FAIL'}] {name}: {detail}")

    before_hash = sha256(DATABASE)

    # 1. Load shared synthetic billing records.
    snapshot = load_billing_snapshot(DATABASE)
    billing = snapshot["billing_rows"]

    check(
        "Eligible billing records",
        len(billing) == 9,
        f"Found {len(billing)}; expected 9",
    )

    check(
        "Rejected billing records",
        len(snapshot["rejected_rows"]) == 5,
        f"Found {len(snapshot['rejected_rows'])}; expected 5",
    )

    # 2. Synthetic allocation mappings.
    allocations = [
        {
            "provider_name": "Example Cloud US",
            "billing_account_id": "demo-us",
            "resource_id": "cpu",
            "application_id": "APP-US",
            "allocation_weight": Decimal("1"),
        },
        {
            "provider_name": "Example Cloud EU",
            "billing_account_id": "demo-eu",
            "resource_id": "storage",
            "application_id": "APP-EU",
            "allocation_weight": Decimal("1"),
        },
    ]

    # 3. Synthetic telemetry.
    telemetry = []

    for day in (date(2026, 12, 1), date(2026, 12, 2)):
        for app in ("APP-US", "APP-EU"):
            telemetry.append({
                "usage_date": day,
                "application_id": app,
                "active_users": 10,
                "api_calls": 100,
                "business_unit": "Synthetic Test",
            })

    telemetry.append({
        "usage_date": date(2026, 12, 3),
        "application_id": "APP-NO-BILLING",
        "active_users": 5,
        "api_calls": 50,
        "business_unit": "Synthetic Test",
    })

    # 4. Run adapter output through Unit Economics calculator.
    result = calculate_unit_economics(
        billing,
        allocations,
        telemetry,
    )

    metrics = {
        (
            row["usage_date"],
            row["application_id"],
            row["billing_currency"],
        ): row
        for row in result["metrics"]
    }

    check(
        "Unit Economics metric count",
        len(metrics) == 4,
        f"Found {len(metrics)}; expected 4",
    )

    check(
        "Unallocated cost count",
        len(result["unallocated_costs"]) == 1,
        f"Found {len(result['unallocated_costs'])}; expected 1",
    )

    check(
        "Unmatched telemetry count",
        len(result["unmatched_telemetry"]) == 1,
        f"Found {len(result['unmatched_telemetry'])}; expected 1",
    )

    # 5. Validate allocated cost and unit-cost calculations.
    expected = {
        ("2026-12-01", "APP-US", "USD"): (
            Decimal("80"), Decimal("8"), Decimal("0.8")
        ),
        ("2026-12-02", "APP-US", "USD"): (
            Decimal("120"), Decimal("12"), Decimal("1.2")
        ),
        ("2026-12-01", "APP-EU", "EUR"): (
            Decimal("35"), Decimal("3.5"), Decimal("0.35")
        ),
        ("2026-12-02", "APP-EU", "EUR"): (
            Decimal("45"), Decimal("4.5"), Decimal("0.45")
        ),
    }

    for key, (cost, per_user, per_call) in expected.items():
        row = metrics.get(key)

        passed = (
            row is not None
            and row["allocated_cost"] == cost
            and row["cost_per_active_user"] == per_user
            and row["cost_per_api_call"] == per_call
        )

        check(
            f"Metric values {key}",
            passed,
            (
                f"Expected cost={cost}, user={per_user}, API={per_call}"
                if row is not None
                else "Metric missing"
            ),
        )

    # 6. Validate daily cost change.
    expected_changes = {
        ("2026-12-02", "APP-US", "USD"): Decimal("50.000000"),
        ("2026-12-02", "APP-EU", "EUR"): Decimal("28.571429"),
    }

    for key, expected_change in expected_changes.items():
        row = metrics.get(key)
        actual = (
            row["daily_cloud_cost_change_pct"]
            if row is not None else None
        )

        passed = (
            row is not None
            and actual is not None
            and actual.quantize(Decimal("0.000001")) == expected_change
            and row["daily_cloud_cost_change_status"] == "calculated"
        )

        check(
            f"Daily cost change {key}",
            passed,
            f"Actual={actual}; expected={expected_change}",
        )

    # 7. Validate cost conservation separately by currency.
    source_totals = defaultdict(lambda: Decimal("0"))
    allocated_totals = defaultdict(lambda: Decimal("0"))
    unallocated_totals = defaultdict(lambda: Decimal("0"))

    for row in billing:
        source_totals[row["billing_currency"]] += row["effective_cost"]

    for row in result["metrics"]:
        allocated_totals[row["billing_currency"]] += row["allocated_cost"]

    for row in result["unallocated_costs"]:
        unallocated_totals[row["billing_currency"]] += row["effective_cost"]

    for currency, source_total in source_totals.items():
        accounted = (
            allocated_totals[currency]
            + unallocated_totals[currency]
        )

        check(
            f"Cost conservation {currency}",
            source_total == accounted,
            f"Source={source_total}; allocated + unallocated={accounted}",
        )

    # 8. Verify shared database was not modified.
    after_hash = sha256(DATABASE)

    check(
        "Shared database unchanged",
        before_hash == after_hash,
        f"SHA256={after_hash}",
    )

    # 9. Generate validation report.
    passed_count = sum(status for _, status, _ in checks)
    failed_count = len(checks) - passed_count

    REPORT.parent.mkdir(parents=True, exist_ok=True)

    lines = [
        "# Shared Synthetic Unit Economics Validation",
        "",
        "## Scope",
        "",
        "Actual shared synthetic DuckDB billing records were loaded through",
        "the billing adapter and passed into the Unit Economics calculator.",
        "Allocation mappings and telemetry are explicitly synthetic test inputs.",
        "",
        "## Results",
        "",
        "| Date | Application | Currency | Allocated Cost | Cost/User | Cost/API |",
        "|---|---|---|---:|---:|---:|",
    ]

    for row in result["metrics"]:
        lines.append(
            f"| {row['usage_date']} | {row['application_id']} | "
            f"{row['billing_currency']} | {row['allocated_cost']} | "
            f"{row['cost_per_active_user']} | {row['cost_per_api_call']} |"
        )

    lines += [
        "",
        "## Validation Checks",
        "",
        "| Check | Result | Details |",
        "|---|---|---|",
    ]

    for name, status, detail in checks:
        lines.append(
            f"| {name} | {'PASS' if status else 'FAIL'} | {detail} |"
        )

    lines += [
        "",
        f"- Passed: {passed_count}/{len(checks)}",
        f"- Failed: {failed_count}/{len(checks)}",
        "",
        "This is synthetic integration evidence, not production Parquet validation.",
        "",
    ]

    REPORT.write_text("\n".join(lines), encoding="utf-8")

    print(f"\nRESULT: {passed_count}/{len(checks)} passed")
    print(f"REPORT: {REPORT}")

    if failed_count:
        raise SystemExit("VALIDATION FAILED")


if __name__ == "__main__":
    main()