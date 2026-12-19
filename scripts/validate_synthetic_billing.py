from pathlib import Path
from decimal import Decimal
import hashlib
import sys

import duckdb


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

DEFAULT_DATABASE = (
    r"C:\Users\DELL\Documents\GitHub"
    r"\FinOpsFlow\integration\finopsflow-ue-synthetic.duckdb"
)

DATABASE = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(DEFAULT_DATABASE)

ROOT = Path(__file__).resolve().parents[1]
REPORT_DIR = ROOT / "reports"
REPORT_FILE = REPORT_DIR / "synthetic_billing_validation.md"

VIEW = "mart.unit_economics_billing_input"


# --------------------------------------------------
# HELPERS
# --------------------------------------------------

checks = []
details = []


def record_check(name, condition, detail=""):
    status = "PASS" if condition else "FAIL"

    checks.append((name, status, detail))

    print(f"[{status}] {name}")

    if detail:
        print(f"       {detail}")


def sha256_file(path):
    digest = hashlib.sha256()

    with open(path, "rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def money(value):
    return Decimal(str(value))


# --------------------------------------------------
# DATABASE ACCESS
# --------------------------------------------------

if not DATABASE.is_file():
    raise FileNotFoundError(f"Database not found: {DATABASE}")

REPORT_DIR.mkdir(parents=True, exist_ok=True)

before_hash = sha256_file(DATABASE)

connection = duckdb.connect(str(DATABASE), read_only=True)

try:
    print("\nSYNTHETIC BILLING VALIDATION")
    print("=" * 55)

    # --------------------------------------------------
    # 1. INTERFACE EXISTENCE
    # --------------------------------------------------

    views = connection.execute(
        "SHOW ALL TABLES"
    ).fetchall()

    view_exists = any(
        row[1] == "mart" and row[2] == "unit_economics_billing_input"
        for row in views
    )

    record_check(
        "Billing interface exists",
        view_exists,
        VIEW
    )

    if not view_exists:
        raise RuntimeError("Required billing interface is missing.")

    # --------------------------------------------------
    # 2. SCHEMA VALIDATION
    # --------------------------------------------------

    schema = connection.execute(
        f"DESCRIBE {VIEW}"
    ).fetchall()

    columns = {row[0]: row[1] for row in schema}

    required_columns = {
        "source_file_id",
        "logical_record_ordinal",
        "run_id",
        "usage_date",
        "provider_name",
        "billing_account_id",
        "resource_id",
        "billing_currency",
        "effective_cost",
        "billed_cost",
        "eligibility_status",
        "eligibility_reason",
    }

    missing_columns = required_columns - set(columns)

    record_check(
        "Required interface columns",
        not missing_columns,
        f"Missing columns: {sorted(missing_columns)}"
    )

    record_check(
        "EffectiveCost uses DECIMAL",
        columns.get("effective_cost", "").startswith("DECIMAL"),
        columns.get("effective_cost", "Missing")
    )

    record_check(
        "BilledCost uses DECIMAL",
        columns.get("billed_cost", "").startswith("DECIMAL"),
        columns.get("billed_cost", "Missing")
    )

    record_check(
        "Usage date uses DATE",
        columns.get("usage_date") == "DATE",
        columns.get("usage_date", "Missing")
    )

    # --------------------------------------------------
    # 3. RECORD COUNTS
    # --------------------------------------------------

    total = connection.execute(
        f"SELECT COUNT(*) FROM {VIEW}"
    ).fetchone()[0]

    ready = connection.execute(
        f"SELECT COUNT(*) FROM {VIEW} WHERE eligibility_status = ?",
        ["ready"]
    ).fetchone()[0]

    rejected = total - ready

    record_check(
        "Total records",
        total == 14,
        f"Expected 14; found {total}"
    )

    record_check(
        "Eligible records",
        ready == 9,
        f"Expected 9; found {ready}"
    )

    record_check(
        "Rejected records",
        rejected == 5,
        f"Expected 5; found {rejected}"
    )

    # --------------------------------------------------
    # 4. ELIGIBILITY BREAKDOWN
    # --------------------------------------------------

    status_rows = connection.execute(
        f"""
        SELECT eligibility_status, COUNT(*)
        FROM {VIEW}
        GROUP BY eligibility_status
        ORDER BY eligibility_status
        """
    ).fetchall()

    expected_status = {
        "cost_unavailable": 1,
        "currency_missing": 1,
        "date_unresolved": 2,
        "policy_excluded": 1,
        "ready": 9,
    }

    actual_status = dict(status_rows)

    record_check(
        "Eligibility status breakdown",
        actual_status == expected_status,
        str(actual_status)
    )

    # --------------------------------------------------
    # 5. CURRENCY RECONCILIATION
    # --------------------------------------------------

    currency_rows = connection.execute(
        f"""
        SELECT
            billing_currency,
            COUNT(*),
            COUNT(effective_cost),
            SUM(effective_cost),
            SUM(billed_cost)
        FROM {VIEW}
        WHERE eligibility_status = ?
        GROUP BY billing_currency
        ORDER BY billing_currency
        """,
        ["ready"]
    ).fetchall()

    expected_currency = {
        "EUR": (4, 4, Decimal("80"), Decimal("83")),
        "USD": (5, 5, Decimal("210"), Decimal("225")),
    }

    actual_currency = {}

    for currency, count, known, effective, billed in currency_rows:
        actual_currency[currency] = (
            count,
            known,
            money(effective),
            money(billed),
        )

    record_check(
        "Currency-level reconciliation",
        actual_currency == expected_currency,
        str(actual_currency)
    )

    # --------------------------------------------------
    # 6. DATA QUALITY
    # --------------------------------------------------

    duplicate_keys = connection.execute(
        f"""
        SELECT COUNT(*)
        FROM (
            SELECT source_file_id, logical_record_ordinal
            FROM {VIEW}
            GROUP BY source_file_id, logical_record_ordinal
            HAVING COUNT(*) > 1
        )
        """
    ).fetchone()[0]

    record_check(
        "Duplicate source record identifiers",
        duplicate_keys == 0,
        f"Duplicate groups: {duplicate_keys}"
    )

    null_ready_currency = connection.execute(
        f"""
        SELECT COUNT(*)
        FROM {VIEW}
        WHERE eligibility_status = ?
          AND (billing_currency IS NULL OR billing_currency = '')
        """,
        ["ready"]
    ).fetchone()[0]

    record_check(
        "Eligible records have currency",
        null_ready_currency == 0,
        f"Invalid records: {null_ready_currency}"
    )

    null_ready_cost = connection.execute(
        f"""
        SELECT COUNT(*)
        FROM {VIEW}
        WHERE eligibility_status = ?
          AND effective_cost IS NULL
        """,
        ["ready"]
    ).fetchone()[0]

    record_check(
        "Eligible records have EffectiveCost",
        null_ready_cost == 0,
        f"Invalid records: {null_ready_cost}"
    )

    missing_reasons = connection.execute(
        f"""
        SELECT COUNT(*)
        FROM {VIEW}
        WHERE eligibility_status <> ?
          AND (
              eligibility_reason IS NULL
              OR eligibility_reason = ''
          )
        """,
        ["ready"]
    ).fetchone()[0]

    record_check(
        "Rejected records have reasons",
        missing_reasons == 0,
        f"Rejected records without reasons: {missing_reasons}"
    )

    null_dates = connection.execute(
        f"""
        SELECT COUNT(*)
        FROM {VIEW}
        WHERE eligibility_status = ?
          AND usage_date IS NULL
        """,
        ["ready"]
    ).fetchone()[0]

    record_check(
        "Eligible records have reporting dates",
        null_dates == 0,
        f"Invalid records: {null_dates}"
    )

    # --------------------------------------------------
    # 7. REJECTION REASONS
    # --------------------------------------------------

    rejection_rows = connection.execute(
        f"""
        SELECT
            eligibility_status,
            eligibility_reason,
            COUNT(*)
        FROM {VIEW}
        WHERE eligibility_status <> ?
        GROUP BY ALL
        ORDER BY 1, 2
        """,
        ["ready"]
    ).fetchall()

    record_check(
        "Rejection diagnostics available",
        len(rejection_rows) > 0 and missing_reasons == 0,
        f"Distinct rejection combinations: {len(rejection_rows)}"
    )

    # --------------------------------------------------
    # 8. READ-ONLY INTEGRITY
    # --------------------------------------------------

finally:
    connection.close()

after_hash = sha256_file(DATABASE)

record_check(
    "Database unchanged during validation",
    before_hash == after_hash,
    f"SHA256: {after_hash}"
)


# --------------------------------------------------
# GENERATE MARKDOWN REPORT
# --------------------------------------------------

passed = sum(1 for _, status, _ in checks if status == "PASS")
failed = len(checks) - passed

report = [
    "# Synthetic Billing Integration Validation",
    "",
    "## Overview",
    "",
    f"- Database: `{DATABASE.name}`",
    f"- Interface: `{VIEW}`",
    f"- Total records: {total}",
    f"- Eligible records: {ready}",
    f"- Rejected records: {rejected}",
    f"- Checks passed: {passed}",
    f"- Checks failed: {failed}",
    "",
    "## Validation Results",
    "",
    "| Check | Status | Details |",
    "|---|---|---|",
]

for name, status, detail in checks:
    safe_detail = detail.replace("|", "/")
    report.append(f"| {name} | {status} | {safe_detail} |")

report.extend([
    "",
    "## Currency Reconciliation",
    "",
    "| Currency | Records | Known Costs | EffectiveCost | BilledCost |",
    "|---|---:|---:|---:|---:|",
])

for currency, count, known, effective, billed in currency_rows:
    report.append(
        f"| {currency} | {count} | {known} | {effective} | {billed} |"
    )

report.extend([
    "",
    "## Rejection Breakdown",
    "",
    "| Status | Reason | Records |",
    "|---|---|---:|",
])

for status, reason, count in rejection_rows:
    report.append(f"| {status} | {reason} | {count} |")

report.extend([
    "",
    "## Database Integrity",
    "",
    f"- SHA256 before validation: `{before_hash}`",
    f"- SHA256 after validation: `{after_hash}`",
    "- Database opened in read-only mode.",
    "",
    "## Conclusion",
    "",
    (
        "All validation checks passed."
        if failed == 0
        else f"{failed} validation check(s) failed. Investigation required."
    ),
    "",
])

REPORT_FILE.write_text("\n".join(report), encoding="utf-8")

print("\n" + "=" * 55)
print(f"RESULT: {passed}/{len(checks)} checks passed")
print(f"REPORT: {REPORT_FILE}")

if failed:
    sys.exit(1)