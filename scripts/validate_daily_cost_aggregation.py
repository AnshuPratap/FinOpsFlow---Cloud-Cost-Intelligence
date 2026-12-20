import duckdb
import hashlib
from pathlib import Path
from datetime import datetime, timezone

DATABASE = Path(
    r"C:\Users\DELL\Documents\GitHub\FinOpsFlow\integration\finopsflow-ue-synthetic.duckdb"
)

REPORT = Path("reports/daily_cost_aggregation_validation.md")

DIMENSIONS = [
    "usage_date",
    "provider_name",
    "billing_account_id",
    "service_name",
    "billing_currency",
]

def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()

def main():
    if not DATABASE.exists():
        raise FileNotFoundError(f"Database not found: {DATABASE}")

    before_hash = sha256(DATABASE)
    connection = duckdb.connect(str(DATABASE), read_only=True)

    checks = []

    def record(name, passed, detail):
        checks.append((name, bool(passed), str(detail)))

    source_query = """
        SELECT
            usage_date,
            provider_name,
            billing_account_id,
            service_name,
            billing_currency,
            effective_cost,
            billed_cost,
            source_file_id,
            logical_record_ordinal
        FROM mart.unit_economics_billing_input
        WHERE eligibility_status = 'ready'
    """

    source = connection.execute(source_query).fetchall()

    aggregation_query = """
        SELECT
            usage_date,
            provider_name,
            billing_account_id,
            service_name,
            billing_currency,
            COUNT(*) AS record_count,
            SUM(effective_cost) AS total_effective_cost,
            SUM(billed_cost) AS total_billed_cost
        FROM mart.unit_economics_billing_input
        WHERE eligibility_status = 'ready'
        GROUP BY
            usage_date,
            provider_name,
            billing_account_id,
            service_name,
            billing_currency
        ORDER BY
            usage_date,
            provider_name,
            billing_account_id,
            service_name,
            billing_currency
    """

    groups = connection.execute(aggregation_query).fetchall()

    source_count = len(source)
    grouped_count = sum(row[5] for row in groups)

    source_effective = sum(
        (row[5] for row in source if row[5] is not None),
        start=__import__("decimal").Decimal("0")
    )
    source_billed = sum(
        (row[6] for row in source if row[6] is not None),
        start=__import__("decimal").Decimal("0")
    )

    grouped_effective = sum(
        (row[6] for row in groups if row[6] is not None),
        start=__import__("decimal").Decimal("0")
    )
    grouped_billed = sum(
        (row[7] for row in groups if row[7] is not None),
        start=__import__("decimal").Decimal("0")
    )

    record(
        "Eligible record count reconciliation",
        source_count == grouped_count,
        f"Source={source_count}; aggregated={grouped_count}"
    )

    record(
        "EffectiveCost reconciliation",
        source_effective == grouped_effective,
        f"Source={source_effective}; aggregated={grouped_effective}"
    )

    record(
        "BilledCost reconciliation",
        source_billed == grouped_billed,
        f"Source={source_billed}; aggregated={grouped_billed}"
    )

    # Verify that every aggregation group uses all five dimensions.
    missing_dimensions = {}
    for dimension in DIMENSIONS:
        result = connection.execute(
            f"""
            SELECT COUNT(*)
            FROM mart.unit_economics_billing_input
            WHERE eligibility_status = 'ready'
              AND {dimension} IS NULL
            """
        ).fetchone()[0]
        missing_dimensions[dimension] = result

    missing_total = sum(missing_dimensions.values())

    record(
        "Required aggregation dimensions populated",
        missing_total == 0,
        f"Missing values by dimension: {missing_dimensions}"
    )

    # Check duplicate source record identifiers.
    duplicate_count = connection.execute("""
        SELECT COUNT(*)
        FROM (
            SELECT source_file_id, logical_record_ordinal
            FROM mart.unit_economics_billing_input
            WHERE eligibility_status = 'ready'
            GROUP BY source_file_id, logical_record_ordinal
            HAVING COUNT(*) > 1
        )
    """).fetchone()[0]

    record(
        "Duplicate source record check",
        duplicate_count == 0,
        f"Duplicate source keys={duplicate_count}"
    )

    # Independently reconcile totals by currency.
    source_currency = connection.execute("""
        SELECT billing_currency, COUNT(*),
               SUM(effective_cost), SUM(billed_cost)
        FROM mart.unit_economics_billing_input
        WHERE eligibility_status = 'ready'
        GROUP BY billing_currency
        ORDER BY billing_currency
    """).fetchall()

    grouped_currency = connection.execute("""
        SELECT billing_currency, SUM(record_count),
               SUM(total_effective_cost), SUM(total_billed_cost)
        FROM (
            SELECT billing_currency, COUNT(*) AS record_count,
                   SUM(effective_cost) AS total_effective_cost,
                   SUM(billed_cost) AS total_billed_cost
            FROM mart.unit_economics_billing_input
            WHERE eligibility_status = 'ready'
            GROUP BY
                usage_date, provider_name, billing_account_id,
                service_name, billing_currency
        )
        GROUP BY billing_currency
        ORDER BY billing_currency
    """).fetchall()

    record(
        "Per-currency reconciliation",
        source_currency == grouped_currency,
        f"Source={source_currency}; aggregated={grouped_currency}"
    )

    record(
        "Currency separation",
        all(row[4] is not None for row in groups),
        "Each aggregation group retains its billing currency."
    )

    after_hash = sha256(DATABASE)

    record(
        "Source database integrity",
        before_hash == after_hash,
        f"SHA256 before={before_hash}; after={after_hash}"
    )

    connection.close()

    passed = sum(1 for _, status, _ in checks if status)
    failed = len(checks) - passed

    lines = [
        "# Daily Cost Aggregation Validation",
        "",
        f"Generated: {datetime.now(timezone.utc).isoformat()}",
        "",
        "## Scope",
        "",
        "Validated eligible billing records from the synthetic DuckDB interface.",
        "Aggregation dimensions: usage date, cloud provider, billing account,",
        "service name and billing currency.",
        "",
        "EffectiveCost is the primary cost measure. BilledCost is retained",
        "for reconciliation. Different currencies are not combined.",
        "",
        "## Aggregation Results",
        "",
        "| Usage Date | Provider | Billing Account | Service | Currency | Records | EffectiveCost | BilledCost |",
        "|---|---|---|---|---|---:|---:|---:|",
    ]

    for row in groups:
        lines.append(
            f"| {row[0]} | {row[1]} | {row[2]} | {row[3]} | "
            f"{row[4]} | {row[5]} | {row[6]} | {row[7]} |"
        )

    lines += [
        "",
        "## Reconciliation",
        "",
        f"- Eligible source records: {source_count}",
        f"- Records represented in aggregation: {grouped_count}",
        f"- Aggregation groups: {len(groups)}",
        f"- Source EffectiveCost total: {source_effective}",
        f"- Aggregated EffectiveCost total: {grouped_effective}",
        f"- Source BilledCost total: {source_billed}",
        f"- Aggregated BilledCost total: {grouped_billed}",
        "",
        "### Currency-level totals",
        "",
        "| Currency | Records | EffectiveCost | BilledCost |",
        "|---|---:|---:|---:|",
    ]

    for row in source_currency:
        lines.append(f"| {row[0]} | {row[1]} | {row[2]} | {row[3]} |")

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
        "## Summary",
        "",
        f"- Passed: {passed}/{len(checks)}",
        f"- Failed: {failed}/{len(checks)}",
        "",
        "This validation uses a synthetic dataset. It does not establish",
        "production-scale correctness or performance against the full FOCUS",
        "Parquet dataset. Production validation remains pending.",
        "",
    ]

    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text("\n".join(lines), encoding="utf-8")

    print("\nDAILY AGGREGATION VALIDATION")
    print("=" * 60)

    for name, status, detail in checks:
        print(f"[{'PASS' if status else 'FAIL'}] {name}: {detail}")

    print("=" * 60)
    print(f"Passed: {passed}/{len(checks)}")
    print(f"Failed: {failed}/{len(checks)}")
    print(f"Aggregation groups: {len(groups)}")
    print(f"Report created: {REPORT}")

    if failed:
        raise SystemExit("VALIDATION FAILED. Review the report.")

    print("\nVALIDATION SUCCESSFUL")

if __name__ == "__main__":
    main()
