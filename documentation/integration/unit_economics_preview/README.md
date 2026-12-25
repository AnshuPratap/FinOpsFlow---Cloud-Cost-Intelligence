# Unit Economics synthetic integration preview 0.1

This read-only DuckDB snapshot contains fabricated billing charges loaded through the canonical v1 bounded fixture writer. Tested with Python 3.14.7 and DuckDB 2.0.1. The database is a portable copy for contract testing. Production reporting policy, native producer integration, API access and shared database access remain open.

## Open the snapshot

Extract the ZIP and run from the extracted directory with a Python environment that has DuckDB 2.0.1:

```powershell
python connect_example.py finopsflow-ue-synthetic.duckdb
```

The example opens the database with `read_only=True` and returns dictionaries suitable for the calculation module. Use [billing_interface_schema.md](billing_interface_schema.md) for the ordered types and [query_examples.sql](query_examples.sql) for SQL examples. DuckDB returns `datetime.date` for resolved dates and `decimal.Decimal` for exact financial values. Keep monetary values as Decimal or exact decimal text through transport and review currency separately. The adapter carries both source file ID and ordinal. The current prototype's unallocated diagnostic exposes the ordinal only, so retain the source key separately when adapting multiple files.

## Verify with the actual calculation module

The reviewed prototype accepts `calculate_unit_economics(billing_rows, allocation_rows, telemetry_rows)`. Use the unchanged [reviewed source at 5a7463c](https://github.com/AnshuPratap/FinOpsFlow---Cloud-Cost-Intelligence/blob/5a7463cf1a36133185d43e12d174bb1ae2a1b408/src/unit_economics.py) from your own checkout or save its exact raw bytes. The example checks the SHA-256 before executing this reviewed version. Anshu's module is not bundled.

```powershell
python -I connect_example.py finopsflow-ue-synthetic.duckdb --reviewed-module path/to/unit_economics.py
```

[Fixture inputs and independently computed results](synthetic_inputs_and_expected.json) contain allocations keyed by provider/account/resource with exact positive weights totaling one, and one telemetry row per date/app with optional business unit and integer active users and API calls. The module returns `metrics` (allocated cost, unit costs, prior-day change and their statuses), `unallocated_costs` and `unmatched_telemetry`. Dates in the outputs are ISO strings. Fixture costs produce USD 80/100 = USD 0.80 per API call and EUR 35/10 = EUR 3.50 per active user on 1 December. USD allocated cost changes from 80 to 120, or +50%, on 2 December. The fixture also leaves USD 10 unallocated and includes one telemetry-only application. These examples do not establish a production calculation or rounding policy.

## Regenerate

The ZIP ships the minimal `src` Python modules for rebuilding. In a repository checkout use its `src` directory. Choose an existing private scratch parent on a suitable volume. The generator creates its own unique child, creates a synthetic CSV and Parquet plus matching manifest from their actual bytes, and uses the v1 fixture writer. It does not accept a database input or overwrite an existing database.

```powershell
$env:PYTHONPATH = 'src'
New-Item -ItemType Directory -Force -Path ./scratch | Out-Null
python -m finopsflow_analytics.ue_synthetic_fixture ./scratch
```

The final file path is printed. Logical charges and totals are reproducible. Generated UUIDs and ledger timestamps can differ. Use the ZIP's enclosed checksums for the shipped files.

## Billing adapter compatibility acceptance

On 16 December 2026, the Unit Economics billing adapter published at commit `bf3fd11264952730b6c795a137a250ac96ab6ead` passed a targeted compatibility check against the original disposable Analytics synthetic DuckDB snapshot using DuckDB 2.0.1.

The adapter source was verified against Git blob `dc21c450297497f1b8366706449a1260301bcb32` before execution.

| Acceptance check | Result |
|---|---|
| Eligible records | 9 |
| Rejected records | 5 |
| UUID source and run lineage | PASS |
| Logical record ordinals and native dates | PASS |
| DECIMAL monetary values with 13 fractional places | PASS |
| Signed credits | PASS |
| NULL versus observed zero | PASS |
| Eligibility statuses and rejection reasons | PASS |

Eligible-record financial reconciliation:

| Currency | Records | EffectiveCost | BilledCost |
|---|---:|---:|---:|
| USD | 5 | 210.0000000000000 | 225.0000000000000 |
| EUR | 4 | 80.0000000000000 | 83.0000000000000 |

The snapshot was opened read-only. Its SHA-256 checksum remained unchanged, no WAL file was created, and the Analytics repository remained clean after testing.

This acceptance covers the synthetic billing adapter only. It does not establish acceptance of the updated calculator's date-effective allocation boundaries, production-scale reads, production eligibility policies, or native producer integration.

The original hash-pinned calculation example remains unchanged. Production integration and live migration remain blocked pending the required producer handoff and production acceptance.


## Downstream synthetic validation evidence

On 19 December 2026, the Unit Economics team published
additional validation evidence for the Analytics synthetic
billing snapshot.

Reviewed downstream commit:
[c5b61d0](https://github.com/AnshuPratap/FinOpsFlow---Cloud-Cost-Intelligence/commit/c5b61d018037a58ac92a0303d36f7f38ee089d8e).

- [Validation report](https://github.com/AnshuPratap/FinOpsFlow---Cloud-Cost-Intelligence/blob/c5b61d018037a58ac92a0303d36f7f38ee089d8e/reports/synthetic_billing_validation.md)
- [Validation script](https://github.com/AnshuPratap/FinOpsFlow---Cloud-Cost-Intelligence/blob/c5b61d018037a58ac92a0303d36f7f38ee089d8e/scripts/validate_synthetic_billing.py)

### Cross-team reconciliation

| Validation | Analytics baseline | Downstream report |
|---|---:|---:|
| Total billing records | 14 | 14 |
| Eligible records | 9 | 9 |
| Rejected records | 5 | 5 |
| USD eligible EffectiveCost | 210 | 210 |
| USD eligible BilledCost | 225 | 225 |
| EUR eligible EffectiveCost | 80 | 80 |
| EUR eligible BilledCost | 83 | 83 |

The downstream report records 17 passed checks and zero
failures. Its before-and-after database SHA-256 matches
the original Analytics synthetic snapshot:

`2f82e2a3298807cec0a5e761cd9040f6b548973fbcf1c8ebb7066183b091c0e9`

The published results agree with the previously accepted
Analytics fixture evidence. The downstream checks were
reviewed but were not independently rerun by Analytics.

### Validation limitations

Before promoting the downstream validator beyond its
synthetic fixture scope, address the following:

- Require an explicit, portable database input path.
- Verify the expected fixture checksum before opening it.
- Validate exact monetary precision and scale, rather
  than only the DECIMAL type prefix.
- Check the complete documented interface schema,
  including lineage types and required columns.
- Configure bounded DuckDB resource usage and review
  production-scale query behavior.

These are proposed validator improvements, not changes
to the existing Analytics interface contract.

### Acceptance decision

The downstream report provides additional cross-team
confirmation of synthetic billing compatibility.

Native producer validation, production eligibility and
allocation policies, production-scale acceptance and
live database migration remain outside this acceptance.

### Reproduce daily eligible cost by currency

Run the final SELECT in [query_examples.sql](query_examples.sql) against a
disposable copy of the Analytics synthetic snapshot opened read-only.
It groups eligible charges by usage date, provider, billing account,
service and billing currency. EffectiveCost is the usage cost measure and
BilledCost is retained for reconciliation.

| Usage date | Provider | Billing account | Service | Currency | Charges | EffectiveCost | BilledCost |
|---|---|---|---|---|---:|---:|---:|
| 2026-12-01 | Example Cloud EU | demo-eu | Object Storage | EUR | 2 | 35 | 37 |
| 2026-12-01 | Example Cloud US | demo-us | Compute | USD | 3 | 80 | 90 |
| 2026-12-02 | Example Cloud EU | demo-eu | Object Storage | EUR | 2 | 45 | 46 |
| 2026-12-02 | Example Cloud US | demo-us | Compute | USD | 2 | 130 | 135 |

The four groups account for all nine eligible charges. Reconcile the sums
within each currency against the eligible totals above. The all-record
reconciliation example has a different scope because it also includes
ineligible charges. The expected rows apply to the synthetic fixture.
[Downstream daily aggregation evidence](https://github.com/AnshuPratap/FinOpsFlow---Cloud-Cost-Intelligence/commit/dcedf2003d4dfbc9678907e094d614132b53b912)

## Five-minute synthetic Mid Review walkthrough

Use the published evidence below for a screen-share rehearsal. For a
live walkthrough, open only the disposable synthetic snapshot read-only
and use the last statement in [query_examples.sql](query_examples.sql)
to show the eligible daily groups.

| Time | Show | Check |
|---|---|---|
| 0:00–1:00 | [Billing interface](billing_interface_schema.md) | The snapshot has 14 rows, with 9 eligible and 5 rejected. A charge is identified by source file ID and logical ordinal. |
| 1:00–2:00 | [Daily eligible costs](#reproduce-daily-eligible-cost-by-currency) | Four groups account for all 9 eligible charges. USD EffectiveCost/BilledCost is 210/225. EUR is 80/83. |
| 2:00–3:30 | [Unit Economics integration report](https://github.com/AnshuPratap/FinOpsFlow---Cloud-Cost-Intelligence/blob/e04075cfa968c12d1f530c2be6e4f2c55e0da01c/reports/shared_synthetic_unit_economics_validation.md) | Compare eligible EffectiveCost with allocated and unallocated cost in the same currency and date. The report also checks unit costs, daily change and unmatched telemetry. |
| 3:30–5:00 | [Producer handoff requirements](../producer_handoff_acceptance.md) | Native acceptance needs the corrected Parquet, matching manifest, stable record ordinals and validation evidence. Production integration requires separate approval. |

| Usage date | Currency | Eligible EffectiveCost | Allocated | Unallocated |
|---|---|---:|---:|---:|
| 2026-12-01 | EUR | 35 | 35 | 0 |
| 2026-12-01 | USD | 80 | 80 | 0 |
| 2026-12-02 | EUR | 45 | 45 | 0 |
| 2026-12-02 | USD | 130 | 120 | 10 |

The USD 10 is an eligible charge whose resource has no allocation mapping
in the synthetic fixture. It remains in the unallocated output, so USD
200 allocated plus USD 10 unallocated equals USD 210 in Analytics.
All EUR 80 is allocated. BilledCost is a separate reconciliation measure.
The Unit Economics allocation uses EffectiveCost.

## Check the allocation end-date boundary

The [shared schema at f901cac](https://github.com/AnshuPratap/FinOpsFlow---Cloud-Cost-Intelligence/blob/f901cac50a3f03b9e480fd0fb71f4c38c4131790/documentation/data_schema.md) describes an exclusive `EffectiveTo`. The [Unit Economics calculator at f076b02](https://github.com/AnshuPratap/FinOpsFlow---Cloud-Cost-Intelligence/blob/f076b02836e56e80aff043c9535d15156e6d51ec/src/unit_economics.py) interprets `effective_to` inclusively. With two mappings for the same resource, an exclusive end and next start on 2 December form adjacent ranges, but the calculator rejects the unchanged input as overlapping.

Run the [synthetic check](verify_allocation_boundary.py) with the exact reviewed calculator bytes from the linked revision. Run from the repository root and pass its path explicitly. The tool uses fabricated rows and no database.

```powershell
python -I -B documentation/integration/unit_economics_preview/verify_allocation_boundary.py path/to/unit_economics.py
```

The check first reproduces the overlap error. It then subtracts one calendar day from the finite end of the old mapping in this fixture and keeps the new mapping open-ended. It verifies that the first and second days each allocate once and retain their exact USD amounts. The team still needs to choose the shared boundary rule and validate how empty ranges, open ends and reporting dates are handled before approving a production conversion.

## Reproduce monthly eligible cost trends

Run [monthly_cost_trends.sql](monthly_cost_trends.sql) against the disposable
synthetic snapshot in a read-only connection. Bind `date_start` and
`date_end_exclusive` as dates, with the start earlier than the end.

```python
from datetime import date
from pathlib import Path

query = Path("monthly_cost_trends.sql").read_text(encoding="utf-8")
rows = connection.execute(query, {
    "date_start": date(2026, 12, 1),
    "date_end_exclusive": date(2027, 1, 1),
}).fetchall()
```

Run from this directory with `connection` already open on the synthetic
snapshot. The December USD group covers five charges and totals 210
EffectiveCost and 225 BilledCost. The EUR group covers four charges and
totals 80 and 83. Each provider/currency group remains separate. An empty
window result has no rows, and an all-missing billed total stays NULL.

Months use the fixture's resolved reporting dates. The returned period
bounds describe the entire calendar month. `is_partial_period` indicates
whether the query window clips either boundary. It makes no claim about
source completeness. This example defines neither a production reporting
calendar nor invoice-period aggregation.
