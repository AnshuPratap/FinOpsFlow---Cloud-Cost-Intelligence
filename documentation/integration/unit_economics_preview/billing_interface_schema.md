# Billing input schema

`mart.unit_economics_billing_input` has one row per `(source_file_id, logical_record_ordinal)` in `stg.billing_charges`. Installation verifies the source and the succeeded run by the composite source/run key. An invalid record aborts installation. Later data mutations do not automatically rerun these checks. Production refresh requires separate lineage and policy-coverage validation before exposing refreshed results.

| Column | DuckDB type |
|---|---|
| source_file_id | UUID |
| logical_record_ordinal | BIGINT |
| run_id | UUID |
| usage_date | DATE |
| billing_period_start_utc | TIMESTAMPTZ |
| billing_period_end_utc | TIMESTAMPTZ |
| charge_period_start_local | TIMESTAMP |
| charge_period_start_utc | TIMESTAMPTZ |
| charge_period_start_raw | VARCHAR |
| provider_name | VARCHAR |
| billing_account_id | VARCHAR |
| resource_id | VARCHAR |
| service_name | VARCHAR |
| service_category | VARCHAR |
| region_id | VARCHAR |
| charge_category | VARCHAR |
| billing_currency | VARCHAR |
| effective_cost | DECIMAL(24,13) |
| billed_cost | DECIMAL(24,13) |
| consumed_quantity | DECIMAL(35,17) |
| consumed_unit | VARCHAR |
| pricing_quantity | DECIMAL(24,13) |
| pricing_unit | VARCHAR |
| eligibility_status | VARCHAR |
| eligibility_reason | VARCHAR |

The fixture policy contains exactly one row per staging key and accepts an explicit unresolved date. Installation rejects duplicate or incomplete policy input. At query time an absent policy row leaves the date unresolved. Installing without a fixture policy leaves all dates unresolved. The caller must restrict this policy to synthetic fixtures. The dates are illustrative and production calendar approval remains pending. The projection passes typed timestamps through as stored, leaving them NULL for this fixture, and preserves raw timestamps as text.

Illustrative precedence is `policy_excluded`, `date_unresolved`, `currency_missing` (NULL or blank), `cost_unavailable`, then `ready`. Reasons include every applicable diagnostic separated by semicolons, and are NULL for ready rows. There are no allocation joins. A charge can be ready even if the consuming module cannot allocate it. EffectiveCost is the calculation input and BilledCost remains available for reconciliation. NULL amounts, observed zero, signed credits and separate currencies are preserved.

| Bucket | All records | Known EffectiveCost | EffectiveCost total | BilledCost total |
|---|---:|---:|---:|---:|
| USD | 8 | 7 | 215.0000000000000 | 238.5000000000000 |
| EUR | 4 | 4 | 80.0000000000000 | 83.0000000000000 |
| Missing currency | 2 | 1 | 0.0000000000000 | 0.0000000000000 |

These are independently calculated expectations before eligibility filtering. The missing-currency bucket is a quality diagnostic. Nine charges are ready (five USD, four EUR). All 14 remain queryable. No FX or aggregation across currencies or consumption units is performed.
