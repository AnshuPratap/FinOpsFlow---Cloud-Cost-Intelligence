# Unit Economics Calculation Edge Cases

This document records how the Unit Economics calculation prototype handles unusual or incomplete inputs. The calculation function accepts billing, allocation, and telemetry rows. A billing adapter has also been implemented to read the synthetic Analytics DuckDB interface. Production billing data, real telemetry, and approved production allocation mappings are not yet fully integrated.

## Current prototype behavior

| Situation | Current behavior |
|---|---|
| Shared resource | Applies supplied allocation weights to resource cost before calculating unit economics. Weights for each resource must sum exactly to `1`. |
| Missing or incomplete resource mapping | Keeps the cost in `unallocated_costs` with a reason; it does not assign the cost to an application. |
| Date-effective allocation | Supports `effective_from` and `effective_to` boundaries, inclusive of both dates. |
| Allocation date gap | Keeps the affected cost unallocated when no valid allocation rule exists for the reporting date. |
| Overlapping allocation rules | Rejects conflicting allocation periods rather than applying ambiguous mappings. |
| Missing telemetry row | Keeps allocated cost visible. User and API counts and their unit costs are `null`, with status `missing_telemetry`. |
| Missing active-user or API-call count | Keeps the missing count and related unit cost as `null`, with status `missing_value`. Missing is not treated as zero. |
| Zero active users or API calls | The related unit cost is `null`, with status `zero_denominator`. |
| Duplicate telemetry for the same date and application | Rejects the input with an error. The expected telemetry grain is one row per date and application. |
| Multiple billing currencies | Calculates each currency separately. It does not convert currencies or combine them into one total. |
| Previous day's allocated cost is absent | Daily change is `null`, with status `previous_day_missing`. The prototype checks the immediately preceding calendar date and does not bridge missing dates. |
| Previous day's allocated cost is zero | Daily change is `null`, with status `previous_day_cost_zero`, because the percentage formula would divide by zero. |
| Unmatched telemetry | Reports the application and date in `unmatched_telemetry` with reason `missing_allocated_cost`. |
| Floating-point cost | Rejects the input. Pass a decimal string, integer, or `Decimal` value instead. |
| Missing or invalid required billing value | Rejects missing or invalid required dates, currencies, or costs rather than silently substituting zero. |
| Duplicate billing rows | The prototype does not deduplicate billing records. Repeated rows can increase calculated costs, so upstream loading must verify record uniqueness and replay handling. |

The prototype uses exact `Decimal` arithmetic and does not round results for display. Allocation weights must be positive, no greater than `1`, unique for each resource/application pair, and sum exactly to `1` for each resource.

## Connection to the Analytics contract

The synthetic integration now includes a billing adapter that reads the Analytics DuckDB interface `mart.unit_economics_billing_input` and converts eligible billing records into the input format expected by Unit Economics.

The synthetic integration has been validated against 14 billing records: 9 eligible and 5 rejected. The validation also checks the expected Unit Economics metrics, unallocated costs, and unmatched telemetry.

The following describes the current integration boundary:

- **Billing:** The adapter reads the synthetic billing interface. The calculation uses `EffectiveCost` as the primary cost measure and retains `BilledCost` for reconciliation. Required billing fields include reporting date, cost, currency, provider, billing account, and resource information.
- **Reporting date:** The calculation requires `usage_date`. Production timestamp conversion and the final UTC/local reporting-day policy still need confirmation.
- **Allocation:** The calculation supports date-effective allocation rules, including inclusive effective dates. Missing allocation coverage remains unallocated. Approved production resource-to-application mappings are still pending.
- **Telemetry:** The calculation accepts one telemetry row per `usage_date` and `application_id`, with active-user and API-call counts. Real telemetry sources and access are not yet connected.
- **Daily change:** The current function calculates daily cost change using the immediately preceding calendar date. It does not independently verify whether a reporting day is complete. Production use requires an agreed complete-day policy.
- **Output shape:** The calculation returns Unit Economics results, including cost per user, cost per API call, and daily cloud cost change. The dashboard-facing output contract and any required long-format transformation must be confirmed with Dashboard Development.
- **Rounding:** The prototype uses Decimal arithmetic without final display rounding. Final output precision and rounding policy, including the proposed half-even method, still need agreement.
- **Scale:** The adapter and calculation have been validated using synthetic data. Production-scale billing data and the final shared production interface have not yet been validated.

## Before using production data

1. Confirm the final reporting-day rule and ensure billing and telemetry use consistent dates and timezone semantics.
2. Obtain the production Parquet handoff and confirm that Analytics has loaded and validated it in the shared DuckDB database.
3. Confirm the final billing interface, schema, and access method.
4. Obtain approved, date-effective resource-to-application allocation mappings.
5. Confirm the real telemetry source, access method, and reporting grain.
6. Finalize output fields, complete-day handling, and decimal precision/rounding.
7. Validate the complete integration against production-representative data before dashboard release.
