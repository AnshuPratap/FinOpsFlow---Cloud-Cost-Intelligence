# Unit Economics Calculation Edge Cases

This document records how the current Unit Economics prototype handles unusual or incomplete inputs. The prototype accepts billing, allocation, and telemetry rows supplied by the caller. It does not yet read the Analytics database, Parquet files, or real telemetry data.

## Current prototype behavior

| Situation | Current behavior |
|---|---|
| Shared resource | Applies each supplied allocation weight to the resource cost before calculating cost per user or API call. The weights for a resource must add up exactly to `1`. |
| Missing or incomplete resource mapping | Keeps the cost in `unallocated_costs` with a reason; it does not assign the cost to an application. |
| Missing telemetry row | Keeps allocated cost visible. User and API counts and their unit costs are `null`, with status `missing_telemetry`. |
| Missing active-user or API-call count | Keeps the missing count and related unit cost as `null`, with status `missing_value`. Missing is not treated as zero. |
| Zero active users or API calls | The related unit cost is `null`, with status `zero_denominator`. |
| Duplicate telemetry for the same date and application | Rejects the input with an error. The expected telemetry grain is one row per date and application. |
| Multiple billing currencies | Calculates each currency separately. It does not convert currencies or combine them into one total. |
| Previous day's allocated cost is absent | Daily change is `null`, with status `previous_day_missing`. The prototype checks the immediately preceding calendar date and does not bridge missing dates. |
| Previous day's allocated cost is zero | Daily change is `null`, with status `previous_day_cost_zero`, because the percentage formula would divide by zero. |
| Unmatched telemetry | Reports the application and date in `unmatched_telemetry` with reason `missing_allocated_cost`. |
| Floating-point cost | Rejects the input. Pass a decimal string, integer, or `Decimal` value instead. |
| Missing or invalid required billing value | Rejects a missing/invalid date, currency, or cost rather than silently substituting zero. |
| Duplicate billing rows | The prototype does not deduplicate billing records. Repeated rows can increase the calculated cost, so the upstream load must verify record uniqueness and replay handling. |

The prototype uses exact `Decimal` arithmetic and does not round its results for display. Allocation weights must be positive, no greater than `1`, unique for each resource/application pair, and sum exactly to `1` for each resource.

## Connection to the Analytics contract

The Analytics contract proposes validated billing inputs, date-effective allocation rules, telemetry inputs, and a long-format output with one row per metric. These proposed database views and the adapter are not implemented yet.

- **Billing:** The prototype needs `usage_date`, `effective_cost`, `billing_currency`, `provider_name`, `billing_account_id`, and `resource_id`. It uses `EffectiveCost`; the proposed cost measure is not yet selectable in the function.
- **Reporting date:** The caller must supply `usage_date`. The prototype does not convert timestamps or choose UTC/local reporting dates. UTC was proposed, subject to checking source timestamp and telemetry semantics.
- **Allocation:** The prototype accepts one static allocation mapping per call. It does not resolve `effective_from` / `effective_to` dates itself. An adapter must select the valid approved rule for each reporting date. Missing mappings remain unallocated.
- **Telemetry:** The prototype accepts one telemetry row per `usage_date` and `application_id`, with active-user and API-call counts. The real source and access method are not connected.
- **Daily change:** The current function calculates application-level change when the immediately previous calendar date is present and has nonzero cost. It cannot tell whether a reporting day is complete. The proposed Analytics contract calls for consecutive complete reporting days, so the adapter must supply/confirm complete-day data before this result is used as final.
- **Output shape:** The current function returns a wide row containing both unit costs and application-level daily change. The proposed Analytics handoff is long format (`denominator_type`, `denominator_value`, `unit_cost`, and `calculation_status`); an adapter is needed to convert the results. Analytics separately proposed providing the overall daily cloud-cost trend.
- **Rounding:** No final rounding or output precision is set in the prototype. Half-even rounding was proposed for final outputs, but the team still needs to specify the precision for allocated costs, unit costs, and percentages.
- **Scale:** The prototype has not been connected to, or validated against, the full billing dataset or a populated shared Analytics table.

## Before using real data

1. Confirm the final reporting-day rule and ensure billing and telemetry use the same date and timezone.
2. Receive the normalized Parquet/manifest handoff and confirm Analytics has loaded and validated it.
3. Obtain the approved, date-effective allocation mapping and the telemetry source/access details.
4. Finalize output fields, complete-day handling, and decimal precision/rounding.
5. Validate the adapter with the Analytics synthetic fixture before using production-scale records.