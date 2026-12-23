# Unit Economics Metrics

## 1. Purpose

This document defines three proposed metrics to understand how cloud costs relate to application activity.

The implementation uses `EffectiveCost` as the primary cost measure for Unit Economics and retains `BilledCost` for invoice reconciliation. These metrics have been implemented and tested using synthetic billing data. Production data integration and final reporting policies are still pending.

## 2. Proposed Metrics and Formulas

All calculations should use allocated cloud cost for the same application, reporting date, and billing currency.

### 2.1 Cost per Active User

**Formula:**

Cost per Active User = Allocated Cloud Cost / Daily Active Users

This metric measures the cloud cost associated with each active user in an application for a reporting day.

### 2.2 Cost per API Call

**Formula:**

Cost per API Call = Allocated Cloud Cost / Total API Calls

This metric measures the cloud cost associated with each API call during the reporting period.

### 2.3 Daily Cloud Cost Change (%)

**Formula:**

Daily Cloud Cost Change (%) = ((Today's Cost - Previous Day's Cost) / Previous Day's Cost) × 100

This metric measures the percentage increase or decrease in cloud cost compared with the previous day.

## Worked Example

Assume the following costs are allocated to the same application, use the same billing currency, and follow the same reporting rules on both days.

| Metric | Previous Day | Current Day |
|---|---:|---:|
| Allocated cloud cost | ₹1,000 | ₹1,500 |
| Daily active users | 100 | 100 |
| Cost per active user | ₹10 | ₹15 |

**Cost per Active User**

- Previous day: ₹1,000 / 100 = **₹10**
- Current day: ₹1,500 / 100 = **₹15**
- Increase: ((₹15 - ₹10) / ₹10) × 100 = **50%**

**Daily Cloud Cost Change**

((₹1,500 - ₹1,000) / ₹1,000) × 100 = **50% increase**

Cost per API call cannot be calculated in this example because no API-call count was provided.

## 3. Reporting Rules and Requirements

- Use `EffectiveCost` as the proposed primary cost measure for Unit Economics.
- Use `BilledCost` for invoice reconciliation.
- Derive `UsageDate` from the approved local or UTC interpretation of `ChargePeriodStart` after the reporting timezone and calendar are set.
- Use the same reporting date and timezone for billing and telemetry.
- Match billing costs and telemetry counts using the same application and reporting period.
- Apply the agreed cost allocation before calculating cost per active user or cost per API call.
- Keep costs separate by `BillingCurrency`. Do not combine different currencies without an approved conversion method.
- Use the same application scope, currency, cost measure, allocation method, and reporting calendar when comparing daily costs.
- Treat missing telemetry as unknown, not zero.
- If Daily Active Users or API Calls are zero, the corresponding cost-per metric is not calculable.
- If previous-day cost is zero or missing, Daily Cloud Cost Change (%) is not calculable.
- Flag missing billing or allocation data instead of silently treating it as zero.
- Use exact `Decimal` arithmetic for monetary calculations; do not use floating-point values for costs.
- Apply date-effective allocation rules using inclusive `effective_from` and `effective_to` dates. Costs without a valid allocation remain unallocated.
- Calculate daily cost change using the immediately preceding calendar date. If the previous day's cost is missing or zero, return a non-calculable result with the appropriate status.

## 4. Required Inputs

### Billing Data

The Data Engineering Parquet output retains the original source field names, while Analytics Engineering defines typed staging fields in `stg.billing_charges`. A billing adapter has been implemented to read the synthetic Analytics DuckDB interface `mart.unit_economics_billing_input` and convert eligible records into the format required by Unit Economics. Production Parquet loading and access through the shared Analytics database are still pending confirmation.

| Source field | Analytics staging field | Purpose |
|---|---|---|
| `EffectiveCost` | `effective_cost` — `DECIMAL(24,13)` | Proposed Unit Economics cost measure |
| `BilledCost` | `billed_cost` — `DECIMAL(24,13)` | Invoice reconciliation |
| `BillingCurrency` | `billing_currency` — `VARCHAR` | Currency identification |
| `ChargePeriodStart` | `charge_period_start_local` — `TIMESTAMP`; raw and UTC fields also defined | Derive `UsageDate` after timezone/calendar selection |
| `ServiceName` | `service_name` — `VARCHAR` | Service-level cost analysis |
| `ResourceId` | `resource_id` — `VARCHAR` | Resource identification and possible allocation mapping |

### Separate Telemetry Inputs

| Field           | Purpose                                         |
| --------------- | ----------------------------------------------- |
| `UsageDate`     | Match telemetry with the billing reporting date |
| `ApplicationId` | Identify the application                        |
| `ActiveUsers`   | Calculate cost per active user                  |
| `ApiCalls`      | Calculate cost per API call                     |
| `BusinessUnit`  | Support business-unit cost reporting            |

## 5. Pending Team Decisions

1. **Reporting timezone:** Which timezone and reporting calendar should billing and telemetry use?
2. **Cost allocation:** How should direct and shared cloud costs be allocated to applications? Which costs should be included?
3. **Telemetry:** Which sources will provide Daily Active Users and API-call counts, and how will they map to applications?
4. **Billing interface:** Will Analytics Engineering provide the agreed `mart.unit_economics_billing_input` view for production data, or will another table/interface be used? Please confirm its final schema and availability.
5. **Output contract and rounding:** What output format, decimal precision, and rounding policy should Unit Economics follow for dashboard integration?

## 6. Implementation and Validation Status

The Unit Economics calculation prototype implements all three defined metrics:

- Cost per Active User
- Cost per API Call
- Daily Cloud Cost Change (%)

The implementation uses `Decimal` arithmetic, handles missing telemetry and zero denominators, keeps billing currencies separate, and reports unallocated costs and unmatched telemetry.

The synthetic billing integration has been validated with 14 billing records: 9 eligible and 5 rejected. The synthetic validation also checks the expected four metric rows, one unallocated cost, and one unmatched telemetry record.

**Remaining work:** Production billing integration, approved allocation mappings, real telemetry integration, final reporting policies, and dashboard output integration.
