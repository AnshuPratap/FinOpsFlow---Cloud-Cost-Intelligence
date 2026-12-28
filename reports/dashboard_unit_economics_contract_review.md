# Dashboard – Unit Economics Contract Review

**Date:** 28 December 2026  
**Branch:** `unit-economics-ml`  
**Reviewed branch:** `origin/dashboard-development`

## 1. Dashboard Architecture

The Dashboard branch currently contains a React, TypeScript and Vite frontend.

Confirmed findings:
- The active data provider is `MockDataProvider`.
- The `DashboardDataProvider` interface defines the expected data methods.
- No confirmed backend API implementation was found.
- `App.tsx` currently renders an `EmptyPagePlaceholder`.
- Existing unit economics fixtures are synthetic mock data, not production results.

## 2. Unit Economics Data Contract

Dashboard expects daily `UnitEconomicsRecord` fields:

- usageDate
- applicationId
- businessUnit
- billingCurrency
- costMeasure
- totalCost
- allocatedCost
- denominatorType
- denominatorValue
- unitCost
- dailyCostChangePct
- qualityFlag
- provenance

Dashboard also expects monthly summaries containing:
- allocatedCost
- monthlyUniqueUsers
- totalMonthlyApiCalls
- costPerMonthlyActiveUser
- costPerApiCall
- qualityFlag
- provenance

## 3. Existing Python Calculator Output

The Unit Economics calculator currently returns:

- metrics
- unallocated_costs
- unmatched_telemetry

Daily metrics include allocated_cost, active_users, api_calls, unit-cost values, and daily cost-change values with separate status fields.

The calculator currently uses EffectiveCost for its calculations. It does not emit a separate BilledCost metric path or a totalCost field.

## 4. Contract Gaps

| Dashboard requirement | Current Python output | Status |
|---|---|---|
| usageDate | usage_date | Direct mapping |
| applicationId | application_id | Direct mapping |
| businessUnit | business_unit | Direct mapping, may be null |
| billingCurrency | billing_currency | Direct mapping |
| allocatedCost | allocated_cost | Direct mapping |
| totalCost | Not emitted | Definition required |
| costMeasure | Not emitted in metrics | Mapping required |
| denominatorType | Separate user/API values | Transformation required |
| denominatorValue | active_users / api_calls | Transformation required |
| unitCost | Separate unit-cost fields | Transformation required |
| dailyCostChangePct | daily_cloud_cost_change_pct | Direct mapping |
| qualityFlag | Separate status fields | Mapping required |
| provenance | Not emitted in metrics | Mapping required |

## 5. Important Data Considerations

1. `allocated_cost` must not automatically be treated as `totalCost`.
2. BilledCost and EffectiveCost must remain distinguishable.
3. Daily cost change currently compares allocated cost with the previous calendar day's allocated cost.
4. Missing telemetry, missing denominator values and zero denominators are distinct conditions.
5. Monthly unique users require an independently supplied distinct-user source. Daily active users must not be summed to calculate monthly unique users.
6. Billing currencies must not be combined.
7. Decimal financial values need an agreed API serialization policy. Converting them directly to JavaScript numbers may lose precision.
8. Synthetic validation data must never be labelled as live analytical data.

## 6. Integration Dependencies

| Dependency | Current finding |
|---|---|
| Analytics billing interface | Available |
| Python billing adapter | Implemented |
| Daily Unit Economics calculator | Implemented |
| Production billing data access | Not confirmed |
| Backend/API implementation | Not confirmed |
| Dashboard API integration | Not implemented |
| Monthly distinct-user source | Not confirmed |
| Production telemetry source | Not confirmed |

## 7. Decisions Required Before Integration

1. Define the meaning and calculation of Dashboard `totalCost`.
2. Decide whether BilledCost is a separate Unit Economics calculation or a reconciliation-only measure.
3. Approve the mapping from Python status fields to Dashboard `qualityFlag`.
4. Confirm the approved source for monthly distinct users.
5. Agree on financial value serialization: decimal strings or JSON numbers.
6. Confirm the backend/API owner and API response contract.
7. Confirm production billing and telemetry data availability.

## 8. Proposed Ownership

- Analytics Engineering: canonical billing input and ingestion.
- Unit Economics: billing adapter, allocation calculations and metric validation.
- Backend/API owner: expose validated results and handle serialization.
- Dashboard team: consume the agreed API contract and implement the UI.
- Data/Telemetry owner: provide approved telemetry and monthly distinct-user data.

## 9. Current Conclusion

The Dashboard frontend contract has been inspected, and the main differences between its expected Unit Economics records and the existing Python calculator output have been identified.

The current implementation is not ready for direct Dashboard integration.

The next step is to resolve the contract decisions, confirm production dependencies and agree on the API boundary before making integration changes.

**Review status:** Contract inspection completed; integration decisions pending.
