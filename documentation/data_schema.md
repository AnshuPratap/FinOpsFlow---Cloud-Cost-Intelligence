# FinOpsFlow Data Schema

> **Status:** Proposed shared schema refinement with Unit Economics & ML schema additions;Physical types, validation policies, and the telemetry, cost allocation, and unit economics output contracts are provisional and require team review and runtime validation.

The table preserves the 44 raw billing columns, source order, and field meanings. Keep the source CSV and original field text available for replay and audit. Database types below describe the proposed curated layer. Ingestion metadata is kept separately from the source CSV contract.

The pinned [FOCUS 1.0 reference sample](https://github.com/FinOps-Open-Cost-and-Usage-Spec/FOCUS-Sample-Data/blob/adbdd17a132984d6e8583c149c236d2199c3f5bc/FOCUS-1.0/README.md) had 5,488,359 records, zero malformed CSV records, and a 44/44 exact header match. It includes all 43 standard FOCUS 1.0 columns and the custom source column `Id`. These are sample findings. Full FOCUS 1.0 conformance has not been established.

| Column Name | Source / Proposed Curated Type | Description |
|---|---|---|
| `AvailabilityZone` | String | Availability zone associated with the billed resource or usage. |
| `BilledCost` | Decimal → DuckDB `DECIMAL(24,13)`, ClickHouse `Decimal(24,13)` | Cost amount billed for the charge. |
| `BillingAccountId` | String | Identifier of the billing account. |
| `BillingAccountName` | String | Display name of the billing account. |
| `BillingCurrency` | String | Currency code used for the billed amount. |
| `BillingPeriodEnd` | Source timestamp text → curated UTC instant | End boundary of the billing period. |
| `BillingPeriodStart` | Source timestamp text → curated UTC instant | Start boundary of the billing period. |
| `ChargeCategory` | String | Category that classifies the charge. |
| `ChargeClass` | String | Classification of the charge within its category. |
| `ChargeDescription` | String | Description supplied for the charge. |
| `ChargeFrequency` | String | Frequency at which the charge is billed. |
| `ChargePeriodEnd` | Source timestamp text → curated UTC instant | End boundary of the period covered by the charge. |
| `ChargePeriodStart` | Source timestamp text → curated UTC instant | Start boundary of the period covered by the charge. |
| `CommitmentDiscountCategory` | String | Category of the associated commitment discount. |
| `CommitmentDiscountId` | String | Identifier of the commitment discount. |
| `CommitmentDiscountName` | String | Name of the commitment discount. |
| `CommitmentDiscountStatus` | String | Status of the commitment discount. |
| `CommitmentDiscountType` | String | Type of commitment discount. |
| `ConsumedQuantity` | Decimal → DuckDB `DECIMAL(35,17)`, ClickHouse `Decimal(35,17)` | Quantity of the resource or service consumed. |
| `ConsumedUnit` | String | Unit used to measure consumed quantity. |
| `ContractedCost` | Decimal → DuckDB `DECIMAL(24,13)`, ClickHouse `Decimal(24,13)` | Cost calculated using contracted pricing. |
| `ContractedUnitPrice` | Decimal → DuckDB `DECIMAL(18,12)`, ClickHouse `Decimal(18,12)` | Contracted price per pricing unit. |
| `EffectiveCost` | Decimal → DuckDB `DECIMAL(24,13)`, ClickHouse `Decimal(24,13)` | Effective cost attributed to the charge. |
| `InvoiceIssuerName` | String | Name of the entity issuing the invoice. |
| `ListCost` | Decimal → DuckDB `DECIMAL(24,13)`, ClickHouse `Decimal(24,13)` | Cost calculated using list pricing. |
| `ListUnitPrice` | Decimal → DuckDB `DECIMAL(26,19)`, ClickHouse `Decimal(26,19)` | List price per pricing unit. |
| `PricingCategory` | String | Category describing the applied pricing. |
| `PricingQuantity` | Decimal → DuckDB `DECIMAL(24,13)`, ClickHouse `Decimal(24,13)` | Quantity used to calculate the charge. |
| `PricingUnit` | String | Unit used for the pricing quantity or unit price. |
| `ProviderName` | String | Name of the cloud or service provider. |
| `PublisherName` | String | Name of the publisher associated with the service or SKU. |
| `RegionId` | String | Identifier of the region. |
| `RegionName` | String | Display name of the region. |
| `ResourceId` | String | Identifier of the billed resource. |
| `ResourceName` | String | Display name of the billed resource. |
| `ResourceType` | String | Type of the billed resource. |
| `ServiceCategory` | String | Category of the billed service. |
| `Id` | String | Source identifier for this record or charge. Uniqueness across exports is unverified. |
| `ServiceName` | String | Name of the billed service. |
| `SkuId` | String | Identifier of the SKU. |
| `SkuPriceId` | String | Identifier of the SKU price record. |
| `SubAccountId` | String | Identifier of the associated sub-account. |
| `SubAccountName` | String | Display name of the associated sub-account. |
| `Tags` | Source text → validated JSON object | Resource tags represented as key-value pairs. Preserve original text and JSON value types. |

## Decimals and financial arithmetic

Observed maxima are listed as precision / scale / integer digits. Individual maxima can come from different rows.

| Fields | Observed maxima |
|---|---:|
| `BilledCost`, `EffectiveCost`, `ListCost`, `ContractedCost` | 15 / 11 / 4 |
| `ContractedUnitPrice` | 14 / 11 / 3 |
| `ListUnitPrice` | 17 / 17 / 3 |
| `ConsumedQuantity` | 30 / 15 / 15 |
| `PricingQuantity` | 18 / 11 / 7 |

- Parse exact fixed-point values from source text. Check range and significant fractional digits before casting. Keep negative credits and adjustments, preserve original text, and flag values outside the proposed type. Aggregate quantities only across compatible units. Unit prices are rates.
- For monetary sums, widen inputs and verify a result of DuckDB `DECIMAL(38,13)` or ClickHouse `Decimal(38,13)`. Bound the sum using absolute amounts or group size times maximum absolute amount. Check intermediate widths for price × quantity and allocations. Validate result types and overflow behavior on the selected engine versions, especially ClickHouse Decimal128/256.
- DuckDB decimal division produces floating-point results. ClickHouse decimal division drops excess fractional digits. Agree on exact arithmetic for reconciled derived measures, an explicit scale and rounding rule, and a zero-denominator outcome. Preserve wider inputs in raw text and review the portable result contract if DuckDB's 38-digit limit is exceeded. [DuckDB decimal arithmetic](https://duckdb.org/docs/2.0/sql/data_types/numeric) · [ClickHouse decimal arithmetic](https://clickhouse.com/docs/reference/data-types/decimal)

## Timestamp and reporting periods

Preserve the source strings for `BillingPeriodStart`, `BillingPeriodEnd`, `ChargePeriodStart`, and `ChargePeriodEnd`. The sample values are offset-free `YYYY-MM-DD HH:MM:SS`. Timezone provenance must be verified per export before normalization to DuckDB `TIMESTAMPTZ` or ClickHouse `DateTime64(6, 'UTC')`. Retain unresolved values for currency reconciliation and flag them for time-based outputs. Validate precision and ambiguous or nonexistent local times when named zones apply. [FOCUS date/time format](https://focus.finops.org/docs/specification/v1-0/attributes/date-time-format/)

Use half-open periods `[start, end)`. Exclude unreadable or reversed intervals from time views and flag zero-length or unusually long cross-period intervals for review. The provisional calendar uses charge start for daily and monthly expenditure and billing-period boundaries for invoice reconciliation. The reporting timezone, point-charge exceptions, and any interval proration or residual rounding require team agreement.

## Validation and nullability

| Layer | Proposed handling |
|---|---|
| Raw | Keep the original file and tokens, including uppercase `NULL`, quoted empty strings, unquoted missing fields, and legitimate zeros. |
| Validated staging | Parse with quote-aware classification. Record typing, range, presence, and conditional rule results alongside the original token or its source reference. Apply source-specific null mappings only after approval. |
| Curated | Use typed values and applicable rules. Withhold invalid rows or affected metrics under the agreed severity policy. Preserve raw rows and maintain reversible quarantine. |

| Fields | Proposed checks and sample evidence |
|---|---|
| `BilledCost`, `EffectiveCost`, `BillingAccountId`, `ProviderName`, `ServiceName`, `ChargeCategory`, period boundaries | Require valid values in the applicable curated output. Preserve category spelling and flag unapproved variants, including 115 lowercase `usage` records in the sample. |
| `BillingCurrency`, `ServiceCategory` | Require valid values for the applicable curated output. The sample had 227 and 1,545 quoted empty strings, respectively. |
| `ChargeFrequency`, `ContractedCost`, `ListCost`, `InvoiceIssuerName`, `PublisherName` | FOCUS 1.0 disallows nulls when these fields are present. The sample had 115, 36,416, 259, 115, and 1,243 literal `NULL` tokens, respectively. Column presence for `ChargeFrequency` is recommended. |
| `ChargeClass`, `ConsumedQuantity`, `ConsumedUnit` | Require null charge class outside prior-period corrections. Check quantity on measured non-correction usage and verify the associated unit. Review 12,740 `Adjustment` rows with quantity separately from the lowercase `usage` rows. |
| Commitment discount fields | Check provider capability and field applicability. Require a null status if the discount ID is absent, and a status for applicable Usage with a discount ID. |
| Pricing fields and unit prices | Apply field-specific conditions and check quantity/unit consistency. The sample had 515 literal `NULL` tokens in each of `PricingQuantity` and `PricingUnit`, and 259 quoted empty `ListUnitPrice` values. |
| Account and resource dimensions, region, SKU, tags | Retain justified absences and validate provider-dependent fields. For example, require `ResourceId` when the provider assigns one. |

Report exceptions by source and rule with ingestion identity, field, rule version, severity, and affected outputs. Team review must resolve which exceptions block an entire curated row or only a metric. [FOCUS 1.0 column rules](https://github.com/FinOps-Open-Cost-and-Usage-Spec/FOCUS_Spec/tree/v1.0/specification/columns) · [FOCUS null handling](https://focus.finops.org/docs/specification/v1-0/attributes/null-handling/)

## Source identity and replay

All 5,488,359 sample `Id` values were unique within that file and matched their 1-based record ordinal. Keep `Id` as source metadata. The proposed ingestion identity is `(source_namespace, original_file_sha256, logical_csv_record_ordinal)`. Use an agreed feed or provider/account namespace and the original file checksum. Count logical data records before filtering and exclude the header from the ordinal.

Within a namespace, byte-identical replays reproduce the same keys. Recompression can change the checksum, and overlapping exports can contain the same charge under distinct ingestion keys. Validate business-key candidates across providers, accounts, periods, and exports before approving deduplication. The proposed identity adds no required CSV columns.

## Tags

The sample had 3,752,268 JSON objects, 1,736,090 literal `NULL` markers, and one unexpected JSON string. The sample's object members were strings. Preserve original key spelling, whitespace in keys, scalar value types, and JSON nulls. Validate object shape and detect duplicate keys before any parsing step can collapse them. Log exceptional values with a source reference.

| Layer | Proposed representation |
|---|---|
| Raw CSV | Original text and token state |
| Normalized Parquet | Raw UTF-8 text and nullable validated JSON text |
| DuckDB | Raw `VARCHAR` and validated `JSON` |
| ClickHouse | Raw `String` and validated `Nullable(String)` containing JSON text |

Tag extraction and business-unit mappings require team agreement. [FOCUS key-value format](https://focus.finops.org/docs/specification/v1-0/attributes/key-value-format/)

## Currency, provider and reconciliation

Group signed amounts by `BillingCurrency` and keep billed and effective measures separate. Validate ISO 4217 codes and report missing or invalid currency in separate quality buckets. Preserve provider source names for AWS, Google Cloud, Microsoft, and Oracle. Keep account and resource joins provider-aware while supporting common analytics across providers. Provider aliases and any FX conversion need separate approval. [FOCUS currency codes](https://focus.finops.org/docs/specification/v1-0/attributes/currency-code-format/)

| Pinned sample currency bucket | Rows | Exact raw `BilledCost` | Exact raw `EffectiveCost` |
|---|---:|---:|---:|
| USD | 5,488,132 | 103121.71404690744 | 74923.43740661209 |
| Missing | 227 | 0 | 0 |

USD was the sample's only populated currency. Use these sample-specific totals as exact regression references. Publish counts and cost totals by currency and measure for raw, curated, and excluded or quarantined records, plus signed transformation deltas and a separate count of unparseable amounts. For parseable amounts at the same currency grain, reconcile `raw = curated + excluded original amounts + (included original amounts - curated amounts)`. Preserve missing costs and format totals only at presentation.

## Downstream integration and review

| Module | Contract implications |
|---|---|
| Data Engineering | Preserve raw sources, provenance, replay identity, and validation evidence. Keep normalized output compatible with the 44-column source. |
| Database & Analytics Engineering | Verify physical types and arithmetic, implement agreed validation, and publish reconciled analytical outputs. |
| Unit Economics & Machine Learning | Calculation prototype, billing adapter, synthetic integration, and edge-case validation implemented. Production billing, approved allocation mappings, real telemetry, and final dashboard output integration remain pending. |
| Dashboard Development | Use agreed calendar, currency filters, billed/effective definitions, data-quality indicators, and presentation rounding. |

Pending team decisions include the reporting timezone and calendar; cost allocation and tag-to-application or business-unit mappings; telemetry sources, application mapping, and data availability; approval of EffectiveCost for Unit Economics and BilledCost for invoice reconciliation; currency conversion policy; decimal precision, rounding, and derived calculation rules; null handling and quarantine severity; category and provider aliases; cross-export identity and deduplication; and reconciliation acceptance criteria. Database runtime validation remains pending.The synthetic DuckDB billing interface and adapter have been implemented and validated; production Parquet loading and access through the shared Analytics database still require confirmation. The final dashboard output schema, including metric grain, status fields, decimal precision, and rounding, must be agreed upon before production integration.

## Telemetry Schema

> **Suggested reporting grain:** One record per `UsageDate` and `ApplicationId` (and `BusinessUnit` where applicable). Keep customer-level data only if source telemetry supports it and the team approves its use. Daily cost and telemetry joins use one team-approved reporting timezone; verify source timezone before UTC conversion.

| Field | Suggested type | Meaning / rule |
|---|---|---|
| `UsageDate` | `DATE` | Application usage date in the approved reporting calendar. |
| `ApplicationId` | `VARCHAR` | Stable application identifier used by telemetry, allocation, and reporting. |
| `BusinessUnit` | `VARCHAR` | Department or business unit, when supplied by the source or approved mapping. |
| `ActiveUsers` | `BIGINT` | Daily active-user count; define the activity event and distinct-user rule. |
| `ApiCalls` | `BIGINT` | Daily API-call count; define included call types and exclusions. |
| `CustomerId` | `VARCHAR` (optional) | Include only when telemetry has customer-level information and its use is approved. |

## Cost Allocation Schema

| Field | Suggested type | Meaning / rule |
|---|---|---|
| `ProviderName` | `VARCHAR` | Provider namespace (for example, AWS, Microsoft, Google Cloud, or Oracle). |
| `BillingAccountId` | `VARCHAR` | Provider-scoped billing account identifier. |
| `ResourceId` | `VARCHAR` | Provider-scoped resource identifier, when available. |
| `ApplicationId` | `VARCHAR` | Application receiving the mapped share of cost. |
| `AllocationMethod` | `VARCHAR` | Direct or shared; record the approved method. |
| `AllocationWeight` | `DECIMAL` | Share assigned to this target; shared weights must sum to 1 per resource and effective period. |
| `EffectiveFrom` | `DATE` | Inclusive start of mapping validity. |
| `EffectiveTo` | `DATE` | Exclusive end date of mapping validity; null supports an open-ended current mapping. |

When no valid mapping exists, retain the cost as unallocated and report it separately; do not assign it arbitrarily. Extract only allocation tags approved, after validating tag keys and values.

## Unit Economics Output Schema

> **Proposal status:** This is the proposed dashboard-facing output interface from Unit Economics & ML. The calculation prototype currently produces its own metric output structure; conversion to this proposed schema requires further integration work.

The output carries time, application, currency, cost definition, and denominator together so a unit-cost figure remains interpretable. Daily cost and telemetry joins use one team-approved reporting timezone; verify source timezone before UTC conversion. Define monthly denominators separately; monthly active users are not automatically the sum of daily active users.

| Field | Suggested type | Meaning / rule |
|---|---|---|
| `UsageDate` | `DATE` | Daily reporting date after the approved timezone and attribution rule are applied. |
| `ApplicationId` | `VARCHAR` | Application identifier; use the approved telemetry/allocation key. |
| `BillingCurrency` | `VARCHAR` | Currency of the source cost (validate as ISO 4217); never aggregate currencies together. |
| `CostMeasure` | `VARCHAR` | `EffectiveCost` or `BilledCost`; label which field produced the metric. The proposal recommends `EffectiveCost` for unit economics and retaining `BilledCost` for invoice reconciliation. |
| `TotalCost` | `DECIMAL` | Currency-qualified cost before application allocation, at the defined reporting grain. |
| `AllocatedCost` | `DECIMAL` | Cost assigned to this application under the approved allocation mapping. |
| `DenominatorType` | `VARCHAR` | `ActiveUsers` or `ApiCalls` (or another explicitly approved measure). |
| `DenominatorValue` | `BIGINT` / `DECIMAL` | Denominator value for the same application and reporting date. |
| `UnitCost` | `DECIMAL` | `AllocatedCost` divided by `DenominatorValue`; null or flagged when the denominator is zero or unavailable. |

**Calculation and quality rules to approve:** Denominator and allocated cost must share application and date grain; do not divide by zero; retain a quality/status indicator for missing telemetry, unallocated spend, or invalid cost rows; keep calculation precision separate from dashboard display rounding.

## Changing the schema

Suggest changes through a PR from a feature branch. Ask affected module owners to review it before merging.
