# Unit Economics Input Requirements

## 1. Overview

The Unit Economics calculation module and DuckDB billing adapter have been implemented and tested against the synthetic billing interface provided by Analytics Engineering. Synthetic integration validation has also been completed, covering eligible and rejected billing records, calculated metrics, unallocated costs, unmatched telemetry, and data-quality checks.

Production billing integration remains pending because the actual FOCUS Parquet dataset and confirmed production billing interface are not yet available to the Unit Economics module. Real application telemetry and approved production cost-allocation mappings are also pending.

## 2. Current Data Pipeline Status

### Data Engineering

Data Engineering provides a converter that writes the 44-column FOCUS billing dataset to:

`data/processed/focus_data_raw.parquet`

The converter reads source columns as strings and preserves the source fields in Parquet format.

The generated Parquet file and `data/processed/` directory are excluded from Git. Therefore, pushing or sharing the GitHub branch does not make the actual dataset available to other team members.

The Parquet file is not currently available in my local project directory. Its availability through a shared location still needs confirmation.

### Analytics Engineering

The Analytics Engineering branch contains:

- DuckDB database connection and initialization code.
- Database schema initialization for `meta`, `raw`, `stg`, `int`, and `mart`.
- Typed billing schema definitions for `stg.billing_charges`.
- Decimal, manifest, and Parquet validation code.
- Small fixture-ingestion functionality for development and testing.
- Integration documentation describing proposed Unit Economics inputs and outputs.

The following synthetic integration package has now been provided:

- Populated DuckDB database containing `mart.unit_economics_billing_input`.
- Documented 25-column billing interface schema.
- 14 synthetic billing records, of which 9 are eligible.
- Database connection instructions and Python examples.
- Sample SQL queries and synthetic allocation and telemetry inputs.
- Expected calculation results and validation evidence.

The Unit Economics module has been tested directly against this synthetic interface.

**Remaining limitations:**

- The supplied billing records are synthetic, not production data.
- Production Parquet-to-DuckDB ingestion has not been demonstrated by the Unit Economics module.
- Actual production billing-data access has not been confirmed.
- Production billing eligibility rules and billing-record uniqueness need confirmation.
- Production database access and refresh methods remain pending.
- Real application telemetry and approved resource-to-application allocation mappings are not yet available.

**Conclusion:** The synthetic DuckDB billing interface is available and has been successfully integrated and validated with the Unit Economics module. Production billing integration and real-world data validation remain pending.

## 3. Questions for Data Engineering and Analytics Engineering

## Questions for Data Engineering and Analytics Engineering

The following details need confirmation to complete the production integration of Unit Economics with the shared billing dataset.

1. **Production Parquet loading:** How will Data Engineering's final Parquet output be made available to Analytics Engineering, and how will it be loaded into the shared DuckDB database through `stg.billing_charges`?

2. **Field mapping and data types:** Will Analytics Engineering preserve the agreed source-to-staging field mappings and apply the required data types when loading the production Parquet file?

3. **Billing interface:** Will Analytics Engineering provide the agreed `mart.unit_economics_billing_input` view for Unit Economics, or will another table/interface be used? Please confirm its final schema and availability.

4. **Allocation mappings:** Who will provide, approve, and maintain the application/resource cost allocation mappings required by Unit Economics?

5. **Production data access:** When will the production billing dataset and the final shared DuckDB interface be available for integration testing?

## 4. Billing Fields Required by Unit Economics

The Data Engineering source contains the following fields. The Parquet converter preserves them as strings. Analytics has defined the corresponding typed staging fields for the planned `stg.billing_charges` table.

| Data Engineering source field | Unit Economics use | Analytics staging field |
|---|---|---|
| `EffectiveCost` | Primary cost measure for Unit Economics | `effective_cost` — `DECIMAL(24,13)` |
| `BilledCost` | Invoice reconciliation | `billed_cost` — `DECIMAL(24,13)` |
| `BillingCurrency` | Keep cost amounts separate by currency | `billing_currency` — `VARCHAR` |
| `ChargePeriodStart` | Source for reporting date | `charge_period_start_local` — `TIMESTAMP`; raw and UTC companion fields are also defined |
| `ServiceName` | Service-level cost grouping | `service_name` — `VARCHAR` |
| `ResourceId` | Resource identification and allocation mapping | `resource_id` — `VARCHAR` |
| `ProviderName` | Provider-aware resource identification | `ProviderName` — `VARCHAR` |
| `BillingAccountId` | 	Provider-scoped billing account identification | `BillingAccountId` — `VARCHAR` |

The synthetic Analytics interface contains 25 columns. Its actual column names and physical types should be taken from the supplied interface schema rather than assumed to match the original FOCUS source fields.

### Reporting Date

`UsageDate` is not a source billing column.

It must be derived from the approved interpretation of `ChargePeriodStart`, using the agreed reporting timezone and calendar.

The raw source value should be retained for traceability. The local or UTC timestamp field must not be selected for reporting until the timezone interpretation is confirmed.

## 5. Proposed Development Direction

The following describes the intended integration approach. These are proposals, not completed production interfaces.

- Use Data Engineering's Parquet output as the billing-data exchange file.
- Have Analytics load the Parquet data into the typed `stg.billing_charges` table.
- Use the populated Analytics database or an agreed interface as the billing input for Unit Economics.
- Use CSV files for initial development and testing.
- Use `EffectiveCost` as the primary Unit Economics cost measure.
- Use `BilledCost` for invoice reconciliation.
- Aggregate costs separately by `BillingCurrency`.
- Derive `UsageDate` only after the reporting timezone and calendar are approved.
- Keep billing ingestion, validation, and normalization under the responsibility of the owning engineering teams.

## 6. Separate Inputs Required

Billing data alone cannot calculate cost per active user or cost per API call.

Unit Economics also requires separate application and usage data.

| Required input | Purpose | Current status |
|---|---|---|
| Application IDs | Identify the application associated with usage and allocated costs |	Synthetic inputs available; production source pending |
| Business-unit mappings | Associate applications with business units | Final source and mapping pending |
| DAU | Calculate cost per active user | Synthetic telemetry tested; real source pending |
| API calls | Calculate cost per API call | Synthetic telemetry tested; real source pending |
| Resource-to-application allocation mappings | Allocate cloud costs to applications | Synthetic mappings tested; approved production mappings pending |

## 7. Unit Economics Module Responsibilities

The Unit Economics module will:

- Consume billing records supplied through the agreed Analytics interface.
- Consume separately provided telemetry and allocation mappings.
- Calculate cost per active user.
- Calculate cost per API call.
- Calculate daily cloud cost change.
- Keep different billing currencies separate.
- Handle missing telemetry, zero denominators, unmatched records, and unallocated costs.
- Provide structured outputs for downstream dashboard integration.

The module will not:

- Ingest the original FOCUS billing dataset.
- Convert the full billing dataset to Parquet.
- Clean or normalize raw billing records.
- Reimplement Analytics' Parquet validation.
- Create a duplicate billing database.
- Assume missing telemetry means zero usage.

Data-quality problems in the supplied billing records must be reported to the team responsible for that data.

The current implementation rejects duplicate telemetry records to prevent ambiguous usage calculations. Duplicate billing records are not currently rejected or deduplicated by the Unit Economics module. The billing interface's uniqueness guarantee and duplicate-handling policy must therefore be confirmed with Analytics Engineering before production integration.

## 8. Integration Architecture

The intended data flow is:

```text
Data Engineering
      |
      | 44-column FOCUS source dataset
      | Production Parquet output (pending handoff)
      v
Analytics Engineering
      |
      | Parquet validation
      | Typed DuckDB staging schema
      | stg.billing_charges
      | Agreed billing interface
      v
Unit Economics & ML
      |
      | Billing adapter
      | Synthetic billing interface (validated)
      | Production billing interface (pending)
      | Allocation mappings
      | Usage telemetry
      v
Unit Economics Calculation Module
      |
      | Cost per Active User
      | Cost per API Call
      | Daily Cloud Cost Change
      | Data-quality and allocation statuses
      v
Structured Unit Economics Outputs
      |
      v
Dashboard Development
```

The Unit Economics calculation module and billing adapter have been tested together using Analytics Engineering's synthetic DuckDB interface. Production billing integration, real telemetry integration, and approved allocation mappings remain pending.

## 9. Current Status and Next Actions

| Component | Current Status |
|---|---|
| Data Engineering Parquet converter | Available |
| FOCUS source schema (44 columns) | Documented |
| Production Parquet file shared with Unit Economics | Pending confirmation |
| Analytics Engineering DuckDB connection | Implemented |
| Typed billing schema | Defined |
| Parquet validation | Implemented by Analytics Engineering |
| Small fixture ingestion | Available |
| Synthetic DuckDB billing database | Provided and verified |
| Synthetic billing interface (`mart.unit_economics_billing_input`) | Available (25 columns) |
| Synthetic billing records | 14 records (9 eligible, 5 rejected) |
| DuckDB billing adapter | Implemented and tested |
| Production Parquet-to-DuckDB integration | Pending |
| Unit Economics calculation module | Implemented and pushed |
| Unit Economics automated tests | 20 previously passed |
| Synthetic integration validation | Completed |
| Effective-date allocation logic | Implemented and tested synthetically |
| Real telemetry source (DAU and API calls) | Pending |
| Production application IDs and business-unit mappings | Pending |
| Approved resource-to-application allocation mappings | Pending |
| Dashboard integration | Pending |

### Testing and Validation Results

### Testing and Validation Results

The Unit Economics calculation module and DuckDB billing adapter have previously passed 20 automated unit tests.

| Test Category | Tests Passed | Coverage |
|---|---:|---|
| Unit Economics calculations | 14 | Cost metrics, allocation, telemetry, currencies, and effective-date allocation |
| DuckDB billing adapter | 6 | Billing record loading, eligibility, lineage, data types, and integration |
| **Total** | **20** | **All tests passed** |

**Additional synthetic validation:**

- 9 eligible and 5 rejected billing records verified.
- 4 Unit Economics metric outputs verified.
- 1 unallocated cost case verified.
- 1 unmatched telemetry case verified.
- Effective-date allocation boundaries tested as inclusive.
- Allocation date gaps correctly produce unallocated costs.
- Overlapping allocation periods are rejected.
- Duplicate telemetry records are rejected.
- Decimal precision and native date values are preserved.

**Automated test execution:**

```bash
py -3.13 -m unittest discover -s tests -v
```

**Additional integration validation:**

```bash
py -3.13 scripts/validate_shared_synthetic_unit_economics.py
```

**Current Position:** The Unit Economics module, DuckDB billing adapter, and synthetic integration validation have been implemented and tested. Previously recorded unit-test results show 20 passing tests. Production billing integration, real telemetry, and approved production allocation mappings remain pending.

### Immediate Next Actions

**Data Engineering:**

1. Confirm the location and availability of the generated production FOCUS Parquet file.
2. Share the Parquet dataset with Analytics Engineering through the agreed location.
3. Provide the corresponding manifest and file-validation evidence, including row count, file size, and checksums.

**Analytics Engineering:**

1. Provide access to the actual production billing dataset.
2. Confirm the production billing interface and whether it follows the synthetic 25-column schema.
3. Confirm production billing eligibility rules and record uniqueness.
4. Confirm database access and refresh methods.

**Unit Economics & ML — Telemetry and Allocation:**

1. Identify the source of real application and usage telemetry.
2. Confirm application IDs and business-unit mappings.
3. Obtain real DAU and API-call data.
4. Obtain approved resource-to-application allocation mappings.

**Unit Economics & ML — Implementation:**

1. Integrate the production billing interface after the actual dataset and access method are confirmed.
2. Validate production billing records against the existing adapter and calculation requirements.
3. Test calculations using actual billing records and approved telemetry/allocation inputs.
4. Prepare and validate standardized outputs for Dashboard Development.

**Immediate Blockers:**

- Production Parquet file handoff and production billing access are pending.
- Real telemetry and approved production allocation mappings are pending.
- Production billing interface and duplicate-record policy require confirmation.
- 
**Final integration condition:** Unit Economics can connect to Analytics only after the actual billing records are accessible through an agreed interface. A schema definition or validation script alone is not sufficient.
