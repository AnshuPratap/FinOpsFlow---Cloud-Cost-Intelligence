# Unit Economics Input Requirements

## 1. Overview

The Unit Economics module consumes billing data prepared by Data Engineering and Analytics Engineering. It is responsible for calculating unit economics metrics using billing costs, application allocation mappings, and usage telemetry.

It does not own billing-data ingestion, cleaning, or normalization.

The current project has parts of the required infrastructure in place, but the complete data pipeline between Data Engineering, Analytics Engineering, and Unit Economics is not yet connected.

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

However, the following limitations were identified:

- Database initialization creates schemas but does not populate them with billing records.
- The fixture ingestion function is limited to small test fixtures (256 rows, 8 MiB total file size, and 16 artifacts).
- Production ingestion of the full Data Engineering Parquet dataset into `stg.billing_charges` has not been demonstrated.
- The proposed `mart.unit_economics_billing_input` and `mart.unit_economics_cost_context` interfaces are documented but not implemented.
- The proposed Analytics API is documentation, not an implemented FastAPI endpoint.
- The actual populated DuckDB database and its shared access method have not been verified.

**Conclusion:** Analytics Engineering has prepared important database and validation infrastructure, but a working, populated billing-data interface for Unit Economics is not yet confirmed.

## 3. Questions for Data Engineering and Analytics Engineering

The following details need confirmation before Unit Economics can connect to the shared dataset.

1. **Parquet loading:** How will Data Engineering's Parquet output be loaded into the Analytics DuckDB database and made accessible through `stg.billing_charges`?

2. **Field mapping:** Will Analytics preserve the source-to-staging field mappings and apply the defined data types when loading the Parquet file?

3. **Database availability:** Where will the populated DuckDB database be stored, and how will Unit Economics access it?

4. **Reporting timezone:** What timezone evidence applies to `ChargePeriodStart`, and which reporting timezone and calendar should Unit Economics use?

5. **Billing interface:** Will Analytics implement the proposed `mart.unit_economics_billing_input` view, or provide another agreed table or interface?

6. **Telemetry source:** Which team will provide the separate application and usage inputs, including App IDs, business-unit mappings, DAU, and API calls?

7. **Allocation mappings:** Who will provide and maintain the application/resource cost allocation mappings required by Unit Economics?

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
| Application IDs | Identify the application associated with usage and allocated costs | Source not confirmed |
| Business-unit mappings | Associate applications with business units | Source not confirmed |
| DAU | Calculate cost per active user | Real telemetry source not confirmed |
| API calls | Calculate cost per API call | Real telemetry source not confirmed |
| Resource-to-application allocation mappings | Allocate cloud costs to applications | Final mapping source not confirmed |

The existing telemetry CSV is illustrative. It does not establish the availability of production telemetry.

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

## 8. Integration Architecture

The intended data flow is:

```text
Data Engineering
      |
      | 44-column FOCUS Parquet output
      v
Analytics Engineering
      |
      | Parquet validation
      | Typed DuckDB staging table
      | stg.billing_charges
      |
      | Agreed billing interface
      v
Unit Economics & ML
      |
      | Billing records
      | Application allocation mappings
      | Usage telemetry
      |
      | Unit Economics calculations
      v
Structured Unit Economics Outputs
      |
      v
Dashboard Development
```

The Parquet-to-DuckDB loading step, populated billing interface, and production telemetry connection still need to be completed or confirmed.

## 9. Current Status and Next Actions

| Component | Current status |
|---|---|
| Data Engineering Parquet converter | Available |
| 44-column FOCUS source structure | Documented |
| Generated Parquet file available locally | Not currently available |
| Analytics DuckDB connection and initialization | Implemented |
| Typed `stg.billing_charges` schema | Defined |
| Parquet validation functionality | Implemented |
| Small fixture ingestion | Implemented with strict limits |
| Full production Parquet-to-DuckDB ingestion | Not demonstrated |
| Populated shared `stg.billing_charges` table | Not verified |
| Unit Economics billing mart view | Proposed, not implemented |
| Analytics FastAPI endpoint | Proposed, not implemented |
| Real telemetry source | Not confirmed |
| Application allocation mappings | Not confirmed |
| Unit Economics calculation module | Developed; integration pending |
| Dashboard integration | Pending actual Unit Economics outputs |

### Immediate Next Actions

**Analytics Engineering:**
1. Confirm the location and availability of the actual billing dataset.
2. Implement the production loading process from Parquet into `stg.billing_charges`.
3. Confirm the final staging schema and source-to-staging mappings.
4. Provide the database access method and instructions for Unit Economics.
5. Confirm whether the proposed `mart.unit_economics_billing_input` view will be implemented.
6. Confirm the reporting timezone and calendar.

**Data Engineering:**
1. Confirm where the generated Parquet file can be accessed.
2. Confirm the final output location and how the file will be shared with Analytics.

**Unit Economics & ML — Telemetry and Allocation Ownership:**
1. Identify the source of real application and usage telemetry.
2. Provide App IDs, business-unit mappings, DAU, and API calls.
3. Provide the resource-to-application allocation mappings.

**Unit Economics & ML:**
1. Keep the existing calculation module independent of billing ingestion.
2. Develop an Analytics connector once the actual database access method and final schema are confirmed.
3. Convert the retrieved billing records into the input format expected by the existing calculation function.
4. Test the integration using actual billing records and telemetry.
5. Provide structured outputs for Dashboard Development.

**Final integration condition:** Unit Economics can connect to Analytics only after the actual billing records are accessible through an agreed interface. A schema definition or validation script alone is not sufficient.