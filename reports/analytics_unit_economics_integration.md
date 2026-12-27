# Analytics to Unit Economics Integration

**Date:** 27 December 2026
**Branch:** unit-economics-ml
**Commit:** 62f1079

## 1. Objective

Integrate the Analytics Engineering billing interface with the Unit Economics calculation module through the approved billing input view.

## 2. Integration Components

- Analytics billing interface: `mart.unit_economics_billing_input`
- Unit Economics adapter: `src/billing_adapter.py`
- Unit Economics calculator: `src/unit_economics.py`
- Synthetic integration database: `finopsflow-ue-synthetic.duckdb`

The adapter loads billing records from the Analytics interface and separates eligible billing records from rejected records before calculation.

## 3. Validation Results

Synthetic billing snapshot:
- Total records: 14
- Ready records: 9
- Rejected records: 5

Unit Economics:
- Expected metrics: 4
- Actual metrics: 4
- Metric calculations matched the Analytics fixture.
- Unallocated USD cost: 10
- Unallocated cost reason: `missing_allocation`
- Provenance field: `logical_csv_record_ordinal`
- Unmatched telemetry matched the expected fixture in the integration validation.

## 4. Automated Tests

Command:

`py -3.13 -m unittest discover -s tests -v`

Result: 20 tests passed.

Additional validation:
- `git diff --check`: passed.
- Synthetic Analytics fixture integration: validated.
- Decimal-based cost calculations preserved.
- Currency separation preserved.
- Date-effective allocation handling preserved.

## 5. Important Limitations

This validation uses the Analytics synthetic DuckDB snapshot.

The following production dependencies remain open:
- Production Parquet handoff from Data Engineering.
- Approved production reporting-date policy.
- Production ingestion and lineage validation.
- Shared database access and refresh process.
- Production allocation and telemetry availability.

Synthetic fixture dates must not be treated as an approved production reporting policy.

## 6. Current Status

The synthetic Analytics-to-Unit-Economics contract integration is validated on the `unit-economics-ml` branch.

This does not represent completion of production end-to-end integration.

Dashboard integration will begin after the production data dependencies and output contract are reviewed.
