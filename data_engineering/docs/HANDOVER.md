# FinOpsFlow — Data Engineering Handover Document

**Target Audience**: Database Engineering, Analytics Engineering, and Dashboard Teams

---

## 1. Input Files

| Input File | Format | Size | Role |
|---|---|---|---|
| `FOCUS-Sample-Data-lfs/FOCUS-1.0/focus_data_table.csv.gz` | Gzipped CSV | 496,305,507 bytes (~473.31 MB) | Primary full-scale FOCUS 1.0 input (`5,488,359` rows, 44 columns; AWS, Microsoft, Oracle, Google Cloud) |
| `data/sample/focus/focus_data_table.csv` | Uncompressed CSV | 4,133,203,822 bytes (~3.85 GiB) | Uncompressed copy of full dataset (untouched) |
| `data/sample/focus/focus_sample.csv` | CSV | 755,423 bytes | 1,000-row quick sample (untouched) |

> **Important**: Original raw inputs are read-only and never modified by any pipeline script. Currently, no native raw AWS CUR or native Azure billing exports are in the repository; all current inputs are pre-formatted FOCUS 1.0 sample data.

---

## 2. Pipeline Execution

### Full End-to-End Command

```powershell
python -m data_engineering.pipeline `
  --input FOCUS-Sample-Data-lfs/FOCUS-1.0/focus_data_table.csv.gz `
  --provider FOCUS `
  --chunksize 100000
```

### Pipeline Stages Executed
1. **Exact Header Validation & Independent Logical Counting**: Validates raw CSV headers (rejecting missing, extra, reordered, or duplicate headers) and counts logical records independently via streaming `csv.reader` (handling multiline quoted fields).
2. **Ingestion & Manifest**: Computes SHA-256 checksum, detects duplicate files, counts rows/chunks (`focus_ingestion_manifest.json`).
3. **Raw Staging**: Streams CSV/CSV.GZ into Snappy Parquet (`focus_raw_ingested.parquet`) keeping all 44 raw string columns plus `_source_provider`, `_source_file`, and deterministic 1-based `int64` `_record_ordinal`.
4. **Profiling**: Streams batches to profile missing tokens (`""` vs `"NULL"` vs `None`), `Decimal` precision, timestamp offsets, categories, `Tags` JSON validity, and duplicate `Id` counts.
5. **Cleaning, Normalization, Validation & Quarantine**:
   - Applies approved case normalizations (`ChargeCategory`, `ChargeFrequency`, `PricingCategory`).
   - Safely converts the double-encoded Python tuple-list `Tags` record (`Id='3'`) into JSON.
   - Enforces FOCUS 1.0 business rules, `Decimal128` precision/scale, period ordering, and `Id` uniqueness.
   - Splits invalid rows into `focus_quarantine.parquet` (raw values + `_record_ordinal` preserved) and valid rows into `focus_curated.parquet` (`Decimal128`, `timestamp[us]`, `x_Id`, `_record_ordinal`).
6. **Financial Reconciliation, Ordinal Verification & Unified Manifest**: Verifies `raw_rows == curated_rows + quarantined_rows`, exact `Decimal` sums per currency, `1..N` `_record_ordinal` coverage across raw/curated/quarantine, and emits `pipeline_run_manifest.json` with source & artifact SHA-256 hashes, file sizes, schemas, and reconciliation details.

---

## 3. Output Files & Locations

### Small Native Parquet Fixture (Mid Review / Integration Fixture)
Generated from `data/sample/focus/focus_sample.csv` (`1,000` rows) using the updated pipeline (`995` curated + `5` quarantined):
- **Fixture Curated Parquet**: `data_engineering/data/fixtures/focus_sample/processed/focus_curated.parquet` (`995` rows, 47 columns, 151,972 bytes)
- **Fixture Quarantine Parquet**: `data_engineering/data/fixtures/focus_sample/quarantine/focus_quarantine.parquet` (`5` rows, 50 columns, 17,022 bytes)
- **Fixture Raw Staged Parquet**: `data_engineering/data/fixtures/focus_sample/processed/focus_raw_ingested.parquet` (`1,000` rows, 47 columns, 165,756 bytes)
- **Fixture Unified Manifest**: `data_engineering/data/fixtures/focus_sample/manifests/pipeline_run_manifest.json` (contains source SHA-256, artifact SHA-256 hashes, file sizes, logical record counts, Arrow schemas, `_record_ordinal` validation, and reconciliation)
- **Fixture Reports**: `data_engineering/data/fixtures/focus_sample/reports/` (`focus_validation_report.json`, `focus_validation_issues.csv`, `reconciliation_report.json`, etc.)

### Full 5.49M-Row Deliverables (`data/processed/` & `data/quarantine/`)
> **Note**: The existing 5.49M-row Parquet files below were generated prior to adding `_record_ordinal` (curated has 46 columns; quarantine has 49 columns) and have not yet been regenerated pending team confirmation to re-run the ~40-minute full pipeline.

- **Curated Dataset**: `data/processed/focus_curated.parquet` (`5,464,053` rows, 46 columns, 327,494,530 bytes)
- **Quarantine Dataset**: `data/quarantine/focus_quarantine.parquet` (`24,306` rows, 49 columns, 1,266,314 bytes)
- **Raw Staged Dataset**: `data/processed/focus_raw_ingested.parquet` (`5,488,359` rows, 46 columns, 336,501,882 bytes)

### Manifests & Reports
- **Run Manifest**: `data_engineering/data/manifests/pipeline_run_manifest.json`
- **Ingestion Manifest**: `data_engineering/data/manifests/focus_ingestion_manifest.json`
- **Quarantine Manifest**: `data/quarantine/quarantine_manifest.json`
- **Validation Report & Issue Samples**: `data/reports/focus_validation_report.json`, `data/reports/focus_validation_issues.csv`
- **Financial Reconciliation**: `data/reports/reconciliation_report.json`, `data/reports/reconciliation_report.csv`
- **Data Profiling Reports**: `data/reports/focus_data_quality_profile.json`, `data/reports/focus_data_quality_profile.md`, `data/reports/focus_missing_value_profile.csv`, `data/reports/focus_numeric_timestamp_profile.csv`, `data/reports/focus_category_profile.csv`, `data/reports/focus_tags_profile.csv`, `data/reports/focus_tags_issues.csv`

---

## 4. Schema Summary for Downstream Teams

### Curated Parquet (`focus_curated.parquet`)
- **Columns**: **47 columns** in the updated pipeline & fixture (`46` columns in the earlier 5.49M run prior to `_record_ordinal`).
- **Primary / Record Identifier**: `x_Id` (`string` / `VARCHAR`, 0 nulls, unique per valid record). Renamed from raw `Id` to follow FOCUS 1.0 `x_` extension naming.
- **Lineage & Ordinal Columns**: `_source_provider` (`string`), `_source_file` (`string`), `_record_ordinal` (`int64`, 1-based logical source row index).
- **Decimal Columns** (never `float64`):
  - `BilledCost`, `EffectiveCost`, `ContractedCost`, `ContractedUnitPrice`, `ListCost`, `PricingQuantity` → `decimal128(38, 11)`
  - `ConsumedQuantity` → `decimal128(38, 15)`
  - `ListUnitPrice` → `decimal128(38, 17)`
- **Timestamp Columns**: `BillingPeriodStart`, `BillingPeriodEnd`, `ChargePeriodStart`, `ChargePeriodEnd` → `timestamp[us]` (timezone-naive; UTC not assumed without team confirmation).
- **Tags**: `Tags` → `string` containing valid JSON object or SQL `NULL` (0 invalid JSON objects in curated rows).

### Quarantine Parquet (`focus_quarantine.parquet`)
- Preserves all 44 raw columns as `string`, plus `_source_provider`, `_source_file`, `_record_ordinal` (`int64`), `_quarantine_reasons`, `_quarantine_details`, and `_quarantined_at_utc` (**50 columns** in the updated pipeline & fixture; `49` in the earlier 5.49M run).

---

## 5. How Other Teams Can Use the Outputs

### Database Engineering Team
- Load `data/processed/focus_curated.parquet` directly using DuckDB, PyArrow, or a Parquet-to-SQL loader (mapping `DECIMAL(38, 11/15/17)` → `NUMERIC(38, 11/15/17)`, `timestamp[us]` → `TIMESTAMP` without time zone, and `x_Id` as the unique record key).
- Decide whether to store `_source_provider` and `_source_file` in your target table or drop them in a view layer if your DDL strictly expects 44 columns.
- Load `data/quarantine/focus_quarantine.parquet` into a separate `quarantine` / audit table if the business needs visibility into rejected records.

### Analytics Engineering & Dashboard Teams
- Query `data/processed/focus_curated.parquet` directly with DuckDB:
  ```sql
  SELECT
      ProviderName,
      ServiceCategory,
      ChargeCategory,
      BillingCurrency,
      SUM(BilledCost) AS total_billed_cost,
      SUM(EffectiveCost) AS total_effective_cost
  FROM read_parquet('data/processed/focus_curated.parquet')
  GROUP BY ALL;
  ```
- Use `DATE_TRUNC('month', ChargePeriodStart)` on timestamp columns and `json_extract_string(Tags, '$.env')` on `Tags`.
- **Important Caveat**: Because `24,306` records are quarantined under strict FOCUS 1.0 validation, `focus_curated.parquet` currently excludes **all AWS Tax rows (`515`)**, **all Google Cloud rows (`115`)**, and **all Oracle Usage rows (`23,676`)**. Review Section 6 below with the team before publishing production executive totals.

---

## 6. Quarantined Records (`24,306` Rows) & Required Team Decisions

| Provider | Quarantine Reason | Rows | BilledCost (`USD` / `<MISSING>`) | EffectiveCost |
|---|---|---:|---:|---:|
| Oracle | `PRICING_CATEGORY_REQUIRED` (blank `PricingCategory` on `Usage` rows) | 23,449 | `1127.58989491238` USD | `925.00000000000` USD |
| AWS | `PRICING_CATEGORY_TAX` (`Tax` rows with `PricingCategory` set to `Dynamic`/`Other`) | 515 | `179.13000000000` USD | `180.00000000000` USD |
| Oracle | `MISSING_BILLINGCURRENCY\|PRICING_CATEGORY_REQUIRED` (blank `BillingCurrency` & `PricingCategory`) | 227 | `0.00000000000` (`<MISSING>`) | `0.00000000000` |
| Google Cloud | `MISSING_CHARGEFREQUENCY` (literal `"NULL"` in `ChargeFrequency`) | 115 | `3.10852600000` USD | `0.00000000000` USD |
| **Total** | | **24,306** | **1309.82842091238 USD** | **1105.00000000000 USD** |

### Pending Team Approvals
1. **Tax Rows (515 AWS rows)**: Should `Tax` rows with `PricingCategory` populated have `PricingCategory` nulled out and be promoted to curated, or stay quarantined?
2. **Oracle Usage & Currency Rows (23,676 rows)**: Should `PricingCategory` default to `'Other'`/`NULL` (and the 227 `$0.00` rows' currency be resolved) or remain quarantined?
3. **Google Cloud Rows (115 rows)**: Should literal `'NULL'` in `ChargeFrequency` stay quarantined or be imputed with a team-approved rule?
4. **Timezone Semantics**: Confirm whether timezone-naive timestamps (`2024-03-01 08:00:00`) represent UTC or local/provider time.
5. **Decimal Scale**: Confirm whether lossless `Decimal128(38, 11/15/17)` is approved or if downstream DB/BI tools require a narrower scale with an approved rounding policy.
6. **Native AWS CUR / Azure Raw Exports**: Confirm when raw non-FOCUS provider files will be added so provider mapping layers can be built.
