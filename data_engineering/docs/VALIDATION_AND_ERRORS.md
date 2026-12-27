# Validation Rules, Quarantine & Error Handling

Implemented across `data_engineering/transformation/focus_normalizer.py`, `data_engineering/validation/focus_validator.py`, `data_engineering/quarantine/quarantine_manager.py`, and `data_engineering/reconciliation/reconcile.py`.

## 1. Missing-Value Handling

Raw CSVs are read with `dtype="string"`, `keep_default_na=False`, `na_filter=False`. Profiling and validation distinguish:
- `actual_null` (`None`)
- `empty_string` (`""` or whitespace-only)
- `literal_NULL` (`"NULL"`)
- `literal_null` (`"null"`)
- `literal_NaN` (`"NaN"`)

Missing values in mandatory fields are quarantined with the exact token classification in `_quarantine_details`. Missing numeric values in optional columns become `NULL` and are never converted to `0`.

## 2. Normalization Rules

- **Case-insensitive FOCUS 1.0 mappings**:
  - `ChargeCategory`: `usage` → `Usage`, `purchase` → `Purchase`, `tax` → `Tax`, `credit` → `Credit`, `adjustment` → `Adjustment`
  - `ChargeFrequency`: `one-time` → `One-Time`, `recurring` → `Recurring`, `usage-based` → `Usage-Based`
  - `PricingCategory`: `standard` → `Standard`, `committed` → `Committed`, `dynamic` → `Dynamic`, `other` → `Other`
- **Exceptional `Tags`**: Double-encoded Python lists of `(key, value)` string tuples (e.g., record `Id="3"`) are safely parsed via `ast.literal_eval`, checked for duplicate keys, serialized to JSON, and verified with a JSON round-trip check.
- **Unmapped values**: Unknown `ServiceCategory` values (`"Others"`, `"GCP"`) are preserved verbatim pending team approval.

## 3. Header & Logical Record Checks

Before ingestion or conversion begins, `validate_csv_header` reads the raw CSV header via `csv.reader` and rejects:
- Empty files without a header row
- Duplicate column names (preventing silent `pandas` column renaming)
- Missing or unexpected extra columns
- Out-of-order columns relative to `RAW_FOCUS_COLUMNS`

`count_csv_logical_records` streams the source CSV/CSV.GZ using `csv.reader` (accurately counting multiline quoted fields) and verifies parity with `pandas` chunk row counts and independent `ParquetFile` row-group/scan counts.

## 4. Validation & Quarantine Reason Codes

| Reason Code | Description |
|---|---|
| `MISSING_<COLUMN>` | Mandatory field is missing (`BilledCost`, `BillingAccountId`, `BillingCurrency`, `BillingPeriodStart`, `BillingPeriodEnd`, `ChargeCategory`, `ChargeFrequency`, `ChargePeriodStart`, `ChargePeriodEnd`, `EffectiveCost`, `Id`, `ProviderName`, `ServiceName`) |
| `INVALID_DECIMAL_<COLUMN>` / `DECIMAL_SCALE_EXCEEDED_<COLUMN>` / `DECIMAL_PRECISION_EXCEEDED_<COLUMN>` | Non-numeric value or value exceeding configured `Decimal128` precision/scale under `EXACT_NO_ROUNDING` |
| `INVALID_TIMESTAMP_<COLUMN>` / `UNEXPECTED_TIMEZONE_OFFSET_<COLUMN>` | Unparseable timestamp or unexpected timezone offset |
| `INVALID_BILLING_PERIOD` / `INVALID_CHARGE_PERIOD` | End timestamp is not strictly after start timestamp |
| `INVALID_CHARGE_CATEGORY` / `INVALID_CHARGE_CLASS` / `INVALID_CHARGE_FREQUENCY` / `INVALID_PRICING_CATEGORY` | Value outside approved FOCUS 1.0 enumeration |
| `PURCHASE_USAGE_BASED` | `Purchase` charge cannot have `Usage-Based` frequency |
| `PRICING_CATEGORY_REQUIRED` | Missing `PricingCategory` on non-Correction `Usage` or `Purchase` row |
| `PRICING_CATEGORY_TAX` | `Tax` charge has non-null `PricingCategory` |
| `COMMITMENT_*` | Commitment discount ID / Category / Status cross-field mismatches |
| `INVALID_TAGS_JSON` / `TAGS_DUPLICATE_KEYS` | `Tags` is not a valid JSON object or contains duplicate keys |
| `DUPLICATE_ID` | Subsequent occurrence of a duplicated non-missing `Id` |

## 4. Financial & Row Reconciliation

`reconcile_datasets` verifies using exact `Decimal` arithmetic:
1. `raw_rows == curated_rows + quarantined_rows`
2. Per currency (`BillingCurrency`, with missing currency grouped under `<MISSING>`):
   - `raw_rows == curated_rows + quarantined_rows`
   - `SUM(BilledCost)_raw == SUM(BilledCost)_curated + SUM(BilledCost)_quarantined`
   - `SUM(EffectiveCost)_raw == SUM(EffectiveCost)_curated + SUM(EffectiveCost)_quarantined`

Any non-zero difference marks `reconciliation_passed: false` and fails the pipeline with a non-zero exit code.
