# FOCUS 1.0 Schema Reference

Defined centrally in `data_engineering/schema/focus_schema.py`.

## 1. Curated Dataset (`focus_curated.parquet`)

- **Compression**: Snappy
- **Column count**: **47 columns** (43 official FOCUS 1.0 columns + `x_Id` + `_source_provider` + `_source_file` + `_record_ordinal`)
- **Identifier & Ordinal Mapping**:
  - `x_Id` (`string`): renamed from raw `Id` to follow FOCUS 1.0 `x_` extension naming.
  - `_record_ordinal` (`int64`): deterministic 1-based logical record ordinal assigned during ingestion/conversion and preserved across raw, curated, quarantine, and validation issue CSVs.

### Typed Numeric Columns (`Decimal128`)

No `float64` types are used. Precision and scale cover all observed values without rounding under `EXACT_NO_ROUNDING`:

| Column | Arrow Type | Observed Max Integer Digits | Observed Max Fractional Digits |
|---|---|---|---|
| `BilledCost` | `decimal128(38, 11)` | 4 | 11 |
| `EffectiveCost` | `decimal128(38, 11)` | 4 | 11 |
| `ContractedCost` | `decimal128(38, 11)` | 4 | 11 |
| `ContractedUnitPrice` | `decimal128(38, 11)` | 3 | 11 |
| `ListCost` | `decimal128(38, 11)` | 4 | 11 |
| `PricingQuantity` | `decimal128(38, 11)` | 7 | 11 |
| `ConsumedQuantity` | `decimal128(38, 15)` | 15 | 15 |
| `ListUnitPrice` | `decimal128(38, 17)` | 3 | 17 |

### Timestamp Columns

| Column | Arrow Type | Timezone Policy |
|---|---|---|
| `BillingPeriodStart` | `timestamp[us]` | Timezone-naive (`tz=None`); UTC not assumed without team confirmation |
| `BillingPeriodEnd` | `timestamp[us]` | Timezone-naive (`tz=None`) |
| `ChargePeriodStart` | `timestamp[us]` | Timezone-naive (`tz=None`) |
| `ChargePeriodEnd` | `timestamp[us]` | Timezone-naive (`tz=None`) |

### String, Lineage & Ordinal Columns

All remaining 32 core FOCUS columns (including JSON-formatted `Tags`), `x_Id`, `_source_provider`, and `_source_file` are stored as `string` (`utf8`), with optional missing tokens (`""`, `"NULL"`, `"null"`, `"NaN"`) normalized to Parquet `NULL`. `_record_ordinal` is stored as `int64` (`1..N`).

## 2. Quarantine Dataset (`focus_quarantine.parquet`)

- **Compression**: Snappy
- **Column count**: **50 columns** (44 original raw string columns + 2 lineage strings + 1 `int64` `_record_ordinal` + 3 quarantine metadata columns)
- All 44 raw columns are preserved verbatim as `string` (never mutated or coerced).
- Added metadata columns:
  - `_source_provider` (`string`)
  - `_source_file` (`string`)
  - `_record_ordinal` (`int64`)
  - `_quarantine_reasons` (`string`, pipe-delimited error codes)
  - `_quarantine_details` (`string`, human-readable descriptions)
  - `_quarantined_at_utc` (`string`, ISO-8601 UTC timestamp)

## 3. Reading with PyArrow or DuckDB

```python
import pyarrow.parquet as pq

table = pq.read_table("data/processed/focus_curated.parquet")
print(table.schema)
```
