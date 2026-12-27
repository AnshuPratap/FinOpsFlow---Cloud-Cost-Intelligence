"""FOCUS 1.0 schema and business-rule validation helpers."""

from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

import pyarrow as pa
import pyarrow.parquet as pq

from data_engineering.schema.focus_schema import (
    ALLOWED_CHARGE_CATEGORIES,
    ALLOWED_CHARGE_CLASSES,
    ALLOWED_CHARGE_FREQUENCIES,
    ALLOWED_COMMITMENT_CATEGORIES,
    ALLOWED_COMMITMENT_STATUSES,
    ALLOWED_PRICING_CATEGORIES,
    CURATED_ALL_COLUMNS,
    CURATED_ID_COLUMN,
    DECIMAL_SPECS,
    LINEAGE_COLUMNS,
    PROVENANCE_COLUMNS,
    RECORD_ORDINAL_COLUMN,
    TIMESTAMP_COLUMNS,
    TIMESTAMP_TIMEZONE,
    TIMESTAMP_UNIT,
)
from data_engineering.transformation.focus_normalizer import (
    classify_missing_token,
)


def validate_focus_row(
    *,
    raw_mandatory: Dict[str, Optional[str]],
    parsed_decimals: Dict[str, Optional[object]],
    decimal_errors: Dict[str, Optional[str]],
    parsed_timestamps: Dict[str, Optional[object]],
    timestamp_errors: Dict[str, Optional[str]],
    charge_category: Optional[str],
    charge_class: Optional[str],
    charge_frequency: Optional[str],
    pricing_category: Optional[str],
    commitment_id: Optional[str],
    commitment_category: Optional[str],
    commitment_status: Optional[str],
    tags_error: Optional[str],
    is_duplicate_id: bool,
) -> Tuple[List[str], List[str]]:
    """
    Validate a single normalized row against FOCUS 1.0 rules.
    Returns (reason_codes, human_readable_details).
    """
    reasons: List[str] = []
    details: List[str] = []

    # 1. Mandatory non-null checks (preserving distinction between "" and "NULL")
    for col, raw_val in raw_mandatory.items():
        missing_kind = classify_missing_token(raw_val)
        if missing_kind is not None:
            code = f"MISSING_{col.upper()}"
            reasons.append(code)
            details.append(f"{col} is missing ({missing_kind})")

    # 2. Decimal parse & precision checks
    for col, err in decimal_errors.items():
        if err is not None:
            reasons.append(f"{err}_{col.upper()}")
            details.append(f"{col} failed Decimal validation: {err}")

    # 3. Timestamp parse checks
    for col, err in timestamp_errors.items():
        if err is not None:
            reasons.append(f"{err}_{col.upper()}")
            details.append(f"{col} failed timestamp validation: {err}")

    # 4. Period ordering checks
    bp_start = parsed_timestamps.get("BillingPeriodStart")
    bp_end = parsed_timestamps.get("BillingPeriodEnd")
    if bp_start is not None and bp_end is not None and bp_start >= bp_end:
        reasons.append("INVALID_BILLING_PERIOD")
        details.append("BillingPeriodStart must be earlier than BillingPeriodEnd")

    cp_start = parsed_timestamps.get("ChargePeriodStart")
    cp_end = parsed_timestamps.get("ChargePeriodEnd")
    if cp_start is not None and cp_end is not None and cp_start >= cp_end:
        reasons.append("INVALID_CHARGE_PERIOD")
        details.append("ChargePeriodStart must be earlier than ChargePeriodEnd")

    # 5. ChargeCategory
    if charge_category is not None and charge_category not in ALLOWED_CHARGE_CATEGORIES:
        reasons.append("INVALID_CHARGE_CATEGORY")
        details.append(f"Unsupported ChargeCategory: {charge_category!r}")

    # 6. ChargeClass
    if charge_class is not None and charge_class not in ALLOWED_CHARGE_CLASSES:
        reasons.append("INVALID_CHARGE_CLASS")
        details.append(f"ChargeClass must be null or Correction, got {charge_class!r}")

    # 7. ChargeFrequency
    if charge_frequency is not None:
        if charge_frequency not in ALLOWED_CHARGE_FREQUENCIES:
            reasons.append("INVALID_CHARGE_FREQUENCY")
            details.append(f"Unsupported ChargeFrequency: {charge_frequency!r}")
        elif charge_category == "Purchase" and charge_frequency == "Usage-Based":
            reasons.append("PURCHASE_USAGE_BASED")
            details.append("Purchase charges cannot have Usage-Based ChargeFrequency")

    # 8. PricingCategory rules
    is_correction = charge_class == "Correction"
    if not is_correction and charge_category in {"Usage", "Purchase"}:
        if pricing_category is None:
            reasons.append("PRICING_CATEGORY_REQUIRED")
            details.append(
                f"PricingCategory is required for {charge_category} charges"
            )
    if charge_category == "Tax" and pricing_category is not None:
        reasons.append("PRICING_CATEGORY_TAX")
        details.append("PricingCategory must be null for Tax charges")
    if (
        pricing_category is not None
        and pricing_category not in ALLOWED_PRICING_CATEGORIES
    ):
        reasons.append("INVALID_PRICING_CATEGORY")
        details.append(f"Unsupported PricingCategory: {pricing_category!r}")

    # 9. Commitment discount consistency
    if commitment_id is None and commitment_category is not None:
        reasons.append("COMMITMENT_CATEGORY_WITHOUT_ID")
        details.append("CommitmentDiscountCategory must be null without CommitmentDiscountId")
    if commitment_id is not None and commitment_category is None:
        reasons.append("COMMITMENT_CATEGORY_REQUIRED")
        details.append("CommitmentDiscountCategory is required when CommitmentDiscountId exists")
    if (
        commitment_category is not None
        and commitment_category not in ALLOWED_COMMITMENT_CATEGORIES
    ):
        reasons.append("INVALID_COMMITMENT_CATEGORY")
        details.append(
            f"Unsupported CommitmentDiscountCategory: {commitment_category!r}"
        )

    if commitment_id is None and commitment_status is not None:
        reasons.append("COMMITMENT_STATUS_WITHOUT_ID")
        details.append("CommitmentDiscountStatus must be null without CommitmentDiscountId")
    if (
        commitment_id is not None
        and charge_category == "Usage"
        and commitment_status is None
    ):
        reasons.append("COMMITMENT_STATUS_REQUIRED")
        details.append("CommitmentDiscountStatus is required for commitment Usage rows")
    if (
        commitment_status is not None
        and commitment_status not in ALLOWED_COMMITMENT_STATUSES
    ):
        reasons.append("INVALID_COMMITMENT_STATUS")
        details.append(f"Unsupported CommitmentDiscountStatus: {commitment_status!r}")

    # 10. Tags JSON check
    if tags_error is not None:
        reasons.append(tags_error)
        details.append(f"Tags validation failed: {tags_error}")

    # 11. Duplicate ID check
    if is_duplicate_id:
        reasons.append("DUPLICATE_ID")
        details.append("Duplicate record identifier encountered")

    return reasons, details


def validate_curated_parquet_schema(
    parquet_path: Path,
    include_lineage: bool = True,
) -> Dict:
    """
    Validate that a curated Parquet file conforms to the approved FOCUS 1.0
    Arrow schema (columns, Decimal128 types, timestamp types, string types).
    """
    parquet_path = Path(parquet_path)
    expected_columns: Sequence[str] = (
        CURATED_ALL_COLUMNS
        if include_lineage
        else tuple(c for c in CURATED_ALL_COLUMNS if c not in PROVENANCE_COLUMNS)
    )

    with pq.ParquetFile(parquet_path) as pf:
        schema = pf.schema_arrow
        actual_columns = list(schema.names)
        num_rows = pf.metadata.num_rows

    missing = sorted(set(expected_columns) - set(actual_columns))
    extra = sorted(set(actual_columns) - set(expected_columns))
    type_errors: List[str] = []

    for col in expected_columns:
        if col not in actual_columns:
            continue
        actual_type = schema.field(col).type
        if col in DECIMAL_SPECS:
            precision, scale = DECIMAL_SPECS[col]
            expected_type = pa.decimal128(precision, scale)
            if actual_type != expected_type:
                type_errors.append(
                    f"{col}: expected {expected_type}, got {actual_type}"
                )
        elif col in TIMESTAMP_COLUMNS:
            expected_type = pa.timestamp(TIMESTAMP_UNIT, tz=TIMESTAMP_TIMEZONE)
            if actual_type != expected_type:
                type_errors.append(
                    f"{col}: expected {expected_type}, got {actual_type}"
                )
        elif col == RECORD_ORDINAL_COLUMN:
            if not pa.types.is_int64(actual_type):
                type_errors.append(
                    f"{col}: expected int64, got {actual_type}"
                )
        else:
            if not pa.types.is_string(actual_type):
                type_errors.append(
                    f"{col}: expected string, got {actual_type}"
                )

    passed = not missing and not extra and not type_errors
    return {
        "parquet_file": str(parquet_path),
        "num_rows": num_rows,
        "expected_column_count": len(expected_columns),
        "actual_column_count": len(actual_columns),
        "missing_columns": missing,
        "extra_columns": extra,
        "type_errors": type_errors,
        "curated_id_column": CURATED_ID_COLUMN,
        "passed": passed,
    }
