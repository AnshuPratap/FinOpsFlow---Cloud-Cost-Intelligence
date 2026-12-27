"""Single source of truth for FOCUS 1.0 schema, types, and rules."""

from decimal import ROUND_HALF_EVEN, ROUND_HALF_UP
from typing import Dict, Sequence, Tuple

import pyarrow as pa

FOCUS_VERSION = "1.0"

# Official 43 FOCUS 1.0 Cost and Usage columns (alphabetical canonical order).
FOCUS_CORE_COLUMNS: Tuple[str, ...] = (
    "AvailabilityZone",
    "BilledCost",
    "BillingAccountId",
    "BillingAccountName",
    "BillingCurrency",
    "BillingPeriodEnd",
    "BillingPeriodStart",
    "ChargeCategory",
    "ChargeClass",
    "ChargeDescription",
    "ChargeFrequency",
    "ChargePeriodEnd",
    "ChargePeriodStart",
    "CommitmentDiscountCategory",
    "CommitmentDiscountId",
    "CommitmentDiscountName",
    "CommitmentDiscountStatus",
    "CommitmentDiscountType",
    "ConsumedQuantity",
    "ConsumedUnit",
    "ContractedCost",
    "ContractedUnitPrice",
    "EffectiveCost",
    "InvoiceIssuerName",
    "ListCost",
    "ListUnitPrice",
    "PricingCategory",
    "PricingQuantity",
    "PricingUnit",
    "ProviderName",
    "PublisherName",
    "RegionId",
    "RegionName",
    "ResourceId",
    "ResourceName",
    "ResourceType",
    "ServiceCategory",
    "ServiceName",
    "SkuId",
    "SkuPriceId",
    "SubAccountId",
    "SubAccountName",
    "Tags",
)

SOURCE_ID_COLUMN = "Id"
CURATED_ID_COLUMN = "x_Id"

# Exact column order observed in the raw FOCUS 1.0 input datasets (44 columns).
RAW_FOCUS_COLUMNS: Tuple[str, ...] = (
    "AvailabilityZone",
    "BilledCost",
    "BillingAccountId",
    "BillingAccountName",
    "BillingCurrency",
    "BillingPeriodEnd",
    "BillingPeriodStart",
    "ChargeCategory",
    "ChargeClass",
    "ChargeDescription",
    "ChargeFrequency",
    "ChargePeriodEnd",
    "ChargePeriodStart",
    "CommitmentDiscountCategory",
    "CommitmentDiscountId",
    "CommitmentDiscountName",
    "CommitmentDiscountStatus",
    "CommitmentDiscountType",
    "ConsumedQuantity",
    "ConsumedUnit",
    "ContractedCost",
    "ContractedUnitPrice",
    "EffectiveCost",
    "InvoiceIssuerName",
    "ListCost",
    "ListUnitPrice",
    "PricingCategory",
    "PricingQuantity",
    "PricingUnit",
    "ProviderName",
    "PublisherName",
    "RegionId",
    "RegionName",
    "ResourceId",
    "ResourceName",
    "ResourceType",
    "ServiceCategory",
    "Id",
    "ServiceName",
    "SkuId",
    "SkuPriceId",
    "SubAccountId",
    "SubAccountName",
    "Tags",
)

LINEAGE_COLUMNS: Tuple[str, ...] = (
    "_source_provider",
    "_source_file",
)
RECORD_ORDINAL_COLUMN = "_record_ordinal"
PROVENANCE_COLUMNS: Tuple[str, ...] = LINEAGE_COLUMNS + (RECORD_ORDINAL_COLUMN,)

CURATED_FOCUS_COLUMNS: Tuple[str, ...] = FOCUS_CORE_COLUMNS + (CURATED_ID_COLUMN,)
CURATED_ALL_COLUMNS: Tuple[str, ...] = CURATED_FOCUS_COLUMNS + PROVENANCE_COLUMNS

QUARANTINE_META_COLUMNS: Tuple[str, ...] = (
    "_quarantine_reasons",
    "_quarantine_details",
    "_quarantined_at_utc",
)

# Lossless Decimal128 (precision, scale) specs covering all observed raw values
# in the 5.49M-row FOCUS dataset without silent truncation or rounding.
DECIMAL_SPECS: Dict[str, Tuple[int, int]] = {
    "BilledCost": (38, 11),
    "ConsumedQuantity": (38, 15),
    "ContractedCost": (38, 11),
    "ContractedUnitPrice": (38, 11),
    "EffectiveCost": (38, 11),
    "ListCost": (38, 11),
    "ListUnitPrice": (38, 17),
    "PricingQuantity": (38, 11),
}
DECIMAL_COLUMNS: Tuple[str, ...] = tuple(DECIMAL_SPECS.keys())

DEFAULT_ROUNDING_POLICY = "EXACT_NO_ROUNDING"
ROUNDING_MODES = {
    "EXACT_NO_ROUNDING": None,
    "ROUND_HALF_UP": ROUND_HALF_UP,
    "ROUND_HALF_EVEN": ROUND_HALF_EVEN,
}

TIMESTAMP_COLUMNS: Tuple[str, ...] = (
    "BillingPeriodStart",
    "BillingPeriodEnd",
    "ChargePeriodStart",
    "ChargePeriodEnd",
)
TIMESTAMP_UNIT = "us"
# Per AGENTS.md, do not assume UTC without confirmation; store timezone-naive.
TIMESTAMP_TIMEZONE = None

MISSING_TOKENS = frozenset({"", "NULL", "null", "NaN"})

# Columns that must be present and non-missing in valid FOCUS 1.0 records.
MANDATORY_RAW_COLUMNS: Tuple[str, ...] = (
    "BilledCost",
    "BillingAccountId",
    "BillingCurrency",
    "BillingPeriodStart",
    "BillingPeriodEnd",
    "ChargeCategory",
    "ChargeFrequency",
    "ChargePeriodStart",
    "ChargePeriodEnd",
    "EffectiveCost",
    "Id",
    "ProviderName",
    "ServiceName",
)

ALLOWED_CHARGE_CATEGORIES = frozenset(
    {"Usage", "Purchase", "Tax", "Credit", "Adjustment"}
)
ALLOWED_CHARGE_CLASSES = frozenset({"Correction"})
ALLOWED_CHARGE_FREQUENCIES = frozenset({"One-Time", "Recurring", "Usage-Based"})
ALLOWED_PRICING_CATEGORIES = frozenset(
    {"Standard", "Committed", "Dynamic", "Other"}
)
ALLOWED_COMMITMENT_CATEGORIES = frozenset({"Spend", "Usage"})
ALLOWED_COMMITMENT_STATUSES = frozenset({"Used", "Unused"})

# Approved case-insensitive value normalizations (do not invent unknown mappings).
CHARGE_CATEGORY_NORMALIZATION: Dict[str, str] = {
    "usage": "Usage",
    "purchase": "Purchase",
    "tax": "Tax",
    "credit": "Credit",
    "adjustment": "Adjustment",
}
CHARGE_FREQUENCY_NORMALIZATION: Dict[str, str] = {
    "one-time": "One-Time",
    "recurring": "Recurring",
    "usage-based": "Usage-Based",
}
PRICING_CATEGORY_NORMALIZATION: Dict[str, str] = {
    "standard": "Standard",
    "committed": "Committed",
    "dynamic": "Dynamic",
    "other": "Other",
}

UNRESOLVED_DECISIONS: Dict[str, str] = {
    "decimal_precision_and_rounding": (
        "Using lossless Decimal128(38, 11/15/17) with EXACT_NO_ROUNDING by "
        "default; team approval required if narrower scale or rounding is desired."
    ),
    "timestamp_timezone": (
        "Source timestamps are timezone-naive (YYYY-MM-DD HH:MM:SS). Stored as "
        "timezone-naive timestamp[us] without assuming UTC pending confirmation."
    ),
    "service_category_mappings": (
        "Observed non-standard/missing ServiceCategory values ('Others': 333, "
        "'GCP': 115, '': 1,545). Preserved without inventing mappings."
    ),
    "oracle_missing_pricing_category": (
        "23,676 Oracle Usage rows have empty PricingCategory; quarantined as "
        "PRICING_CATEGORY_REQUIRED pending team disposition."
    ),
    "oracle_missing_billing_currency": (
        "227 Oracle rows have empty BillingCurrency (0.00 cost); quarantined as "
        "MISSING_BILLING_CURRENCY pending team disposition."
    ),
    "aws_tax_with_pricing_category": (
        "515 AWS Tax rows have PricingCategory populated; quarantined as "
        "PRICING_CATEGORY_TAX per FOCUS 1.0 rules."
    ),
    "google_cloud_null_charge_frequency": (
        "115 Google Cloud rows have literal 'NULL' in ChargeFrequency; "
        "quarantined as MISSING_CHARGE_FREQUENCY pending upstream fix."
    ),
    "exceptional_tags_policy": (
        "Record Id='3' uses a double-encoded Python tuple list; safely "
        "converted to JSON object when normalize_exceptional_tags=True."
    ),
    "native_aws_azure_schemas": (
        "No raw native AWS CUR or Azure export files exist in the repo yet; "
        "provider-to-FOCUS mapping tables are required once raw exports arrive."
    ),
}


def build_curated_arrow_schema(include_lineage: bool = True) -> pa.Schema:
    """Return the fixed PyArrow schema for the curated FOCUS 1.0 Parquet."""
    fields = []
    for col in CURATED_FOCUS_COLUMNS:
        if col in DECIMAL_SPECS:
            precision, scale = DECIMAL_SPECS[col]
            fields.append(pa.field(col, pa.decimal128(precision, scale)))
        elif col in TIMESTAMP_COLUMNS:
            fields.append(
                pa.field(col, pa.timestamp(TIMESTAMP_UNIT, tz=TIMESTAMP_TIMEZONE))
            )
        else:
            fields.append(pa.field(col, pa.string()))

    if include_lineage:
        for col in LINEAGE_COLUMNS:
            fields.append(pa.field(col, pa.string()))
        fields.append(pa.field(RECORD_ORDINAL_COLUMN, pa.int64()))

    return pa.schema(fields)


def build_quarantine_arrow_schema(
    raw_columns: Sequence[str] = RAW_FOCUS_COLUMNS,
    include_lineage: bool = True,
) -> pa.Schema:
    """Return the PyArrow schema for quarantined raw records + reasons."""
    fields = [pa.field(col, pa.string()) for col in raw_columns]
    if include_lineage:
        for col in LINEAGE_COLUMNS:
            if col not in raw_columns:
                fields.append(pa.field(col, pa.string()))
        if RECORD_ORDINAL_COLUMN not in raw_columns:
            fields.append(pa.field(RECORD_ORDINAL_COLUMN, pa.int64()))
    for col in QUARANTINE_META_COLUMNS:
        fields.append(pa.field(col, pa.string()))
    return pa.schema(fields)
