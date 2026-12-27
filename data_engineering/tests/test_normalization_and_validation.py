from datetime import datetime
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from data_engineering.schema.focus_schema import (
    CURATED_ALL_COLUMNS,
    DECIMAL_SPECS,
    build_curated_arrow_schema,
)
from data_engineering.transformation.focus_normalizer import (
    classify_missing_token,
    clean_optional_string,
    normalize_charge_category,
    normalize_charge_frequency,
    normalize_pricing_category,
    normalize_tags_value,
    parse_decimal_value,
    parse_timestamp_value,
)
from data_engineering.validation.focus_validator import (
    validate_curated_parquet_schema,
    validate_focus_row,
)


def test_missing_token_distinction():
    assert classify_missing_token(None) == "actual_null"
    assert classify_missing_token("") == "empty_string"
    assert classify_missing_token("  ") == "empty_string"
    assert classify_missing_token("NULL") == "literal_NULL"
    assert classify_missing_token("null") == "literal_null"
    assert classify_missing_token("NaN") == "literal_NaN"
    assert classify_missing_token("USD") is None
    assert clean_optional_string("  NULL ") is None
    assert clean_optional_string("  EC2  ") == "EC2"


def test_category_normalizations_do_not_invent_unknowns():
    assert normalize_charge_category("usage") == "Usage"
    assert normalize_charge_frequency("Usage-based") == "Usage-Based"
    assert normalize_pricing_category("standard") == "Standard"
    # Unknown values are preserved verbatim rather than guessed.
    assert normalize_charge_category("CustomCategory") == "CustomCategory"


def test_decimal_precision_and_rounding_policies():
    # Missing stays None, never converted to 0.
    val, err = parse_decimal_value("NULL", "BilledCost")
    assert val is None and err is None

    # Exact 17-digit ListUnitPrice accepted losslessly.
    price, err = parse_decimal_value("0.12345678901234567", "ListUnitPrice")
    assert err is None
    assert price == Decimal("0.12345678901234567")

    # Scale exceeding 11 on BilledCost rejected under EXACT_NO_ROUNDING.
    val, err = parse_decimal_value("1.123456789012", "BilledCost", "EXACT_NO_ROUNDING")
    assert val is None and err == "DECIMAL_SCALE_EXCEEDED"

    # Explicit ROUND_HALF_UP rounds cleanly when configured.
    val, err = parse_decimal_value("1.123456789015", "BilledCost", "ROUND_HALF_UP")
    assert err is None
    assert val == Decimal("1.12345678902")

    # Invalid decimal string rejected.
    val, err = parse_decimal_value("not_a_number", "EffectiveCost")
    assert val is None and err == "INVALID_DECIMAL"


def test_timestamp_parsing_preserves_naive_and_flags_offset():
    ts, err = parse_timestamp_value("2026-01-01 00:00:00")
    assert err is None
    assert ts == datetime(2026, 1, 1, 0, 0, 0)
    assert ts.utcoffset() is None

    ts_bad, err_bad = parse_timestamp_value("2026-99-99")
    assert ts_bad is None and err_bad == "INVALID_TIMESTAMP"

    ts_tz, err_tz = parse_timestamp_value("2026-01-01T00:00:00Z")
    assert ts_tz is None and err_tz == "UNEXPECTED_TIMEZONE_OFFSET"


def test_tags_normalization_and_validation():
    val, converted, err = normalize_tags_value('{"team":"finops"}')
    assert val == '{"team":"finops"}' and not converted and err is None

    # Exceptional double-encoded Python list of tuples (like Id='3')
    double_encoded = repr(repr([("env", "prod"), ("owner", "data")]))
    val, converted, err = normalize_tags_value(double_encoded, convert_exceptional=True)
    assert converted is True and err is None
    assert val == '{"env":"prod","owner":"data"}'

    # Same double-encoded string rejected when conversion disabled
    _, converted2, err2 = normalize_tags_value(double_encoded, convert_exceptional=False)
    assert not converted2 and err2 == "INVALID_TAGS_JSON"

    # Duplicate keys rejected
    _, _, err3 = normalize_tags_value('{"a":"1","a":"2"}')
    assert err3 == "TAGS_DUPLICATE_KEYS"


def test_validate_focus_row_catches_business_and_missing_rules():
    reasons, details = validate_focus_row(
        raw_mandatory={
            "BillingCurrency": "",
            "ChargeFrequency": "NULL",
        },
        parsed_decimals={},
        decimal_errors={"BilledCost": "INVALID_DECIMAL"},
        parsed_timestamps={
            "BillingPeriodStart": datetime(2026, 2, 1),
            "BillingPeriodEnd": datetime(2026, 1, 1),
            "ChargePeriodStart": datetime(2026, 1, 1),
            "ChargePeriodEnd": datetime(2026, 1, 2),
        },
        timestamp_errors={},
        charge_category="Tax",
        charge_class=None,
        charge_frequency="Usage-Based",
        pricing_category="Standard",
        commitment_id=None,
        commitment_category="Spend",
        commitment_status=None,
        tags_error="INVALID_TAGS_JSON",
        is_duplicate_id=True,
    )

    assert "MISSING_BILLINGCURRENCY" in reasons
    assert "MISSING_CHARGEFREQUENCY" in reasons
    assert "INVALID_DECIMAL_BILLEDCOST" in reasons
    assert "INVALID_BILLING_PERIOD" in reasons
    assert "PRICING_CATEGORY_TAX" in reasons
    assert "COMMITMENT_CATEGORY_WITHOUT_ID" in reasons
    assert "INVALID_TAGS_JSON" in reasons
    assert "DUPLICATE_ID" in reasons
    assert any("empty_string" in d for d in details)
    assert any("literal_NULL" in d for d in details)


def test_validate_curated_parquet_schema(tmp_path):
    schema = build_curated_arrow_schema(include_lineage=True)
    arrays = [pa.array([], type=field.type) for field in schema]
    table = pa.Table.from_arrays(arrays, schema=schema)
    valid_path = tmp_path / "curated.parquet"
    pq.write_table(table, valid_path)

    result = validate_curated_parquet_schema(valid_path, include_lineage=True)
    assert result["passed"] is True
    assert result["actual_column_count"] == len(CURATED_ALL_COLUMNS)

    # Corrupt BilledCost to float64 and ensure schema check catches it.
    bad_fields = [
        pa.field("BilledCost", pa.float64()) if f.name == "BilledCost" else f
        for f in schema
    ]
    bad_schema = pa.schema(bad_fields)
    bad_table = pa.Table.from_arrays(
        [pa.array([], type=f.type) for f in bad_schema],
        schema=bad_schema,
    )
    bad_path = tmp_path / "bad_float.parquet"
    pq.write_table(bad_table, bad_path)

    bad_result = validate_curated_parquet_schema(bad_path, include_lineage=True)
    assert bad_result["passed"] is False
    assert any("BilledCost" in e for e in bad_result["type_errors"])
