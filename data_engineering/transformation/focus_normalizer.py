"""FOCUS 1.0 normalization, Decimal parsing, timestamp parsing, and Tags handling."""

import ast
from datetime import datetime
from decimal import Decimal, InvalidOperation
import json
from typing import Dict, Optional, Tuple

from data_engineering.schema.focus_schema import (
    CHARGE_CATEGORY_NORMALIZATION,
    CHARGE_FREQUENCY_NORMALIZATION,
    DECIMAL_SPECS,
    DEFAULT_ROUNDING_POLICY,
    MISSING_TOKENS,
    PRICING_CATEGORY_NORMALIZATION,
    ROUNDING_MODES,
)


def classify_missing_token(value) -> Optional[str]:
    """Distinguish actual None, empty string, literal 'NULL', 'null', and 'NaN'."""
    if value is None:
        return "actual_null"
    if isinstance(value, str):
        stripped = value.strip()
        if stripped == "":
            return "empty_string"
        if stripped == "NULL":
            return "literal_NULL"
        if stripped == "null":
            return "literal_null"
        if stripped == "NaN":
            return "literal_NaN"
    return None


def is_missing_value(value) -> bool:
    """Return True if value is None or any recognized missing token."""
    return classify_missing_token(value) is not None


def clean_optional_string(value) -> Optional[str]:
    """Strip whitespace and convert missing tokens to None for optional strings."""
    if value is None:
        return None
    text = str(value).strip()
    if text in MISSING_TOKENS:
        return None
    return text


def normalize_category(
    value,
    mapping: Dict[str, str],
) -> Optional[str]:
    """Normalize known case variants using an approved mapping without inventing values."""
    cleaned = clean_optional_string(value)
    if cleaned is None:
        return None
    return mapping.get(cleaned.casefold(), cleaned)


def normalize_charge_category(value) -> Optional[str]:
    return normalize_category(value, CHARGE_CATEGORY_NORMALIZATION)


def normalize_charge_frequency(value) -> Optional[str]:
    return normalize_category(value, CHARGE_FREQUENCY_NORMALIZATION)


def normalize_pricing_category(value) -> Optional[str]:
    return normalize_category(value, PRICING_CATEGORY_NORMALIZATION)


def parse_decimal_value(
    value,
    column: str,
    rounding_policy: str = DEFAULT_ROUNDING_POLICY,
) -> Tuple[Optional[Decimal], Optional[str]]:
    """
    Parse a raw value into Decimal respecting DECIMAL_SPECS and rounding_policy.
    Never converts missing values to zero and never uses float64.
    """
    if rounding_policy not in ROUNDING_MODES:
        raise ValueError(f"Unsupported rounding_policy: {rounding_policy}")

    if is_missing_value(value):
        return None, None

    precision, scale = DECIMAL_SPECS[column]
    max_integer_digits = precision - scale

    try:
        num = Decimal(str(value).strip())
        if not num.is_finite():
            return None, "INVALID_DECIMAL"
    except (InvalidOperation, ValueError):
        return None, "INVALID_DECIMAL"

    rounding_mode = ROUNDING_MODES[rounding_policy]
    parts = num.as_tuple()
    actual_scale = max(0, -parts.exponent)

    if actual_scale > scale:
        if rounding_mode is None:
            return None, "DECIMAL_SCALE_EXCEEDED"
        quantizer = Decimal(1).scaleb(-scale)
        num = num.quantize(quantizer, rounding=rounding_mode)

    integer_digits = max(0, num.copy_abs().adjusted() + 1) if num else 0
    if integer_digits > max_integer_digits:
        return None, "DECIMAL_PRECISION_EXCEEDED"

    return num, None


def parse_timestamp_value(value) -> Tuple[Optional[datetime], Optional[str]]:
    """
    Parse an ISO timestamp string without assuming UTC when offset-free.
    Returns (datetime, None) on success or (None, reason) on error.
    """
    if is_missing_value(value):
        return None, None

    text = str(value).strip()
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None, "INVALID_TIMESTAMP"

    if parsed.utcoffset() is not None:
        return None, "UNEXPECTED_TIMEZONE_OFFSET"

    return parsed, None


def normalize_tags_value(
    value,
    convert_exceptional: bool = True,
) -> Tuple[Optional[str], bool, Optional[str]]:
    """
    Validate Tags as a JSON object string.
    When convert_exceptional=True, safely converts double-encoded Python
    key-value tuple lists (such as record Id='3') into compact JSON objects.
    """
    cleaned = clean_optional_string(value)
    if cleaned is None:
        return None, False, None

    duplicate_keys = []

    def _reject_duplicates(pairs):
        obj = {}
        for key, item in pairs:
            if key in obj:
                duplicate_keys.append(key)
            obj[key] = item
        return obj

    try:
        parsed = json.loads(cleaned, object_pairs_hook=_reject_duplicates)
        if duplicate_keys:
            return None, False, "TAGS_DUPLICATE_KEYS"
        if isinstance(parsed, dict):
            return cleaned, False, None
        if not convert_exceptional:
            return None, False, "INVALID_TAGS_JSON"
    except (json.JSONDecodeError, TypeError):
        if not convert_exceptional:
            return None, False, "INVALID_TAGS_JSON"

    # Attempt safe conversion of Python literal tuple-list representations.
    try:
        first = ast.literal_eval(cleaned)
        if not isinstance(first, str):
            return None, False, "INVALID_TAGS_JSON"
        second = ast.literal_eval(first)
        if not isinstance(second, list):
            return None, False, "INVALID_TAGS_JSON"
        if not all(
            isinstance(item, tuple)
            and len(item) == 2
            and isinstance(item[0], str)
            and isinstance(item[1], str)
            for item in second
        ):
            return None, False, "INVALID_TAGS_JSON"

        keys = [item[0] for item in second]
        if len(keys) != len(set(keys)):
            return None, False, "TAGS_DUPLICATE_KEYS"

        result_dict = dict(second)
        converted = json.dumps(
            result_dict,
            ensure_ascii=False,
            separators=(",", ":"),
        )
        if json.loads(converted) != result_dict:
            return None, False, "INVALID_TAGS_JSON"
        return converted, True, None
    except (ValueError, SyntaxError, TypeError):
        return None, False, "INVALID_TAGS_JSON"
