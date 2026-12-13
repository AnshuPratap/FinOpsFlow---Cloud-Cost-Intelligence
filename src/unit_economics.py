"""Unit Economics calculations for FinOpsFlow.

This module is deliberately independent of DuckDB and Parquet. Pass rows from
the approved billing interface, allocation mapping, and application telemetry.

Money is kept as Decimal. Do not convert monetary inputs to float.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation, localcontext
from typing import Any

Record = Mapping[str, Any]
ResourceKey = tuple[str, str, str]


class UnitEconomicsInputError(ValueError):
    """Raised when Unit Economics input data is invalid or ambiguous."""


def _field(row: Record, *names: str) -> Any:
    for name in names:
        if name in row:
            return row[name]
    return None


def _text(value: Any) -> str | None:
    if value is None:
        return None
    result = str(value).strip()
    return result or None


def _required_text(row: Record, label: str, *names: str) -> str:
    value = _text(_field(row, *names))
    if value is None:
        raise UnitEconomicsInputError(f"Missing required value: {label}")
    return value


def _parse_date(value: Any, label: str = "usage_date", *, allow_none: bool = False) -> date | None:
    if value is None or (isinstance(value, str) and not value.strip()):
        if allow_none:
            return None
        raise UnitEconomicsInputError(f"{label} is required")
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value.strip())
        except ValueError as exc:
            raise UnitEconomicsInputError(
                f"Invalid {label}: {value!r}; expected YYYY-MM-DD"
            ) from exc
    raise UnitEconomicsInputError(
        f"Invalid {label}: expected a date, datetime, or YYYY-MM-DD string"
    )


def _decimal(value: Any, label: str, *, allow_missing: bool = False) -> Decimal | None:
    if value is None or (isinstance(value, str) and not value.strip()):
        if allow_missing:
            return None
        raise UnitEconomicsInputError(f"Missing required value: {label}")
    if isinstance(value, bool) or isinstance(value, float):
        raise UnitEconomicsInputError(
            f"{label} must be exact text, integer, or Decimal; float is not accepted"
        )
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise UnitEconomicsInputError(f"Invalid decimal for {label}: {value!r}") from exc
    if not result.is_finite():
        raise UnitEconomicsInputError(f"{label} must be finite")
    return result


def _count(value: Any, label: str) -> int | None:
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    if isinstance(value, bool):
        raise UnitEconomicsInputError(f"{label} must be a non-negative integer")
    if isinstance(value, int):
        result = value
    elif isinstance(value, str):
        token = value.strip()
        if not token.isascii() or not token.lstrip("+").isdigit():
            raise UnitEconomicsInputError(f"{label} must be a non-negative integer")
        result = int(token)
    else:
                raise UnitEconomicsInputError(f"{label} must be a non-negative integer")
    if result < 0:
        raise UnitEconomicsInputError(f"{label} must be non-negative")
    return result


def _resource_key(row: Record) -> tuple[ResourceKey | None, str | None]:
    provider = _text(_field(row, "provider_name", "ProviderName"))
    account = _text(_field(row, "billing_account_id", "BillingAccountId"))
    resource = _text(_field(row, "resource_id", "ResourceId"))
    if resource is None:
        return None, "missing_resource_id"
    if provider is None:
        return None, "missing_provider_name"
    if account is None:
        return None, "missing_billing_account_id"
    return (provider.casefold(), account, resource), None


def _build_allocations(
    allocation_rows: Iterable[Record],
) -> dict[ResourceKey, list[dict[str, Any]]]:
    """Build date-effective allocation versions.

    effective_from/effective_to are inclusive. Both may be omitted for a
    static mapping. Rows belonging to one version must share the same date
    range and their weights must total exactly 1.
    """
    grouped: dict[tuple[ResourceKey, date | None, date | None], list[tuple[str, Decimal]]] = {}
    seen: set[tuple[ResourceKey, date | None, date | None, str]] = set()

    for row in allocation_rows:
        key, reason = _resource_key(row)
        if key is None:
            raise UnitEconomicsInputError(
                f"Allocation row has an incomplete resource key: {reason}"
            )

        app_id = _required_text(
            row, "application_id", "application_id", "ApplicationId"
        )
        weight = _decimal(
            _field(row, "allocation_weight", "AllocationWeight"),
            "allocation_weight",
        )
        assert weight is not None
        if weight <= 0 or weight > 1:
            raise UnitEconomicsInputError(
                "allocation_weight must be greater than 0 and at most 1"
            )

        effective_from = _parse_date(
            _field(row, "effective_from", "EffectiveFrom"),
            "effective_from",
            allow_none=True,
        )
        effective_to = _parse_date(
            _field(row, "effective_to", "EffectiveTo"),
            "effective_to",
            allow_none=True,
        )
        if effective_from is not None and effective_to is not None and effective_to < effective_from:
            raise UnitEconomicsInputError(
                "effective_to cannot be earlier than effective_from"
            )

        version_key = (key, effective_from, effective_to)
        duplicate_key = (*version_key, app_id)
        if duplicate_key in seen:
            raise UnitEconomicsInputError(
                f"Duplicate allocation mapping for resource and application: {app_id}"
            )
        seen.add(duplicate_key)
        grouped.setdefault(version_key, []).append((app_id, weight))

    result: dict[ResourceKey, list[dict[str, Any]]] = {}
    for (key, start, end), entries in grouped.items():
        total = sum((weight for _, weight in entries), Decimal("0"))
        if total != Decimal("1"):
            raise UnitEconomicsInputError(
                f"Allocation weights for resource {key[2]!r} "
                f"({start} to {end}) must sum to 1; got {total}"
            )
        version = {
            "effective_from": start,
            "effective_to": end,
            "entries": tuple(sorted(entries, key=lambda item: item[0])),
        }
        result.setdefault(key, []).append(version)

    for key, versions in result.items():
        versions.sort(key=lambda item: item["effective_from"] or date.min)
        for index, current in enumerate(versions):
            for other in versions[index + 1:]:
                current_start = current["effective_from"] or date.min
                current_end = current["effective_to"] or date.max
                other_start = other["effective_from"] or date.min
                other_end = other["effective_to"] or date.max
                if max(current_start, other_start) <= min(current_end, other_end):
                    raise UnitEconomicsInputError(
                        f"Overlapping allocation effective dates for resource {key[2]!r}"
                    )
    return result


def _allocations_for_day(
    versions: list[dict[str, Any]] | None, day: date
) -> tuple[tuple[str, Decimal], ...] | None:
    if not versions:
        return None
    matches = []
    for version in versions:
        start = version["effective_from"]
        end = version["effective_to"]
        if (start is None or day >= start) and (end is None or day <= end):
            matches.append(version["entries"])
    if len(matches) > 1:
        raise UnitEconomicsInputError(
            f"More than one allocation version applies on {day.isoformat()}"
        )
    return matches[0] if matches else None


def _unit_cost(
    cost: Decimal, denominator: int | None, status: str
) -> tuple[Decimal | None, str]:
    if status == "missing_telemetry":
        return None, status
    if denominator is None:
        return None, "missing_value"
    if denominator == 0:
        return None, "zero_denominator"
    with localcontext() as context:
        context.prec = 50
        return cost / Decimal(denominator), "calculated"


def calculate_unit_economics(
    billing_rows: Iterable[Record],
    allocation_rows: Iterable[Record],
    telemetry_rows: Iterable[Record],
) -> dict[str, list[dict[str, Any]]]:
    """Allocate costs and calculate daily cost per active user/API call.

    Billing rows require usage_date, billing_currency, effective_cost,
    provider_name, billing_account_id, and resource_id (the last three may be
    absent, in which case the cost is reported as unallocated).

        Allocation rows require provider_name, billing_account_id, resource_id,
    application_id, and allocation_weight. Optional effective_from and
    effective_to dates make mappings date-effective; dates are inclusive.

    Telemetry rows require usage_date and application_id. active_users and
    api_calls may be missing, but when supplied must be non-negative integers.
    """
    allocations = _build_allocations(allocation_rows)

    telemetry: dict[tuple[date, str], dict[str, Any]] = {}
    for row in telemetry_rows:
        day = _parse_date(_field(row, "usage_date", "UsageDate"))
        assert day is not None
        app_id = _required_text(
            row, "application_id", "application_id", "ApplicationId"
        )
        key = (day, app_id)
        if key in telemetry:
            raise UnitEconomicsInputError(
                f"Duplicate telemetry row for {day.isoformat()} and application {app_id}"
            )
        telemetry[key] = {
            "business_unit": _text(_field(row, "business_unit", "BusinessUnit")),
            "active_users": _count(
                _field(row, "active_users", "ActiveUsers"), "active_users"
            ),
            "api_calls": _count(
                _field(row, "api_calls", "ApiCalls"), "api_calls"
            ),
        }

    allocated: dict[tuple[date, str, str], Decimal] = {}
    unallocated: list[dict[str, Any]] = []

    for row in billing_rows:
        day = _parse_date(_field(row, "usage_date", "UsageDate"))
        assert day is not None
        currency = _required_text(
            row, "billing_currency", "billing_currency", "BillingCurrency"
        ).upper()
        cost = _decimal(
            _field(row, "effective_cost", "EffectiveCost"), "effective_cost"
        )
        assert cost is not None

        resource_key, key_issue = _resource_key(row)
        versions = allocations.get(resource_key) if resource_key is not None else None
        weights = _allocations_for_day(versions, day) if versions else None

        if key_issue is not None or not weights:
            unallocated_row: dict[str, Any] = {
                "usage_date": day.isoformat(),
                "billing_currency": currency,
                "provider_name": _text(_field(row, "provider_name", "ProviderName")),
                "billing_account_id": _text(
                    _field(row, "billing_account_id", "BillingAccountId")
                ),
                "resource_id": _text(_field(row, "resource_id", "ResourceId")),
                "effective_cost": cost,
                "reason": key_issue or "missing_allocation",
            }
            source_file_id = _field(row, "source_file_id", "SourceFileId")
            ordinal = _field(
                row,
                "logical_record_ordinal",
                "logical_csv_record_ordinal",
                "LogicalRecordOrdinal",
            )
            if source_file_id is not None:
                unallocated_row["source_file_id"] = source_file_id
            if ordinal is not None:
                unallocated_row["logical_record_ordinal"] = ordinal
            unallocated.append(unallocated_row)
            continue

        with localcontext() as context:
            context.prec = 50
            for app_id, weight in weights:
                metric_key = (day, app_id, currency)
                allocated[metric_key] = allocated.get(
                    metric_key, Decimal("0")
                ) + (cost * weight)

    metrics: list[dict[str, Any]] = []
    for day, app_id, currency in sorted(
        allocated, key=lambda item: (item[0], item[1], item[2])
    ):
        cost = allocated[(day, app_id, currency)]
        usage = telemetry.get((day, app_id))

        if usage is None:
            active_users = api_calls = None
            business_unit = None
            telemetry_state = "missing_telemetry"
        else:
            active_users = usage["active_users"]
            api_calls = usage["api_calls"]
            business_unit = usage["business_unit"]
            telemetry_state = "present"

        user_cost, user_status = _unit_cost(cost, active_users, telemetry_state)
        call_cost, call_status = _unit_cost(cost, api_calls, telemetry_state)

        previous_key = (day - timedelta(days=1), app_id, currency)
        if previous_key not in allocated:
            daily_change = None
            change_status = "previous_day_missing"
        else:
            previous_cost = allocated[previous_key]
            if previous_cost == 0:
                daily_change = None
                change_status = "previous_day_cost_zero"
            else:
                with localcontext() as context:
                    context.prec = 50
                    daily_change = (
                        (cost - previous_cost) / previous_cost * Decimal("100")
                    )
                change_status = "calculated"

        metrics.append({
            "usage_date": day.isoformat(),
            "application_id": app_id,
            "business_unit": business_unit,
            "billing_currency": currency,
            "allocated_cost": cost,
            "active_users": active_users,
            "api_calls": api_calls,
            "cost_per_active_user": user_cost,
            "cost_per_active_user_status": user_status,
            "cost_per_api_call": call_cost,
            "cost_per_api_call_status": call_status,
            "daily_cloud_cost_change_pct": daily_change,
            "daily_cloud_cost_change_status": change_status,
        })

    allocated_app_days = {(day, app_id) for day, app_id, _ in allocated}
    unmatched_telemetry: list[dict[str, Any]] = []
    for (day, app_id), usage in sorted(telemetry.items()):
        if (day, app_id) not in allocated_app_days:
            unmatched_telemetry.append({
                "usage_date": day.isoformat(),
                "application_id": app_id,
                "business_unit": usage["business_unit"],
                "reason": "missing_allocated_cost",
            })

    return {
        "metrics": metrics,
        "unallocated_costs": unallocated,
        "unmatched_telemetry": unmatched_telemetry,
    }