"""Verify fabricated downstream acceptance cases; no API, database, or dependencies."""
from copy import deepcopy
from datetime import date, timedelta
from decimal import Decimal
from fractions import Fraction
import json
from pathlib import Path
import re
import sys

SCALE = 13
UNIT = 10 ** SCALE
MONEY = re.compile(r"-?(?:0|[1-9][0-9]{0,24})\.[0-9]{13}")
CURRENCIES = {"USD", "EUR"}  # This fixture's discovery set, not a production allow-list.
ENVELOPE = {
    "schemaVersion", "snapshotId", "asOf", "isSynthetic",
    "reportingCalendarId", "status", "data",
}
UNAVAILABLE = {
    "allocatedCost", "unallocatedCost", "unallocatedSharePct",
    "activeAnomalyCount", "highSeverityAnomalyCount", "recordRetentionRatePct",
}
MONEY_FIELDS = {
    "effectiveCost", "billedCost", "listCost", "contractedCost",
    "billedVsEffectiveVariance", "creditsAndAdjustmentsTotal", "latestDailyChangePct",
}
COUNT_FIELDS = {"billingRecordCount", "providerCount", "serviceCount", "accountCount"}
OVERVIEW = {"billingCurrency", "unavailableMetrics"} | MONEY_FIELDS | COUNT_FIELDS | UNAVAILABLE
UNIT_KEY = ("usage_date", "application_id", "billing_currency", "cost_measure", "denominator_type")
UNIT_FIELDS = set(UNIT_KEY) | {"business_unit", "allocated_cost", "denominator_value",
                              "unit_cost", "calculation_status"}


class Invalid(ValueError):
    pass


def check(ok, code, context):
    if not ok:
        raise Invalid(f"{code}: {context}")


def money(value):
    if value is None:
        return None
    check(type(value) is str and MONEY.fullmatch(value) is not None,
          "decimal_format", repr(value))
    n = Decimal(value)
    check(not (value.startswith("-") and n.is_zero()), "decimal_format", "negative zero")
    return Fraction(n)


def wire(value):
    """Exact rational arithmetic up to the final half-even wire boundary."""
    if value is None:
        return None
    n, remainder = divmod(abs(value.numerator) * UNIT, value.denominator)
    twice = 2 * remainder
    if twice > value.denominator or (twice == value.denominator and n % 2):
        n += 1
    whole, fractional = divmod(n, UNIT)
    sign = "-" if value < 0 and n else ""
    return f"{sign}{whole}.{fractional:0{SCALE}d}"


def day(value):
    check(type(value) is str and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value),
          "date", repr(value))
    return date.fromisoformat(value)


def bounded_count(value, nullable=False):
    return (nullable and value is None) or (type(value) is int and 0 <= value <= 2**53 - 1)


def dashboard_result(case):
    label = case["id"]
    q, m, r = case["query"], case["test_metadata"], case["response"]
    check(set(r) == ENVELOPE and type(r["schemaVersion"]) is int
          and r["schemaVersion"] == 1 and r["isSynthetic"] is True and r["status"] == "ok",
          "api_envelope", label)
    check(r["snapshotId"] == "synthetic-downstream-01"
          and r["reportingCalendarId"] == "illustrative-only-yyyy-mm-dd"
          and r["asOf"] == "2026-12-03T12:00:00Z", "api_provenance", label)
    dto = r["data"]
    check(set(dto) == OVERVIEW, "overview_fields", label)
    check(all(bounded_count(dto[k]) for k in COUNT_FIELDS), "count", label)
    for k in MONEY_FIELDS:
        money(dto[k])
    check(set(dto["unavailableMetrics"]) == UNAVAILABLE
          and len(dto["unavailableMetrics"]) == len(UNAVAILABLE)
          and all(dto[k] is None for k in UNAVAILABLE), "unavailable_fields", label)

    current, previous = m["current"], m["previous"]
    start, end = day(q["date_start"]), day(q["date_end_exclusive"])
    check(day(current["date"]) == start and end - start == timedelta(days=1),
          "date_scope", label)
    check(q["billing_currency"] in CURRENCIES
          and q["billing_currency"] == current["billingCurrency"] == dto["billingCurrency"],
          "currency_scope", label)
    check(q["cost_measure"] == "EffectiveCost", "cost_scope", label)
    check(type(current["complete"]) is bool, "complete_flag", label)
    cur, billed = money(current["effectiveCost"]), money(current["billedCost"])
    check(dto["effectiveCost"] == current["effectiveCost"]
          and dto["billedCost"] == current["billedCost"], "overview_total", label)
    baseline = None
    if previous is not None:
        check(type(previous["complete"]) is bool, "complete_flag", label)
        check(previous["billingCurrency"] in CURRENCIES, "currency_scope", label)
        baseline = money(previous["effectiveCost"])
        money(previous["billedCost"])
    if previous is None or day(previous["date"]) != start - timedelta(days=1):
        reason = "previous_day_missing"
    elif previous["billingCurrency"] != current["billingCurrency"]:
        reason = "currency_mismatch"
    elif not current["complete"] or not previous["complete"]:
        reason = "incomplete_reporting_day"
    elif cur is None or baseline is None:
        reason = "cost_unavailable"
    elif baseline == 0:
        reason = "zero_baseline"
    else:
        check(baseline > 0, "unapproved_baseline", label)
        reason = "eligible"

    expected = wire(100 * (cur - baseline) / baseline) if reason == "eligible" else None
    check(reason == m["expected_eligibility"], "eligibility", label)
    check(dto["latestDailyChangePct"] == expected, "daily_change", label)
    return f"{label}: {dto['billingCurrency']} Billed={wire(billed)} Effective={wire(cur)} Pct={expected} [{reason}]"


def unit_result(case, seen):
    label, facts, row = case["id"], case["test_metadata"], case["row"]
    check(set(row) == UNIT_FIELDS, "unit_fields", label)
    day(row["usage_date"])
    check(row["billing_currency"] in CURRENCIES and row["cost_measure"] == "EffectiveCost",
          "unit_scope", label)
    check(row["denominator_type"] in {"ActiveUsers", "ApiCalls"}, "denominator_identity", label)
    key = tuple(row[f] for f in UNIT_KEY)
    check(key not in seen, "duplicate_metric", repr(key))
    seen.add(key)
    check(all(type(row[k]) is type(facts[k]) and row[k] == facts[k]
              for k in UNIT_FIELDS - {"unit_cost", "calculation_status"}), "unit_input", label)
    cost, denom = money(facts["allocated_cost"]), facts["denominator_value"]
    check(cost is not None, "unit_cost_basis", label)
    check(bounded_count(denom, nullable=True), "denominator_count", label)
    money(row["unit_cost"])
    check(facts["telemetry_state"] in {"present", "absent"}, "telemetry", label)
    if facts["telemetry_state"] == "absent":
        check(denom is None, "telemetry", label)
        status = "missing_telemetry"
    elif denom is None:
        status = "missing_value"
    elif denom == 0:
        status = "zero_denominator"
    else:
        status = "calculated"
    expected = wire(cost / denom) if status == "calculated" else None
    check(row["calculation_status"] == status, "unit_status", label)
    check(row["unit_cost"] == expected, "unit_cost", label)
    return f"{label}: {row['billing_currency']} {row['denominator_type']} denom={denom} cost={expected} [{status}]"


def validate(fixture):
    p = fixture["test_policy"]
    check(p["result_scale"] == SCALE and p["rounding"] == "half_even", "fixture_rounding", repr(p))
    seen = set()
    return [dashboard_result(case) for case in fixture["dashboard_cases"]], [
        unit_result(case, seen) for case in fixture["unit_economics_cases"]
    ]


def duplicate_metric(data):
    same = deepcopy(data["unit_economics_cases"][0])
    same["id"] = "independent_case_with_same_metric_identity"
    data["unit_economics_cases"].append(same)


def invalid_controls(original):
    def dto(d, i):
        return d["dashboard_cases"][i]["response"]["data"]

    def prior(d, i):
        return d["dashboard_cases"][i]["test_metadata"]["previous"]

    def unit(d, i):
        return d["unit_economics_cases"][i]["row"]

    controls = [
        ("null_effective_becomes_zero", "overview_total", lambda d: dto(d, 8).update(effectiveCost=wire(Fraction(0)))),
        ("cross_currency_yields_number", "daily_change", lambda d: dto(d, 6).update(latestDailyChangePct="33.3333333333333")),
        ("tampered_previous_currency", "eligibility", lambda d: prior(d, 0).update(billingCurrency="EUR")),
        ("missing_previous_yields_zero", "daily_change", lambda d: dto(d, 3).update(latestDailyChangePct="0.0000000000000")),
        ("zero_baseline_yields_percent", "daily_change", lambda d: dto(d, 4).update(latestDailyChangePct="10.0000000000000")),
        ("incomplete_day_yields_percent", "daily_change", lambda d: dto(d, 5).update(latestDailyChangePct="33.3333333333333")),
        ("sparse_previous_used", "daily_change", lambda d: dto(d, 7).update(latestDailyChangePct="33.3333333333333")),
        ("unavailable_unit_cost_filled", "unit_cost", lambda d: unit(d, 2).update(unit_cost="0.0000000000000")),
        ("zero_denominator_yields_cost", "unit_cost", lambda d: unit(d, 1).update(unit_cost="1.5000000000000")),
        ("half_even_last_digit_wrong", "unit_cost", lambda d: unit(d, 4).update(unit_cost="0.0000000000001")),
        ("float_cost_input", "decimal_format", lambda d: dto(d, 0).update(billedCost=125.0)),
        ("exponent_cost_input", "decimal_format", lambda d: dto(d, 0).update(effectiveCost="1.2e2")),
        ("wrong_currency_response", "currency_scope", lambda d: dto(d, 1).update(billingCurrency="USD")),
        ("duplicate_metric_identity", "duplicate_metric", duplicate_metric),
    ]
    for label, code, mutate in controls:
        changed = deepcopy(original)
        mutate(changed)
        try:
            validate(changed)
        except Invalid as exc:
            check(str(exc).startswith(code + ":"), "wrong_rejection", f"{label}: {exc}")
        else:
            raise Invalid(f"mutation accepted: {label}")
        yield f"{label}: rejected ({code})"


def unique_keys(pairs):
    result = {}
    for k, v in pairs:
        check(k not in result, "duplicate_json_field", k)
        result[k] = v
    return result


def main():
    path = Path(__file__).with_name("synthetic_downstream_contracts.json")
    fixture = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_keys)
    dashboard, metrics = validate(fixture)
    mutations = list(invalid_controls(fixture))
    for group, cases in (("DASHBOARD", dashboard), ("UNIT ECONOMICS", metrics), ("NEGATIVE CONTROLS", mutations)):
        print(f"{group} ({len(cases)})")
        print("\n".join("  " + case for case in cases))
    print(f"PASS: {len(dashboard)} dashboard + {len(metrics)} Unit Economics cases; "
          f"{len(mutations)}/{len(mutations)} intended negative rejections.")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, OSError) as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        sys.exit(1)
