"""Read the synthetic snapshot and optionally verify the pinned teammate module."""

import argparse
from contextlib import closing
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path

import duckdb


_PINNED_SHA256 = "9648e6fd35787ef03984969c89eeeb8305f969d5c44bb9eb539cea0daad1b6f6"
_QUERIES = """
    SELECT source_file_id, logical_record_ordinal, usage_date, provider_name,
           billing_account_id, resource_id, billing_currency, effective_cost
    FROM mart.unit_economics_billing_input
    WHERE eligibility_status = 'ready'
    ORDER BY source_file_id, logical_record_ordinal
"""


def billing_rows(database):
    with closing(duckdb.connect(str(database), read_only=True, config={
        "threads": 1, "memory_limit": "256MB", "max_temp_directory_size": "2GB",
        "autoinstall_known_extensions": False, "autoload_known_extensions": False,
    })) as con:
        cursor = con.execute(_QUERIES)
        columns = [column[0] for column in cursor.description]
        return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def verify_calculation(rows, module_path, fixture_path):
    """Check expected exact results with the unchanged, independently reviewed module."""
    source = module_path.read_bytes()
    if sha256(source).hexdigest() != _PINNED_SHA256:
        raise ValueError("Module bytes do not match the reviewed Unit Economics version")
    namespace = {"__name__": "reviewed_unit_economics"}
    exec(compile(source, "reviewed_unit_economics.py", "exec"), namespace)
    fixture = json.loads(fixture_path.read_text(encoding="utf-8"))
    result = namespace["calculate_unit_economics"](rows, fixture["allocations"], fixture["telemetry"])
    actual = sorted(result["metrics"], key=lambda row: (
        row["usage_date"], row["application_id"], row["billing_currency"]
    ))
    expected = fixture["expected_metrics"]
    if len(actual) != len(expected):
        raise ValueError("Unexpected metric count")
    for observed, reference in zip(actual, expected, strict=True):
        for field, value in reference.items():
            if field in ("allocated_cost", "cost_per_active_user", "cost_per_api_call",
                         "daily_cloud_cost_change_pct") and value is not None:
                value = Decimal(value)
            if observed[field] != value:
                raise ValueError(f"Unexpected metric for {field}: {observed[field]!r}, expected {value!r}")
    for section in ("unallocated_costs", "unmatched_telemetry"):
        reference = fixture[f"expected_{section}"]
        if section == "unallocated_costs":
            for row in reference:
                row["effective_cost"] = Decimal(row["effective_cost"])
        if result[section] != reference:
            raise ValueError(f"Unexpected {section}")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--reviewed-module", type=Path)
    args = parser.parse_args()
    rows = billing_rows(args.database)
    if args.reviewed_module is None:
        print(rows)
    else:
        result = verify_calculation(
            rows, args.reviewed_module, Path(__file__).with_name("synthetic_inputs_and_expected.json")
        )
        print(json.dumps(result, default=str, indent=2))


if __name__ == "__main__":
    main()
