"""Reproduce the allocation end-date mismatch using fabricated rows only."""

import argparse
from datetime import date, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path


_PINNED_SHA256 = "ade9f457ebdf76b4d3df29df583f5e77e47ce7d13f1a885f2cf1bab92fac9fa3"


def verify(module_path: Path) -> None:
    source = module_path.read_bytes()
    if sha256(source).hexdigest() != _PINNED_SHA256:
        raise ValueError("Calculator bytes do not match the reviewed Unit Economics version")
    module = {"__name__": "reviewed_unit_economics"}
    exec(compile(source, "reviewed_unit_economics.py", "exec"), module)
    calculate = module["calculate_unit_economics"]
    input_error = module["UnitEconomicsInputError"]

    previous_day = date(2026, 12, 1)
    cutoff = date(2026, 12, 2)
    resource = {
        "provider_name": "Example Cloud",
        "billing_account_id": "demo",
        "resource_id": "compute",
    }
    amounts = (Decimal("1.0000000000001"), Decimal("2.0000000000002"))
    charges = [
        dict(resource, usage_date=day, billing_currency="USD", effective_cost=amount)
        for day, amount in zip((previous_day, cutoff), amounts, strict=True)
    ]
    old = dict(resource, application_id="old", allocation_weight=Decimal(1),
               effective_from=previous_day, effective_to=cutoff)
    new = dict(resource, application_id="new", allocation_weight=Decimal(1),
               effective_from=cutoff, effective_to=None)

    # Shared-schema ranges meet at cutoff. The prototype treats both endpoints as included.
    try:
        calculate(charges, [old, new], [])
    except input_error as exc:
        if not str(exc).startswith("Overlapping allocation effective dates"):
            raise
    else:
        raise ValueError("Expected the prototype to reject the untranslated adjacent ranges")
    print("PASS: shared-schema ranges expose the prototype's inclusive-end conflict")

    # Illustrate a candidate conversion on these synthetic DATE values only.
    old_inclusive = dict(old, effective_to=cutoff - timedelta(days=1))
    result = calculate(charges, [old_inclusive, new], [])
    metrics = result["metrics"]
    actual = {
        (row["usage_date"], row["application_id"], row["billing_currency"]): row["allocated_cost"]
        for row in metrics
    }
    expected = {
        (previous_day.isoformat(), "old", "USD"): amounts[0],
        (cutoff.isoformat(), "new", "USD"): amounts[1],
    }
    if len(metrics) != len(expected) or actual != expected or result["unallocated_costs"]:
        raise ValueError("Translated fixture did not preserve allocation dates and exact amounts")
    print("PASS: the synthetic conversion assigns each day once and preserves exact USD amounts")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reviewed_module", type=Path)
    verify(parser.parse_args().reviewed_module)


if __name__ == "__main__":
    main()
