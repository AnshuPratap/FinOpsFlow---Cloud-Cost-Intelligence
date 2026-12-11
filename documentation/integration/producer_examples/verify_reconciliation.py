#!/usr/bin/env python3
"""Verify a synthetic projection. Not a FOCUS/Parquet parser or an ingestion run."""
import copy
import csv
import gzip
import hashlib
import io
import json
import re
from collections import defaultdict
from decimal import Decimal, Inexact, localcontext
from pathlib import Path

FILE = Path(__file__).with_name("synthetic_reconciliation.json")
# A fixture-only CSV transport convention. Never adopt it as a producer null policy.
NULL = r"\N"
HEADER = ["BillingCurrency", "BilledCost", "EffectiveCost", "Note"]
FIELDS = ("BilledCost", "EffectiveCost")
WIRE = re.compile(r"-?[0-9]{1,11}\.[0-9]{13}", re.ASCII)
SCALE = Decimal("0.0000000000000")


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def source_projection(source):
    rows = source["records"]
    stream = io.StringIO(newline="")
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(HEADER)
    for ordinal, currency, billed, effective, note in rows:
        writer.writerow(NULL if v is None else v for v in (currency, billed, effective, note))
    plain = stream.getvalue().encode("utf-8")
    compressed = io.BytesIO()
    with gzip.GzipFile(fileobj=compressed, filename="", mode="wb", mtime=0) as out:
        out.write(plain)
    original = compressed.getvalue()
    digest = hashlib.sha256(original).hexdigest()
    reader = csv.reader(io.StringIO(gzip.decompress(original).decode("utf-8"), newline=""), strict=True)
    require(next(reader, None) == HEADER, "synthetic CSV header drift")
    parsed = []
    for ordinal, row in enumerate(reader, 1):
        require(len(row) == len(HEADER), "synthetic CSV column count drift")
        values = [None if part == NULL else part for part in row]
        parsed.append([ordinal, *values])
    require(parsed == rows, "logical record/ordinal or null evidence changed on CSV read")
    # Deliberately reverse the normalized projection, then reconcile by original ordinal.
    artifact = [r[:4] for r in reversed(parsed)]
    require(len({r[0] for r in artifact}) == len(artifact), "duplicate logical ordinal")
    require(sorted(artifact) == [r[:4] for r in rows], "original/projection lineage mismatch")
    return parsed, artifact, {"gzip_sha256": digest, "gzip_bytes": len(original),
                              "csv_physical_lines": len(plain.splitlines()),
                              "logical_records": len(parsed)}


def amount(token):
    if token is None:
        return None, "sql_null"
    if token == "":
        return None, "empty_string"
    if token == "NULL":
        return None, "literal_null_upper"
    require(isinstance(token, str) and WIRE.fullmatch(token), "amount outside canonical sample DECIMAL(24,13) shape")
    return Decimal(token), None


def decimal_sum(values):
    actual = [v for v in values if v is not None]
    if not actual:
        return None
    with localcontext() as ctx:
        ctx.prec = 38
        ctx.traps[Inexact] = True
        return format(sum(actual, Decimal(0)).quantize(SCALE), "f")


def reconcile(projections, inputs):
    fatal, info, accepted, group = [], [], {}, defaultdict(list)
    source_count = normalized_count = 0
    for key in inputs:
        parsed, artifact, _ = projections[key]
        source_count += len(parsed)
        normalized_count += len(artifact)
        accepted[key] = []
        for ordinal, currency, billed, effective in sorted(artifact):
            require(currency in ("USD", "EUR", None), "unexpected sample currency; never substitute")
            converted = []
            for label, token in zip(FIELDS, (billed, effective), strict=True):
                value, code = amount(token)
                converted.append(value)
                if code:
                    (info if code == "sql_null" else fatal).append([key, ordinal, label, code])
            accepted[key].append(ordinal)
            group[currency].append(converted)
    if fatal:
        return dict(source_records=source_count, normalized_records=normalized_count,
                    committed_rows=0, stored_issues=0, admitted={}, diagnostics=fatal, totals=[])
    totals = []
    for currency in ("USD", "EUR", None):
        if currency not in group:
            continue
        billed, effective = zip(*group[currency], strict=True)
        totals.append([currency, len(group[currency]), sum(v is not None for v in billed),
                       sum(v is not None for v in effective), decimal_sum(billed), decimal_sum(effective)])
    return dict(source_records=source_count, normalized_records=normalized_count,
                committed_rows=sum(map(len, accepted.values())), stored_issues=len(info),
                admitted=accepted, diagnostics=info, totals=totals)


def check(data):
    src = data["sources"]
    projections = {s["key"]: source_projection(s) for s in src}
    require(len(projections) == len(src), "duplicate source key")
    require(len({v[2]["gzip_sha256"] for v in projections.values()}) == len(src), "duplicate original hash")
    identities = {key: {**values[2], "namespace": data["namespace"]} for key, values in projections.items()}
    outputs = {}
    for batch in data["batches"]:
        require(len(set(batch["inputs"])) == len(batch["inputs"]), "duplicate input original")
        actual = reconcile(projections, batch["inputs"])
        require(actual == batch["expected"], f'{batch["id"]}: expected dispositions or exact totals differ: {actual}')
        outputs[batch["id"]] = actual
    return {"source_lineage": identities, "batches": outputs}


def rejects(data, msg):
    try:
        check(data)
    except ValueError as exc:
        require(msg in str(exc), f"wrong failure for negative check: {exc}")
    else:
        raise ValueError(f"negative control was accepted: {msg}")


def main():
    data = json.loads(FILE.read_text(encoding="utf-8"))
    actual = check(data)
    require(actual == check(data), "same-runtime reproducibility failed")
    require(amount(None) == (None, "sql_null") and amount("0.0000000000000") == (SCALE, None),
            "SQL NULL and observed zero conflated")
    require(decimal_sum([None]) is None, "all-null bucket converted to zero")
    wrong = copy.deepcopy(data)
    wrong["batches"][0]["expected"]["totals"][0][4] = "8.1234567890123"
    rejects(wrong, "exact totals differ")
    wrong = copy.deepcopy(data)
    wrong["sources"][0]["records"][1][0] = 1
    rejects(wrong, "logical record/ordinal")
    wrong = copy.deepcopy(data)
    wrong["sources"][0]["records"][4][3] = "0.0000000000000"
    rejects(wrong, "exact totals differ")
    print(json.dumps(actual, ensure_ascii=False, indent=2))
    print("PASS: two scenarios, deterministic rerun, NULL/zero distinction, three mutation controls.")


if __name__ == "__main__":
    main()
