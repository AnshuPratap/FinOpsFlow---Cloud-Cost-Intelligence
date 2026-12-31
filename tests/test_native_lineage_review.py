"""Regression checks for the read-only native lineage review example."""

import csv
from datetime import datetime
import io
from pathlib import Path
from runpy import run_path

import pytest

from finopsflow_analytics.billing_schema import REFERENCE_SOURCE_FIELDS


EXAMPLES = Path(__file__).resolve().parents[1] / "documentation" / "integration" / "producer_examples"
review = run_path(str(EXAMPLES / "verify_native_lineage.py"))
compare_record = review["compare_record"]
read_source = review["read_source"]
TOKEN = "2026-12-31 09:10:11.100"


def csv_source(ids):
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, REFERENCE_SOURCE_FIELDS)
    writer.writeheader()
    for source_id in ids:
        writer.writerow({"Id": source_id, "ChargeDescription": "two\nlines",
                         **dict.fromkeys(review["PERIODS"], TOKEN)})
    return stream.getvalue().encode()


def test_logical_ordinals_preserve_repeated_ids_multiline_records_and_raw_text():
    source = read_source(csv_source(["001", "001"]), 2)
    compare_record(source, 2, "001", [TOKEN] * 4, curated=False)
    compare_record(source, 1, "001", [datetime.fromisoformat(TOKEN)] * 4, curated=True)
    assert source[1] == source[2] == ("001", TOKEN, TOKEN, TOKEN, TOKEN)


@pytest.mark.parametrize(("ordinal", "source_id", "times", "curated", "error"), [
    (3, "001", [TOKEN] * 4, False, "ordinal outside"),
    (2, "001", [TOKEN] * 4, False, "source ID mismatch"),
    (1, "001", [TOKEN] * 3 + [TOKEN + "0"], False, "ChargePeriodEnd differs"),
    (1, "001", [datetime.fromisoformat(TOKEN + "+00:00")] * 4, True, "BillingPeriodStart differs"),
    (1, "001", [datetime.fromisoformat(TOKEN)] * 3 + [None], True, "ChargePeriodEnd differs"),
])
def test_per_record_mismatches(ordinal, source_id, times, curated, error):
    source = read_source(csv_source(["001", "002"]), 2)
    with pytest.raises(ValueError, match=error):
        compare_record(source, ordinal, source_id, times, curated=curated)


@pytest.mark.parametrize("token", [TOKEN + "+05:30", TOKEN + "0001", "", "NULL"])
def test_never_strip_offsets_truncate_fraction_or_fill_missing(token):
    source = {1: ("001", token, TOKEN, TOKEN, TOKEN)}
    with pytest.raises(ValueError, match="outside sample timestamp contract"):
        compare_record(source, 1, "001", [datetime.fromisoformat(TOKEN)] * 4, curated=True)


@pytest.mark.parametrize("expected", [1, 3])
def test_csv_logical_count_mismatch(expected):
    with pytest.raises(ValueError, match="count"):
        read_source(csv_source(["001", "002"]), expected)
