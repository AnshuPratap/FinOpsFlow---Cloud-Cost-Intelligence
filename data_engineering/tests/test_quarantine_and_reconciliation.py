import csv
from decimal import Decimal
import json

import pyarrow.parquet as pq
import pytest

from data_engineering.reconciliation.reconcile import reconcile_datasets
from data_engineering.tests.test_convert_large_dataset import (
    FOCUS_44_COLUMNS,
    _build_synthetic_focus_rows,
)
import data_engineering.transformation.curate_focus_dataset as curate_module
from data_engineering.transformation.curate_focus_dataset import (
    curate_focus_dataset,
)


def _write_rows_csv(path, rows):
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FOCUS_44_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)


def test_curation_quarantine_and_reconciliation_success(tmp_path):
    raw_csv = tmp_path / "raw_focus.csv"
    rows = _build_synthetic_focus_rows(num_rows=6)
    # Row 1: valid AWS with case variant ChargeCategory/PricingCategory
    rows[0]["ChargeCategory"] = "usage"
    rows[0]["PricingCategory"] = "standard"
    rows[0]["BilledCost"] = "12.34567890123"
    rows[0]["EffectiveCost"] = "10.00000000001"
    # Row 2: valid Oracle with case variant Usage-based + EUR currency
    rows[1]["BillingCurrency"] = "EUR"
    rows[1]["ChargeFrequency"] = "Usage-based"
    rows[1]["BilledCost"] = "5.50"
    rows[1]["EffectiveCost"] = "5.00"
    # Row 3: valid exceptional double-encoded Tags
    rows[2]["Tags"] = repr(repr([("env", "staging"), ("app", "finops")]))
    # Row 4: INVALID - missing BillingCurrency ("") & missing PricingCategory for Usage
    rows[3]["BillingCurrency"] = ""
    rows[3]["PricingCategory"] = ""
    rows[3]["BilledCost"] = "1.25"
    rows[3]["EffectiveCost"] = "1.00"
    # Row 5: INVALID - literal "NULL" in ChargeFrequency
    rows[4]["ChargeFrequency"] = "NULL"
    rows[4]["BilledCost"] = "2.50"
    rows[4]["EffectiveCost"] = "2.00"
    # Row 6: INVALID - duplicate Id="1"
    rows[5]["Id"] = "1"
    rows[5]["BilledCost"] = "3.00"
    rows[5]["EffectiveCost"] = "3.00"

    _write_rows_csv(raw_csv, rows)

    curated_out = tmp_path / "processed" / "curated.parquet"
    quarantine_out = tmp_path / "quarantine" / "quarantine.parquet"
    q_manifest_path = tmp_path / "quarantine" / "quarantine_manifest.json"
    val_report = tmp_path / "reports" / "validation.json"
    val_csv = tmp_path / "reports" / "validation.csv"

    res = curate_focus_dataset(
        input_path=raw_csv,
        curated_output=curated_out,
        quarantine_output=quarantine_out,
        quarantine_manifest_path=q_manifest_path,
        validation_report_path=val_report,
        validation_issues_csv_path=val_csv,
        provider="FOCUS",
        batch_size=2,
    )

    summary = res["validation_summary"]["summary"]
    assert summary["total_raw_rows"] == 6
    assert summary["total_curated_rows"] == 3
    assert summary["total_quarantined_rows"] == 3
    assert summary["exceptional_tags_converted"] == 1

    # Verify curated Parquet types and values
    curated_table = pq.read_table(curated_out)
    assert curated_table.num_rows == 3
    assert curated_table.column("ChargeCategory").to_pylist()[0] == "Usage"
    assert curated_table.column("ChargeFrequency").to_pylist()[1] == "Usage-Based"
    assert json.loads(curated_table.column("Tags").to_pylist()[2]) == {
        "env": "staging",
        "app": "finops",
    }
    assert curated_table.column("BilledCost").to_pylist()[0] == Decimal("12.34567890123")

    # Verify quarantine Parquet preserved original raw strings and reasons
    q_table = pq.read_table(quarantine_out)
    assert q_table.num_rows == 3
    assert q_table.column("BillingCurrency").to_pylist()[0] == ""
    assert q_table.column("ChargeFrequency").to_pylist()[1] == "NULL"
    q_reasons = q_table.column("_quarantine_reasons").to_pylist()
    assert "MISSING_BILLINGCURRENCY" in q_reasons[0]
    assert "MISSING_CHARGEFREQUENCY" in q_reasons[1]
    assert "DUPLICATE_ID" in q_reasons[2]

    # Run reconciliation
    rec = reconcile_datasets(
        raw_path=raw_csv,
        curated_path=curated_out,
        quarantine_path=quarantine_out,
        report_json_path=tmp_path / "reports" / "rec.json",
        report_csv_path=tmp_path / "reports" / "rec.csv",
        batch_size=2,
    )
    assert rec["reconciliation_passed"] is True
    assert rec["row_reconciliation"]["difference"] == 0
    currencies = {c["currency"]: c for c in rec["currency_reconciliation"]}
    assert Decimal(currencies["<MISSING>"]["quarantined_billed_cost"]) == Decimal("1.25")
    assert Decimal(currencies["EUR"]["curated_billed_cost"]) == Decimal("5.50")
    assert currencies["USD"]["reconciled"] is True


def test_curation_all_valid_produces_empty_quarantine_parquet(tmp_path):
    raw_csv = tmp_path / "all_valid.csv"
    _write_rows_csv(raw_csv, _build_synthetic_focus_rows(num_rows=3))

    curated_out = tmp_path / "curated.parquet"
    quarantine_out = tmp_path / "quarantine.parquet"

    curate_focus_dataset(
        input_path=raw_csv,
        curated_output=curated_out,
        quarantine_output=quarantine_out,
        quarantine_manifest_path=tmp_path / "q_manifest.json",
        validation_report_path=tmp_path / "v_report.json",
        validation_issues_csv_path=tmp_path / "v_issues.csv",
    )

    assert pq.read_table(curated_out).num_rows == 3
    assert pq.read_table(quarantine_out).num_rows == 0


def test_curation_failure_preserves_existing_outputs(tmp_path, monkeypatch):
    raw_csv = tmp_path / "raw.csv"
    _write_rows_csv(raw_csv, _build_synthetic_focus_rows(num_rows=4))

    curated_out = tmp_path / "curated.parquet"
    quarantine_out = tmp_path / "quarantine.parquet"
    curated_out.write_bytes(b"EXISTING_CURATED")
    quarantine_out.write_bytes(b"EXISTING_QUARANTINE")

    original_write = curate_module.pq.ParquetWriter.write_table
    calls = 0

    def fail_second_write(self, table, row_group_size=None):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OSError("Simulated failure during curation")
        return original_write(self, table, row_group_size=row_group_size)

    monkeypatch.setattr(curate_module.pq.ParquetWriter, "write_table", fail_second_write)

    with pytest.raises(OSError, match="Simulated failure"):
        curate_focus_dataset(
            input_path=raw_csv,
            curated_output=curated_out,
            quarantine_output=quarantine_out,
            quarantine_manifest_path=tmp_path / "q.json",
            validation_report_path=tmp_path / "v.json",
            validation_issues_csv_path=tmp_path / "v.csv",
            batch_size=2,
        )

    assert curated_out.read_bytes() == b"EXISTING_CURATED"
    assert quarantine_out.read_bytes() == b"EXISTING_QUARANTINE"
    assert list(tmp_path.glob("*.tmp")) == []


def test_reconciliation_detects_mismatch(tmp_path):
    raw_csv = tmp_path / "raw.csv"
    curated_csv = tmp_path / "curated_subset.csv"
    q_csv = tmp_path / "empty_q.csv"

    rows = _build_synthetic_focus_rows(num_rows=3)
    _write_rows_csv(raw_csv, rows)
    _write_rows_csv(curated_csv, rows[:2])
    _write_rows_csv(q_csv, [])

    report = reconcile_datasets(
        raw_path=raw_csv,
        curated_path=curated_csv,
        quarantine_path=q_csv,
        report_json_path=tmp_path / "rec.json",
        report_csv_path=tmp_path / "rec.csv",
    )

    assert report["reconciliation_passed"] is False
    assert report["row_reconciliation"]["difference"] == 1
