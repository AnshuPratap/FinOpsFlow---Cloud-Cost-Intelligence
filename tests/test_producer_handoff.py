"""Checks for bounded producer handoff evidence and verified Parquet ordinals."""

from contextlib import closing
from hashlib import sha256
import json

import duckdb
import pytest

from finopsflow_analytics.manifest_validation import ManifestError
from finopsflow_analytics.producer_handoff import parse_producer_handoff, verify_producer_ordinals


@pytest.fixture
def producer_bundle(tmp_path):
    landing = tmp_path / "landing"
    scratch = tmp_path / "scratch"
    landing.mkdir()
    scratch.mkdir()

    def build(partition=((1, 2, 3), (1, 3), (2,)), *, financials=None):
        roles = ("raw_staged_parquet", "curated_parquet", "quarantine_parquet")
        data = {
            "manifest_version": "1.0",
            "sources": [{
                "path": "sample.csv", "sha256": sha256(b"fixture CSV").hexdigest(),
                "file_size_bytes": 11, "logical_record_count": 3,
            }],
            "artifacts": {},
            "record_counts": {
                "source_logical_records": 3, "raw_ingested": 3, "curated": 2,
                "quarantined": 1, "curated_plus_quarantined": 3,
            },
            "ordinal_validation": {
                "column": "_record_ordinal", "arrow_type": "int64", "verified": True,
                "min_ordinal": 1, "max_ordinal": 3, "raw_distinct_count": 3,
                "curated_count": 2, "quarantined_count": 1, "combined_distinct_count": 3,
            },
            "reconciliation_passed": True,
            "reconciliation": {
                "row_reconciliation": {
                    "raw_rows": 3, "curated_rows": 2, "quarantined_rows": 1,
                    "curated_plus_quarantined": 3, "difference": 0, "reconciled": True,
                },
                "currency_reconciliation": [{
                    "currency": "USD", "raw_rows": 3, "curated_rows": 2, "quarantined_rows": 1,
                    "row_difference": 0, "reconciled": True,
                    "raw_billed_cost": "1.0", "curated_billed_cost": "1.25",
                    "quarantined_billed_cost": "-0.25", "billed_cost_difference": "0E-11",
                    "raw_effective_cost": "0.1", "curated_effective_cost": "0.1",
                    "quarantined_effective_cost": "0", "effective_cost_difference": "0",
                }],
            },
        }
        with closing(duckdb.connect(config={"threads": 1, "memory_limit": "256MB"})) as connection:
            for role, ordinals in zip(roles, partition, strict=True):
                path = landing / f"{role}.parquet"
                projection = "unnest(?)::BIGINT AS _record_ordinal"
                columns = [list(ordinals)]
                if financials is not None:
                    for index, name in enumerate(("BillingCurrency", "BilledCost", "EffectiveCost")):
                        sql_type = "DECIMAL(38,13)" if role == "curated_parquet" and name != "BillingCurrency" else "VARCHAR"
                        projection += f", unnest(?)::{sql_type} AS {name}"
                        columns.append([row[index] for row in financials[role]])
                connection.execute(f"COPY (SELECT {projection}) TO ? (FORMAT PARQUET)", [*columns, path.as_posix()])
                payload = path.read_bytes()
                data["artifacts"][role] = {
                    "path": path.name, "sha256": sha256(payload).hexdigest(),
                    "file_size_bytes": len(payload), "record_count": len(ordinals), "column_count": len(columns),
                }
        return data, landing, scratch

    return build


def _parse(data):
    return parse_producer_handoff(json.dumps(data).encode("utf-8"), source_namespace="producer-sample")


def test_verified_partition_preserves_curated_gaps_and_originals(producer_bundle):
    manifest, landing, scratch = producer_bundle()
    before = {p.name: p.read_bytes() for p in landing.iterdir()}
    handoff = _parse(manifest)
    assert handoff.source_count == 3
    assert {artifact.proof.source_namespace for artifact in handoff.artifacts} == {"producer-sample"}
    assert {artifact.proof.original_file_sha256 for artifact in handoff.artifacts} == {
        manifest["sources"][0]["sha256"],
    }
    assert verify_producer_ordinals(handoff, landing, scratch) == {
        "raw_staged_parquet": 3, "curated_parquet": 2, "quarantine_parquet": 1,
    }
    assert before == {p.name: p.read_bytes() for p in landing.iterdir()}
    assert not list(scratch.iterdir())


@pytest.mark.parametrize(("field", "value", "message"), [
    ("path", "../escape.parquet", "unsafe relative"),
    ("sha256", "bad", "SHA-256"),
    ("record_count", 1, "record counts disagree"),
    ("file_size_bytes", True, "count or size"),
])
def test_rejects_incompatible_artifact_evidence(producer_bundle, field, value, message):
    manifest, _, _ = producer_bundle()
    manifest["artifacts"]["curated_parquet"][field] = value
    with pytest.raises(ManifestError, match=message):
        _parse(manifest)


def test_rejects_unsupported_or_ambiguous_manifest(producer_bundle):
    manifest, _, _ = producer_bundle()
    with pytest.raises(ManifestError, match="unsupported producer"):
        _parse(dict(manifest, manifest_version="2.0"))
    with pytest.raises(ManifestError, match="exactly one source"):
        _parse(dict(manifest, sources=manifest["sources"] * 2))
    manifest["artifacts"]["quarantine_parquet"]["path"] = manifest["artifacts"]["curated_parquet"]["path"]
    with pytest.raises(ManifestError, match="ambiguous producer artifact paths"):
        _parse(manifest)


@pytest.mark.parametrize(("partition", "message"), [
    (((1, 2, 3), (1, 1), (2,)), "invalid or duplicate"),
    (((1, 2, 3), (1, 3), (3,)), "do not partition"),
    (((1, 2, 3), (1, None), (2,)), "invalid or duplicate"),
])
def test_rejects_wrong_ordinals(producer_bundle, partition, message):
    manifest, landing, scratch = producer_bundle(partition)
    with pytest.raises(ManifestError, match=message):
        verify_producer_ordinals(_parse(manifest), landing, scratch)
    assert not list(scratch.iterdir())


@pytest.mark.parametrize(("key", "message"), [("sha256", "SHA-256"), ("file_size_bytes", "size mismatch")])
def test_rejects_wrong_pinned_artifact(producer_bundle, key, message):
    manifest, landing, scratch = producer_bundle()
    manifest["artifacts"]["curated_parquet"][key] = (
        "f" * 64 if key == "sha256" else manifest["artifacts"]["curated_parquet"][key] + 1
    )
    with pytest.raises(ManifestError, match=message):
        verify_producer_ordinals(_parse(manifest), landing, scratch)
    assert not list(scratch.iterdir())


@pytest.mark.parametrize("billed", ["1.0000000000001", "NaN", "1e9999"])
def test_rejects_invalid_currency_reconciliation(producer_bundle, billed):
    manifest, _, _ = producer_bundle()
    manifest["reconciliation"]["currency_reconciliation"][0]["raw_billed_cost"] = billed
    with pytest.raises(ManifestError, match="reported currency amount"):
        _parse(manifest)


@pytest.fixture
def costs():
    raw = [("USD", "1", "0.1"), ("USD", "-0.25", "0"), ("USD", "0.25", "0")]
    return {"raw_staged_parquet": raw, "curated_parquet": [raw[0], raw[2]], "quarantine_parquet": [raw[1]]}


def test_exact_costs_separate_currencies_and_survive_typed_conversion(producer_bundle, costs):
    costs["raw_staged_parquet"][1] = costs["quarantine_parquet"][0] = ("EUR", "-0.25", "0")
    manifest, landing, scratch = producer_bundle(financials=costs)
    usd, = manifest["reconciliation"]["currency_reconciliation"]
    usd.update(raw_rows=2, quarantined_rows=0, raw_billed_cost="1.25", quarantined_billed_cost="0")
    eur = dict(usd, currency="EUR", raw_rows=1, curated_rows=0, quarantined_rows=1,
               raw_billed_cost="-0.25", curated_billed_cost="0", quarantined_billed_cost="-0.25",
               raw_effective_cost="0", curated_effective_cost="0")
    manifest["reconciliation"]["currency_reconciliation"].append(eur)
    assert verify_producer_ordinals(_parse(manifest), landing, scratch, reconcile_costs=True)["raw_staged_parquet"] == 3
    assert not list(scratch.iterdir())


def test_self_consistent_but_false_manifest_totals(producer_bundle, costs):
    manifest, landing, scratch = producer_bundle(financials=costs)
    row, = manifest["reconciliation"]["currency_reconciliation"]
    row.update(raw_effective_cost="1.1", curated_effective_cost="1.1")
    with pytest.raises(ManifestError, match="observed currency totals"):
        verify_producer_ordinals(_parse(manifest), landing, scratch, reconcile_costs=True)


def test_swapped_costs_cannot_hide_in_equal_role_totals(producer_bundle, costs):
    costs["curated_parquet"].reverse()
    manifest, landing, scratch = producer_bundle(financials=costs)
    with pytest.raises(ManifestError, match="differs from raw at ordinal"):
        verify_producer_ordinals(_parse(manifest), landing, scratch, reconcile_costs=True)


def test_fictitious_currency_without_rows(producer_bundle, costs):
    manifest, landing, scratch = producer_bundle(financials=costs)
    currencies = manifest["reconciliation"]["currency_reconciliation"]
    empty = {key: "0" if isinstance(value, str) else 0 for key, value in currencies[0].items()}
    currencies.append(dict(empty, currency="EUR", reconciled=True))
    with pytest.raises(ManifestError, match="observed currency totals"):
        verify_producer_ordinals(_parse(manifest), landing, scratch, reconcile_costs=True)


@pytest.mark.parametrize(("row", "error"), [
    ((None, "1", "0"), "billing currency"), (("USD", None, "0"), "sql_null"),
    (("USD", "1", "0.00000000000001"), "excess_fractional_scale"),
    (("USD", "100000000000", "0"), "overflow"),
])
def test_incomplete_or_inexact_cost_evidence(producer_bundle, costs, row, error):
    costs["raw_staged_parquet"][0] = row
    manifest, landing, scratch = producer_bundle(financials=costs)
    with pytest.raises(ManifestError, match=error):
        verify_producer_ordinals(_parse(manifest), landing, scratch, reconcile_costs=True)
    assert not list(scratch.iterdir())


def test_financial_columns_required_only_for_cost_check(producer_bundle):
    manifest, landing, scratch = producer_bundle()
    with pytest.raises(ManifestError, match="financial columns"):
        verify_producer_ordinals(_parse(manifest), landing, scratch, reconcile_costs=True)
