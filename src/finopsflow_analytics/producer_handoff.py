"""Read-only checks for a bounded single-source producer manifest and artifacts."""

from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
import json
from pathlib import Path

import duckdb

from .manifest_validation import (
    ManifestEntry, ManifestError, _HEX, _MAX_JSON, _objects, _parts,
    parse_manifest, verified_artifacts,
)
from .parquet_validation import (
    ParquetValidationError, _MAX_ROW_GROUPS, _SPILL_BYTES, _footer_size,
    _staged_reader, _verify_groups,
)


_ROLES = ("raw_staged_parquet", "curated_parquet", "quarantine_parquet")
_COUNT_KEYS = ("raw_ingested", "curated", "quarantined")
_MAX_BYTES = 8 << 20
_MAX_ROWS = 4096


@dataclass(frozen=True, slots=True)
class ProducerArtifact:
    role: str
    proof: ManifestEntry
    row_count: int
    column_count: int


@dataclass(frozen=True, slots=True)
class ProducerHandoff:
    source_path: str
    source_size: int
    source_count: int
    artifacts: tuple[ProducerArtifact, ...]


def _bounded_count(value: object, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise ManifestError("producer manifest count or size is outside the bounded contract")
    return value


def _matching_counts(evidence: dict, expected: dict[str, int]) -> bool:
    return all(
        type(evidence.get(key)) is int and evidence[key] == value
        for key, value in expected.items()
    )


def _reported_currency_totals(evidence: list, expected_counts: tuple[int, int, int]) -> None:
    """Check declared arithmetic independently of artifact verification."""
    seen = set()
    counts = [0, 0, 0]
    for row in evidence:
        currency = row["currency"]
        if not isinstance(currency, str) or not currency or currency in seen:
            raise ManifestError("invalid or duplicate reported currency")
        seen.add(currency)
        if row["reconciled"] is not True or not _matching_counts(row, {"row_difference": 0}):
            raise ManifestError("reported currency reconciliation failed")
        raw, curated, quarantine = (
            _bounded_count(row[f"{role}_rows"], 0, _MAX_ROWS)
            for role in ("raw", "curated", "quarantined")
        )
        if raw != curated + quarantine:
            raise ManifestError("reported currency row counts disagree")
        for index, count in enumerate((raw, curated, quarantine)):
            counts[index] += count
        for cost in ("billed_cost", "effective_cost"):
            amounts = []
            for key in (f"raw_{cost}", f"curated_{cost}", f"quarantined_{cost}", f"{cost}_difference"):
                token = row[key]
                if not isinstance(token, str) or not 1 <= len(token) <= 64:
                    raise ManifestError("invalid reported currency amount")
                amount = Decimal(token)
                if not amount.is_finite() or abs(amount.as_tuple().exponent) > 64:
                    raise ManifestError("invalid reported currency amount")
                amounts.append(Fraction(amount))
            original, accepted, rejected, difference = amounts
            if difference or original != accepted + rejected:
                raise ManifestError("reported currency amounts disagree")
    if tuple(counts) != expected_counts:
        raise ManifestError("reported currency counts do not cover the fixture")


def parse_producer_handoff(payload: bytes, *, source_namespace: str) -> ProducerHandoff:
    """Map declared evidence to file-verification inputs without granting provenance."""
    if type(payload) is not bytes or not 1 <= len(payload) <= _MAX_JSON:
        raise ManifestError("producer manifest byte limit")
    try:
        data = json.loads(payload.decode("utf-8"), object_pairs_hook=_objects)
        if data["manifest_version"] != "1.0":
            raise ManifestError("unsupported producer manifest version")
        sources = data["sources"]
        if not isinstance(sources, list) or len(sources) != 1:
            raise ManifestError("producer handoff requires exactly one source")
        source = sources[0]
        source_path = source["path"]
        if not isinstance(source_path, str) or not source_path.lower().endswith((".csv", ".csv.gz")):
            raise ManifestError("expected a relative producer CSV path")
        # Reuse the same portable path checks for the CSV stem and its directories.
        stem = source_path[:-7] if source_path.lower().endswith(".csv.gz") else source_path[:-4]
        _parts(stem + ".parquet")
        source_hash = source["sha256"]
        if not isinstance(source_hash, str) or not _HEX.fullmatch(source_hash):
            raise ManifestError("invalid producer source SHA-256")
        source_size = _bounded_count(source["file_size_bytes"], 1, _MAX_BYTES)
        count = _bounded_count(source["logical_record_count"], 1, _MAX_ROWS)

        if set(data["artifacts"]) != set(_ROLES):
            raise ManifestError("expected exactly raw, curated and quarantine Parquet evidence")
        artifacts = []
        for role in _ROLES:
            artifact = data["artifacts"][role]
            size = _bounded_count(artifact["file_size_bytes"], 1, _MAX_BYTES)
            # Validate one role at a time. These artifacts deliberately share the source identity.
            (proof,) = parse_manifest(json.dumps({"version": 1, "entries": [{
                "path": artifact["path"], "source_namespace": source_namespace,
                "original_file_sha256": source_hash, "artifact_sha256": artifact["sha256"],
                "size_bytes": size,
            }]}).encode("utf-8"))
            if proof.artifact_sha256 == source_hash:
                raise ManifestError("original source and artifact digests must differ")
            artifacts.append(ProducerArtifact(
                role, proof, _bounded_count(artifact["record_count"], 0, count),
                _bounded_count(artifact["column_count"], 1, 64),
            ))
        if len({item.proof.path.casefold() for item in artifacts}) != len(_ROLES):
            raise ManifestError("ambiguous producer artifact paths")
        if sum(item.proof.size_bytes for item in artifacts) > _MAX_BYTES:
            raise ManifestError("producer artifact set exceeds byte budget")

        raw, curated, quarantine = (item.row_count for item in artifacts)
        counts = dict(zip(_COUNT_KEYS, (raw, curated, quarantine), strict=True))
        if raw != count or curated + quarantine != raw or not _matching_counts(data["record_counts"], {
            **counts, "source_logical_records": count, "curated_plus_quarantined": raw,
        }):
            raise ManifestError("producer manifest record counts disagree")
        ordinal = data["ordinal_validation"]
        if (
            ordinal["column"] != "_record_ordinal" or ordinal["arrow_type"] != "int64"
            or ordinal["verified"] is not True
            or not _matching_counts(ordinal, {
                "min_ordinal": 1, "max_ordinal": count, "raw_distinct_count": raw,
                "curated_count": curated, "quarantined_count": quarantine, "combined_distinct_count": raw,
            })
        ):
            raise ManifestError("producer ordinal evidence disagrees")

        reconciliation = data["reconciliation"]
        row_evidence = reconciliation["row_reconciliation"]
        if (
            data["reconciliation_passed"] is not True or row_evidence["reconciled"] is not True
            or not _matching_counts(row_evidence, {
                "raw_rows": raw, "curated_rows": curated, "quarantined_rows": quarantine,
                "curated_plus_quarantined": raw, "difference": 0,
            })
            or not isinstance(reconciliation["currency_reconciliation"], list)
            or not reconciliation["currency_reconciliation"]
        ):
            raise ManifestError("producer reconciliation evidence is incomplete or inconsistent")
        _reported_currency_totals(reconciliation["currency_reconciliation"], (raw, curated, quarantine))
    except ManifestError:
        raise
    except (KeyError, TypeError, ValueError, ArithmeticError, AttributeError, RecursionError):
        raise ManifestError("invalid or incomplete producer manifest") from None

    return ProducerHandoff(source_path, source_size, count, tuple(artifacts))


def verify_producer_ordinals(handoff: ProducerHandoff, landing: Path, scratch: Path) -> dict[str, int]:
    """Verify the declared Parquet bytes, row counts and ordinal partition in scratch."""
    ordinals = {}
    for item in handoff.artifacts:
        try:
            with verified_artifacts(
                landing, scratch, (item.proof,), max_total_bytes=_MAX_BYTES,
                min_free_bytes=(35 << 30) + _SPILL_BYTES,
            ) as (artifact,):
                path = artifact.staged_path.as_posix()
                footer = _footer_size(artifact)
                with _staged_reader(artifact.staged_path) as connection:
                    rows, groups, size, length = connection.execute("""
                        SELECT num_rows, num_row_groups, file_size_bytes, footer_size
                        FROM parquet_file_metadata(?)
                    """, [path]).fetchone()
                    if (rows != item.row_count or (size, length) != (item.proof.size_bytes, footer)
                        or groups is None or not 0 <= groups <= _MAX_ROW_GROUPS):
                        raise ManifestError("producer Parquet metadata disagrees with manifest")
                    schema = connection.execute(
                        "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning = false)", [path],
                    ).fetchall()
                    fields = {row[0]: row[1] for row in schema}
                    if len(schema) != item.column_count or fields.get("_record_ordinal") != "BIGINT":
                        raise ManifestError("producer Parquet width or ordinal type disagrees")
                    if _verify_groups(connection, path, size - footer - 8, len(schema), rows, groups) > _MAX_BYTES:
                        raise ManifestError("producer Parquet decoded byte budget exceeded")
                    values = connection.execute("""
                        SELECT _record_ordinal FROM read_parquet(?, hive_partitioning = false) LIMIT ?
                    """, [path, rows + 1]).fetchall()
        except (duckdb.Error, OSError, ParquetValidationError):
            raise ManifestError(f"{item.role}: unable to inspect verified Parquet") from None
        unique = {row[0] for row in values}
        if (
            len(values) != item.row_count or len(unique) != len(values)
            or any(value is None or not 1 <= value <= handoff.source_count for value in unique)
        ):
            raise ManifestError(f"{item.role}: invalid or duplicate record ordinal")
        ordinals[item.role] = unique

    raw, curated, quarantine = (ordinals[role] for role in _ROLES)
    if len(raw) != handoff.source_count or curated & quarantine or curated | quarantine != raw:
        raise ManifestError("producer ordinals do not partition the original source")
    return {role: len(values) for role, values in ordinals.items()}
