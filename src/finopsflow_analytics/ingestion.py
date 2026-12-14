"""Transactional writer for bounded, disposable billing fixtures."""

from contextlib import closing
from dataclasses import dataclass, field
from os.path import samestat
from pathlib import Path
from threading import Lock
from typing import NamedTuple
from uuid import UUID, uuid4

import duckdb

from .billing_schema import BILLING_FIELDS, _V1_NAME, _V1_VERSION, _require_canonical_v2, _v1_checksum
from .database import AnalyticsError, DatabaseConfig, connect_database
from .decimal_validation import FinancialIssue, FinancialRecord, _RULE, _financial_records
from .manifest_validation import ManifestEntry, parse_manifest
from .parquet_validation import validated_parquet

_MAX_ARTIFACTS = 16
_MAX_FIXTURE_BYTES = 8 << 20
_MAX_ROWS = 256
_SCHEMA_VERSION = "fixture-parquet-manifest-v1"
_ISSUE_SCOPE = "fixture_ingestion"
_SOURCE_COLUMNS = tuple(
    (source, column.removesuffix("_local") + "_raw" if kind == "TIMESTAMP" else "tags_raw" if kind == "JSON" else column)
    for source, column, kind in BILLING_FIELDS
)
_DECIMALS = tuple(source for source, _, kind in BILLING_FIELDS if kind.startswith("DECIMAL("))
_TEXT = tuple(source for source, _ in _SOURCE_COLUMNS if source not in _DECIMALS)
_CHARGE_COLUMNS = ("source_file_id", "run_id", "logical_record_ordinal", *(column for _, column in _SOURCE_COLUMNS))
_CHARGE_INSERT = (
    f"INSERT INTO stg.billing_charges ({', '.join(_CHARGE_COLUMNS)}) "
    f"VALUES ({', '.join('?' for _ in _CHARGE_COLUMNS)})"
)


class FixtureIngestionError(RuntimeError):
    """A fixture batch could not safely be published."""


class ValidationRejected(FixtureIngestionError):
    """The batch contained financial evidence that the fixture policy does not accept."""

    def __init__(self, issues: tuple[FinancialIssue, ...]):
        self.issues = issues
        super().__init__(f"fixture batch rejected by the financial policy ({len(issues)} issue(s))")


class ReplayRefused(FixtureIngestionError):
    """An existing original cannot be safely replayed using the v1 ledger."""

    def __init__(self, incoming: ManifestEntry, *, locator_changed: bool):
        self.incoming = incoming
        self.reason = "conflicting_artifact_locator" if locator_changed else "unverifiable_replay"
        message = (
            "the original identity already has a different artifact locator"
            if locator_changed else
            "the original identity is registered but v1 cannot verify the artifact digest or size"
        )
        super().__init__(f"{incoming.path}: {message}")


@dataclass(frozen=True, slots=True)
class PublishedSource:
    entry: ManifestEntry
    source_file_id: UUID
    run_id: UUID
    records: tuple[FinancialRecord, ...] = field(repr=False)
    issue_count: int


def _check_fixture_target(config: DatabaseConfig, scratch_root: Path) -> None:
    # The active project database and backups are never designated fixture.duckdb.
    scratch = scratch_root.resolve()
    expected = scratch / "fixture.duckdb"
    spill = config.temp_directory.resolve()
    if (
        config.path.resolve() != expected
        or not config.path.is_file()
        or config.path.stat().st_nlink != 1
        or not spill.is_relative_to(scratch)
        or spill == scratch
        or (config.threads, config.memory_limit.upper(), config.max_temp_directory_size.upper()) != (1, "256MB", "2GB")
    ):
        raise FixtureIngestionError("use an existing private scratch fixture.duckdb and the fixture resource settings")


def _prepare(
    landing: Path, scratch: Path, entries: tuple[ManifestEntry, ...], max_total_bytes: int,
) -> tuple[tuple[ManifestEntry, tuple[FinancialRecord, ...]], ...]:
    if len(entries) > _MAX_ARTIFACTS or type(max_total_bytes) is not int or not 1 <= max_total_bytes <= _MAX_FIXTURE_BYTES:
        raise FixtureIngestionError("fixture artifact count or byte budget exceeded")

    with validated_parquet(
        landing, scratch, entries, max_total_bytes=max_total_bytes,
        max_rows=_MAX_ROWS, max_decoded_bytes=_MAX_FIXTURE_BYTES,
    ) as artifacts:
        sources = []
        rejected = []
        for artifact in artifacts:
            with closing(_financial_records((artifact,))) as reader:
                records = tuple(reader)
            if len(records) != artifact.row_count:
                raise FixtureIngestionError("financial reader row count disagrees with validated Parquet")
            rejected.extend(
                issue for record in records for issue in record.issues
                if issue.result.classification != "sql_null"
            )
            sources.append((artifact.entry, records))
        if rejected:
            raise ValidationRejected(tuple(rejected))
        return tuple(sources)


def _register_source(connection: duckdb.DuckDBPyConnection, entry: ManifestEntry, source_file_id: UUID | None = None) -> UUID:
    source_file_id = source_file_id or uuid4()
    connection.execute("""
        INSERT INTO meta.source_files
            (source_file_id, source_namespace, original_file_sha256, source_locator, source_schema_version)
        VALUES (?, ?, ?, ?, ?)
    """, [source_file_id, entry.source_namespace, entry.original_file_sha256, entry.path, _SCHEMA_VERSION])
    return source_file_id


def _register_run(connection: duckdb.DuckDBPyConnection, source_file_id: UUID, run_id: UUID | None = None) -> UUID:
    run_id = run_id or uuid4()
    connection.execute("""
        INSERT INTO meta.ingestion_runs (run_id, source_file_id, status)
        VALUES (?, ?, 'pending')
    """, [run_id, source_file_id])
    return run_id


def _verify_lineage(
    connection: duckdb.DuckDBPyConnection, entry: ManifestEntry, source_file_id: UUID, run_id: UUID,
    records: tuple[FinancialRecord, ...],
) -> None:
    actual = connection.execute("""
        SELECT f.source_namespace, f.original_file_sha256, r.status
        FROM meta.source_files f JOIN meta.ingestion_runs r USING (source_file_id)
        WHERE f.source_file_id = ? AND r.run_id = ?
    """, [source_file_id, run_id]).fetchone()
    if actual != (entry.source_namespace, entry.original_file_sha256, "pending"):
        raise FixtureIngestionError("source file and run lineage do not match the verified fixture")
    seen = set()
    for record in records:
        if record.source != entry or type(record.ordinal) is not int or record.ordinal <= 0 or record.ordinal in seen:
            raise FixtureIngestionError("invalid or duplicate verified record identity")
        seen.add(record.ordinal)
        if (
            tuple(result.source_field for result in record.fields) != _DECIMALS
            or tuple(name for name, _ in record.source_text) != _TEXT
            or any(
                not (
                    result.classification == "sql_null" and result.value is None
                    or result.classification is None and result.value is not None
                )
                for result in record.fields
            )
        ):
            raise FixtureIngestionError("fixture record does not match the exact validation contract")


def _charge_rows(source_file_id: UUID, run_id: UUID, records: tuple[FinancialRecord, ...]) -> tuple[tuple, ...]:
    rows = []
    for record in records:
        values = dict(record.source_text)
        values.update((result.source_field, result.value) for result in record.fields)
        rows.append((source_file_id, run_id, record.ordinal, *(values[source] for source, _ in _SOURCE_COLUMNS)))
    return tuple(rows)


def _insert_charges(
    connection: duckdb.DuckDBPyConnection, source_file_id: UUID, run_id: UUID, records: tuple[FinancialRecord, ...],
) -> None:
    rows = _charge_rows(source_file_id, run_id, records)
    if rows:
        connection.executemany(_CHARGE_INSERT, rows)


def _issue_rows(
    entry: ManifestEntry, source_file_id: UUID, run_id: UUID, records: tuple[FinancialRecord, ...],
) -> tuple[tuple, ...]:
    rows = []
    for record in records:
        for issue in record.issues:
            result = issue.result
            if (
                issue.source != entry or issue.ordinal != record.ordinal or issue.rule != _RULE
                or result not in record.fields or result.source_field not in _DECIMALS
                or result.classification != "sql_null"
            ):
                raise FixtureIngestionError("invalid fixture quality issue lineage or rule")
            rows.append((run_id, source_file_id, record.ordinal, result.source_field, "sql_null", issue.rule,
                         "info", _ISSUE_SCOPE, "sql_null"))
    return tuple(rows)


def _insert_issues(connection: duckdb.DuckDBPyConnection, rows: tuple[tuple, ...]) -> None:
    if rows:
        connection.executemany("""
            INSERT INTO stg.billing_issues
                (run_id, source_file_id, logical_record_ordinal, field_name, rule_code,
                 rule_version, severity, affected_output, token_state)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, rows)


def _verify_publication(
    connection: duckdb.DuckDBPyConnection, source_file_id: UUID, run_id: UUID,
    records: tuple[FinancialRecord, ...], issue_rows: tuple[tuple, ...],
) -> None:
    actual_charges = connection.execute("""
        SELECT source_file_id, run_id, logical_record_ordinal FROM stg.billing_charges
        WHERE source_file_id = ? OR run_id = ?
    """, [source_file_id, run_id]).fetchall()
    actual_issues = connection.execute("""
        SELECT run_id, source_file_id, logical_record_ordinal, field_name, rule_code,
               rule_version, severity, affected_output, token_state
        FROM stg.billing_issues WHERE source_file_id = ? OR run_id = ?
    """, [source_file_id, run_id]).fetchall()
    if (
        len(actual_charges) != len(records)
        or set(actual_charges) != {(source_file_id, run_id, record.ordinal) for record in records}
    ):
        raise FixtureIngestionError("transactional billing record lineage mismatch")
    if len(actual_issues) != len(issue_rows) or set(actual_issues) != set(issue_rows):
        raise FixtureIngestionError("transactional quality issue lineage mismatch")


def _finish_run(connection: duckdb.DuckDBPyConnection, source_file_id: UUID, run_id: UUID) -> None:
    finished = connection.execute("""
        UPDATE meta.ingestion_runs SET status = 'succeeded', finished_at = current_timestamp
        WHERE run_id = ? AND source_file_id = ? AND status = 'pending'
        RETURNING run_id
    """, [run_id, source_file_id]).fetchall()
    if finished != [(run_id,)]:
        raise FixtureIngestionError("fixture ingestion run could not be finalized")


def _publish(
    connection: duckdb.DuckDBPyConnection,
    sources: tuple[tuple[ManifestEntry, tuple[FinancialRecord, ...]], ...],
) -> tuple[PublishedSource, ...]:
    ledger = connection.execute("""
        SELECT version, migration_name, migration_sha256 FROM meta.schema_migrations
    """).fetchall()
    if ledger != [(_V1_VERSION, _V1_NAME, _v1_checksum())]:
        raise FixtureIngestionError("fixture database must have the accepted billing v1 migration")

    # The unique original-source identity protects publication across connections.
    # A matching locator does not establish byte equivalence.
    for entry, _ in sources:
        existing = connection.execute("""
            SELECT source_locator FROM meta.source_files
            WHERE source_namespace = ? AND original_file_sha256 = ?
        """, [entry.source_namespace, entry.original_file_sha256]).fetchone()
        if existing is not None:
            raise ReplayRefused(entry, locator_changed=existing[0] != entry.path)

    published = []
    for entry, records in sources:
        source_file_id = _register_source(connection, entry)
        run_id = _register_run(connection, source_file_id)
        _verify_lineage(connection, entry, source_file_id, run_id, records)
        issue_rows = _issue_rows(entry, source_file_id, run_id, records)
        _insert_charges(connection, source_file_id, run_id, records)
        _insert_issues(connection, issue_rows)
        _verify_publication(connection, source_file_id, run_id, records, issue_rows)
        _finish_run(connection, source_file_id, run_id)
        published.append(PublishedSource(entry, source_file_id, run_id, records, len(issue_rows)))
    return tuple(published)


def ingest_fixture(
    config: DatabaseConfig, landing: Path, scratch: Path, manifest: bytes, *,
    max_total_bytes: int = _MAX_FIXTURE_BYTES,
) -> tuple[PublishedSource, ...]:
    """Verify a bounded batch, then publish it in one transaction on a disposable v1 database."""
    _check_fixture_target(config, scratch)
    sources = _prepare(landing, scratch, parse_manifest(manifest), max_total_bytes)
    try:
        with connect_database(config) as connection:
            connection.execute("BEGIN TRANSACTION")
            try:
                published = _publish(connection, sources)
            except Exception as exc:
                try:
                    connection.execute("ROLLBACK")
                except duckdb.Error:
                    raise FixtureIngestionError("rollback failed; verify fixture database state before retrying") from None
                if isinstance(exc, duckdb.Error):
                    raise FixtureIngestionError("fixture database rejected the batch; transaction rolled back") from None
                raise
            try:
                connection.execute("COMMIT")
            except duckdb.Error:
                raise FixtureIngestionError("commit outcome is uncertain; verify fixture database state before retrying") from None
    except AnalyticsError:
        raise FixtureIngestionError("could not access the disposable fixture database") from None
    return published


# Only an owner-reviewed code change may add an exact synthetic vector. An
# entry includes namespace, original hash, locator, normalized hash and size.
# Wire version is part of the key. No registration API or manifest overrides.
_APPROVED_SYNTHETIC_VECTORS: frozenset[tuple[int, ManifestEntry]] = frozenset()
_V2_WRITER_LOCK = Lock()
_EVIDENCE_COLUMNS = (
    "run_id, source_file_id, artifact_sha256, artifact_size_bytes, artifact_locator, "
    "manifest_version, normalized_contract_version"
)
_ISSUE_COLUMNS = (
    "run_id, source_file_id, logical_record_ordinal, field_name, rule_code, rule_version, "
    "severity, affected_output, token_state"
)
# Every staging field omitted by the raw-text fixture projection must remain NULL.
_UNSET_CHARGE_COLUMNS = tuple(column for _, column, kind in BILLING_FIELDS if kind in ("TIMESTAMP", "JSON")) + tuple(
    column.removesuffix("_local") + "_utc" for _, column, kind in BILLING_FIELDS if kind == "TIMESTAMP"
)
_CHARGE_PROJECTION = ", ".join(_CHARGE_COLUMNS) + ", (" + " AND ".join(
    f"{column} IS NULL" for column in _UNSET_CHARGE_COLUMNS
) + ")"


class PublicationUncertain(FixtureIngestionError):
    """An interrupted operation, with the result of one independent observation."""

    def __init__(self, stage, observed, publications, *, publication_error: BaseException | None = None):
        self.stage = stage
        self.observed = observed
        self.identities = tuple((p.source_file_id, p.run_id) for p in publications)
        # The exception cause identifies the failed transaction or cleanup step.
        # Keep the earlier publication failure even if rollback already caught it.
        self.publication_error = publication_error
        super().__init__(f"fixture {stage} outcome uncertain; read-only observation: {observed}; do not retry automatically")


class _MemberState(NamedTuple):
    sources: set[tuple]
    runs: set[tuple]
    charges: set[tuple]
    issues: set[tuple]
    evidence: set[tuple]


@dataclass(frozen=True, slots=True)
class _V2Member:
    publication: PublishedSource
    charges: tuple[tuple, ...]
    issues: tuple[tuple, ...]
    evidence: tuple

    @classmethod
    def prepare(cls, entry, records):
        # parse_manifest admits only integer version 1 and _prepare has verified
        # every entry's bytes. The version here denotes that specific wire parser.
        wire_version = 1
        if entry.source_namespace != "fixture-synthetic-8c" or (wire_version, entry) not in _APPROVED_SYNTHETIC_VECTORS:
            raise FixtureIngestionError("no approved synthetic provenance for this verified artifact")
        return cls.for_identity(entry, records, uuid4(), uuid4(), wire_version)

    @classmethod
    def for_identity(cls, entry, records, source, run, wire_version):
        issues = _issue_rows(entry, source, run, records)
        publication = PublishedSource(entry, source, run, records, len(issues))
        evidence = (run, source, entry.artifact_sha256, entry.size_bytes, entry.path, wire_version, "fixture-synthetic-v1")
        return cls(publication, _charge_rows(source, run, records), issues, evidence)

    def expected(self, timestamps: tuple[int, int, int]) -> _MemberState:
        p = self.publication
        e = p.entry
        recorded, started, finished = timestamps
        return _MemberState(
            {(p.source_file_id, e.source_namespace, e.original_file_sha256, e.path, _SCHEMA_VERSION, None, None, recorded)},
            {(p.run_id, p.source_file_id, "succeeded", started, finished)},
            {(*charge, True) for charge in self.charges},
            set(self.issues),
            {self.evidence},
        )


def _member_state(connection, member):
    """Read all matching keys, including cross-pair rows. One extra row proves a mismatch."""
    p = member.publication
    ids = [p.source_file_id, p.run_id]
    pair = [*ids, *ids]
    pred = "source_file_id IN (?, ?) OR run_id IN (?, ?)"
    queries = (
        ("source_file_id, source_namespace, original_file_sha256, source_locator, source_schema_version, "
         "source_timezone, timezone_evidence, epoch_us(recorded_at)", "meta.source_files",
         "source_file_id IN (?, ?) OR (source_namespace = ? AND original_file_sha256 = ?)",
         [*ids, p.entry.source_namespace, p.entry.original_file_sha256], 1),
        ("run_id, source_file_id, status, epoch_us(started_at), epoch_us(finished_at)", "meta.ingestion_runs", pred, pair, 1),
        (_CHARGE_PROJECTION, "stg.billing_charges", pred, pair, len(member.charges)),
        (_ISSUE_COLUMNS, "stg.billing_issues", pred, pair, len(member.issues)),
        (_EVIDENCE_COLUMNS, "meta.ingestion_run_artifacts", pred, pair, 1),
    )
    # Each projection retains its table's PK. A set comparison is lossless.
    matched = []
    for columns, table, where, args, limit in queries:
        rows = connection.execute(f"SELECT {columns} FROM {table} WHERE {where} LIMIT ?", [*args, limit + 1])
        matched.append(set(rows.fetchall()))
    return _MemberState(*matched)


@dataclass(frozen=True, slots=True)
class _PlannedMember:
    member: _V2Member
    # None represents a new identity whose baseline was checked to be absent.
    replay_state: _MemberState | None
    expected: _MemberState


def _verify_replay(connection, incoming, source_id, recorded):
    runs = connection.execute("""
        SELECT run_id, status, epoch_us(started_at), epoch_us(finished_at)
        FROM meta.ingestion_runs WHERE source_file_id = ? LIMIT 2
    """, [source_id]).fetchall()
    if len(runs) != 1:
        raise FixtureIngestionError("exact replay requires one unambiguous ingestion run")
    run_id, status, started, finished = runs[0]
    if source_id == run_id:
        raise FixtureIngestionError("exact replay requires distinct source and run UUIDs")
    if status != "succeeded" or started is None or finished is None or finished < started or recorded is None:
        raise FixtureIngestionError("exact replay requires a succeeded ingestion run with valid timestamps")

    p = incoming.publication
    member = _V2Member.for_identity(p.entry, p.records, source_id, run_id, incoming.evidence[5])
    state = _member_state(connection, member)
    expected = member.expected((recorded, started, finished))
    if state.sources != expected.sources or state.runs != expected.runs:
        raise FixtureIngestionError("exact replay source or run lineage differs from the verified artifact")
    if not state.evidence:
        raise FixtureIngestionError("exact replay requires artifact evidence; legacy originals cannot be republished")
    if state.evidence != expected.evidence:
        raise FixtureIngestionError("exact replay artifact evidence differs from the verified artifact")
    if state.charges != expected.charges or state.issues != expected.issues:
        raise FixtureIngestionError("exact replay charges or issues differ from the verified artifact")
    return _PlannedMember(member, state, expected)


def _plan_v2_batch(connection, members, instant):
    planned = []
    for member in members:
        entry = member.publication.entry
        originals = connection.execute("""
            SELECT source_file_id, epoch_us(recorded_at)
            FROM meta.source_files WHERE source_namespace = ? AND original_file_sha256 = ? LIMIT 2
        """, [entry.source_namespace, entry.original_file_sha256]).fetchall()
        if len(originals) > 1:
            raise FixtureIngestionError("exact replay requires one unambiguous original source")
        if originals:
            planned.append(_verify_replay(connection, member, *originals[0]))
        else:
            if any(_member_state(connection, member)):
                raise FixtureIngestionError("proposed fixture identity occupied; publication refused")
            planned.append(_PlannedMember(member, None, member.expected((instant,) * 3)))
    return tuple(planned)


def _write_v2_member(connection, member, instant):
    p = member.publication
    source, run = p.source_file_id, p.run_id
    _register_source(connection, p.entry, source)
    _register_run(connection, source, run)
    _verify_lineage(connection, p.entry, source, run, p.records)
    _insert_charges(connection, source, run, p.records)
    _insert_issues(connection, member.issues)
    expected = member.expected((instant,) * 3)
    actual = _member_state(connection, member)
    if actual.charges != expected.charges or actual.issues != expected.issues:
        raise FixtureIngestionError("stored fixture charges or issues differ from the verified records")
    _finish_run(connection, source, run)
    actual = _member_state(connection, member)
    if actual.sources != expected.sources or actual.runs != expected.runs or actual.evidence:
        raise FixtureIngestionError("artifact evidence requires the exact succeeded fixture parent and an unused run")
    connection.execute(
        f"INSERT INTO meta.ingestion_run_artifacts ({_EVIDENCE_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?)",
        member.evidence,
    )
    if _member_state(connection, member).evidence != expected.evidence:
        raise FixtureIngestionError("inserted artifact evidence differs from the verified fixture")


def _inspect_v2(config, file_stat, plan):
    try:
        if not samestat(file_stat, config.path.stat()):
            return "unresolved"
        with connect_database(config, read_only=True) as reader:
            if not samestat(file_stat, config.path.stat()) or plan is None:
                return "unresolved"
            reader.execute("BEGIN TRANSACTION")
            _require_canonical_v2(reader)
            observed = [(item, _member_state(reader, item.member)) for item in plan]
            if not samestat(file_stat, config.path.stat()):
                return "unresolved"
            if all(state == item.replay_state if item.replay_state is not None else not any(state)
                   for item, state in observed):
                return "original"
            if all(state == item.expected for item, state in observed):
                return "complete"
            return "inconsistent"
    except Exception:
        return "unresolved"


def _verify_batch(connection, plan):
    for item in plan:
        if _member_state(connection, item.member) != item.expected:
            raise FixtureIngestionError("final fixture batch invariants failed")


def _transact_v2(config, members):
    file_stat = config.path.stat()
    plan = None
    stage = "open"
    publication_error = None
    try:
        with connect_database(config) as connection:
            connection.execute("BEGIN TRANSACTION")
            try:
                _require_canonical_v2(connection)
                instant, = connection.execute("SELECT epoch_us(current_timestamp)").fetchone()
                plan = _plan_v2_batch(connection, members, instant)
                for item in plan:
                    if item.replay_state is None:
                        _write_v2_member(connection, item.member, instant)
                _verify_batch(connection, plan)
            except BaseException as exc:
                publication_error = exc
                stage = "rollback"
                connection.execute("ROLLBACK")
            else:
                stage = "commit"
                connection.execute("COMMIT")
            stage = "writer close"
    except BaseException as exc:
        if stage == "open":
            raise
        observed = _inspect_v2(config, file_stat, plan)
        attempted = members if plan is None else (item.member for item in plan)
        raise PublicationUncertain(
            stage, observed, (m.publication for m in attempted), publication_error=publication_error,
        ) from exc
    if publication_error is not None:
        if isinstance(publication_error, (duckdb.Error, AnalyticsError)):
            raise FixtureIngestionError("fixture database rejected the batch; transaction rolled back") from publication_error
        raise publication_error
    return tuple(item.member.publication for item in plan)


def ingest_fixture_v2(
    config: DatabaseConfig, landing: Path, scratch: Path, manifest: bytes, *,
    max_total_bytes: int = _MAX_FIXTURE_BYTES,
) -> tuple[PublishedSource, ...]:
    """Publish or verify exact replay of pinned originals in a disposable v2 fixture.

    Results retain the case-folded locator order of the validated manifest.
    Exact replays return their existing IDs. The caller must exclusively own the fixture.
    The runtime pin set is empty until the exact synthetic vector inventory is approved.
    Interrupted commit, rollback, or close raises PublicationUncertain even if all rows
    are subsequently observed. The caller must not retry automatically.
    """
    _check_fixture_target(config, scratch)
    prepared = _prepare(landing, scratch, parse_manifest(manifest), max_total_bytes)
    members = tuple(_V2Member.prepare(entry, records) for entry, records in prepared)
    candidate_ids = [value for m in members for value in (m.publication.source_file_id, m.publication.run_id)]
    if len(set(candidate_ids)) != len(candidate_ids):
        raise FixtureIngestionError("duplicate allocated fixture identity")
    # Serialize v2 calls through independent inspection. Other processes must
    # respect the operator-owned exclusive disposable workspace.
    with _V2_WRITER_LOCK:
        return _transact_v2(config, members)
