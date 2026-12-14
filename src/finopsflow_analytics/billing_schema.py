"""Physical billing contract and explicit versioned DuckDB migrations."""

from contextlib import closing
from hashlib import sha256

import duckdb

from .database import SCHEMAS, AnalyticsError, DatabaseConfig, connect_database

# (Exact reference source name, typed staging name, DuckDB type), in source order.
BILLING_FIELDS = (
    ("AvailabilityZone", "availability_zone", "VARCHAR"),
    ("BilledCost", "billed_cost", "DECIMAL(24,13)"),
    ("BillingAccountId", "billing_account_id", "VARCHAR"),
    ("BillingAccountName", "billing_account_name", "VARCHAR"),
    ("BillingCurrency", "billing_currency", "VARCHAR"),
    ("BillingPeriodEnd", "billing_period_end_local", "TIMESTAMP"),
    ("BillingPeriodStart", "billing_period_start_local", "TIMESTAMP"),
    ("ChargeCategory", "charge_category", "VARCHAR"),
    ("ChargeClass", "charge_class", "VARCHAR"),
    ("ChargeDescription", "charge_description", "VARCHAR"),
    ("ChargeFrequency", "charge_frequency", "VARCHAR"),
    ("ChargePeriodEnd", "charge_period_end_local", "TIMESTAMP"),
    ("ChargePeriodStart", "charge_period_start_local", "TIMESTAMP"),
    ("CommitmentDiscountCategory", "commitment_discount_category", "VARCHAR"),
    ("CommitmentDiscountId", "commitment_discount_id", "VARCHAR"),
    ("CommitmentDiscountName", "commitment_discount_name", "VARCHAR"),
    ("CommitmentDiscountStatus", "commitment_discount_status", "VARCHAR"),
    ("CommitmentDiscountType", "commitment_discount_type", "VARCHAR"),
    ("ConsumedQuantity", "consumed_quantity", "DECIMAL(35,17)"),
    ("ConsumedUnit", "consumed_unit", "VARCHAR"),
    ("ContractedCost", "contracted_cost", "DECIMAL(24,13)"),
    ("ContractedUnitPrice", "contracted_unit_price", "DECIMAL(18,12)"),
    ("EffectiveCost", "effective_cost", "DECIMAL(24,13)"),
    ("InvoiceIssuerName", "invoice_issuer_name", "VARCHAR"),
    ("ListCost", "list_cost", "DECIMAL(24,13)"),
    ("ListUnitPrice", "list_unit_price", "DECIMAL(26,19)"),
    ("PricingCategory", "pricing_category", "VARCHAR"),
    ("PricingQuantity", "pricing_quantity", "DECIMAL(24,13)"),
    ("PricingUnit", "pricing_unit", "VARCHAR"),
    ("ProviderName", "provider_name", "VARCHAR"),
    ("PublisherName", "publisher_name", "VARCHAR"),
    ("RegionId", "region_id", "VARCHAR"),
    ("RegionName", "region_name", "VARCHAR"),
    ("ResourceId", "resource_id", "VARCHAR"),
    ("ResourceName", "resource_name", "VARCHAR"),
    ("ResourceType", "resource_type", "VARCHAR"),
    ("ServiceCategory", "service_category", "VARCHAR"),
    ("Id", "source_id", "VARCHAR"),
    ("ServiceName", "service_name", "VARCHAR"),
    ("SkuId", "sku_id", "VARCHAR"),
    ("SkuPriceId", "sku_price_id", "VARCHAR"),
    ("SubAccountId", "sub_account_id", "VARCHAR"),
    ("SubAccountName", "sub_account_name", "VARCHAR"),
    ("Tags", "tags_json", "JSON"),
)
SAMPLE_ID_FIELD = "Id"
REFERENCE_SOURCE_FIELDS = tuple(source for source, _, _ in BILLING_FIELDS)
FOCUS_SOURCE_FIELDS = tuple(source for source in REFERENCE_SOURCE_FIELDS if source != SAMPLE_ID_FIELD)
MONETARY_ACCUMULATION_TYPE = "DECIMAL(38,13)"

_PERIOD_FIELDS = ("billing_period_start", "billing_period_end", "charge_period_start", "charge_period_end")
_BILLING_COLUMNS = ",\n        ".join(
    [f"{column} {kind}" for _, column, kind in BILLING_FIELDS]
    + [f"{period}_raw VARCHAR" for period in _PERIOD_FIELDS]
    + [f"{period}_utc TIMESTAMPTZ" for period in _PERIOD_FIELDS]
    + ["tags_raw VARCHAR"]
)

_LEDGER_DDL = """
CREATE TABLE meta.schema_migrations (
    version INTEGER PRIMARY KEY CHECK (version > 0),
    migration_name VARCHAR NOT NULL,
    migration_sha256 VARCHAR NOT NULL CHECK (regexp_full_match(migration_sha256, '[0-9a-f]{64}')),
    applied_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp
)
"""
# DuckDB cannot enforce foreign keys across schemas. Keep staging in stg.
# Future ingestion must verify each staging (source_file_id, run_id) against meta in its write transaction.
_V1_TABLES = {
    "meta.source_files": """
    CREATE TABLE meta.source_files (
        source_file_id UUID PRIMARY KEY,
        source_namespace VARCHAR NOT NULL CHECK (NOT regexp_full_match(source_namespace, '[[:space:]]*')),
        original_file_sha256 VARCHAR NOT NULL CHECK (regexp_full_match(original_file_sha256, '[0-9a-f]{64}')),
        source_locator VARCHAR NOT NULL CHECK (NOT regexp_full_match(source_locator, '[[:space:]]*')),
        source_schema_version VARCHAR NOT NULL CHECK (NOT regexp_full_match(source_schema_version, '[[:space:]]*')),
        source_timezone VARCHAR,
        timezone_evidence VARCHAR,
        recorded_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
        UNIQUE (source_namespace, original_file_sha256),
        CHECK (
            source_timezone IS NULL OR (
                NOT regexp_full_match(source_timezone, '[[:space:]]*')
                AND timezone_evidence IS NOT NULL
                AND NOT regexp_full_match(timezone_evidence, '[[:space:]]*')
            )
        )
    )
    """,
    "meta.ingestion_runs": """
    CREATE TABLE meta.ingestion_runs (
        run_id UUID PRIMARY KEY,
        source_file_id UUID NOT NULL REFERENCES meta.source_files(source_file_id),
        started_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp,
        finished_at TIMESTAMPTZ,
        status VARCHAR NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
        UNIQUE (source_file_id, run_id),
        CHECK (
            (status = 'pending' AND finished_at IS NULL) OR
            (status IN ('succeeded', 'failed') AND finished_at IS NOT NULL AND finished_at >= started_at)
        )
    )
    """,
    "stg.billing_charges": f"""
    CREATE TABLE stg.billing_charges (
        {_BILLING_COLUMNS},
        source_file_id UUID NOT NULL,
        logical_record_ordinal BIGINT NOT NULL CHECK (logical_record_ordinal > 0),
        run_id UUID NOT NULL,
        PRIMARY KEY (source_file_id, logical_record_ordinal)
    )
    """,
    "stg.billing_issues": """
    CREATE TABLE stg.billing_issues (
        run_id UUID NOT NULL,
        source_file_id UUID NOT NULL,
        logical_record_ordinal BIGINT NOT NULL CHECK (logical_record_ordinal > 0),
        field_name VARCHAR NOT NULL,
        rule_code VARCHAR NOT NULL,
        rule_version VARCHAR NOT NULL,
        severity VARCHAR NOT NULL,
        affected_output VARCHAR NOT NULL,
        token_state VARCHAR,
        PRIMARY KEY (run_id, logical_record_ordinal, field_name, rule_code, rule_version, affected_output)
    )
    """,
}
_LEDGER = "meta.schema_migrations"
_V1_NAME = "physical_billing_schema"
_V1_VERSION = 1

_V2_VERSION = 2
_V2_NAME = "ingestion_run_artifact_evidence"
_V2_TABLE = "meta.ingestion_run_artifacts"
_V2_DDL = """
CREATE TABLE meta.ingestion_run_artifacts (
    run_id UUID PRIMARY KEY,
    source_file_id UUID NOT NULL,
    artifact_sha256 VARCHAR NOT NULL
        CHECK (regexp_full_match(artifact_sha256, '[0-9a-f]{64}')),
    artifact_size_bytes BIGINT NOT NULL CHECK (artifact_size_bytes > 0),
    artifact_locator VARCHAR NOT NULL CHECK (
        length(artifact_locator) BETWEEN 1 AND 512
        AND regexp_full_match(artifact_locator, '[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)*')
        AND NOT regexp_matches(artifact_locator, '[.](/|$)')
    ),
    manifest_version INTEGER NOT NULL CHECK (manifest_version > 0),
    normalized_contract_version VARCHAR NOT NULL CHECK (
        length(normalized_contract_version) BETWEEN 1 AND 64
        AND regexp_full_match(normalized_contract_version, '[a-z0-9]+([._-][a-z0-9]+)*')
    ),
    FOREIGN KEY (source_file_id, run_id)
        REFERENCES meta.ingestion_runs (source_file_id, run_id)
);
"""
_APPROVED_V2_CHECKSUM = "46f6cade32106e0a27b47aa46a1ad38f5acb87c2e0a430a83efc761c85ca440d"
_MANAGED = {_LEDGER, *_V1_TABLES, _V2_TABLE}
_INSERT_LEDGER = """
    INSERT INTO meta.schema_migrations (version, migration_name, migration_sha256)
    VALUES (?, ?, ?)
"""
_LedgerRecord = tuple[int, str, str]


def _v1_checksum() -> str:
    # Encode the versioned DDL in execution order with platform-independent newlines.
    return sha256("\n".join(ddl.strip() for ddl in _V1_TABLES.values()).encode("utf-8")).hexdigest()


def _v2_checksum() -> str:
    return sha256(_V2_DDL.replace("\r\n", "\n").replace("\r", "\n").strip().encode("utf-8")).hexdigest()


def _canonical_records() -> dict[int, _LedgerRecord]:
    v2_checksum = _v2_checksum()
    if v2_checksum != _APPROVED_V2_CHECKSUM:
        raise AnalyticsError("Embedded billing schema v2 SQL checksum mismatch.")
    return {
        _V1_VERSION: (_V1_VERSION, _V1_NAME, _v1_checksum()),
        _V2_VERSION: (_V2_VERSION, _V2_NAME, v2_checksum),
    }


def _require_canonical_v2(connection: duckdb.DuckDBPyConnection) -> None:
    """Check the caller's current snapshot without migrating the target."""
    records = _canonical_records()
    if records[_V1_VERSION][2] != "9dd499d37821fbc2380a8e3afebf8624be9564e8c12010d78ae6d3c77cdaefdc":
        raise AnalyticsError("Embedded billing schema v1 checksum mismatch.")
    if _current_version(connection, records) != _V2_VERSION:
        raise AnalyticsError("The fixture writer requires the canonical billing v1+v2 catalog.")


def _catalog_tables(connection: duckdb.DuckDBPyConnection) -> dict[str, tuple[str, str | None]]:
    rows = connection.execute("""
        SELECT schema_name, table_name, 'table', sql
        FROM duckdb_tables() WHERE database_name = current_database()
        UNION ALL
        SELECT schema_name, view_name, 'view', NULL
        FROM duckdb_views() WHERE database_name = current_database() AND NOT internal
    """).fetchall()
    return {f"{schema}.{name}".lower(): (kind, ddl) for schema, name, kind, ddl in rows}


def _reference_catalog(version: int) -> dict[str, tuple[str, str | None]]:
    # DuckDB emits CREATE TABLE signatures with ordered columns, types, defaults,
    # nullability, and table constraints. Compare whole signatures on the same runtime.
    with closing(duckdb.connect(
        ":memory:",
        config={
            "threads": 1,
            "memory_limit": "256MB",
            "temp_directory": "",
            "autoinstall_known_extensions": False,
            "autoload_known_extensions": False,
        },
    )) as reference:
        reference.execute("CREATE SCHEMA meta")
        reference.execute("CREATE SCHEMA stg")
        reference.execute(_LEDGER_DDL)
        for ddl in _V1_TABLES.values():
            reference.execute(ddl)
        if version == _V2_VERSION:
            reference.execute(_V2_DDL)
        return _catalog_tables(reference)


class _MigrationOutcomeUncertain(Exception):
    """The writer could not confirm commit or rollback."""


def migrate_database(config: DatabaseConfig, *, target_version: int = 1) -> bool:
    """Apply up to the explicit target on an initialized database; v1 is the default."""
    if type(target_version) is not int or target_version not in (_V1_VERSION, _V2_VERSION):
        raise AnalyticsError(f"Unsupported billing schema target version {target_version!r}.")
    records = _canonical_records()
    try:
        with connect_database(config) as connection:
            connection.execute("BEGIN TRANSACTION")
            try:
                applied = _migrate_transaction(connection, target_version, records)
            except Exception as exc:
                try:
                    connection.execute("ROLLBACK")
                except duckdb.Error as rollback_error:
                    raise _MigrationOutcomeUncertain("rollback failed") from rollback_error
                if isinstance(exc, duckdb.Error):
                    raise AnalyticsError(f"Billing schema v{target_version} migration failed: {exc}") from exc
                raise
            try:
                connection.execute("COMMIT")
            except duckdb.Error as exc:
                raise _MigrationOutcomeUncertain("commit was not confirmed") from exc
    except _MigrationOutcomeUncertain as exc:
        # The dedicated writer has closed. Inspect once through a separate read-only
        # connection, and report uncertainty even when the catalog looks canonical.
        try:
            with connect_database(config, read_only=True) as reopened:
                reopened.execute("BEGIN TRANSACTION")
                observed = _current_version(reopened, records)
                state = f"canonical v{observed}" if observed else "pristine foundation"
                if observed == _V2_VERSION:
                    has_evidence = reopened.execute(
                        "SELECT EXISTS (SELECT 1 FROM meta.ingestion_run_artifacts)"
                    ).fetchone()[0]
                    state += "; evidence rows " + ("present" if has_evidence else "absent")
        except (AnalyticsError, duckdb.Error) as inspection:
            state = f"inspection could not establish a canonical state ({inspection})"
        raise AnalyticsError(f"Migration {exc}; read-only inspection: {state}. Do not retry automatically.") from exc
    return applied


def _current_version(connection: duckdb.DuckDBPyConnection, records: dict[int, _LedgerRecord]) -> int:
    schemas = connection.execute("""
        SELECT schema_name FROM duckdb_schemas() WHERE database_name = current_database()
    """).fetchall()
    missing = set(SCHEMAS).difference(name for (name,) in schemas)
    if missing:
        raise AnalyticsError(f"Missing foundation schemas ({', '.join(sorted(missing))}). Run init first.")

    actual = _catalog_tables(connection)
    if _LEDGER not in actual:
        conflicts = _MANAGED & actual.keys()
        if conflicts:
            raise AnalyticsError(f"Unversioned billing objects require reconciliation: {', '.join(sorted(conflicts))}.")
        return 0

    expected_v1 = _reference_catalog(_V1_VERSION)
    if actual[_LEDGER] != expected_v1[_LEDGER]:
        raise AnalyticsError(f"Incompatible migration ledger {_LEDGER}.")
    ledger = connection.execute(
        "SELECT version, migration_name, migration_sha256 FROM meta.schema_migrations ORDER BY version"
    ).fetchall()
    versions = [entry[0] for entry in ledger]
    for version in versions:
        if version not in records:
            raise AnalyticsError(f"Unsupported billing schema migration version {version}.")
    if versions not in ([_V1_VERSION], [_V1_VERSION, _V2_VERSION]):
        raise AnalyticsError("Invalid billing schema migration history: ledger is empty or has a version gap.")
    for entry in ledger:
        if entry != records[entry[0]]:
            raise AnalyticsError(f"Billing schema v{entry[0]} migration name or checksum mismatch.")

    for table in _V1_TABLES:
        if actual.get(table) != expected_v1[table]:
            raise AnalyticsError(f"Incompatible or missing v1 billing table {table}.")
    current = versions[-1]
    if current == _V2_VERSION:
        if actual.get(_V2_TABLE) != _reference_catalog(_V2_VERSION)[_V2_TABLE]:
            raise AnalyticsError(f"Incompatible or missing v2 billing table {_V2_TABLE}.")
    elif _V2_TABLE in actual:
        raise AnalyticsError(f"Unregistered v2 billing relation {_V2_TABLE}.")

    # Standalone unique indexes alter admissible rows independently of table DDL.
    for table, index in connection.execute("""
        SELECT schema_name || '.' || table_name, index_name FROM duckdb_indexes()
        WHERE database_name = current_database() AND is_unique
        ORDER BY schema_name, table_name, index_name
    """).fetchall():
        if table.lower() in _MANAGED:
            raise AnalyticsError(f"Unexpected unique index {index} on managed billing table {table}.")
    return current


def _migrate_transaction(connection: duckdb.DuckDBPyConnection, target: int, records: dict[int, _LedgerRecord]) -> bool:
    current = _current_version(connection, records)
    if current == target:
        return False
    if current > target:
        raise AnalyticsError(f"Cannot downgrade billing schema v{current} to v{target}.")
    if current == 0:
        _apply_v1(connection, records[_V1_VERSION])
    if target == _V2_VERSION:
        connection.execute(_V2_DDL)
        connection.execute(_INSERT_LEDGER, records[_V2_VERSION])
        if connection.execute("SELECT EXISTS (SELECT 1 FROM meta.ingestion_run_artifacts)").fetchone()[0]:
            raise AnalyticsError("New v2 artifact evidence relation must be empty.")
    if _current_version(connection, records) != target:
        raise AnalyticsError("Migration did not reach the requested canonical billing schema.")
    return True


def _apply_v1(connection: duckdb.DuckDBPyConnection, record: _LedgerRecord) -> None:
    connection.execute(_LEDGER_DDL)
    for ddl in _V1_TABLES.values():
        connection.execute(ddl)
    connection.execute(_INSERT_LEDGER, record)
