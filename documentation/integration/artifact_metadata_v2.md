# Artifact metadata v2

**M01–M03 approved. Phase 7E implemented the schema-only migration on DuckDB 2.0.1.** The explicit v2 fixture writer and exact replay have passed disposable synthetic acceptance.

| Field | Type | Null / default | Rule, purpose and example |
|---|---|---|---|
| run_id | UUID | NOT NULL via PK; none | One evidence row per run. The v2 fixture writer verifies successful status before publishing evidence. Example 00000000-0000-4000-8000-000000000001. |
| source_file_id | UUID | NOT NULL; none | Same source as parent run; composite FK to meta.ingestion_runs(source_file_id, run_id), which is already unique and references meta.source_files. Example 00000000-0000-4000-8000-000000000002. |
| artifact_sha256 | VARCHAR | NOT NULL; none | Lowercase hex, exactly 64 characters of verified finalized normalized Parquet SHA-256; example 64 lowercase a characters. Not original-file SHA-256, not globally unique. |
| artifact_size_bytes | BIGINT | NOT NULL; none | Positive verified exact byte count; example 4096. Maps from manifest size_bytes, not raw decompressed or compressed bytes. |
| artifact_locator | VARCHAR | NOT NULL; none | Exact manifest path, e.g. normalized/test-01.parquet, portable relative locator anchored by a verified root. SQL defends against basic malformed shape; existing validator still applies Windows reserved names, traversal/alias/link protection and path-specific rules. Store no absolute path. The v1 parser also uses a 512-character limit. SQL is a weaker shape check and does not replace manifest validation. |
| manifest_version | INTEGER | NOT NULL; none | Positive, registered wire version, e.g. 1. The v2 fixture writer accepts only integer manifest version 1. |
| normalized_contract_version | VARCHAR | NOT NULL; none | Canonical agreed normalization contract identifier, e.g. focus-1.0-finops-v1. Sourced from reviewed producer/invocation provenance; do not add an unrecognized field to strict v1 manifest entries. Unknown/incompatible identifiers fail closed. |

```sql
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
```
The v2 ledger row uses version `2` and name `ingestion_run_artifact_evidence`. Its approved SHA-256 is `46f6cade32106e0a27b47aa46a1ad38f5acb87c2e0a430a83efc761c85ca440d`. Normalize CRLF and bare CR to LF, strip outer whitespace once, and encode UTF-8 without a BOM. Preserve internal whitespace and the terminating semicolon. Omit the final newline. The earlier candidate with SHA-256 `7a9676c7d38331f227eefe1409192dcce3d4ace6c2c5cf9651926709e031ea42` is superseded.

## Version selection and transaction

`migrate_database(config)` and the CLI without `--target-version` target canonical v1. Select `migrate_database(config, target_version=2)` or `migrate --config <disposable-config> --target-version 2` explicitly for v2. Foundation initialization remains separate. The dispatcher accepts an initialized pristine foundation, canonical v1, or canonical v1 plus v2. It returns true when it applies a migration and false when the selected version is already current. Downgrades are rejected.

The dispatcher checks the ledger and the exact managed relation signatures emitted by DuckDB. It rejects empty or malformed ledgers, gaps, unknown versions, missing or unregistered managed relations, views used as managed tables, altered constraints, and conflicting standalone unique indexes. Unrelated analytical objects such as the Unit Economics view and its fixture policy are outside the managed catalog.

From a pristine foundation, the explicit v2 target applies both versions in one transaction. From canonical v1, it adds just the v2 table and ledger row. It validates the result before commit. The v1 checksum `9dd499d37821fbc2380a8e3afebf8624be9564e8c12010d78ae6d3c77cdaefdc`, existing ledger timestamp, data and UUIDs remain intact. The evidence table starts empty, with no historical backfill. The legacy fixture writer remains v1-only and rejects the v2 ledger before publication writes.

For a failure before commit, the migrator rolls back. If commit or rollback cannot be confirmed, it closes the writer, attempts one read-only inspection of the catalog, ledger and evidence presence, and reports the observed state without retrying. Independent reopening after injected failures is part of disposable acceptance. Any active upgrade requires separate authorization and a verified backup and restore plan.

## SQL and application responsibilities

The key and shape checks admit equal digests across distinct valid runs. The foreign key validates the exact source/run pair, including pairs in pending or failed status. Positive version numbers and syntactically valid identifiers can still be unapproved. SQL accepts `normalized/example.csv` and `normalized/CON.parquet`. Filesystem containment, aliases and links, Windows reserved names, trusted version provenance, verified artifact bytes and parent success remain application responsibilities.

Use `ingest_fixture_v2` explicitly with a disposable database on the canonical v2 ledger. The default migration target and existing `ingest_fixture` path remain compatible with v1. The v2 writer publishes evidence atomically with verified successful ingestion.

Exact replay re-verifies the incoming bytes and requires one matching successful association with the same original identity, artifact digest, size, locator, manifest and contract versions, charges, and issues. A match returns the existing source and run UUIDs without publication writes. Missing, ambiguous, or conflicting evidence rejects the batch.

The runtime trust catalog contains zero approved vectors. Positive paths were accepted with test-only synthetic provenance. Windows junction and hard-link rejection were verified on 15 December 2026 using Python 3.14.7 and pytest 9.2.0 in a local Windows environment. Both targeted manifest-validation tests passed (2 passed, 0 failed, 0 skipped; 25 deselected; 0.39 seconds; exit code 0). This resolves the previously skipped security assertions within the tested synthetic scope and does not establish production readiness. Native producer intake and production migration remain blocked.
