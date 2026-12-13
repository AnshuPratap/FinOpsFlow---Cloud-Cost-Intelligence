# FinOpsFlow

**FinOpsFlow is a planned cloud cost intelligence and unit economics project.** It aims to bring cloud billing data and application usage data together so teams can understand cloud spend, allocate costs, calculate usage-based metrics, and investigate unusual cost changes.

> **Project status:** This repository documentation describes the intended scope and design. It does not claim that integrations, datasets, models, anomaly detection, or dashboards are already implemented.

## Problem

Cloud bills show what was charged, while application telemetry shows how services are used. Connecting these views can help teams understand how cloud costs relate to activity such as daily active users (DAU) and API calls.

FinOpsFlow is intended to create a common workflow for processing billing data from AWS and Azure, preparing it for analysis, calculating agreed unit cost metrics, and presenting the results.

## Objectives

- Ingest AWS Cost and Usage Report (CUR) and Azure billing data.
- Normalize supported billing fields to a FOCUS 1.0-aligned schema.
- Use Parquet for standardized data exchange or storage.
- Prepare analytical cost and usage models with dbt and a selected query engine.
- Combine allocated cloud cost with telemetry such as DAU and API calls.
- Define and report unit metrics such as cost per active user and cost per API call.
- Identify unusual cost movements for review.
- Present agreed results through a dashboard.

## Planned workflow

```text
AWS CUR + Azure billing
          |
          v
  Ingestion and validation
          |
          v
 FOCUS 1.0-aligned data
          |
          v
   Parquet files
          |
          v
DuckDB and/or ClickHouse
          |
          v
      dbt models
          |
          +---- Billing costs + usage telemetry (DAU, API calls)
                              |
                              v
       Cost allocation, unit economics, anomaly analysis
                              |
                              v
                  Superset and/or React dashboard
```

This is the proposed workflow. Tool choices and integrations still need team confirmation.

## Project modules

| Module | Planned responsibility |
|---|---|
| Data Engineering | Ingest AWS and Azure billing data, validate records, map supported fields to FOCUS 1.0, and prepare Parquet output |
| Database & Analytics Engineering | Query or load standardized data and build reusable analytical models with dbt |
| Unit Economics & ML | Define cost allocation and unit metric rules, use telemetry, and develop anomaly analysis |
| Dashboard Development | Present agreed cost, usage, unit metric, and anomaly information |

Module ownership and detailed interfaces should be agreed by the team.

## Planned technology

| Area | Planned technology or standard | Status |
|---|---|---|
| Billing inputs | AWS CUR and Azure billing data | Requirements identified; formats and access pending |
| Normalization | FOCUS 1.0 | Target identified; supported fields to be agreed |
| Data format | Parquet | Planned |
| Analytical engine | DuckDB and/or ClickHouse | Selection pending |
| Transformations | dbt | Planned; adapter and runtime pending |
| Dashboard | Superset and/or React | Selection and integration approach pending |

## Documentation

- **Data schema** — `documentation/data_schema.md` .It should define fields, types, descriptions, and required/optional status.

## Milestones

The project is planned over four weeks. The detailed outcomes below are a proposed sequence for team review:

1. **Week 1 — Define and inspect:** Review source fields, draft the shared schema, identify telemetry inputs, and record metric questions.
2. **Week 2 — Ingest and standardize:** Develop a sample ingestion path, validate mappings, and produce standardized Parquet.
3. **Week 3 — Model and analyze:** Build analytical models, define allocation and unit metrics, and prototype anomaly analysis.
4. **Week 4 — Integrate and present:** Connect the dashboard, review the end-to-end workflow, and finalize documentation.

## Data, testing, and limitations

Availability of live AWS, Azure, and telemetry data has not been confirmed. Development may use approved representative or synthetic data, labeled accordingly. FOCUS 1.0 coverage, allocation rules, metric formulas, anomaly methods, and technology selections require team agreement.

Planned validation includes checking source fields and types, documenting unmapped fields, comparing normalized totals with source totals for a sample, verifying Parquet output, testing metric edge cases, and tracing dashboard values back to analytical outputs. Results should be documented only after the checks are actually performed.

An anomaly result is an investigation signal; it does not by itself prove a billing error or identify its cause.

## Analytics database foundation

The analytics module provides a local DuckDB connection and an explicit, repeatable schema bootstrap. It creates five empty schemas: `meta` for metadata, `raw` for landing, `stg` for validation, `int` for intermediate models, and `mart` for analytical outputs. Billing ingestion, reconciliation, dbt models, and downstream interfaces are future work.

### Setup

Run from the repository root. The verified environment uses 64-bit CPython 3.14.7, DuckDB 2.0.1, and pytest 9.2.0. Use the existing project venv if it is ready. For a fresh Windows x64 environment, the lock file pins direct and resolved test dependencies:

```powershell
New-Item -ItemType Directory -Force .local/install/tmp, .local/install/cache | Out-Null
$env:TEMP = Join-Path $PWD '.local/install/tmp'
$env:TMP = $env:TEMP
py -3.14 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install --only-binary=:all: --cache-dir .local/install/cache -r requirements-analytics.txt
& .\.venv\Scripts\python.exe -m pip check
```

The temporary environment variables apply to that PowerShell session. The analytics Python range in `pyproject.toml` applies to this module.

### Initialize and test

```powershell
$env:PYTHONPATH = Join-Path $PWD 'src'
& .\.venv\Scripts\python.exe -m finopsflow_analytics init
& .\.venv\Scripts\python.exe -m pytest --basetemp .local/analytics/pytest -p no:cacheprovider
```

`init` creates `.local/analytics/finopsflow.duckdb` when necessary and adds missing schemas in one transaction. It preserves existing tables and rows. Run one writer process at a time. Opening a normal connection requires an existing database, and importing the module performs no initialization. Tests use disposable databases and fixtures. Pytest clears the dedicated `--basetemp` directory on each run.

The defaults in `config/analytics.toml` use one thread, a `256MB` buffer memory limit, a `2GB` temporary-storage cap, and `.local/analytics/tmp` for spills. DuckDB's buffer limit does not cap process-wide memory. Use `init --config config/analytics.local.toml` to select a complete local TOML override, including a separate DB and temporary path for experiments. Relative config and data paths resolve from the working directory, so run from the repository root. Runtime files, local override config, and the virtual environment are Git-ignored.

The small fixtures do not verify spill performance. Previous smoke tests verified representative exact decimal storage and aggregation, and decimal division returned `DOUBLE`. Explicit-offset `TIMESTAMPTZ` worked in fixtures. Source timezone remains unknown, and named-zone handling needs separate ICU verification. Extension autoload and auto-install are disabled in the foundation connections.

### Physical billing schema

Use a complete local TOML override with a disposable database path such as `.local/analytics/billing-fixture.duckdb` and a separate spill directory. With the environment above:

```powershell
& .\.venv\Scripts\python.exe -m finopsflow_analytics init --config config/analytics.local.toml
& .\.venv\Scripts\python.exe -m finopsflow_analytics migrate --config config/analytics.local.toml
```

The explicit `migrate` command requires an existing database with the five foundation schemas and an explicit configuration. The default target is v1, which preserves compatibility with the synthetic database generator and v1 fixture writer. The command verifies the registered ledger and managed table definitions and rejects unexpected standalone unique indexes. Empty or incompatible ledgers and partial managed catalogs require reconciliation.

For disposable v2 acceptance, use a configuration that points to a newly initialized fixture or a disposable canonical v1 database. The explicit target adds the empty artifact evidence relation. The existing fixture writer refuses v2 databases.

```powershell
& .\.venv\Scripts\python.exe -m finopsflow_analytics migrate --config '.local/disposable/analytics.toml' --target-version 2
```

Repeated migration to the current version is a no-op. The dispatcher rejects downgrades. Keep writes serial, inspect uncertain outcomes before retrying, and obtain separate authorization for any live migration. [Artifact metadata v2 contract](documentation/integration/artifact_metadata_v2.md)

| Relation | Purpose |
|---|---|
| `meta.schema_migrations` | Tracks the applied physical schema version and migration checksum. |
| `meta.source_files` | Stores source namespace, original SHA-256, portable source locator, source schema version and optional timezone provenance with evidence. |
| `meta.ingestion_runs` | Records attempts against registered files and checks status and finish timestamps. |
| `stg.billing_charges` | Stores typed billing candidates with original time and tags text and source-file, record-ordinal and run keys. |
| `stg.billing_issues` | Stores per-run, per-record findings with field or record scope, rule and version, severity, affected output and optional token state. Issues can point to a source record absent from the typed candidate table. |

`BILLING_FIELDS` explicitly maps the ordered 44-field reference shape to typed columns. It includes 43 standard FOCUS fields and the nullable sample-only `Id` as `source_id`. Lineage and provenance sit outside the source projection. File identity is unique within `(source_namespace, original_file_sha256)`, and charge rows use a positive logical record ordinal per registered file. Count logical data records before filtering and exclude the header. DuckDB 2.0.1 enforces the run-to-file foreign key inside `meta`. It disallows foreign keys across schemas. Before publication, the future writer must verify in the same transaction that every staging charge and issue references a registered source file and a run belonging to that file. Writer acceptance must cover unknown files, unknown runs, mismatched file/run pairs, orphan charges and invalid issue lineage. Replay execution and cross-export deduplication are future work.

| Source values | Physical type |
|---|---|
| BilledCost, EffectiveCost, ListCost, ContractedCost, PricingQuantity | `DECIMAL(24,13)` |
| ContractedUnitPrice | `DECIMAL(18,12)` |
| ListUnitPrice | `DECIMAL(26,19)` |
| ConsumedQuantity | `DECIMAL(35,17)` |

Preserve signed amounts and legitimate zeros. At ingestion, parse the original token as an exact decimal, check that the scale fits after disregarding insignificant trailing zeros, and check the absolute value against the declared range before casting. A DuckDB decimal cast can round excess scale. Keep the original token or its immutable source reference and record an issue when the value cannot be represented exactly. Keep billed and effective amounts separate. Qualify monetary sums by verified billing currency and use `DECIMAL(38,13)`, with a separate disposition for missing or invalid currency.

Period boundaries have nullable original text, parsed source wall times (`TIMESTAMP`), and verified instants (`TIMESTAMPTZ`). Use explicit verified offsets or agreed source-zone provenance to populate instants. Keep unresolved instants null and retain half-open period semantics `[start, end)`. Reporting dates depend on a separately agreed calendar. For offset-independent inspection with the pinned Windows fixture environment, query instants as epoch microseconds in SQL when Python cannot materialize the session’s named timezone.

All source fields in the candidate table are nullable. `tags_raw` preserves text such as literal `NULL`, an empty string, malformed JSON, or a JSON scalar. `tags_json` is intended for verified objects. The ingestion boundary must validate object shape and duplicate keys before casting, preserve quote-aware source token state, and record exceptions without dropping source evidence. Exact null mappings and eligibility rules remain open.

The provisional `raw.v_focus_charges` interface projects the ordered source names from external Parquet files selected by an explicit manifest. Fixtures show that an absent standard field fails binding, the optional sample Id can be projected as a typed null, and an unexpected field stays outside the explicit projection. Projection alone preserves an incompatible physical type, so the future ingestion boundary must inspect field types before casting. These checks use synthetic Parquet with separate ordinal metadata. The migration creates no persisted landing view, copied dataset, or ingestion pipeline. Producer format, manifest and token lineage await agreement.

### Provisional manifest validation

`finopsflow_analytics.manifest_validation.parse_manifest` accepts up to 1 MiB of UTF-8 JSON and 1,024 explicit entries. Version 1 entries contain `path`, `source_namespace`, `original_file_sha256`, `artifact_sha256`, and `size_bytes`. Entries are ordered by case-insensitive path. Duplicate paths, original-source identities and JSON keys are rejected. The original checksum is producer-supplied lineage. The validator checks the normalized artifact checksum against the bytes it stages.

`verified_artifacts` requires trusted, separate local landing and scratch directories, an explicit maximum batch size, and a free-space reserve appropriate to the caller. Use the project reserve of 35 GiB when staging on E:. Each explicit file is copied in bounded chunks to disk. The context exposes the batch only after every size and digest matches, and cleans up on ordinary exit or exceptions. Consumers must read only `staged_path` within the context and close file handles before exiting. A hard process termination can leave scratch files for operator review.

On Windows the preliminary attribute check classifies directories and reparse points before the file-only open. The native handle and subsequent identity checks still validate the file that was opened and deny write and delete sharing while it is copied. Keep scratch private to the operator and obtain manifests from a trusted source. Parquet and transaction validation run in separate layers after manifest verification.

### Provisional Parquet validation

`finopsflow_analytics.parquet_validation.validated_parquet` stages the entire verified batch and validates each staged file before yielding descriptors. Readers must use the staged paths during the context and close them before exit. The validator opens a separate in-memory DuckDB connection for each artifact. Its exact-path allowlist permits only that staged file, external access and extension autoload/install are disabled, and temporary processing stays in the batch scratch directory.

The fixture contract requires the 43 standard columns under their exact source names, plus a positive, non-null, unique `logical_csv_record_ordinal` of type `BIGINT`. `Id` is optional, nullable and may repeat. Optional row-level `source_namespace` and `original_file_sha256` must match the manifest on every row when present. The original hash is producer-supplied lineage. The manifest separately verifies the artifact hash. Source mappings are returned in canonical order. Duplicate and case-ambiguous names, nested fields and extra columns are rejected. Billing fields use UTF-8 text, except the eight financial and quantity fields, which may also use their matching exact decimal definitions. Floating-point and other incompatible types are rejected. Timestamp and tags text and SQL NULLs remain available to the caller. Raw decimal values still require Phase 3D validation.

The validator checks the Parquet signature, footer length, schema and row-group metadata, and decodes all columns without returning source rows to Python. Valid zero-row files are accepted with the complete schema. Zero-byte and invalid files are rejected. The fixture limits are a 1 MiB footer, 47 columns, 128 row groups, at most 100,000 rows per artifact and 250,000 per batch, and 256 MiB in declared decoded column-chunk bytes per artifact. DuckDB uses one thread, a 256MB buffer limit and a 2GB spill cap. The reserve accounts for staging and the spill cap. These checks cannot bound every native parser allocation before DuckDB opens the file or authenticate the producer. Producer schema, lineage and token conventions remain subject to agreement.

Manifest, staging and checksum failures raise `ManifestError`. Structural, schema and row-lineage failures raise `ParquetValidationError` with the manifest-relative artifact name and a diagnostic. A batch failure exposes no descriptors. This layer performs no database writes, replay publication or cross-export deduplication.

### Exact financial values and source evidence

`finopsflow_analytics.decimal_validation.validate_decimal` checks each financial or quantity value against its field's existing precision and scale. Text is limited to 256 characters. The provisional grammar uses ASCII digits, an optional leading sign and, when present, digits on both sides of the decimal point. Leading and trailing zeros are retained in the original token. Exact typed `Decimal` values and integers are supported. Floating point, booleans, non-finite values, scientific notation, and malformed text are rejected.

Validation checks the allowed integer width and uses a private decimal context with an inexact trap. Extra trailing fractional zeros are accepted when removing them leaves the numeric value unchanged. Excess significant scale or overflow produces a classified issue. The derived fixed-point value is stored separately from either the unchanged text token or the exact typed value. Typed Parquet decimals cannot recover the original spelling, including an original negative zero if the producer representation discarded its sign. SQL NULL, empty text, whitespace-only text, literal `NULL`, literal `null`, invalid text and valid zero remain distinct. Output eligibility and missing-value and quarantine policies await team approval.

`validated_financial_records` streams up to 128 rows per fetch in manifest path, source ordinal and canonical field order. It reads only verified staged paths within their context, using the same one-thread reader, memory, spill and exact-path restrictions as Parquet validation. Each issue carries the source namespace, original and artifact checksums, logical ordinal, field, rule and classification. Raw token or typed-value evidence stays on the result and out of its default representation. Timestamp and tags text remains unchanged. This validation layer performs no database writes.

### Transactional fixture ingestion

`finopsflow_analytics.ingestion.ingest_fixture` is a Python-only fixture API. It requires an existing, private `fixture.duckdb` in the scratch directory and checks the billing v1 migration. The caller provides a trusted manifest, a separate landing directory, and the disposable database configuration. The manifest verifies bytes and does not authenticate the producer. Fixture batches are limited to 16 files, 8 MiB of staged bytes, 8 MiB of declared decoded bytes, and 256 rows. The row and decoded-byte budgets are checked against metadata before scanning each artifact's data pages. Staging uses one thread, a 256 MB buffer limit and 2 GB spill cap with the project free-space reserve. Verified readers and staged copies close before the writer opens the database.

Once all records validate, a single writer opens one explicit transaction for the complete manifest. It registers a file by namespace and original-source SHA-256, stores the manifest-relative artifact locator and fixture schema version, and creates a run against the file. The writer checks file/run ownership and record and issue lineage inside the transaction. Parameterized inserts retain exact decimals, ordinals, raw timestamps and tags, and optional sample Id. Parsed times and JSON remain unset. The result retains the available financial tokens or typed evidence, and the normalized artifact SHA-256 and size. V1 has no dedicated fields for those values or original financial tokens. Concurrent multiprocess publication is outside this acceptance scope.

The provisional fixture policy retains actual SQL NULL in nullable financial columns and adds an informational issue for that field and source record. Other invalid or missing-looking financial inputs reject the whole batch and return classified evidence before opening a write transaction. This policy leaves FOCUS eligibility and quarantine undecided. Successful runs become `succeeded` in the same transaction. Failures roll back files, runs, rows, and issues together, leaving earlier committed data intact. A rollback leaves no persistent failure run. A commit I/O error has an uncertain outcome and requires database inspection before retry.

V1 enforces uniqueness on original-source namespace and checksum. The writer rejects a registered original before adding rows. A different locator is reported as a conflict. At the same locator the database cannot distinguish an exact repeat from a changed normalized artifact because it lacks a persisted artifact digest and size tied to successful publication. Both fail closed. An independently verified rollback leaves no registration and permits retry. Verified exact-artifact replay needs a future metadata migration. Corrected exports, cross-export deduplication, production ingestion and full financial reconciliation remain separate work.
