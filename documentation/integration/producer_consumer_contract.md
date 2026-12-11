# Normalized Parquet producer–consumer contract

**Team review draft 0.1. Depends on fixture manifest v1 and the separately proposed artifact metadata v2.**

Hitha agreed to one normalized Parquet per original gzip, the original and normalized SHA-256 values, exact artifact size, logical source ordinal and a manifest. The detailed schema, provenance and release rules remain open. The producer corrections and normalized fixture are pending.

## Verified baseline
The [published analytics fixture writer](https://github.com/AnshuPratap/FinOpsFlow/commit/2c0237d12c11dd7ed4fe925194b431195b3c2dc8) validates small Parquet fixtures and does not confirm exact replay against stored prior normalized bytes. The [reviewed producer checkpoint](https://github.com/AnshuPratap/FinOpsFlow/commit/debd479ba18fc3114220c0077b160ad8b3b77269) publishes raw/profiling code and inventory, not a verified normalized handoff. Keep the raw merge review separate: no same-file aliases, no partial output at the final path, and exact header plus independent logical count acceptance are still required.

## Proposed wire contract
- Keep the compressed original immutable, with explicit approved source namespace and SHA-256 of the compressed bytes. Keep raw text separate from normalized data. Preserve evidence for null/empty/quote states, source timestamps and Tags; no inferred zone or hidden correction. Count logical CSV data records after the header, one-based across chunks, before normalization or filtering.
- Deliver one immutable normalized Parquet per original for first acceptance, with 43 agreed FOCUS columns, optional exact `Id` sample extension, and required `logical_csv_record_ordinal` BIGINT. Use explicit SQL column maps, never positional inference. Current fixture rules allow optional namespace and original checksum columns only when matching the manifest. Preserve original timestamp/Tags wire fields as UTF-8; do not add private lineage state to the fixture wire until approved.
- Exact financial types: BilledCost, EffectiveCost, ListCost, ContractedCost and PricingQuantity DECIMAL(24,13); ContractedUnitPrice DECIMAL(18,12), ListUnitPrice DECIMAL(26,19), ConsumedQuantity DECIMAL(35,17). Exact-schema decimals or audited UTF-8 values, no floats, quiet rounding, source-uncertain null imputation or changes in field names.
- Manifest current fixture envelope uses `version` and `entries`. Each entry contains `path`, `source_namespace`, `original_file_sha256`, `artifact_sha256`, `size_bytes`. Locator is portable, relative to an approved root. The consumer verifies the normalized artifact itself. Original digest remains a producer claim until independently verified via agreed provenance. Publish manifest only after Parquet close, independent checks and artifact hash/size; keep the previous generation if publishing fails. Version any added contract metadata through an agreed change, not extra unrecognized fields in v1.
- Proposed v2 database evidence links the normalized artifact to the successfully committed original and run. Immutable hash+size and compatible exact-version/locator match can verify a no-op; legacy-without-proof, conflicting bytes or ambiguous outcome refuse. This proposal does not change shared schema or approve migration.

## Proposed tiny pilot
Supply a tiny compressed synthetic producer fixture and its expected outputs, with exact header, a quoted multiline logical record, signed fractions and multiple currencies, true zero, literal marker/blank token and a missing-currency zero. Supply independent logical count, expected ordinals, dispositions, source/artifact hashes and byte size plus exact BilledCost/EffectiveCost by currency, using DECIMAL(38,13). Include deliberate wrong-header/late-failure/same-file controls for raw publication. Analytics checks the manifest and staged Parquet, reconciles counts and currencies without FX, and reports exact acceptance and unresolved policy. Stay within existing fixture limits (256 rows, up to 16 artifacts, and 8 MiB guardrails on staged and declared decoded bytes) until a separate larger envelope is approved.

For a runnable, standard-library financial reconciliation example, use [the synthetic producer fixture](producer_examples/synthetic_reconciliation.json) and run `python documentation/integration/producer_examples/verify_reconciliation.py`. It verifies expected counts and exact BilledCost/EffectiveCost totals for USD, EUR and a separate missing-currency bucket, including NULL, observed zero and an all-or-nothing rejection control. It is a CSV/JSON projection for review, not native Parquet, a producer run, or new data policy.

## Decisions requested
- Hitha: raw corrections and tiny same-parser fixture; disclose parser/Arrow versions and how missing/quoted tokens are evidenced.
- Anshu: approve storage and review path; resolve namespace/provenance ownership, manifest/version rules, locator-only changes, corrected/recompressed deliveries, legacy evidence, reporting zone, quality and retention.
- Jean: confirm downstream grain, currency and missing/quality/eligibility output needs.
- Deepak: report pinned fixture reconciliation and propose disposable v2 acceptance only after approval. Do not process the full sample to resolve these questions.

- Verify currency-qualified counts and totals before exposing any production output. A null amount, an observed zero and a missing-currency amount have distinct treatment. See the [shared billing contract](../data_schema.md) and the [artifact metadata proposal](artifact_metadata_v2.md).
