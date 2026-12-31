# Native producer sample acceptance

The bounded sample published at producer commit
[473711cf](https://github.com/AnshuPratap/FinOpsFlow---Cloud-Cost-Intelligence/commit/473711cf0464bdb34bd9548e12c2e5a92a102ca1)
passed independent byte, ordinal and financial reconciliation checks.
**Native ingestion remains blocked** by the existing Analytics reader
contract and runtime provenance requirements. The scope is this sample.

## Artifact identity and partition

The version 1.0 producer run manifest carries one CSV source, three
Parquet artifacts, declared row counts and reconciliation evidence.
Analytics v1 expects one strict manifest entry per source identity.
The new read-only checker verifies each artifact role separately, so
the three roles do not become three ingestion sources.

| Role | Bytes | Logical rows | SHA-256 |
|---|---:|---:|---|
| CSV source | 755423 | 1000 | `e91e5ac7edf01ed2c9d926f37ef7dc1ae2aae97956fea8da6c9ee488b1c2839e` |
| Raw Parquet | 165756 | 1000 | `bb591bfa574ca61ae0c979ee023e1b69cd82f103c6c2e692c14cfa53e26f428b` |
| Curated Parquet | 151972 | 995 | `bd5583f600e8942b66a320d2d892607b55b873a6b77de2ea5be2b97c2bbee8ff` |
| Quarantine Parquet | 17022 | 5 | `663edd7d251f3155cf1aac7c695cad4c8db562c86035c83af153ff844706531d` |

The raw ordinals are distinct, non-NULL INT64 values covering 1–1000.
Curated and quarantine ordinals were positive and distinct. Their sets
were disjoint and covered the raw set. Raw and quarantine source values
matched the corresponding CSV records by ordinal, treating blanks read
as NULL as missing. The curated gaps are legitimate.

## Exact financial reconciliation

BilledCost and EffectiveCost were compared by ordinal before summing.
All inspected rows were USD. No amount was missing or malformed. All
995 curated values matched raw for each measure.

| Scope | Rows | USD BilledCost | USD EffectiveCost | Billed zero / negative | Effective zero / negative |
|---|---:|---:|---:|---:|---:|
| Raw | 1000 | 20.52022672899 | 14.97651418586 | 329 / 13 | 939 / 13 |
| Curated | 995 | 20.25515280426 | 14.97651418586 | 328 / 13 | 934 / 13 |
| Quarantine | 5 | 0.26507392473 | 0.00000000000 | 1 / 0 | 5 / 0 |
| Raw less curated and quarantine | 0 | 0.00000000000 | 0.00000000000 | | |

The independently computed totals agree with the producer's report.
Five Oracle Usage rows were quarantined for missing PricingCategory. Their
zero EffectiveCost coexists with nonzero BilledCost.

## Native schema compatibility

Raw and quarantine carry string source fields. Curated uses typed
Parquet. Both the physical metadata and the DuckDB logical types were
inspected. Parquet fields were declared optional. No ordinal NULLs
were observed.

| Producer field or evidence | Actual curated layout | Current Analytics expectation and disposition |
|---|---|---|
| Source identity | `_source_provider` and `_source_file` strings | Require explicit namespace and independently verified original SHA-256. No derived identity from a filename alone. |
| Logical ordinal | `_record_ordinal` INT64 | Existing reader expects `logical_csv_record_ordinal`. The native fixture fails that gate. Preserve original ordinals in any future mapping. |
| Record ID | `x_Id` string | Existing raw shape allows `Id`. Renaming and lineage mapping require review. |
| BilledCost, EffectiveCost, ListCost, ContractedCost, PricingQuantity | DECIMAL(38,11) | DECIMAL(24,13). Exact for this sample. Valid wider inputs can overflow the target. |
| ContractedUnitPrice | DECIMAL(38,11) | DECIMAL(18,12). Exact for this sample. Valid wider inputs can overflow. |
| ConsumedQuantity | DECIMAL(38,15) | DECIMAL(35,17). Exact for this sample. Valid wider inputs can overflow. |
| ListUnitPrice | DECIMAL(38,17) | DECIMAL(26,19). Exact for this sample. Valid wider inputs can overflow. |
| Four billing and charge boundaries | INT64 timestamp, microseconds, not adjusted to UTC | Current reader expects raw strings for evidence. The sample source provides no offsets. Reporting timezone and date policy are unresolved. |
| BillingCurrency, names, account/resource IDs, Tags, charge classifications | Strings, plus producer-only columns | Currency is retained as supplied. No currency fallback or category mapping inferred. A field projection is still required. |

All nonmissing curated decimal values passed the Analytics exact-value
check against the existing targets. NULL remained NULL. This result
does not approve a general narrowing conversion, raw-text replacement,
or a production schema change.

## Source-to-staging mapping for team review

The [lineage review](producer_examples/verify_native_lineage.py) compares the
pinned CSV against the three pinned Parquet artifacts. It counts logical CSV
records after the header, including quoted multiline records as one record.
It binds the original CSV bytes to the manifest digest and verifies the
artifact digests and partition before comparing values. The sample matched
on ID and all four period boundaries for 1,000 raw, 995 curated and five
quarantined records. Repeated IDs are valid for this comparison.

| Evidence | Proposed Analytics mapping | What still requires approval |
|---|---|---|
| Pinned source CSV and producer manifest | Identify a source record by the agreed source namespace, original CSV SHA-256 and logical ordinal. Preserve artifact role and digest separately. | Who issues the namespace and attests the producer version and original bytes. |
| Raw and quarantine `Id`, curated `x_Id` | Preserve the original string, including leading zeros, as `source_id`. Join using the original ordinal and source identity. | Approve the alias in the native reader contract. |
| Producer `_record_ordinal` | Carry the same one-based value through the reader's `logical_csv_record_ordinal` into staging. Preserve gaps in the curated partition. | Approve the native alias and verify the regenerated full bundle. |
| Four period boundaries | Preserve each original CSV token in the corresponding `*_raw` field. The curated local microsecond timestamp matches the source wall clock on this sample. | A reporting timezone and date policy are needed before deriving UTC instants or reporting dates. Offset-bearing or sub-microsecond tokens require a separate review. |

To reproduce from the Analytics repository root in PowerShell, make
the pinned producer commit available locally and use the existing environment:

```powershell
$env:PYTHONPATH = (Resolve-Path src).Path
& .\.venv\Scripts\python.exe -B documentation/integration/producer_examples/verify_native_lineage.py
```

The review uses disposable storage under the existing `.local` directory and
prints aggregate match counts. It leaves the runtime trust catalog and
ingestion paths unchanged. Retain the original source bytes for CSV quoting
and encoding evidence.

## Full-dataset quarantine risk

Producer documentation reports 24,306 of 5,488,359 records in quarantine,
leaving 5,464,053 by subtraction. The published categories are 515 AWS
Tax rows with a populated PricingCategory, 115 Google Cloud rows with
missing ChargeFrequency, and 23,676 Oracle Usage rows with missing
PricingCategory, including 227 with missing BillingCurrency. These are
validation or policy exclusions and can contain usable monetary values.
The handover reports excluded USD BilledCost of 1309.82842091238 and
EffectiveCost of 1105.00000000000 across the USD categories, and a
separate missing-currency bucket. Those aggregates are producer-reported.
The full files were not inspected. The published full outputs predate
stable ordinals. A rerun and an agreed quarantine reporting policy are
needed before presenting full-dataset figures.

## Reproduce the read-only artifact check

Place exact pinned files beneath a private landing directory using their
manifest-relative paths. Keep the scratch directory separate. Verify the
CSV digest and count independently. The command below is a Python example
in the existing Analytics environment.

```python
from pathlib import Path
from finopsflow_analytics.producer_handoff import (
    parse_producer_handoff,
    verify_producer_ordinals,
)

manifest = Path("pipeline_run_manifest.json")
with manifest.open("rb") as stream:
    handoff = parse_producer_handoff(
        stream.read((1 << 20) + 1), source_namespace="focus-sample-review"
    )
print(verify_producer_ordinals(handoff, Path("landing"), Path("scratch"), reconcile_costs=True))
```

The checker accepts one declared source, three artifact roles, up to
4096 source rows and an 8 MiB combined compressed budget. It verifies
artifact SHA-256 and size before inspecting the staged Parquet. The
ordinal check compares decoded counts and distinct values with declared
evidence. With `reconcile_costs=True`, each curated and quarantined
ordinal must retain its raw billing currency, BilledCost and EffectiveCost.
The checker compares the observed row counts and exact sums for each role
and currency to the manifest. This detects both internally consistent
but incorrect reports and costs swapped between rows with unchanged totals.
Raw text and typed decimals must fit the existing Analytics targets exactly.
Missing amounts, inexact conversions and missing or malformed currency codes
prevent financial verification. A rejected check leaves the source files
intact. Three uppercase ASCII letters are a format check only.

Omit the keyword to check the ordinal partition alone. Source CSV byte
verification and upstream policy decisions remain separate requirements.
The namespace is supplied by the caller and does not establish trust.
Synthetic tests cover manifest and artifact rejection, overlap, missing
or duplicate ordinals, and valid curated gaps.

Stage-level atomic replacement and source/output guards are visible in
producer code. The curated and quarantine files are replaced sequentially.
Whole-bundle failure recovery and converter reproducibility remain open.
The Analytics runtime trust catalog remains unchanged. No native
database writes or Unit Economics calculation runs were performed.
