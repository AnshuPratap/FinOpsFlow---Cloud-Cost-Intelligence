# Unit Economics synthetic integration preview 0.1

This read-only DuckDB snapshot contains fabricated billing charges loaded through the canonical v1 bounded fixture writer. Tested with Python 3.14.7 and DuckDB 2.0.1. The database is a portable copy for contract testing. Production reporting policy, native producer integration, API access and shared database access remain open.

## Open the snapshot

Extract the ZIP and run from the extracted directory with a Python environment that has DuckDB 2.0.1:

```powershell
python connect_example.py finopsflow-ue-synthetic.duckdb
```

The example opens the database with `read_only=True` and returns dictionaries suitable for the calculation module. Use [billing_interface_schema.md](billing_interface_schema.md) for the ordered types and [query_examples.sql](query_examples.sql) for SQL examples. DuckDB returns `datetime.date` for resolved dates and `decimal.Decimal` for exact financial values. Keep monetary values as Decimal or exact decimal text through transport and review currency separately. The adapter carries both source file ID and ordinal. The current prototype's unallocated diagnostic exposes the ordinal only, so retain the source key separately when adapting multiple files.

## Verify with the actual calculation module

The reviewed prototype accepts `calculate_unit_economics(billing_rows, allocation_rows, telemetry_rows)`. Use the unchanged [reviewed source at 5a7463c](https://github.com/AnshuPratap/FinOpsFlow---Cloud-Cost-Intelligence/blob/5a7463cf1a36133185d43e12d174bb1ae2a1b408/src/unit_economics.py) from your own checkout or save its exact raw bytes. The example checks the SHA-256 before executing this reviewed version. Anshu's module is not bundled.

```powershell
python -I connect_example.py finopsflow-ue-synthetic.duckdb --reviewed-module path/to/unit_economics.py
```

[Fixture inputs and independently computed results](synthetic_inputs_and_expected.json) contain allocations keyed by provider/account/resource with exact positive weights totaling one, and one telemetry row per date/app with optional business unit and integer active users and API calls. The module returns `metrics` (allocated cost, unit costs, prior-day change and their statuses), `unallocated_costs` and `unmatched_telemetry`. Dates in the outputs are ISO strings. Fixture costs produce USD 80/100 = USD 0.80 per API call and EUR 35/10 = EUR 3.50 per active user on 1 December. USD allocated cost changes from 80 to 120, or +50%, on 2 December. The fixture also leaves USD 10 unallocated and includes one telemetry-only application. These examples do not establish a production calculation or rounding policy.

## Regenerate

The ZIP ships the minimal `src` Python modules for rebuilding. In a repository checkout use its `src` directory. Choose an existing private scratch parent on a suitable volume. The generator creates its own unique child, creates a synthetic CSV and Parquet plus matching manifest from their actual bytes, and uses the v1 fixture writer. It does not accept a database input or overwrite an existing database.

```powershell
$env:PYTHONPATH = 'src'
New-Item -ItemType Directory -Force -Path ./scratch | Out-Null
python -m finopsflow_analytics.ue_synthetic_fixture ./scratch
```

The final file path is printed. Logical charges and totals are reproducible. Generated UUIDs and ledger timestamps can differ. Use the ZIP's enclosed checksums for the shipped files.
