# FinOpsFlow

**FinOpsFlow is a planned cloud cost intelligence and unit economics project.** It aims to bring cloud billing data and application usage data together so teams can understand cloud spend, allocate costs, calculate usage-based metrics, and investigate unusual cost changes.

> **Project status:** Data Engineering has developed a converter for the 44-column billing input, and Analytics Engineering has defined the DuckDB billing schema. The Unit Economics module, billing adapter, and synthetic billing integration tests have been developed. Synthetic billing validation and daily cost aggregation validation have also been completed successfully. Integration with the standardized FOCUS Parquet dataset is still pending because the Parquet output and its final manifest have not yet been handed off. No live billing or telemetry integration or completed dashboard is claimed.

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

## Unit Economics metrics

The Unit Economics & ML work proposes these daily metrics:

- **Cost per Active User** = Allocated Cloud Cost / Daily Active Users
- **Cost per API Call** = Allocated Cloud Cost / Total API Calls
- **Daily Cloud Cost Change (%)** = ((Today's Cost - Previous Day's Cost) / Previous Day's Cost) × 100

`EffectiveCost` is currently used as the primary cost measure in the Unit Economics prototype, while `BilledCost` is retained for invoice reconciliation. The Python calculation module supports cost per active user, cost per API call, and daily cloud cost change calculations. These calculations have been tested using synthetic billing and telemetry inputs. Final metric and reporting policies still require team approval.

See [`documentation/unit_economics_metrics.md`](documentation/unit_economics_metrics.md) for formulas and calculation rules.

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

- **Data schema** — [`documentation/data_schema.md`](documentation/data_schema.md). Describes the proposed fields, types, meanings, and required or optional status.
- **Unit Economics input requirements** — [`documentation/unit_economics_input_requirements.md`](documentation/unit_economics_input_requirements.md). Describes the billing handoff, Analytics field mappings, and separate telemetry inputs.
- **Unit Economics metrics** — [`documentation/unit_economics_metrics.md`](documentation/unit_economics_metrics.md). Describes the proposed formulas, inputs, and reporting rules.
- **Cost allocation rules** — [`documentation/cost_allocation_rules.md`](documentation/cost_allocation_rules.md). Describes direct and shared cost allocation and how to handle costs without a verified application mapping.
- **Calculation edge cases** — [`documentation/calculation_edge_cases.md`](documentation/calculation_edge_cases.md). Documents how the prototype handles missing or zero inputs, allocation issues, currencies, and daily cost changes.

## Milestones

The project is planned over four weeks. The detailed outcomes below are a proposed sequence for team review:

1. **Week 1 — Define and inspect:** Review source fields, draft the shared schema, identify telemetry inputs, and record metric questions.
2. **Week 2 — Ingest and standardize:** Develop a sample ingestion path, validate mappings, and produce standardized Parquet.
3. **Week 3 — Model and analyze:** Build analytical models, define allocation and unit metrics, and prototype anomaly analysis.
4. **Week 4 — Integrate and present:** Connect the dashboard, review the end-to-end workflow, and finalize documentation.

## Data, testing, and limitations

Availability of live AWS, Azure, and telemetry data has not been confirmed. Development may use approved representative or synthetic data, labeled accordingly. FOCUS 1.0 coverage, allocation rules, metric formulas, anomaly methods, and technology selections require team agreement.

Validation completed so far includes synthetic billing adapter compatibility, eligibility checks, monetary precision and date-type checks, and daily cost aggregation reconciliation. The synthetic aggregation validation covered 9 eligible records across 4 groups, with EffectiveCost and BilledCost totals reconciled separately by currency. These results demonstrate compatibility with the available synthetic dataset only. Validation of the actual standardized Parquet output, production data mappings, and production-scale behaviour remains pending.

An anomaly result is an investigation signal; it does not by itself prove a billing error or identify its cause.
