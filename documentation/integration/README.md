# Analytics Integration Documentation

This directory contains the integration contracts, synthetic
examples and acceptance evidence for FinOpsFlow Analytics.

## Integration navigation

| Integration area | Documentation |
| --- | --- |
| Billing schema | [Data schema](../data_schema.md) |
| Data Engineering handoff | [Producer-consumer contract](producer_consumer_contract.md) |
| Native producer acceptance | [Producer handoff guide](producer_handoff_acceptance.md) and [verified sample evidence](native_producer_acceptance.md) |
| Artifact integrity and replay | [Artifact metadata v2](artifact_metadata_v2.md) |
| Analytics API | [Analytics API v1](analytics_api_v1.md) |
| Dashboard integration | [Dashboard outputs](dashboard_analytics_outputs.md) |
| Unit Economics integration | [Unit Economics outputs](unit_economics_outputs.md) |
| Synthetic billing interface | [Unit Economics preview](unit_economics_preview/README.md) |
| API response examples | [Response examples](examples/README.md) |

## Integration review sequence

### Data Engineering

Review the producer-consumer contract before preparing
a native Parquet artifact. Use the producer handoff guide
to assess the corresponding manifest, record ordinals,
schema compatibility and reconciliation evidence.

### Analytics Engineering

Review the artifact metadata contract for integrity,
provenance and replay requirements. Keep synthetic
acceptance separate from native producer acceptance.

### Unit Economics

Review the billing interface and synthetic preview
before connecting downstream cost calculations.
Preserve decimal precision, eligibility status and
currency-specific reconciliation.

### Dashboard Development

Review the Analytics API contract, dashboard outputs
and response examples before consuming analytical
results. Preserve documented empty-result and error
semantics.

## Verification resources

- [Producer reconciliation example](producer_examples/synthetic_reconciliation.json)
- [Producer reconciliation verifier](producer_examples/verify_reconciliation.py)
- [Downstream contract examples](downstream_examples/synthetic_downstream_contracts.json)
- [Downstream contract verifier](downstream_examples/verify_downstream_contracts.py)
- [Synthetic billing interface schema](unit_economics_preview/billing_interface_schema.md)
- [Billing query examples](unit_economics_preview/query_examples.sql)

## Current acceptance boundary

Synthetic ingestion, transactional replay and billing
adapter compatibility have published acceptance evidence.

Native producer acceptance remains pending. Production
integration requires verified producer artifacts,
approved runtime trust evidence, reporting and allocation
policies, and separate rollout authorization.

This index does not introduce new interface requirements
or replace the linked integration contracts.
