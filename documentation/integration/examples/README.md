# Synthetic analytics API v1 examples

All records, dates, identifiers and amounts are fictional. These are draft DTOs. See the [API contract](../analytics_api_v1.md).

- Nine success responses and nine independent empty scopes use the synthetic generation `synthetic-demo-01`. The spend examples rank by EffectiveCost in USD across the half-open range `[2026-12-01, 2026-12-03)`. Filter discovery reports global EUR and USD on the pinned generation, including for an empty member scope.
- Quality splits EUR, USD and MISSING into separate buckets. EUR has no excluded records, so its excluded totals display null. MISSING has one excluded record with observed zero Billed and Effective amounts and no curated observations. The exact equation uses zero internally only for proven empty partitions.
- The collections illustrate a complete first page and an empty scope. They do not exercise multiple page requests. `errors.json` groups illustrative 409, 422 and 503 cases. The `httpStatus` field describes the HTTP response outside its `error` body.

For a separate, executable check of day-change eligibility and long-format Unit Economics rows, see the [fabricated downstream fixture](../downstream_examples/synthetic_downstream_contracts.json) and its [standard-library verifier](../downstream_examples/verify_downstream_contracts.py). It does not exercise live API or database behavior.
