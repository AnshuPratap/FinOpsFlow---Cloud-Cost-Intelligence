# Daily Cost Aggregation Validation

Generated: 2026-12-20T12:11:31.773897+00:00

## Scope

Validated eligible billing records from the synthetic DuckDB interface.
Aggregation dimensions: usage date, cloud provider, billing account,
service name and billing currency.

EffectiveCost is the primary cost measure. BilledCost is retained
for reconciliation. Different currencies are not combined.

## Aggregation Results

| Usage Date | Provider | Billing Account | Service | Currency | Records | EffectiveCost | BilledCost |
|---|---|---|---|---|---:|---:|---:|
| 2026-12-01 | Example Cloud EU | demo-eu | Object Storage | EUR | 2 | 35.0000000000000 | 37.0000000000000 |
| 2026-12-01 | Example Cloud US | demo-us | Compute | USD | 3 | 80.0000000000000 | 90.0000000000000 |
| 2026-12-02 | Example Cloud EU | demo-eu | Object Storage | EUR | 2 | 45.0000000000000 | 46.0000000000000 |
| 2026-12-02 | Example Cloud US | demo-us | Compute | USD | 2 | 130.0000000000000 | 135.0000000000000 |

## Reconciliation

- Eligible source records: 9
- Records represented in aggregation: 9
- Aggregation groups: 4
- Source EffectiveCost total: 290.0000000000000
- Aggregated EffectiveCost total: 290.0000000000000
- Source BilledCost total: 308.0000000000000
- Aggregated BilledCost total: 308.0000000000000

### Currency-level totals

| Currency | Records | EffectiveCost | BilledCost |
|---|---:|---:|---:|
| EUR | 4 | 80.0000000000000 | 83.0000000000000 |
| USD | 5 | 210.0000000000000 | 225.0000000000000 |

## Validation Checks

| Check | Result | Details |
|---|---|---|
| Eligible record count reconciliation | PASS | Source=9; aggregated=9 |
| EffectiveCost reconciliation | PASS | Source=290.0000000000000; aggregated=290.0000000000000 |
| BilledCost reconciliation | PASS | Source=308.0000000000000; aggregated=308.0000000000000 |
| Required aggregation dimensions populated | PASS | Missing values by dimension: {'usage_date': 0, 'provider_name': 0, 'billing_account_id': 0, 'service_name': 0, 'billing_currency': 0} |
| Duplicate source record check | PASS | Duplicate source keys=0 |
| Per-currency reconciliation | PASS | Source=[('EUR', 4, Decimal('80.0000000000000'), Decimal('83.0000000000000')), ('USD', 5, Decimal('210.0000000000000'), Decimal('225.0000000000000'))]; aggregated=[('EUR', 4, Decimal('80.0000000000000'), Decimal('83.0000000000000')), ('USD', 5, Decimal('210.0000000000000'), Decimal('225.0000000000000'))] |
| Currency separation | PASS | Each aggregation group retains its billing currency. |
| Source database integrity | PASS | SHA256 before=2f82e2a3298807cec0a5e761cd9040f6b548973fbcf1c8ebb7066183b091c0e9; after=2f82e2a3298807cec0a5e761cd9040f6b548973fbcf1c8ebb7066183b091c0e9 |

## Summary

- Passed: 8/8
- Failed: 0/8

This validation uses a synthetic dataset. It does not establish
production-scale correctness or performance against the full FOCUS
Parquet dataset. Production validation remains pending.
