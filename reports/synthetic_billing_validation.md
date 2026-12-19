# Synthetic Billing Integration Validation

## Overview

- Database: `finopsflow-ue-synthetic.duckdb`
- Interface: `mart.unit_economics_billing_input`
- Total records: 14
- Eligible records: 9
- Rejected records: 5
- Checks passed: 17
- Checks failed: 0

## Validation Results

| Check | Status | Details |
|---|---|---|
| Billing interface exists | PASS | mart.unit_economics_billing_input |
| Required interface columns | PASS | Missing columns: [] |
| EffectiveCost uses DECIMAL | PASS | DECIMAL(24,13) |
| BilledCost uses DECIMAL | PASS | DECIMAL(24,13) |
| Usage date uses DATE | PASS | DATE |
| Total records | PASS | Expected 14; found 14 |
| Eligible records | PASS | Expected 9; found 9 |
| Rejected records | PASS | Expected 5; found 5 |
| Eligibility status breakdown | PASS | {'cost_unavailable': 1, 'currency_missing': 1, 'date_unresolved': 2, 'policy_excluded': 1, 'ready': 9} |
| Currency-level reconciliation | PASS | {'EUR': (4, 4, Decimal('80.0000000000000'), Decimal('83.0000000000000')), 'USD': (5, 5, Decimal('210.0000000000000'), Decimal('225.0000000000000'))} |
| Duplicate source record identifiers | PASS | Duplicate groups: 0 |
| Eligible records have currency | PASS | Invalid records: 0 |
| Eligible records have EffectiveCost | PASS | Invalid records: 0 |
| Rejected records have reasons | PASS | Rejected records without reasons: 0 |
| Eligible records have reporting dates | PASS | Invalid records: 0 |
| Rejection diagnostics available | PASS | Distinct rejection combinations: 5 |
| Database unchanged during validation | PASS | SHA256: 2f82e2a3298807cec0a5e761cd9040f6b548973fbcf1c8ebb7066183b091c0e9 |

## Currency Reconciliation

| Currency | Records | Known Costs | EffectiveCost | BilledCost |
|---|---:|---:|---:|---:|
| EUR | 4 | 4 | 80.0000000000000 | 83.0000000000000 |
| USD | 5 | 5 | 210.0000000000000 | 225.0000000000000 |

## Rejection Breakdown

| Status | Reason | Records |
|---|---|---:|
| cost_unavailable | effective_cost_unavailable | 1 |
| currency_missing | billing_currency_missing | 1 |
| date_unresolved | reporting_date_unresolved | 1 |
| date_unresolved | reporting_date_unresolved;billing_currency_missing;effective_cost_unavailable | 1 |
| policy_excluded | fixture_policy_excluded | 1 |

## Database Integrity

- SHA256 before validation: `2f82e2a3298807cec0a5e761cd9040f6b548973fbcf1c8ebb7066183b091c0e9`
- SHA256 after validation: `2f82e2a3298807cec0a5e761cd9040f6b548973fbcf1c8ebb7066183b091c0e9`
- Database opened in read-only mode.

## Conclusion

All validation checks passed.
