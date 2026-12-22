# Shared Synthetic Unit Economics Validation

## Scope

Actual shared synthetic DuckDB billing records were loaded through
the billing adapter and passed into the Unit Economics calculator.
Allocation mappings and telemetry are explicitly synthetic test inputs.

## Results

| Date | Application | Currency | Allocated Cost | Cost/User | Cost/API |
|---|---|---|---:|---:|---:|
| 2026-12-01 | APP-EU | EUR | 35.0000000000000 | 3.5000000000000 | 0.3500000000000 |
| 2026-12-01 | APP-US | USD | 80.0000000000000 | 8.0000000000000 | 0.8000000000000 |
| 2026-12-02 | APP-EU | EUR | 45.0000000000000 | 4.5000000000000 | 0.4500000000000 |
| 2026-12-02 | APP-US | USD | 120.0000000000000 | 12.0000000000000 | 1.2000000000000 |

## Validation Checks

| Check | Result | Details |
|---|---|---|
| Eligible billing records | PASS | Found 9; expected 9 |
| Rejected billing records | PASS | Found 5; expected 5 |
| Unit Economics metric count | PASS | Found 4; expected 4 |
| Unallocated cost count | PASS | Found 1; expected 1 |
| Unmatched telemetry count | PASS | Found 1; expected 1 |
| Metric values ('2026-12-01', 'APP-US', 'USD') | PASS | Expected cost=80, user=8, API=0.8 |
| Metric values ('2026-12-02', 'APP-US', 'USD') | PASS | Expected cost=120, user=12, API=1.2 |
| Metric values ('2026-12-01', 'APP-EU', 'EUR') | PASS | Expected cost=35, user=3.5, API=0.35 |
| Metric values ('2026-12-02', 'APP-EU', 'EUR') | PASS | Expected cost=45, user=4.5, API=0.45 |
| Daily cost change ('2026-12-02', 'APP-US', 'USD') | PASS | Actual=50.0; expected=50.000000 |
| Daily cost change ('2026-12-02', 'APP-EU', 'EUR') | PASS | Actual=28.571428571428571428571428571428571428571428571429; expected=28.571429 |
| Cost conservation USD | PASS | Source=210.0000000000000; allocated + unallocated=210.0000000000000 |
| Cost conservation EUR | PASS | Source=80.0000000000000; allocated + unallocated=80.0000000000000 |
| Shared database unchanged | PASS | SHA256=2f82e2a3298807cec0a5e761cd9040f6b548973fbcf1c8ebb7066183b091c0e9 |

- Passed: 14/14
- Failed: 0/14

This is synthetic integration evidence, not production Parquet validation.
