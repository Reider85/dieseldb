# Cross-engine comparison

DieselDB is compared with PostgreSQL 16, MySQL 8 and ClickHouse on the same deterministic TPC-H dataset (`ci-miniature`) and on the TPC-C New-Order metric. External numbers come from real weekly CI runs (no published third-party estimates); `n/a` means the first weekly CI run has not populated that column yet.

| Query | DieselDB (ms) | PostgreSQL 16 | MySQL 8 | ClickHouse | DieselDB / PG |
|---:|---:|---:|---:|---:|---:|
| Q1 | 12.34 | n/a | n/a | n/a | n/a |
| Q2 | 16.07 | n/a | n/a | n/a | n/a |
| Q3 | 4.89 | n/a | n/a | n/a | n/a |
| Q4 | 11.66 | n/a | n/a | n/a | n/a |
| Q5 | 199.66 | n/a | n/a | n/a | n/a |
| Q6 | 1.16 | n/a | n/a | n/a | n/a |
| Q7 | 688.95 | n/a | n/a | n/a | n/a |
| Q8 | 358.09 | n/a | n/a | n/a | n/a |
| Q9 | 146.20 | n/a | n/a | n/a | n/a |
| Q10 | 18.10 | n/a | n/a | n/a | n/a |
| Q11 | 64.97 | n/a | n/a | n/a | n/a |
| Q12 | 6.47 | n/a | n/a | n/a | n/a |
| Q13 | 36.42 | n/a | n/a | n/a | n/a |
| Q14 | 5.32 | n/a | n/a | n/a | n/a |
| Q15 | 1.30 | n/a | n/a | n/a | n/a |
| Q16 | 1.77 | n/a | n/a | n/a | n/a |
| Q17 | 27.91 | n/a | n/a | n/a | n/a |
| Q18 | 1.54 | n/a | n/a | n/a | n/a |
| Q19 | 3.29 | n/a | n/a | n/a | n/a |
| Q20 | 42.67 | n/a | n/a | n/a | n/a |
| Q21 | 1362.53 | n/a | n/a | n/a | n/a |
| Q22 | 0.80 | n/a | n/a | n/a | n/a |

## TPC-C tpmC

| Engine | tpmC |
|---|---:|
| diesel | 111.83 |
| postgresql16 | n/a |
| mysql8 | n/a |
| clickhouse | n/a |

## Caveats

- ClickHouse does not support OLTP transactions; only TPC-H is compared.
- Correlated subqueries in some canonical TPC-H queries may be unsupported by ClickHouse; those rows are `n/a` and listed in the JSON artifact.
- DieselDB correctness uses a miniature CI scale because canonical comma-join queries build large cross products; the comparison scenario is recorded in every report.
