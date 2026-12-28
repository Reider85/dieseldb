# Cross-engine comparison

DieselDB is compared with PostgreSQL 16, MySQL 8 and ClickHouse on the same deterministic TPC-H dataset (`ci-miniature`) and on the TPC-C New-Order metric. External numbers come from real weekly CI runs (no published third-party estimates); `n/a` means the engine could not execute the query or does not support the workload, with the failure reason recorded in `analytics/tpch-comparison.json`.

| Query | DieselDB (ms) | PostgreSQL 16 | MySQL 8 | ClickHouse | DieselDB / PG |
|---:|---:|---:|---:|---:|---:|
| Q1 | 0.30 | 0.74 | 0.80 | 5.02 | 0.41x |
| Q2 | 0.13 | 0.64 | 0.64 | 7.55 | 0.20x |
| Q3 | 0.11 | 0.42 | 0.54 | 4.55 | 0.26x |
| Q4 | 0.07 | 0.44 | 0.42 | 4.03 | 0.15x |
| Q5 | 0.12 | 0.66 | 0.52 | 5.42 | 0.18x |
| Q6 | 0.07 | 0.31 | 0.46 | 3.66 | 0.24x |
| Q7 | 0.12 | 0.73 | 0.63 | 9.34 | 0.16x |
| Q8 | 0.12 | 0.53 | 0.50 | 8.51 | 0.23x |
| Q9 | 0.11 | 0.65 | 0.56 | 5.48 | 0.17x |
| Q10 | 0.09 | 0.59 | 0.55 | 5.21 | 0.15x |
| Q11 | 0.09 | 0.50 | 0.50 | 5.50 | 0.18x |
| Q12 | 0.09 | 0.40 | 0.45 | 4.64 | 0.22x |
| Q13 | 7.97 | 0.42 | 0.44 | 3.72 | 19.06x |
| Q14 | 0.10 | 0.35 | 0.43 | 3.88 | 0.27x |
| Q15 | 0.08 | 0.29 | 0.39 | 3.31 | 0.27x |
| Q16 | 0.12 | 0.41 | 0.46 | 5.77 | 0.29x |
| Q17 | 15.29 | 0.38 | 0.37 | 4.26 | 40.41x |
| Q18 | 0.10 | 0.49 | 0.40 | 4.78 | 0.21x |
| Q19 | 0.23 | 0.45 | 0.50 | 6.55 | 0.52x |
| Q20 | 19.06 | 0.62 | 0.46 | 5.57 | 30.60x |
| Q21 | 0.06 | 0.94 | 0.46 | 6.23 | 0.06x |
| Q22 | 0.04 | 0.54 | 0.43 | 5.54 | 0.06x |

## TPC-C tpmC

| Engine | tpmC |
|---|---:|
| diesel | 578.60 |
| postgresql16 | 34409.61 |
| mysql8 | 7469.22 |
| clickhouse | n/a |

## Caveats

- ClickHouse does not support OLTP transactions; only TPC-H is compared.
- Any external query that fails correctness verification is reported as `n/a` with the error recorded in `analytics/tpch-comparison.json`.
- DieselDB correctness uses a miniature CI scale because canonical comma-join queries build large cross products; the comparison scenario is recorded in every report.
