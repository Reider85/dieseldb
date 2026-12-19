# Cross-engine comparison

DieselDB is compared with PostgreSQL 16, MySQL 8 and ClickHouse on the same deterministic TPC-H dataset (`ci-miniature`) and on the TPC-C New-Order metric. External numbers come from real weekly CI runs (no published third-party estimates); `n/a` means the engine could not execute the query or does not support the workload, with the failure reason recorded in `analytics/tpch-comparison.json`.

| Query | DieselDB (ms) | PostgreSQL 16 | MySQL 8 | ClickHouse | DieselDB / PG |
|---:|---:|---:|---:|---:|---:|
| Q1 | 0.82 | 3.18 | 3.19 | 15.22 | 0.26x |
| Q2 | 0.28 | 3.30 | 3.26 | 54.13 | 0.09x |
| Q3 | 0.23 | 2.48 | 3.27 | 22.18 | 0.09x |
| Q4 | 0.16 | 2.33 | 2.98 | 24.53 | 0.07x |
| Q5 | 0.21 | 3.14 | 3.20 | 30.55 | 0.07x |
| Q6 | 0.14 | 2.21 | 2.73 | 11.28 | 0.06x |
| Q7 | 0.42 | 3.55 | 2.91 | 24.83 | 0.12x |
| Q8 | 0.19 | 2.99 | 3.13 | 39.57 | 0.06x |
| Q9 | 0.16 | 3.58 | 3.01 | 29.18 | 0.05x |
| Q10 | 0.18 | 2.57 | 2.85 | 22.06 | 0.07x |
| Q11 | 0.17 | 2.54 | 2.72 | 29.52 | 0.07x |
| Q12 | 0.19 | 2.04 | 2.37 | 18.61 | 0.09x |
| Q13 | 24.05 | 2.25 | 2.59 | 14.80 | 10.71x |
| Q14 | 0.13 | 2.08 | 2.57 | 16.79 | 0.06x |
| Q15 | 0.11 | 1.92 | 2.33 | 15.62 | 0.06x |
| Q16 | 0.18 | 2.27 | 2.57 | 15.27 | 0.08x |
| Q17 | 49.11 | 1.99 | 2.44 | 14.70 | 24.66x |
| Q18 | 0.14 | 2.37 | 2.71 | 22.99 | 0.06x |
| Q19 | 0.38 | 2.43 | 2.65 | 23.11 | 0.16x |
| Q20 | 50.25 | 2.53 | 2.76 | 23.25 | 19.86x |
| Q21 | 0.10 | 3.03 | 3.09 | 49.15 | 0.03x |
| Q22 | 0.09 | 2.46 | 2.61 | 19.30 | 0.03x |

## TPC-C tpmC

| Engine | tpmC |
|---|---:|
| diesel | 121.92 |
| postgresql16 | 2941.95 |
| mysql8 | 878.94 |
| clickhouse | n/a |

## Caveats

- ClickHouse does not support OLTP transactions; only TPC-H is compared.
- Any external query that fails correctness verification is reported as `n/a` with the error recorded in `analytics/tpch-comparison.json`.
- DieselDB correctness uses a miniature CI scale because canonical comma-join queries build large cross products; the comparison scenario is recorded in every report.
