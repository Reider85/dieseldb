# TPC-C results

Scenario: `ci-miniature`. tpmC is New-Order transactions per minute at the standard 45/43/4/4/4 mix; p99 is end-to-end transaction latency. ClickHouse is excluded (no OLTP transactions).

| Engine | tpmC | p99 (ms) | Throughput (tps) | Failures |
|---|---:|---:|---:|---:|
| diesel | 121.92 | 383.40 | 4.90 | newOrders=83 |
| postgresql16 | 2941.95 | 18.96 | 115.37 | newOrders=85 |
| mysql8 | 878.94 | 98.46 | 34.47 | newOrders=85 |
| clickhouse | n/a | n/a | n/a | n/a |

```mermaid
xychart-beta
    title "tpmC by engine"
    x-axis [DieselDB, PostgreSQL16, MySQL8]
    y-axis "tpmC" 0 --> 3530.3388
    bar [121.92, 2941.95, 878.94]
```

Methodology: same warehouse count and transaction mix for every engine; the timing window excludes schema creation and data loading.
