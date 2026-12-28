# TPC-C results

Scenario: `ci-miniature`. tpmC is New-Order transactions per minute at the standard 45/43/4/4/4 mix; p99 is end-to-end transaction latency. ClickHouse is excluded (no OLTP transactions).

| Engine | tpmC | p99 (ms) | Throughput (tps) | Failures |
|---|---:|---:|---:|---:|
| diesel | 578.60 | 199.43 | 23.24 | newOrders=83 |
| postgresql16 | 34409.61 | 1.93 | 1349.40 | newOrders=85 |
| mysql8 | 7469.22 | 12.77 | 292.91 | newOrders=85 |
| clickhouse | n/a | n/a | n/a | n/a |

```mermaid
xychart-beta
    title "tpmC by engine"
    x-axis [DieselDB, PostgreSQL16, MySQL8]
    y-axis "tpmC" 0 --> 41291.5272
    bar [578.60, 34409.61, 7469.22]
```

Methodology: same warehouse count and transaction mix for every engine; the timing window excludes schema creation and data loading.
