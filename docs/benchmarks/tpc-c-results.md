# TPC-C results

Scenario: `ci-miniature`. tpmC is New-Order transactions per minute at the standard 45/43/4/4/4 mix; p99 is end-to-end transaction latency. ClickHouse is excluded (no OLTP transactions).

| Engine | tpmC | p99 (ms) | Throughput (tps) | Failures |
|---|---:|---:|---:|---:|
| diesel | 111.83 | 825.28 | 5.48 | newOrders=17 |
| postgresql16 | n/a | n/a | n/a | n/a |
| mysql8 | n/a | n/a | n/a | n/a |
| clickhouse | n/a | n/a | n/a | n/a |

```mermaid
xychart-beta
    title "tpmC by engine"
    x-axis [DieselDB, PostgreSQL16, MySQL8]
    y-axis "tpmC" 0 --> 134.1996
    bar [111.83]
```

Methodology: same warehouse count and transaction mix for every engine; the timing window excludes schema creation and data loading.
