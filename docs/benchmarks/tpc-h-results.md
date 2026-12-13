# TPC-H results

Scenario: `ci-miniature`. Latency is best-of-3 wall-clock milliseconds from the weekly CI run; results are checked against the engine-independent Java reference.

| Query | diesel (ms) | postgresql16 (ms) | mysql8 (ms) | clickhouse (ms) |
|---:|---:|---:|---:|---:|
| Q1 | 12.34 | n/a | n/a | n/a |
| Q2 | 16.07 | n/a | n/a | n/a |
| Q3 | 4.89 | n/a | n/a | n/a |
| Q4 | 11.66 | n/a | n/a | n/a |
| Q5 | 199.66 | n/a | n/a | n/a |
| Q6 | 1.16 | n/a | n/a | n/a |
| Q7 | 688.95 | n/a | n/a | n/a |
| Q8 | 358.09 | n/a | n/a | n/a |
| Q9 | 146.20 | n/a | n/a | n/a |
| Q10 | 18.10 | n/a | n/a | n/a |
| Q11 | 64.97 | n/a | n/a | n/a |
| Q12 | 6.47 | n/a | n/a | n/a |
| Q13 | 36.42 | n/a | n/a | n/a |
| Q14 | 5.32 | n/a | n/a | n/a |
| Q15 | 1.30 | n/a | n/a | n/a |
| Q16 | 1.77 | n/a | n/a | n/a |
| Q17 | 27.91 | n/a | n/a | n/a |
| Q18 | 1.54 | n/a | n/a | n/a |
| Q19 | 3.29 | n/a | n/a | n/a |
| Q20 | 42.67 | n/a | n/a | n/a |
| Q21 | 1362.53 | n/a | n/a | n/a |
| Q22 | 0.80 | n/a | n/a | n/a |

## Latency distribution

### diesel

```mermaid
xychart-beta
    title "TPC-H latency (ms) - diesel"
    x-axis [Q1, Q2, Q3, Q4, Q5, Q6, Q7, Q8, Q9, Q10, Q11, Q12, Q13, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21, Q22]
    y-axis "ms" 0 --> 1635.0395999999998
    bar [12.34, 16.07, 4.89, 11.66, 199.66, 1.16, 688.95, 358.09, 146.20, 18.10, 64.97, 6.47, 36.42, 5.32, 1.30, 1.77, 27.91, 1.54, 3.29, 42.67, 1362.53, 0.80]
```

Queries that the external engine could not execute are reported as `n/a` with the failure recorded in `analytics/tpch-comparison.json`.
