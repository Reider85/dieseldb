# TPC-H results

Scenario: `ci-miniature`. Latency is best-of-3 wall-clock milliseconds from the weekly CI run; results are checked against the engine-independent Java reference.

| Query | diesel (ms) | postgresql16 (ms) | mysql8 (ms) | clickhouse (ms) |
|---:|---:|---:|---:|---:|
| Q1 | 0.82 | 3.18 | 3.19 | 15.22 |
| Q2 | 0.28 | 3.30 | 3.26 | 54.13 |
| Q3 | 0.23 | 2.48 | 3.27 | 22.18 |
| Q4 | 0.16 | 2.33 | 2.98 | 24.53 |
| Q5 | 0.21 | 3.14 | 3.20 | 30.55 |
| Q6 | 0.14 | 2.21 | 2.73 | 11.28 |
| Q7 | 0.42 | 3.55 | 2.91 | 24.83 |
| Q8 | 0.19 | 2.99 | 3.13 | 39.57 |
| Q9 | 0.16 | 3.58 | 3.01 | 29.18 |
| Q10 | 0.18 | 2.57 | 2.85 | 22.06 |
| Q11 | 0.17 | 2.54 | 2.72 | 29.52 |
| Q12 | 0.19 | 2.04 | 2.37 | 18.61 |
| Q13 | 24.05 | 2.25 | 2.59 | 14.80 |
| Q14 | 0.13 | 2.08 | 2.57 | 16.79 |
| Q15 | 0.11 | 1.92 | 2.33 | 15.62 |
| Q16 | 0.18 | 2.27 | 2.57 | 15.27 |
| Q17 | 49.11 | 1.99 | 2.44 | 14.70 |
| Q18 | 0.14 | 2.37 | 2.71 | 22.99 |
| Q19 | 0.38 | 2.43 | 2.65 | 23.11 |
| Q20 | 50.25 | 2.53 | 2.76 | 23.25 |
| Q21 | 0.10 | 3.03 | 3.09 | 49.15 |
| Q22 | 0.09 | 2.46 | 2.61 | 19.30 |

## Latency distribution

### diesel

```mermaid
xychart-beta
    title "TPC-H latency (ms) - diesel"
    x-axis [Q1, Q2, Q3, Q4, Q5, Q6, Q7, Q8, Q9, Q10, Q11, Q12, Q13, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21, Q22]
    y-axis "ms" 0 --> 60.297599999999996
    bar [0.82, 0.28, 0.23, 0.16, 0.21, 0.14, 0.42, 0.19, 0.16, 0.18, 0.17, 0.19, 24.05, 0.13, 0.11, 0.18, 49.11, 0.14, 0.38, 50.25, 0.10, 0.09]
```

### postgresql16

```mermaid
xychart-beta
    title "TPC-H latency (ms) - postgresql16"
    x-axis [Q1, Q2, Q3, Q4, Q5, Q6, Q7, Q8, Q9, Q10, Q11, Q12, Q13, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21, Q22]
    y-axis "ms" 0 --> 4.29
    bar [3.18, 3.30, 2.48, 2.33, 3.14, 2.21, 3.55, 2.99, 3.58, 2.57, 2.54, 2.04, 2.25, 2.08, 1.92, 2.27, 1.99, 2.37, 2.43, 2.53, 3.03, 2.46]
```

### mysql8

```mermaid
xychart-beta
    title "TPC-H latency (ms) - mysql8"
    x-axis [Q1, Q2, Q3, Q4, Q5, Q6, Q7, Q8, Q9, Q10, Q11, Q12, Q13, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21, Q22]
    y-axis "ms" 0 --> 3.9192
    bar [3.19, 3.26, 3.27, 2.98, 3.20, 2.73, 2.91, 3.13, 3.01, 2.85, 2.72, 2.37, 2.59, 2.57, 2.33, 2.57, 2.44, 2.71, 2.65, 2.76, 3.09, 2.61]
```

### clickhouse

```mermaid
xychart-beta
    title "TPC-H latency (ms) - clickhouse"
    x-axis [Q1, Q2, Q3, Q4, Q5, Q6, Q7, Q8, Q9, Q10, Q11, Q12, Q13, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21, Q22]
    y-axis "ms" 0 --> 64.9512
    bar [15.22, 54.13, 22.18, 24.53, 30.55, 11.28, 24.83, 39.57, 29.18, 22.06, 29.52, 18.61, 14.80, 16.79, 15.62, 15.27, 14.70, 22.99, 23.11, 23.25, 49.15, 19.30]
```

Queries that the external engine could not execute are reported as `n/a` with the failure recorded in `analytics/tpch-comparison.json`.
