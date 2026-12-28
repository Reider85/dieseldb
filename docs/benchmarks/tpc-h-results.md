# TPC-H results

Scenario: `ci-miniature`. Latency is best-of-3 wall-clock milliseconds from the weekly CI run; results are checked against the engine-independent Java reference.

| Query | diesel (ms) | postgresql16 (ms) | mysql8 (ms) | clickhouse (ms) |
|---:|---:|---:|---:|---:|
| Q1 | 0.30 | 0.74 | 0.80 | 5.02 |
| Q2 | 0.13 | 0.64 | 0.64 | 7.55 |
| Q3 | 0.11 | 0.42 | 0.54 | 4.55 |
| Q4 | 0.07 | 0.44 | 0.42 | 4.03 |
| Q5 | 0.12 | 0.66 | 0.52 | 5.42 |
| Q6 | 0.07 | 0.31 | 0.46 | 3.66 |
| Q7 | 0.12 | 0.73 | 0.63 | 9.34 |
| Q8 | 0.12 | 0.53 | 0.50 | 8.51 |
| Q9 | 0.11 | 0.65 | 0.56 | 5.48 |
| Q10 | 0.09 | 0.59 | 0.55 | 5.21 |
| Q11 | 0.09 | 0.50 | 0.50 | 5.50 |
| Q12 | 0.09 | 0.40 | 0.45 | 4.64 |
| Q13 | 7.97 | 0.42 | 0.44 | 3.72 |
| Q14 | 0.10 | 0.35 | 0.43 | 3.88 |
| Q15 | 0.08 | 0.29 | 0.39 | 3.31 |
| Q16 | 0.12 | 0.41 | 0.46 | 5.77 |
| Q17 | 15.29 | 0.38 | 0.37 | 4.26 |
| Q18 | 0.10 | 0.49 | 0.40 | 4.78 |
| Q19 | 0.23 | 0.45 | 0.50 | 6.55 |
| Q20 | 19.06 | 0.62 | 0.46 | 5.57 |
| Q21 | 0.06 | 0.94 | 0.46 | 6.23 |
| Q22 | 0.04 | 0.54 | 0.43 | 5.54 |

## Latency distribution

### diesel

```mermaid
xychart-beta
    title "TPC-H latency (ms) - diesel"
    x-axis [Q1, Q2, Q3, Q4, Q5, Q6, Q7, Q8, Q9, Q10, Q11, Q12, Q13, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21, Q22]
    y-axis "ms" 0 --> 22.8732
    bar [0.30, 0.13, 0.11, 0.07, 0.12, 0.07, 0.12, 0.12, 0.11, 0.09, 0.09, 0.09, 7.97, 0.10, 0.08, 0.12, 15.29, 0.10, 0.23, 19.06, 0.06, 0.04]
```

### postgresql16

```mermaid
xychart-beta
    title "TPC-H latency (ms) - postgresql16"
    x-axis [Q1, Q2, Q3, Q4, Q5, Q6, Q7, Q8, Q9, Q10, Q11, Q12, Q13, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21, Q22]
    y-axis "ms" 0 --> 1.2
    bar [0.74, 0.64, 0.42, 0.44, 0.66, 0.31, 0.73, 0.53, 0.65, 0.59, 0.50, 0.40, 0.42, 0.35, 0.29, 0.41, 0.38, 0.49, 0.45, 0.62, 0.94, 0.54]
```

### mysql8

```mermaid
xychart-beta
    title "TPC-H latency (ms) - mysql8"
    x-axis [Q1, Q2, Q3, Q4, Q5, Q6, Q7, Q8, Q9, Q10, Q11, Q12, Q13, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21, Q22]
    y-axis "ms" 0 --> 1.2
    bar [0.80, 0.64, 0.54, 0.42, 0.52, 0.46, 0.63, 0.50, 0.56, 0.55, 0.50, 0.45, 0.44, 0.43, 0.39, 0.46, 0.37, 0.40, 0.50, 0.46, 0.46, 0.43]
```

### clickhouse

```mermaid
xychart-beta
    title "TPC-H latency (ms) - clickhouse"
    x-axis [Q1, Q2, Q3, Q4, Q5, Q6, Q7, Q8, Q9, Q10, Q11, Q12, Q13, Q14, Q15, Q16, Q17, Q18, Q19, Q20, Q21, Q22]
    y-axis "ms" 0 --> 11.2072848
    bar [5.02, 7.55, 4.55, 4.03, 5.42, 3.66, 9.34, 8.51, 5.48, 5.21, 5.50, 4.64, 3.72, 3.88, 3.31, 5.77, 4.26, 4.78, 6.55, 5.57, 6.23, 5.54]
```

Queries that the external engine could not execute are reported as `n/a` with the failure recorded in `analytics/tpch-comparison.json`.
