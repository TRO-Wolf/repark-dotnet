# Bounded pages for decimal pair merges

**Q20's peak tracked state at scale factor 0.25 fell from 18.60 to 14.10 MiB on one worker, a 24.2% reduction.** Warm time moved by +0.1% and spill writes increased 0.2%. At scale factor 0.1 the peak fell 11.4% with a 3.1% increase in warm time in the first comparison. This change targets memory. It makes no general latency claim.

## Why the original merge needed more memory

The [typed decimal sum](decimal-pair-spill.md) cut CPU work and spill traffic by combining equal integer pairs as each run is sorted. It also raised the larger Q20 peak from 14.70 to 18.60 MiB. Up to eight readers take part in the final merge or a carry to the next level. A reader reserves the largest frame in its run until disposal. The reservation covers an Arrow page, with 2,048 bytes of overhead and a conservative 96 bytes per row. The same charge applies while a writer builds a page.

The [C# change](../../src/QEngine/Operators/Aggregates/DecimalPairRuns.cs) caps initial and intermediate private spill pages at 2,048 rows. The existing batch, state and memory limits can lower that cap further. Final outputs can still contain 8,192 rows. For eight readers with full pages, the difference is exactly 8 × (8,192 − 2,048) × 96 = 4,718,592 bytes, or 4.50 MiB. Per-row charging, the merge width and the 192-bit sum representation are unchanged. The [aggregation guide](../../docs/adaptive-aggregation.md) describes the limits.

There is a tradeoff. Smaller pages require more IPC headers and can raise allocation, disk usage and execution time. A disk limit that only just admitted a larger page layout may need headroom. The engine checks each write against the configured quota. The working set includes the runtime, storage libraries and allocations outside the operator budget.

## Focused comparisons

A is the [integer join partition wheel](integer-join-partitions.md) and B adds the spill page cap. Both wheels used installed Release binaries and generated data. We compared all answers with DuckDB. The 64 MiB state budget and 32,768-row cap were identical. Query times include consuming and converting the result in Python. Generation, setup, profiling and verification were separate.

On one worker, Q20 at SF 0.25 ran in A1, B1, B2, A2 order. The four-worker comparison and the SF 0.1 Q20 and Q21 runs used B1, A1, A2, B2. Each invocation made three cold and warm measurements per query at SF 0.25 and four at SF 0.1. Pair columns compare warm medians within each order. Other times are pooled medians in milliseconds. The last column gives maximum sibling CPU activity.

| CPUs | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 6 | 0.25 | 20 | 340.95 → 341.42 | +0.1% | +1.0% | -0.1% | 516.52 → 521.50 | 1.2% |
| 9,0,10,1 | 0.25 | 20 | 446.90 → 427.16 | -4.4% | -0.5% | -8.1% | 563.30 → 546.22 | 8.5% |
| 6 | 0.1 | 20 | 158.05 → 162.93 | +3.1% | +3.0% | +3.8% | 350.72 → 351.53 | 0.9% |
| 6 | 0.1 | 21 | 290.76 → 294.66 | +1.3% | +1.2% | +1.4% | 456.94 → 457.77 | 0.9% |

Profiles are separate actions. Values are medians of two profiles per wheel. Managed allocation is cumulative across the worker. Disk peak measures simultaneously live spill bytes.

| CPUs | SF | Q | Peak tracked MiB | Change | Allocated MB | Worker peak MiB | Written MB | Change | Peak spill MB | Runs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 6 | 0.25 | 20 | 18.60 → 14.10 | -24.2% | 76.14 → 76.40 | 138.22 → 136.50 | 9.43 → 9.45 | +0.2% | 9.32 → 9.34 | 24 → 24 |
| 9,0,10,1 | 0.25 | 20 | 18.60 → 14.10 | -24.2% | 76.37 → 76.62 | 200.22 → 189.85 | 9.43 → 9.45 | +0.2% | 9.32 → 9.34 | 24 → 24 |
| 6 | 0.1 | 20 | 14.84 → 13.15 | -11.4% | 40.84 → 40.96 | 128.74 → 131.57 | 3.53 → 3.54 | +0.2% | 3.45 → 3.46 | 19 → 19 |
| 6 | 0.1 | 21 | 6.78 → 6.78 | +0.0% | 100.79 → 100.76 | 130.45 → 126.14 | 10.57 → 10.57 | +0.0% | 3.76 → 3.76 | 52 → 52 |

The larger single-worker Q20 sent 223,984 rows through the pair reducer and combined 16,018 within initial buffers on both wheels. The full action wrote 9,428,004 → 9,445,268 bytes and the number of runs stayed at 24. The smaller Q20 reduced 87,688 rows and combined 14,760 per wheel. The peak fell by 1,769,472 bytes, consistent with three full reader pages. Q21 recorded no rows in this reducer.

With four workers the larger Q20 reserved the same 4.50 MiB less. Its warm median fell by 4.4%, with one order almost flat. Four workers still took longer than one. The extra IPC headers raised writes by about 0.2% at both widths.

### Isolating the filtered sum

The [standalone query](decimal_pair_sum.py) returns every per-part, per-supplier total before the subsequent joins. The timer covers a call to `toArrow()`. After one unmeasured call, each process timed five more on the same worker. The driver checked every result against DuckDB for exact Decimal128 values, duplicate keys and group count. All four invocations used identical inputs at SF 0.25 and matched 135,985 groups with SHA-256 `5ddab0c831dfc0d8bae65479f080a5d5bd77f0e33aa9882d03c348ffdd9ec884`. This workload used CPU 0 in B1, A1, A2, B2 order.

Tracked state fell from 8.04 to 4.23 MiB (−47.3%). The worker peak rose from 115.51 to 119.95 MiB and managed allocation from 49.75 to 50.01 MB. Writes rose from 5,000,736 to 5,018,256 bytes over eight runs. The warm median rose from 235.95 to 240.05 ms (+1.7%). The two pairs differed by −0.3% and +1.9%. Maximum sibling activity was 1.3%.

### Rechecking the smaller input

The SF 0.1 repeat used CPU 27 in A1, B1, B2, A2 order with four measurements per query and invocation. It includes Q1 and Q9 from the previous comparison.

| CPUs | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 27 | 0.1 | 1 | 279.33 → 268.63 | -3.8% | -3.9% | -4.3% | 436.71 → 429.96 | 6.2% |
| 27 | 0.1 | 9 | 313.26 → 313.40 | +0.0% | -1.2% | +0.4% | 484.06 → 483.48 | 6.2% |
| 27 | 0.1 | 20 | 160.02 → 163.66 | +2.3% | +0.8% | +5.1% | 351.60 → 351.38 | 6.2% |
| 27 | 0.1 | 21 | 288.92 → 295.01 | +2.1% | +3.1% | +1.4% | 455.11 → 458.97 | 6.2% |

**The smaller Q20 slowdown repeated.** It took another 3.64 ms (+2.3%) on the second core with a 1.69 MiB reduction in tracked peak. Q21 also rose by 2.1% without using this reducer. Q9 was nearly unchanged. Q1 improved 3.8% relative to A. That comparison cannot establish recovery from the [earlier Q1 regression](integer-join-partitions.md#repeating-the-slowdowns) against 0.99.

## All 22 queries

The bounded run used one worker on CPU 15 with the focused limits. The parallel run used four workers on CPUs 15, 10, 5, 7 with spill disabled and the default 256 MiB and 1,000,000-row limits. Each comparison ran A1, B1, B2, A2 with two cold and warm measurements per query in each invocation. Totals sum per-query medians in milliseconds across four samples per wheel.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| bounded | 2,969.27 → 2,958.64 | -0.4% | 6,642.69 → 6,572.53 | -1.1% | 11, 13, 20, 22 |
| parallel | 1,497.44 → 1,487.65 | -0.7% | 5,143.81 → 5,172.12 | +0.6% | 5, 16, 17, 20, 22 |

Only bounded Q20 reached the typed ordered pair reducer. It took 2.17 ms longer (+1.3%) and remained below the 19.0 MiB peak set by Q10 on both wheels. The largest bounded increase repeated in both orders was Q22 (+4.80 ms). The parallel matrix used no spill and Q21 determined its peak of 84.4 MiB. Changes outside Q20 cannot be attributed to the private pages from these runs.

### Parallel controls

We repeated all five parallel queries with slower warm medians in both orders. The repeat used different cores and four measurements per invocation in B1, A1, A2, B2 order, again with spill disabled. As in the focused comparisons, times are in milliseconds and the last column shows the busiest sibling CPU.

| CPUs | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 18,16,19,9 | 0.1 | 5 | 55.36 → 53.62 | -3.1% | -18.6% | +12.5% | 228.73 → 224.39 | 2.5% |
| 18,16,19,9 | 0.1 | 16 | 34.11 → 33.61 | -1.5% | -2.8% | +1.1% | 189.57 → 192.18 | 2.5% |
| 18,16,19,9 | 0.1 | 17 | 106.74 → 94.66 | -11.3% | -10.3% | +2.0% | 265.35 → 258.02 | 2.5% |
| 18,16,19,9 | 0.1 | 20 | 66.27 → 62.87 | -5.1% | -0.9% | -3.2% | 237.27 → 240.45 | 2.5% |
| 18,16,19,9 | 0.1 | 22 | 43.63 → 49.21 | +12.8% | +10.3% | +19.6% | 195.34 → 197.62 | 2.5% |

**Q22 remains an open regression.** The parallel matrix showed a 10.9% increase. The second placement showed +12.8% with both orders slower and at most 2.5% sibling activity. This query ran without any decimal pair merge, and tracked peak was identical at 88,243 bytes across the repeat. The four other increases did not repeat in both orders. In particular, Q20 was faster in both orders without spill on these cores. That control cannot establish a speedup from changing spill pages.

For costs, sum per-query medians of allocation, GC pause and spill writes. Peaks are maxima over the 22 queries and both profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| bounded | 640.8 → 640.7 | 304.5 → 305.1 | 19.0 → 19.0 | 35.5 → 35.5 | 7.4 → 7.2 | 179.2 → 181.0 |
| parallel | 345.8 → 345.6 | 210.9 → 201.9 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 238.3 → 224.5 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 283.01 → 270.78 | -12.23 | 0.957 | -3.3% | -6.2% | 282.50 → 270.26 | 440.01 → 427.03 | -12.98 | 0.970 |
| 2 | 65.17 → 66.21 | +1.04 | 1.016 | +3.8% | -0.6% | 64.57 → 65.62 | 236.71 → 239.85 | +3.14 | 1.013 |
| 3 | 95.62 → 92.66 | -2.96 | 0.969 | -0.2% | -4.4% | 95.01 → 92.15 | 273.90 → 273.83 | -0.07 | 1.000 |
| 4 | 115.74 → 114.55 | -1.18 | 0.990 | +1.2% | -2.0% | 115.38 → 114.19 | 279.84 → 275.53 | -4.30 | 0.985 |
| 5 | 109.96 → 106.72 | -3.23 | 0.971 | -0.3% | -3.1% | 109.52 → 106.28 | 297.85 → 279.65 | -18.20 | 0.939 |
| 6 | 35.93 → 35.02 | -0.91 | 0.975 | -4.2% | +0.2% | 35.54 → 34.65 | 184.83 → 182.15 | -2.68 | 0.985 |
| 7 | 90.41 → 88.16 | -2.25 | 0.975 | -3.6% | -1.3% | 89.98 → 87.75 | 270.50 → 266.80 | -3.70 | 0.986 |
| 8 | 95.02 → 94.64 | -0.38 | 0.996 | +0.4% | -13.2% | 94.60 → 94.25 | 276.72 → 266.04 | -10.68 | 0.961 |
| 9 | 329.31 → 321.22 | -8.10 | 0.975 | +0.0% | -2.9% | 328.60 → 320.54 | 495.88 → 487.87 | -8.01 | 0.984 |
| 10 | 210.30 → 216.46 | +6.16 | 1.029 | +4.8% | -0.8% | 209.78 → 215.92 | 384.20 → 384.83 | +0.64 | 1.002 |
| 11 | 40.55 → 41.20 | +0.65 | 1.016 | +3.5% | +1.3% | 37.24 → 38.07 | 204.17 → 201.05 | -3.12 | 0.985 |
| 12 | 60.82 → 59.71 | -1.10 | 0.982 | +0.7% | -3.2% | 60.42 → 59.39 | 217.37 → 213.97 | -3.40 | 0.984 |
| 13 | 206.31 → 209.84 | +3.53 | 1.017 | +0.5% | +2.8% | 205.89 → 209.42 | 341.96 → 351.99 | +10.03 | 1.029 |
| 14 | 80.89 → 81.46 | +0.57 | 1.007 | -0.7% | +3.4% | 80.50 → 81.06 | 230.39 → 234.03 | +3.64 | 1.016 |
| 15 | 49.40 → 49.95 | +0.55 | 1.011 | -0.4% | +1.4% | 48.98 → 49.52 | 211.23 → 212.99 | +1.75 | 1.008 |
| 16 | 72.93 → 72.86 | -0.07 | 0.999 | -0.4% | -0.8% | 71.08 → 70.89 | 224.17 → 226.30 | +2.13 | 1.009 |
| 17 | 160.90 → 160.17 | -0.72 | 0.996 | +2.7% | -3.6% | 160.48 → 159.76 | 323.17 → 312.83 | -10.35 | 0.968 |
| 18 | 199.88 → 202.62 | +2.73 | 1.014 | +2.4% | -0.1% | 199.42 → 202.14 | 376.51 → 376.98 | +0.48 | 1.001 |
| 19 | 83.22 → 82.79 | -0.44 | 0.995 | -1.0% | -1.7% | 82.82 → 82.40 | 249.48 → 244.94 | -4.54 | 0.982 |
| 20 | 162.48 → 164.66 | +2.17 | 1.013 | +1.9% | +1.6% | 162.14 → 164.30 | 361.70 → 354.77 | -6.93 | 0.981 |
| 21 | 295.08 → 295.82 | +0.74 | 1.003 | +1.1% | -0.4% | 294.70 → 295.43 | 464.36 → 458.75 | -5.61 | 0.988 |
| 22 | 126.32 → 131.13 | +4.80 | 1.038 | +4.9% | +1.9% | 125.95 → 130.74 | 297.75 → 300.35 | +2.60 | 1.009 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 78.73 → 83.19 | +4.47 | 1.057 | -3.5% | +12.7% | 78.39 → 82.92 | 221.99 → 235.11 | +13.13 | 1.059 |
| 2 | 29.64 → 28.25 | -1.39 | 0.953 | +2.2% | -20.4% | 29.21 → 27.74 | 198.72 → 186.71 | -12.01 | 0.940 |
| 3 | 62.27 → 59.12 | -3.15 | 0.949 | -2.1% | -8.0% | 61.92 → 58.82 | 247.16 → 239.60 | -7.56 | 0.969 |
| 4 | 35.25 → 31.64 | -3.61 | 0.897 | -19.3% | -0.3% | 35.03 → 31.38 | 200.31 → 188.50 | -11.81 | 0.941 |
| 5 | 62.32 → 71.06 | +8.74 | 1.140 | +6.3% | +8.7% | 61.93 → 70.76 | 247.55 → 240.08 | -7.47 | 0.970 |
| 6 | 42.19 → 39.20 | -2.99 | 0.929 | -12.7% | -14.8% | 41.96 → 38.98 | 196.24 → 186.49 | -9.75 | 0.950 |
| 7 | 72.13 → 65.73 | -6.40 | 0.911 | -15.6% | -6.8% | 71.90 → 65.33 | 233.37 → 236.98 | +3.61 | 1.015 |
| 8 | 68.71 → 66.33 | -2.38 | 0.965 | -10.8% | +4.2% | 68.46 → 66.11 | 263.55 → 249.95 | -13.60 | 0.948 |
| 9 | 129.10 → 124.43 | -4.66 | 0.964 | -20.0% | +8.7% | 128.33 → 123.74 | 292.56 → 294.68 | +2.11 | 1.007 |
| 10 | 104.81 → 105.26 | +0.45 | 1.004 | -3.8% | -3.7% | 104.33 → 104.85 | 278.52 → 275.71 | -2.81 | 0.990 |
| 11 | 33.37 → 32.52 | -0.85 | 0.975 | -7.4% | -5.7% | 30.10 → 29.43 | 202.47 → 204.40 | +1.93 | 1.010 |
| 12 | 64.50 → 62.44 | -2.05 | 0.968 | -17.7% | +5.2% | 64.33 → 62.21 | 227.51 → 226.97 | -0.54 | 0.998 |
| 13 | 71.29 → 72.30 | +1.01 | 1.014 | +5.0% | -9.6% | 71.10 → 72.08 | 200.15 → 195.42 | -4.73 | 0.976 |
| 14 | 47.54 → 48.64 | +1.09 | 1.023 | +5.4% | -21.0% | 47.25 → 48.41 | 205.55 → 201.80 | -3.75 | 0.982 |
| 15 | 41.11 → 39.37 | -1.74 | 0.958 | -4.2% | -6.0% | 40.85 → 39.17 | 213.44 → 225.31 | +11.87 | 1.056 |
| 16 | 33.12 → 36.34 | +3.22 | 1.097 | +8.7% | +12.0% | 31.51 → 34.48 | 191.69 → 195.63 | +3.94 | 1.021 |
| 17 | 114.18 → 114.17 | -0.01 | 1.000 | +2.5% | +2.8% | 113.87 → 113.89 | 289.36 → 284.76 | -4.60 | 0.984 |
| 18 | 74.99 → 69.44 | -5.55 | 0.926 | -5.3% | -9.5% | 74.75 → 69.06 | 244.58 → 255.33 | +10.76 | 1.044 |
| 19 | 72.56 → 72.46 | -0.10 | 0.999 | -1.5% | -6.6% | 72.33 → 72.21 | 239.82 → 267.34 | +27.52 | 1.115 |
| 20 | 69.09 → 72.74 | +3.65 | 1.053 | +8.0% | +4.5% | 68.91 → 72.47 | 248.04 → 257.84 | +9.80 | 1.040 |
| 21 | 154.02 → 152.52 | -1.50 | 0.990 | -6.6% | +4.2% | 153.76 → 152.22 | 303.56 → 323.18 | +19.61 | 1.065 |
| 22 | 36.52 → 40.50 | +3.98 | 1.109 | +18.6% | +3.8% | 36.13 → 40.20 | 197.67 → 200.34 | +2.67 | 1.013 |

## Verification

The [direct and cascading merge tests](../../tests/QEngine.Tests/DecimalPairSpillTests.cs) exercise eight full 8,192-row runs, then repeat with 131 additional rows. Wide totals cancel, all 8,192 groups return in one final batch and each total is checked. The initial tracked peaks of 7,756,800 and 8,412,192 bytes exceeded the 4 MiB test threshold. With the cap, both cases meet it. Repeating with a disk quota one byte below the measured peak must fail and release all resources.

Both installed Release wheels passed the DuckDB answer checks in both execution orders. The comparison checked identical inputs, per-query results and released state. All 2,943 .NET tests passed, including 916 Iceberg cases. The installed candidate passed 2,028 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings, and Classic Spark 4.3.0 on Java 21 passed 46. The minimal install on CPython 3.10.20 with PyArrow 18.0.0 passed A → B → A and rejected a check requesting the wrong host after rollback.

All data runs used loopback-only isolation, generated inputs or local fixtures, and resource supervision with a 16 GiB available RAM floor and 20 GiB free disk floor. The table shows sampled extremes for each set of measurements.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| SF 0.25, one worker | 641.7 | 102.4 | 444.8 |
| SF 0.25, four workers | 640.6 | 102.7 | 444.8 |
| SF 0.1, one worker | 562.9 | 102.3 | 444.8 |
| Isolated sum | 642.7 | 102.2 | 444.8 |
| SF 0.1 repeat | 564.0 | 102.0 | 444.4 |
| Parallel control | 566.4 | 102.4 | 444.2 |
| Bounded | 594.8 | 101.4 | 444.8 |
| Parallel | 583.8 | 102.3 | 444.8 |

## Next target

The [prior comparison](integer-join-partitions.md#repeating-the-slowdowns) found a large Q13 join cost with spill enabled even when no run was written. Investigate retaining eligible resident Arrow inputs while keeping the ability to spill on an unexpected build size. Recheck bounded Q1 and its decimal argument projection against 0.99.

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. The development wheels both carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `879d1b129ec75a7a4dbe44795d0dc87555f89cfc` | `73be0fc743d20925a0dcf20ad3d3bb4dcfb32681736daac1a7962e5b02329367` |
| B | `e9e9adcfba9aa67f5bc0d07c6a079cc527c70205` | `b612c894abc5e6343884569b06faa413405f9fe5484f416646ff8736f5ec67cf` |

Set `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(15 10 5 7)

supervise_pair_merge() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

compare_pair_merges() {
  local name=$1 affinity=$2 width=$3 scale=$4 queries=$5 runs=$6 order=$7 id py pair
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_pair_merge "$name-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
      taskset -c "$affinity" "$py" -I tools/benchmarks/tpch.py --scale-factor "$scale" \
      --queries "$queries" --runs "$runs" --phase-timings --duckdb-threads "$width" \
      --execution-parallelism "$width" --parquet-parallelism "$width" \
      --max-memory-bytes 67108864 --max-state-rows 32768 \
      --output "$out/$name-$id.json" >"$out/$name-$id.log"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$name-$1.json" "$out/$name-$2.json" \
      --output "$out/$name-$1-$2.json"
  done
}

compare_pair_merges large 6 1 0.25 20 3 'a1 b1 b2 a2'
compare_pair_merges small 6 1 0.1 20,21 4 'b1 a1 a2 b2'
for id in b1 a1 a2 b2; do
  py=$A
  if [[ $id == b* ]]; then py=$B; fi
  supervise_pair_merge "sum-$id" env DOTNET_PROCESSOR_COUNT=1 ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
    taskset -c 0 bash -c 'exec "$2" -m tools.benchmarks.decimal_pair_sum --scale-factor 0.25 --runs 5 >"$1"' \
    sh "$out/sum-$id.json" "$py"
done
compare_pair_merges four 9,0,10,1 4 0.25 20 3 'b1 a1 a2 b2'
for mode in bounded parallel; do
  supervise_pair_merge "$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
compare_pair_merges again 27 1 0.1 1,9,20,21 4 'a1 b1 b2 a2'
for id in b1 a1 a2 b2; do
  py=$A
  if [[ $id == b* ]]; then py=$B; fi
  supervise_pair_merge "parallel-repeat-$id" env DOTNET_PROCESSOR_COUNT=4 ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
    taskset -c 18,16,19,9 "$py" -I tools/benchmarks/tpch.py --scale-factor 0.1 --queries 5,16,17,20,22 \
    --runs 4 --phase-timings --duckdb-threads 4 --execution-parallelism 4 --parquet-parallelism 4 \
    --no-spill --output "$out/parallel-repeat-$id.json" >"$out/parallel-repeat-$id.log"
done
for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
  set -- $pair
  python3 tools/benchmarks/compare_tpch.py "$out/parallel-repeat-$1.json" "$out/parallel-repeat-$2.json" \
    --output "$out/parallel-repeat-$1-$2.json"
done
```
