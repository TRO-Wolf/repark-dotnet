# 0.94 bounded integer grouping

**Keep the larger hash table when the input shows dense key reuse.** In two focused comparisons, Q17 finished with no spill. With one worker the warm median fell from 2,404 to 158 ms. With four it fell from 1,314 to 178 ms. The trade-off was about 2.9 MiB more peak tracked state in each case. The four-worker candidate still took longer than the one-worker candidate on this query.

## Why Q17

The [previous comparison](utf8-search.md#bounded-results) showed an expensive Q17 under a 32,768-row state limit. This version computes total quantity and count per part, joins those totals to filtered parts and line items, and returns one decimal value. All 20,000 part keys fit the configured row limit. The previous serial policy admitted 2,048 groups, leaving 537,384 of 600,572 rows to sort. A separate profile in the first focused pair attributed 2,662 ms of exclusive time to the busiest scan pipeline. The same stage took 57 ms on the candidate.

We wanted to avoid overflow and lower both warm medians in each execution order while retaining the result, input order within each group and the existing resource ceilings. Q18 is a control. Its line items come in runs by order, so combining adjacent keys before sorting is useful. Enlarging a table based on a short stretch of sequential order keys could leave less room for that sort.

The [C# policy](../../docs/adaptive-aggregation.md#repeated-integer-keys) looks for nonadjacent repeats and sufficient coverage in at most 4,096 rows. The sample adjusts the size of a normal hash table. The table can accept keys outside the sampled range and still forwards misses in order. One worker can update it directly. Multiple workers retain stable per-key routing. This path applies only with spill and adaptive aggregation enabled. Use `adaptive_aggregation=False` for the ordered implementation. To reproduce the earlier adaptive behavior, install the earlier wheel.

## Focused comparisons

A is the 0.93 wheel and B is the 0.94 wheel. Each width used A1, B1, B2, A2 order. Each invocation ran three cold/warm pairs per query. Times in milliseconds are pooled medians over six samples per wheel. Pair columns give the change in warm medians within each pair of invocations. First pull includes submission and pulling the first batch from the warm worker. Total time includes draining Arrow results and materializing Python rows. Session setup, dataset generation, profiling and answer checks are outside the timers.

| Workers | Q | Warm A → B | Change | Pair 1 | Pair 2 | First pull A → B | Cold A → B |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 17 | 2,404.32 → 158.46 | -93.4% | -94.1% | -92.7% | 2,403.86 → 158.01 | 2,276.55 → 313.11 |
| 1 | 18 | 595.13 → 591.64 | -0.6% | -0.1% | -1.4% | 594.67 → 591.20 | 773.95 → 773.73 |
| 4 | 17 | 1,313.82 → 178.25 | -86.4% | -84.1% | -87.4% | 1,313.45 → 177.86 | 1,809.27 → 294.64 |
| 4 | 18 | 767.71 → 747.68 | -2.6% | -0.7% | -4.5% | 767.21 → 747.27 | 734.30 → 736.79 |

Both widths used 64 MiB of tracked memory per query, 32,768 state rows and a 1 GiB spill limit. Profiles run separately after the timed actions. Group, overflow and disk counters below are medians across two profiles per wheel. The final two columns show maxima. Tracked state measures reservations. The native process high-water mark includes runtime allocations and earlier activity in that worker.

| Workers | Q | Resident groups | Overflow rows | Bytes written | Peak live spill bytes | Peak state MiB | Worker high-water MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 17 | 2,048 → 20,000 | 537,384 → 0 | 61,338,816 → 0 | 23,650,112 → 0 | 8.59 → 11.46 | 131.5 → 129.3 |
| 1 | 18 | 2,053 → 2,053 | 592,388 → 592,388 | 9,473,728 → 9,473,728 | 5,912,984 → 5,912,984 | 12.28 → 12.28 | 132.3 → 148.3 |
| 4 | 17 | 4,096 → 20,000 | 474,084 → 0 | 55,558,336 → 0 | 22,073,728 → 0 | 8.59 → 11.47 | 195.5 → 186.6 |
| 4 | 18 | 2,053 → 2,053 | 592,388 → 592,388 | 9,473,728 → 9,473,728 | 5,912,984 → 5,912,984 | 12.28 → 12.28 | 196.5 → 202.0 |

Managed allocation, GC pauses and collection counts include all .NET worker threads during the separate profile. These are medians of two observations, so some counts are fractional. Q18 kept the same admission and spill behavior at both widths. Its peak worker memory rose, particularly with one worker.

| Workers | Q | Allocated MB | GC pause ms | Gen 0 | Gen 1 | Gen 2 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 17 | 543.94 → 18.32 | 189.87 → 15.17 | 78.5 → 5.5 | 51.0 → 4.5 | 35.5 → 4.5 |
| 1 | 18 | 167.20 → 167.19 | 77.61 → 77.86 | 27.0 → 27.5 | 15.0 → 15.5 | 8.0 → 8.5 |
| 4 | 17 | 480.75 → 18.41 | 190.97 → 22.05 | 72.0 → 6.0 | 53.5 → 5.5 | 33.5 → 5.0 |
| 4 | 18 | 167.33 → 167.38 | 79.35 → 70.94 | 27.0 → 26.5 | 18.0 → 14.5 | 9.0 → 8.5 |

## All 22 queries

The [matrix runner](run_tpch_matrix.py) used one client, A1, B1, B2, A2 order and two cold/warm pairs per query in each invocation. Each per-query median pools four samples per wheel. Each timed answer is checked against DuckDB. Across wheels the [comparison tool](compare-tpch.md) also checks input and output identity, query text and matched controls. We include all samples.

- **Bounded** uses the same one-core limits as the focused probes.
- **Parallel** uses four cores, 256 MiB of tracked memory, one million state rows and spill disabled. This is a control for system variation. The new grouping policy cannot run in this mode.

These totals sum per-query medians in milliseconds. They exclude time between queries. A higher time in both orders flags a query for investigation, even for a small change.

| Mode | Warm A → B | Change | Cold A → B | Change | Warm regressions in both orders |
| --- | ---: | ---: | ---: | ---: | --- |
| bounded | 6,990.00 → 4,651.58 | -33.5% | 10,282.60 → 8,395.24 | -18.4% | 1, 2, 4, 7, 8, 11, 12, 14, 15, 16, 19 |
| parallel | 1,478.82 → 1,413.23 | -4.4% | 4,881.95 → 4,905.98 | +0.5% | 17, 22 |

The next table sums per-query profile medians for managed allocation, GC pauses and cumulative writes. Peak columns show the largest individual value across queries and invocations. All final query memory and disk reservations were zero.

| Mode | Allocated MB | GC pause ms | Peak state MiB | Written MB | Peak live spill MB | Worker high-water MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| bounded | 1,678.1 → 1,152.4 | 737.4 → 573.8 | 19.0 → 19.0 | 118.2 → 56.9 | 23.7 → 8.5 | 184.1 → 183.4 |
| parallel | 344.9 → 344.8 | 213.5 → 197.4 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 225.6 → 241.4 |

Q17 accounts for 2,325 of the 2,338 ms saved in the bounded warm sum. Excluding Q17, the warm sum moved from 4,506 to 4,492 ms. Eleven queries were slower in both orders. The largest warm increase was 4.82 ms on Q1 and the largest cold increase was 18.00 ms on Q9. On this input only Q17 changed its resident group and overflow row counts.

Q9 is now the largest bounded warm query at 925 ms. The join chain accounted for 801 and 836 ms of exclusive time in the two separate candidate profiles. It partitioned 228,784 rows and probed 64,320 in the Arrow spill path. Investigate replay costs for the orders and partsupp joins before raising any resource limits.

With spill disabled the warm sum fell 4.4% and the cold sum rose 0.5%. Q5's warm median rose 14.31 ms, though the pairs disagreed on direction. Q17 and Q22 rose 6.95 and 4.56 ms respectively, with both pairs slower. No query in this mode used adaptive admission. The [rechecks](#four-core-regression-check) examine timing changes on this path separately.

### Per-query observations

Times are milliseconds. A ratio above one means the candidate took longer. Pair percentages compare warm medians for the first and second execution orders separately.

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 271.54 → 276.36 | +4.82 | 1.018 | +0.8% | +3.1% | 270.71 → 275.84 | 440.96 → 446.38 | +5.42 | 1.012 |
| 2 | 67.75 → 68.53 | +0.77 | 1.011 | +0.6% | +3.2% | 67.19 → 67.93 | 241.43 → 249.07 | +7.65 | 1.032 |
| 3 | 95.38 → 93.37 | -2.01 | 0.979 | -6.3% | +1.3% | 94.91 → 92.88 | 265.52 → 271.33 | +5.81 | 1.022 |
| 4 | 156.91 → 161.68 | +4.78 | 1.030 | +2.3% | +4.3% | 156.54 → 161.33 | 324.30 → 330.53 | +6.23 | 1.019 |
| 5 | 104.86 → 105.43 | +0.57 | 1.005 | +1.7% | -0.3% | 104.45 → 104.99 | 281.70 → 286.28 | +4.57 | 1.016 |
| 6 | 35.47 → 34.95 | -0.52 | 0.985 | -2.6% | +1.0% | 35.10 → 34.59 | 180.85 → 184.96 | +4.10 | 1.023 |
| 7 | 86.23 → 89.01 | +2.77 | 1.032 | +2.4% | +6.6% | 85.81 → 88.55 | 263.72 → 270.46 | +6.73 | 1.026 |
| 8 | 88.26 → 91.65 | +3.39 | 1.038 | +3.5% | +3.5% | 87.86 → 91.22 | 271.73 → 274.56 | +2.83 | 1.010 |
| 9 | 924.33 → 924.88 | +0.55 | 1.001 | -1.7% | +2.4% | 923.68 → 924.23 | 1,084.24 → 1,102.23 | +18.00 | 1.017 |
| 10 | 224.50 → 225.97 | +1.47 | 1.007 | -1.1% | +2.3% | 223.98 → 225.45 | 405.53 → 400.14 | -5.39 | 0.987 |
| 11 | 41.59 → 42.06 | +0.47 | 1.011 | +0.7% | +1.2% | 38.32 → 38.78 | 212.28 → 208.23 | -4.05 | 0.981 |
| 12 | 59.51 → 61.14 | +1.63 | 1.027 | +1.5% | +3.1% | 59.13 → 60.75 | 215.32 → 217.36 | +2.04 | 1.009 |
| 13 | 236.56 → 221.80 | -14.76 | 0.938 | -7.5% | -5.3% | 236.14 → 221.40 | 371.77 → 366.05 | -5.72 | 0.985 |
| 14 | 80.69 → 81.21 | +0.53 | 1.007 | +1.4% | +0.7% | 80.29 → 80.80 | 235.20 → 235.15 | -0.05 | 1.000 |
| 15 | 49.77 → 50.43 | +0.65 | 1.013 | +0.1% | +3.0% | 49.35 → 49.99 | 213.47 → 218.41 | +4.94 | 1.023 |
| 16 | 115.57 → 116.07 | +0.50 | 1.004 | +0.9% | +0.5% | 113.78 → 114.08 | 267.91 → 270.89 | +2.99 | 1.011 |
| 17 | 2,484.31 → 159.22 | -2325.09 | 0.064 | -93.8% | -93.3% | 2,483.77 → 158.80 | 2,262.24 → 317.23 | -1945.01 | 0.140 |
| 18 | 595.46 → 591.09 | -4.37 | 0.993 | -0.9% | -0.0% | 595.00 → 590.59 | 791.77 → 782.44 | -9.33 | 0.988 |
| 19 | 82.65 → 83.26 | +0.61 | 1.007 | +0.4% | +2.3% | 82.27 → 82.88 | 246.98 → 247.32 | +0.34 | 1.001 |
| 20 | 482.85 → 472.97 | -9.88 | 0.980 | -3.3% | -0.0% | 482.49 → 472.63 | 648.66 → 663.33 | +14.67 | 1.023 |
| 21 | 568.07 → 564.28 | -3.79 | 0.993 | +0.0% | -1.6% | 567.67 → 563.90 | 743.22 → 737.97 | -5.26 | 0.993 |
| 22 | 137.73 → 136.24 | -1.49 | 0.989 | -2.2% | -0.2% | 137.35 → 135.87 | 313.79 → 314.94 | +1.14 | 1.004 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 85.46 → 66.88 | -18.58 | 0.783 | -15.9% | -24.0% | 85.13 → 66.52 | 211.87 → 224.13 | +12.26 | 1.058 |
| 2 | 40.77 → 34.25 | -6.53 | 0.840 | +23.3% | -35.0% | 40.35 → 33.87 | 192.47 → 197.91 | +5.43 | 1.028 |
| 3 | 51.14 → 47.62 | -3.52 | 0.931 | +1.6% | -17.1% | 50.89 → 47.37 | 224.41 → 232.15 | +7.74 | 1.035 |
| 4 | 28.55 → 26.21 | -2.33 | 0.918 | +8.9% | -20.7% | 28.38 → 26.06 | 174.17 → 177.64 | +3.47 | 1.020 |
| 5 | 62.95 → 77.26 | +14.31 | 1.227 | +38.8% | -4.5% | 62.74 → 77.05 | 227.84 → 225.66 | -2.18 | 0.990 |
| 6 | 28.02 → 28.47 | +0.45 | 1.016 | +10.7% | -0.1% | 27.86 → 28.30 | 171.21 → 179.42 | +8.21 | 1.048 |
| 7 | 47.73 → 50.52 | +2.79 | 1.059 | +14.8% | -9.0% | 47.52 → 50.32 | 230.25 → 224.62 | -5.63 | 0.976 |
| 8 | 61.97 → 56.73 | -5.24 | 0.915 | +5.0% | -5.7% | 61.79 → 56.52 | 234.45 → 227.54 | -6.91 | 0.971 |
| 9 | 116.44 → 115.76 | -0.68 | 0.994 | +0.7% | -0.1% | 115.82 → 115.14 | 266.02 → 269.46 | +3.44 | 1.013 |
| 10 | 101.27 → 99.26 | -2.02 | 0.980 | +2.1% | -10.8% | 100.92 → 98.89 | 256.93 → 264.14 | +7.21 | 1.028 |
| 11 | 35.54 → 39.86 | +4.31 | 1.121 | +18.5% | -1.2% | 31.60 → 35.87 | 196.29 → 198.21 | +1.92 | 1.010 |
| 12 | 55.06 → 54.61 | -0.45 | 0.992 | +11.3% | -12.9% | 54.89 → 54.43 | 212.82 → 218.81 | +5.99 | 1.028 |
| 13 | 69.01 → 69.90 | +0.89 | 1.013 | +10.7% | -5.0% | 68.82 → 69.70 | 186.43 → 185.77 | -0.66 | 0.996 |
| 14 | 73.91 → 60.96 | -12.95 | 0.825 | -16.2% | -17.8% | 73.74 → 60.77 | 201.51 → 204.39 | +2.88 | 1.014 |
| 15 | 36.49 → 32.90 | -3.59 | 0.902 | -6.3% | -16.3% | 36.28 → 32.70 | 202.37 → 206.91 | +4.54 | 1.022 |
| 16 | 38.91 → 34.32 | -4.60 | 0.882 | +7.5% | -18.6% | 37.05 → 32.28 | 189.26 → 194.26 | +5.00 | 1.026 |
| 17 | 93.67 → 100.61 | +6.95 | 1.074 | +1.6% | +4.0% | 93.48 → 100.43 | 255.11 → 256.88 | +1.77 | 1.007 |
| 18 | 86.13 → 77.41 | -8.72 | 0.899 | +1.1% | -11.4% | 85.86 → 77.13 | 240.54 → 249.66 | +9.12 | 1.038 |
| 19 | 77.53 → 58.07 | -19.46 | 0.749 | -19.6% | -22.4% | 77.35 → 57.90 | 229.82 → 226.42 | -3.40 | 0.985 |
| 20 | 73.47 → 70.22 | -3.25 | 0.956 | +19.1% | -22.9% | 73.27 → 70.04 | 258.35 → 237.08 | -21.28 | 0.918 |
| 21 | 168.50 → 160.58 | -7.93 | 0.953 | -13.9% | +7.7% | 168.31 → 160.38 | 304.35 → 296.31 | -8.03 | 0.974 |
| 22 | 46.28 → 50.84 | +4.56 | 1.099 | +6.0% | +11.3% | 46.05 → 50.64 | 215.48 → 208.63 | -6.85 | 0.968 |

## Four-core regression check

To investigate the earlier [parallel measurements](utf8-search.md#parallel-results) separately, we repeated six no-spill queries on **0.92 → 0.93**. Here A is 0.92 and B is 0.93. We used the focused protocol above with the parallel control limits. Each wheel contributed six samples per query on the same four cores. Q8, Q11 and Q12 had timing concerns in the previous study. Q14, Q15 and Q17 had warm regressions in both parallel pairs there.

| Workers | Q | Warm A → B | Change | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Allocated MB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 8 | 60.97 → 57.44 | -5.8% | -1.7% | -8.3% | 60.76 → 57.26 | 235.14 → 224.98 | 7.62 → 7.65 |
| 4 | 11 | 42.79 → 35.20 | -17.8% | +0.5% | -29.6% | 39.01 → 31.67 | 204.70 → 194.94 | 1.94 → 1.93 |
| 4 | 12 | 60.41 → 52.35 | -13.4% | -17.9% | -4.4% | 60.23 → 52.17 | 206.64 → 215.35 | 14.65 → 14.63 |
| 4 | 14 | 70.25 → 68.62 | -2.3% | -5.0% | +0.3% | 70.05 → 68.44 | 202.49 → 203.98 | 6.83 → 6.83 |
| 4 | 15 | 36.44 → 42.19 | +15.8% | +35.3% | +9.1% | 36.23 → 42.00 | 201.06 → 198.60 | 4.11 → 4.06 |
| 4 | 17 | 102.90 → 95.17 | -7.5% | -2.0% | -19.0% | 102.71 → 95.00 | 263.20 → 250.35 | 8.55 → 9.13 |

Q15 was the only one of the six with a slower warm median in both orders. It rose 5.75 ms overall despite slightly lower allocation. Q8, Q12 and Q17 improved in both orders. Q11 and Q14 changed direction between orders. Q15 also ran faster in both orders of the newer, 0.93 → 0.94 control. The measurements leave its underlying cause open.

### Current wheels with spill disabled

We also repeated the three four-core controls of most concern for **0.93 → 0.94**. Q5 had the largest warm increase and Q17 and Q22 slowed down in both orders. As in the earlier check, each wheel contributed six fresh samples per query.

| Workers | Q | Warm A → B | Change | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Allocated MB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 5 | 53.92 → 63.91 | +18.5% | -1.0% | +43.7% | 53.69 → 63.70 | 231.81 → 225.59 | 5.23 → 5.26 |
| 4 | 17 | 95.01 → 101.32 | +6.6% | +4.9% | +8.4% | 94.83 → 101.15 | 257.11 → 255.56 | 8.56 → 8.86 |
| 4 | 22 | 47.89 → 56.14 | +17.2% | +19.4% | +15.4% | 47.65 → 55.92 | 211.53 → 213.48 | 7.16 → 7.19 |

Q17 and Q22 remained slower in both orders, by 6.6% and 17.2% overall. Q5 again changed direction between orders. The timing ranges overlapped. Warm Q17 spanned 85.1–112.0 ms on A and 92.5–114.6 ms on B. Warm Q22 spanned 35.1–59.7 ms on A and 41.1–63.2 ms on B. Both queries had zero adaptive resident groups, overflow rows and spill bytes. The profiles recorded 598,016 rows of parallel aggregation on Q17 and none on Q22 for both wheels. Treat both regressions as open. Isolate parallel scans and scheduling on additional cores before attributing them to an operator.

## Resource supervision and limits

All data tests used generated inputs, disposable storage and loopback-only networking. The [supervisor](../../scripts/ci/watch_resources.py) sampled the entire child process tree, including Python and DuckDB. The table gives peak sampled RSS and minimum available resources by condition. Sampling can miss brief peaks and adding process RSS can double-count shared pages. These local measurements cover one client at SF 0.1. Production workloads, other scale factors and concurrency remain unmeasured here.

| Condition | Peak sampled tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Focus, one worker | 570.9 | 101.6 | 465.8 |
| Focus, four workers | 575.1 | 101.7 | 465.8 |
| Earlier wheels, four workers | 575.3 | 101.0 | 465.7 |
| Current wheels, four workers | 575.3 | 100.8 | 465.7 |
| bounded | 604.7 | 100.6 | 465.8 |
| parallel | 608.1 | 100.7 | 465.8 |

## Verification

The Release build passed 2,897 native tests and the installed wheel passed 1,960 Python tests. [Generated Python cases](../../tests/aggregates/test_group_capacity.py) check nullable keys at signed extremes, intermediate decimal widening, overflow and recovery, sparse keys, input distribution changes, early disposal and resource ceilings. The [native cancellation tests](../../tests/QEngine.Tests/PartialAggregationTests.cs) verify cleanup after a spill and continued access to a previously returned Arrow batch. Ruff and mypy passed.

The installed wheel passed 42 checks with Classic Spark 3.5.8 on Java 17 and 46 with 4.3.0 on Java 21. The [upgrade and rollback check](../../docs/query-api-audit.md#upgrade-and-rollback-rehearsal) used 0.93 → 0.94 → 0.93 on CPython 3.10.20 with PyArrow 18.0.0. The negative check rejected the rolled-back binary when asked to verify it against the 0.94 artifact.

## Reproduce the comparisons

Use the [build instructions and dependencies](utf8-search.md#reproduce-the-comparisons) for Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0, PyArrow 26.0.1, pandas 3.1.1 and Polars 2.2.0. Each revision had a separate installed Release wheel and virtual environment. All carry development version 0.88.0. SHA-256 identifies the measured artifacts. Rebuilds may produce different archives.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| 0.92 | `d03ddfa2826f686a6a33afcf76d1257e0fddc825` | `4e49212656206ca7e7ed4bc6ab5424cb61b72138c9d672c6db2c985b6ee4ab3f` |
| 0.93 | `204dbeafc3da63912353ffa941cf63f5394a5bb3` | `e423c40edc373bc6c0376c8e6d202c7902d92ba1402cecc33475aecbd58166ce` |
| 0.94 | `c7f41eea958861cfb668acf2d83420258c7fc355` | `56ca668d4d16e3fdae317d15b961aae5423f0caa08e097765dbd00c110b1df08` |

The AMD Ryzen Threadripper 3970X host used CPUs 24 through 27. Select available logical CPUs on separate physical cores. The [TPC-H-derived driver](tpch.md) regenerated SF 0.1 Parquet inputs for each invocation. The lineitem file had 19 row groups and SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`. Set `PRE`, `A` and `B` to absolute interpreter paths for 0.92, 0.93 and 0.94, keeping virtualenv symlinks intact. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
echo "$out"
cpus=(24 25 26 27)
supervise_query_run() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh "$@"
}

compare_queries() {
  local name=$1 width=$2 earlier=$3 later=$4 selection=$5
  shift 5
  local affinity run py pair
  affinity=$(IFS=,; echo "${cpus[*]:0:width}")
  export DOTNET_PROCESSOR_COUNT=$width
  for run in a1 b1 b2 a2; do
    py=$earlier
    if [[ $run == b* ]]; then py=$later; fi
    supervise_query_run "$name-$run" env ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
      taskset -c "$affinity" "$py" -I tools/benchmarks/tpch.py --scale-factor 0.1 \
      --queries "$selection" --runs 3 --phase-timings --duckdb-threads "$width" \
      --execution-parallelism "$width" --parquet-parallelism "$width" "$@" \
      --output "$out/$name-$run.json" >"$out/$name-$run.log"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$name-$1.json" "$out/$name-$2.json" \
      --output "$out/$name-$1-$2.json" >/dev/null
  done
}

for width in 1 4; do
  compare_queries "focus$width" "$width" "$A" "$B" 17,18 \
    --max-memory-bytes 67108864 --max-state-rows 32768
done
for mode in bounded parallel; do
  supervise_query_run "$mode" python3 -m tools.benchmarks.run_tpch_matrix \
    --mode "$mode" --cpus "${cpus[@]}" --runs 2 --baseline "$A" \
    --candidate "$B" --output-dir "$out/$mode"
done
compare_queries recheck 4 "$PRE" "$A" 8,11,12,14,15,17 --no-spill
compare_queries repeat 4 "$A" "$B" 5,17,22 --no-spill
```
