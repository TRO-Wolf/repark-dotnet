# 0.99 bounded sort comparisons

**With a 64 MiB state limit, warm Q16 fell from 116.93 to 73.62 ms (37.0%) and Q2 from 71.68 to 66.76 ms (6.9%).** These are paired installed-wheel results on CPU 22. Both queries improved in both run orders. The full 22-query bounded total fell 4.0% on another core. Timings are local to one shared Linux host and one client.

## Two changes to comparison work

[0.98](decimal-pair-spill.md#q2-and-q16-on-a-third-core) showed repeatable bounded regressions in Q2 and Q16. These operators can sort internally with spill enabled even when no data needs to reach disk. We measured the costs and optimized two places where the existing operations did redundant work. The experiments do not establish what caused the earlier regression.

- Q16 counts distinct suppliers by brand, type and size. Many of the brand and type strings start with the same characters. The [scalar comparator](../../src/QEngine/Arrow/ArrowValues.cs) skips identical UTF-16 prefixes in bulk and compares the first differing code units if neither is a surrogate. A surrogate at that boundary invokes the original scalar comparison from the beginning. This handles shared high surrogates correctly.
- Q2 groups supply costs by part to find regional minima. The [external sorter](../../src/QEngine/Operators/Sort/StatefulExternalSort.cs) checks buffers of at least 64 rows for inversions using the same sort keys, null placement and input positions as the full sort. A single inversion sends the entire buffer through the existing stable ordering logic. A verified buffer still follows the existing page, quota and merge rules. No global input ordering is assumed.

The [profile counter](../../docs/architecture.md) `presortedRunRows` counts rows in verified buffers. Top-k survivors that pass another check count again. The bounded candidate profiles consistently recorded 16,320 such rows in Q2, 1,803 in Q11 and zero in every other query. There were none in the parallel suite.

## Focused comparisons

A and B denote the earlier and later wheels in each row. The intermediate **prefix** wheel changes only the UTF-8 comparator. Version 0.99 also checks buffer ordering. All comparisons used generated SF 0.1 inputs. The [driver](tpch.md) timed complete queries through Python row conversion. Cold actions start a worker and warm actions reuse it. Generation, profiling and verification against DuckDB are outside the timers.

Times are milliseconds. Each pair column compares warm medians within one run order. Overall changes compare pooled medians. Pair 1 uses A1 and B1 and pair 2 uses A2 and B2. In each comparison one pair ran A first and the other ran B first. The sibling columns report the largest average busy share of any logical CPU sharing a selected physical core over either invocation for that wheel. These measurements use the first eight tick counters from `/proc/stat`, excluding idle and I/O wait from busy time.

### Bounded single-core runs

We limited state to 32,768 rows and 64 MiB, with 1 GiB available for spill. CPUs 19 and 11 used four cold/warm pairs per invocation, giving eight observations per wheel and query. The other runs used five pairs per invocation, giving ten observations. Different CPU placements are kept separate.

| Wheels | CPUs | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling A | Sibling B |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.98 → prefix | 19 | 2 | 72.66 → 69.53 | -4.3% | -1.3% | -4.9% | 243.67 → 240.37 | 1.9% | 3.5% |
| 0.98 → prefix | 19 | 16 | 116.86 → 73.03 | -37.5% | -36.7% | -38.0% | 269.78 → 227.15 | 1.9% | 3.5% |
| 0.98 → prefix | 19 | 20 | 176.64 → 177.79 | +0.6% | -2.5% | +4.0% | 370.14 → 368.64 | 1.9% | 3.5% |
| 0.98 → 0.99 | 11 | 2 | 95.22 → 67.40 | -29.2% | -6.7% | -34.1% | 293.70 → 244.88 | 44.4% | 14.4% |
| 0.98 → 0.99 | 11 | 16 | 120.89 → 73.94 | -38.8% | -37.3% | -39.6% | 285.64 → 230.60 | 44.4% | 14.4% |
| 0.98 → 0.99 | 11 | 20 | 221.32 → 179.97 | -18.7% | -31.8% | -4.7% | 454.54 → 371.30 | 44.4% | 14.4% |
| 0.98 → 0.99 | 22 | 2 | 71.68 → 66.76 | -6.9% | -5.7% | -8.1% | 245.32 → 240.62 | 1.0% | 2.0% |
| 0.98 → 0.99 | 22 | 16 | 116.93 → 73.62 | -37.0% | -37.0% | -38.1% | 266.67 → 229.96 | 1.0% | 2.0% |
| 0.98 → 0.99 | 22 | 19 | 82.55 → 82.77 | +0.3% | +1.1% | +0.2% | 243.48 → 243.91 | 1.0% | 2.0% |
| 0.98 → 0.99 | 22 | 20 | 172.55 → 173.23 | +0.4% | +3.1% | +0.5% | 361.93 → 364.77 | 1.0% | 2.0% |
| 0.97 → 0.99 | 6 | 2 | 72.17 → 66.81 | -7.4% | -3.2% | -8.5% | 247.24 → 236.58 | 5.7% | 0.9% |
| 0.97 → 0.99 | 6 | 16 | 113.09 → 73.32 | -35.2% | -35.0% | -35.4% | 265.73 → 223.82 | 5.7% | 0.9% |
| prefix → 0.99 | 6 | 2 | 69.53 → 67.43 | -3.0% | -1.7% | -2.1% | 241.12 → 242.71 | 1.2% | 9.4% |
| prefix → 0.99 | 6 | 16 | 73.67 → 73.10 | -0.8% | +0.7% | -1.2% | 224.93 → 225.36 | 1.2% | 9.4% |

The prefix comparison on CPU 19 reduced Q16 warm time by 37.5% before the ordered-buffer check existed. On CPU 11, high sibling activity on the baseline coincided with large apparent changes even on Q20, which never skipped a sort. The reverse-order repeat on CPU 22 had a maximum sibling load of 2.0%. The Q20 difference there was only 0.4%. We use that repeat for the headline comparison. Q19 took slightly longer in both orders in both the matrix and the repeat.

On CPU 6 we compared the new build directly with 0.97. Both Q2 and Q16 were faster in both orders, recovering the earlier losses for this workload. Comparing the prefix build with 0.99 separately, the buffer check cut Q2 by 3.0% warm and the two orders disagreed on Q16. These paired results support separate effects for the two changes.

A separate profile after each invocation measured the following costs. Each cell compares medians of two profiles per wheel. Aggregation time excludes child operators. Allocation and GC pauses cover the entire worker action. On CPU 22 the Q16 aggregate saved 37.43 ms with nearly unchanged allocation. Q2's aggregation time fell by 10.05 ms, more than its total elapsed improvement. Profile samples are distinct from timed actions.

| Wheels | CPU | Q | Aggregate ms | Allocated MB | GC pause ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.98 → prefix | 19 | 2 | 24.36 → 22.00 | 17.09 → 17.08 | 14.58 → 14.22 |
| 0.98 → prefix | 19 | 16 | 80.60 → 42.02 | 13.20 → 13.23 | 5.65 → 5.78 |
| 0.98 → 0.99 | 11 | 2 | 28.59 → 16.84 | 17.11 → 17.08 | 17.44 → 14.16 |
| 0.98 → 0.99 | 11 | 16 | 101.74 → 43.31 | 13.23 → 13.20 | 7.29 → 6.20 |
| 0.98 → 0.99 | 22 | 2 | 23.94 → 13.89 | 17.14 → 17.08 | 12.23 → 13.63 |
| 0.98 → 0.99 | 22 | 16 | 80.28 → 42.85 | 13.23 → 13.23 | 5.69 → 5.88 |
| 0.97 → 0.99 | 6 | 2 | 21.18 → 19.30 | 17.11 → 17.11 | 12.58 → 13.82 |
| 0.97 → 0.99 | 6 | 16 | 77.97 → 43.12 | 13.23 → 13.20 | 5.90 → 5.90 |
| prefix → 0.99 | 6 | 2 | 20.52 → 15.41 | 17.11 → 17.08 | 13.43 → 14.69 |
| prefix → 0.99 | 6 | 16 | 42.81 → 43.44 | 13.23 → 13.20 | 5.84 → 5.73 |

## All 22 queries

The [matrix runner](run_tpch_matrix.py) ran A1, B1, B2, A2 in each mode, comparing 0.98 with 0.99. Each invocation used two cold/warm pairs. Bounded used CPU 25 with the limits above. Parallel used CPUs 25, 31, 21 and 23 with four workers, four Parquet readers, a 256 MiB state limit, one million state rows and spill disabled. Totals sum the 22 individual medians. The last column lists all warm slowdowns seen in both orders.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both orders |
| --- | ---: | ---: | ---: | ---: | --- |
| bounded | 3,229.14 → 3,100.81 | -4.0% | 6,961.98 → 6,816.02 | -2.1% | 19 |
| parallel | 1,559.88 → 1,544.67 | -1.0% | 5,378.49 → 5,332.98 | -0.8% | 2, 7, 8, 9, 10, 12, 15, 16, 18 |

Allocation, GC pauses and cumulative writes sum per-query profile medians. Each peak column shows the largest measured value. The worker high-water mark includes earlier activity in that process. Tracked state does not include the full runtime.

| Mode | Allocated MB | GC pause ms | Peak state MiB | Written MB | Peak live spill MB | Worker high-water MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| bounded | 672.6 → 672.6 | 315.3 → 326.1 | 19.0 → 19.0 | 35.5 → 35.5 | 7.2 → 7.7 | 186.4 → 185.3 |
| parallel | 345.8 → 345.2 | 208.7 → 205.4 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 224.2 → 253.0 |

The matrix showed a larger Q2 improvement than the quieter repeat. Q16 saved 46.45 ms here. Bounded allocation and cumulative writes were essentially unchanged. Peak live spill rose from 7.2 to 7.7 MB and parallel worker high-water rose from 224 to 253 MiB. No single suite result can distinguish unrelated host variation from the effect of these changes.

### Parallel repeats

We repeated all nine parallel slowdowns on different physical cores in B1, A1, A2, B2 order, with three pairs per invocation and six observations per wheel. These timings are separate from the suite totals.

| Wheels | CPUs | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling A | Sibling B |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.98 → 0.99 | 2,5,3,11 | 2 | 29.01 → 27.54 | -5.1% | -2.9% | -4.2% | 223.11 → 196.73 | 57.9% | 50.0% |
| 0.98 → 0.99 | 2,5,3,11 | 7 | 85.15 → 69.32 | -18.6% | -24.3% | -14.4% | 315.87 → 250.71 | 57.9% | 50.0% |
| 0.98 → 0.99 | 2,5,3,11 | 8 | 80.08 → 77.77 | -2.9% | -10.0% | +4.2% | 276.62 → 275.97 | 57.9% | 50.0% |
| 0.98 → 0.99 | 2,5,3,11 | 9 | 147.28 → 130.73 | -11.2% | -23.5% | +5.6% | 359.40 → 314.26 | 57.9% | 50.0% |
| 0.98 → 0.99 | 2,5,3,11 | 10 | 129.67 → 113.72 | -12.3% | -22.6% | -1.5% | 352.57 → 305.67 | 57.9% | 50.0% |
| 0.98 → 0.99 | 2,5,3,11 | 12 | 80.67 → 69.35 | -14.0% | -23.5% | -8.6% | 295.68 → 246.42 | 57.9% | 50.0% |
| 0.98 → 0.99 | 2,5,3,11 | 15 | 48.41 → 58.33 | +20.5% | +1.0% | +26.5% | 245.91 → 266.15 | 57.9% | 50.0% |
| 0.98 → 0.99 | 2,5,3,11 | 16 | 43.85 → 37.11 | -15.4% | -0.4% | -12.1% | 228.06 → 227.45 | 57.9% | 50.0% |
| 0.98 → 0.99 | 2,5,3,11 | 18 | 85.58 → 83.39 | -2.6% | +1.7% | -10.1% | 289.26 → 288.79 | 57.9% | 50.0% |

Q15 alone was slower in both orders again. The 20.5% pooled increase came from two very different pairs (+1.0% and +26.5%). The Q9 slowdown reversed overall, but the orders disagreed. Maximum sibling activity reached 57.9% on A and 50.0% on B. Treat the four-core differences as observations on a shared machine.

### Checking Q15 independently

Q15 computes maximum quarterly supplier revenue. To revisit its [previous slowdown](decimal-pair-spill.md#repeating-the-slowdowns), we ran the same 0.98 installation against itself, then compared 0.97 with 0.98 and 0.98 with 0.99 on the same four CPUs. Each comparison used eight cold/warm pairs per invocation, or 16 observations per wheel. These checks use the parallel settings with spill disabled.

| Wheels | CPUs | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling A | Sibling B |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.98 → 0.98 | 25,17,18,27 | 15 | 39.36 → 41.40 | +5.2% | -4.8% | +18.2% | 213.58 → 227.22 | 7.9% | 17.9% |
| 0.97 → 0.98 | 25,17,18,27 | 15 | 38.58 → 41.42 | +7.4% | +5.4% | +7.7% | 212.70 → 221.14 | 10.7% | 13.8% |
| 0.98 → 0.99 | 25,17,18,27 | 15 | 38.51 → 40.03 | +3.9% | +1.8% | +2.1% | 210.57 → 217.62 | 11.3% | 13.2% |

The 0.98 → 0.99 change was +3.9% and positive in both orders. The same installation varied by 5.2% overall but the orders disagreed. Both 0.99 profiles spent most of their exclusive time in the scan filter (23.47 and 21.68 ms, against 18.53 and 18.14 ms). This query returns one supplier, uses no external sorter here and has no string sort key.

To check the role of parallelism, we kept four CPUs, four DuckDB threads and the .NET processor count fixed and varied the execution and Parquet worker limits. Each row compares 0.98 with 0.99 using six pairs per invocation in B1, A1, A2, B2 order.

| Execution / Parquet | CPUs | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling A | Sibling B |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 / 4 | 19,24,16,21 | 15 | 41.72 → 40.04 | -4.0% | -4.0% | +2.1% | 220.93 → 216.63 | 17.1% | 11.9% |
| 4 / 1 | 19,24,16,21 | 15 | 39.70 → 42.94 | +8.2% | +22.9% | +5.3% | 206.28 → 210.99 | 5.8% | 7.9% |
| 1 / 4 | 19,24,16,21 | 15 | 42.30 → 40.63 | -3.9% | -8.2% | +8.1% | 216.28 → 217.00 | 8.7% | 5.6% |
| 1 / 1 | 19,24,16,21 | 15 | 41.01 → 39.96 | -2.6% | -5.1% | +1.1% | 213.66 → 205.50 | 24.2% | 3.0% |

With four execution workers and four Parquet readers, Q15 improved by 4.0% overall on this second placement but the two orders disagreed. Four execution workers with one Parquet reader was the only combination here that slowed in both orders (+8.2% pooled). The results do not isolate one cause. Keep Q15 open for a scan-level investigation and leave the defaults unchanged.

## Per-query timings

All times and deltas are milliseconds. First pull ends on the first warm batch or the end of an empty stream. B/A below one favors the candidate. Deltas use unrounded times.

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 267.02 → 258.96 | -8.06 | 0.970 | -5.4% | -3.1% | 266.24 → 258.44 | 427.06 → 430.28 | +3.22 | 1.008 |
| 2 | 89.43 → 66.33 | -23.10 | 0.742 | -36.7% | -8.7% | 88.77 → 65.73 | 272.45 → 244.48 | -27.96 | 0.897 |
| 3 | 100.68 → 96.98 | -3.69 | 0.963 | -1.2% | -2.6% | 100.17 → 96.51 | 276.61 → 270.75 | -5.86 | 0.979 |
| 4 | 164.35 → 161.20 | -3.15 | 0.981 | -2.7% | -1.5% | 164.00 → 160.83 | 334.84 → 325.32 | -9.53 | 0.972 |
| 5 | 107.00 → 104.09 | -2.90 | 0.973 | -1.8% | -3.9% | 106.58 → 103.68 | 280.84 → 276.47 | -4.37 | 0.984 |
| 6 | 35.34 → 34.57 | -0.77 | 0.978 | -0.0% | -3.4% | 34.96 → 34.27 | 179.10 → 177.30 | -1.79 | 0.990 |
| 7 | 90.29 → 91.57 | +1.28 | 1.014 | +6.8% | -3.2% | 89.87 → 91.06 | 261.98 → 272.17 | +10.19 | 1.039 |
| 8 | 91.70 → 91.25 | -0.45 | 0.995 | +5.3% | -8.2% | 91.30 → 90.83 | 279.33 → 277.34 | -1.99 | 0.993 |
| 9 | 370.21 → 350.61 | -19.60 | 0.947 | -4.7% | -6.2% | 369.55 → 349.93 | 546.07 → 525.96 | -20.11 | 0.963 |
| 10 | 228.03 → 221.76 | -6.26 | 0.973 | -4.4% | -1.9% | 227.52 → 221.23 | 417.54 → 406.43 | -11.10 | 0.973 |
| 11 | 42.75 → 41.39 | -1.36 | 0.968 | +0.4% | -5.5% | 39.33 → 38.20 | 211.18 → 205.73 | -5.45 | 0.974 |
| 12 | 61.14 → 62.93 | +1.79 | 1.029 | +9.5% | -3.1% | 60.60 → 62.54 | 216.98 → 222.49 | +5.51 | 1.025 |
| 13 | 237.77 → 239.39 | +1.62 | 1.007 | +5.8% | -3.5% | 237.36 → 238.95 | 377.42 → 380.52 | +3.10 | 1.008 |
| 14 | 82.01 → 85.69 | +3.68 | 1.045 | +10.5% | -1.5% | 81.62 → 85.29 | 239.32 → 244.04 | +4.72 | 1.020 |
| 15 | 51.02 → 50.88 | -0.14 | 0.997 | -2.0% | +0.1% | 50.58 → 50.42 | 221.76 → 217.50 | -4.26 | 0.981 |
| 16 | 120.44 → 73.99 | -46.45 | 0.614 | -38.9% | -34.4% | 118.33 → 72.03 | 273.82 → 232.83 | -40.99 | 0.850 |
| 17 | 162.82 → 155.37 | -7.45 | 0.954 | -8.1% | -0.3% | 162.39 → 154.96 | 328.88 → 315.02 | -13.86 | 0.958 |
| 18 | 202.64 → 201.22 | -1.42 | 0.993 | -0.9% | -1.6% | 202.16 → 200.73 | 375.76 → 382.16 | +6.40 | 1.017 |
| 19 | 82.91 → 83.28 | +0.37 | 1.004 | +1.3% | +0.4% | 82.53 → 82.88 | 248.44 → 242.50 | -5.94 | 0.976 |
| 20 | 173.94 → 170.85 | -3.09 | 0.982 | -1.1% | -2.0% | 173.60 → 170.45 | 372.88 → 365.02 | -7.87 | 0.979 |
| 21 | 325.54 → 319.54 | -6.00 | 0.982 | -2.1% | -1.0% | 325.14 → 319.16 | 494.18 → 487.77 | -6.41 | 0.987 |
| 22 | 142.12 → 138.94 | -3.17 | 0.978 | -7.1% | -0.5% | 141.70 → 138.57 | 325.55 → 313.92 | -11.62 | 0.964 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 82.59 → 79.75 | -2.84 | 0.966 | -20.8% | +23.2% | 82.31 → 79.37 | 254.96 → 256.14 | +1.19 | 1.005 |
| 2 | 27.18 → 28.10 | +0.92 | 1.034 | +16.0% | +0.5% | 26.49 → 27.51 | 195.85 → 202.05 | +6.20 | 1.032 |
| 3 | 72.83 → 71.32 | -1.51 | 0.979 | -8.3% | -1.6% | 72.43 → 70.85 | 253.77 → 254.45 | +0.68 | 1.003 |
| 4 | 47.83 → 36.32 | -11.52 | 0.759 | -28.7% | -1.8% | 47.56 → 36.14 | 198.95 → 194.85 | -4.10 | 0.979 |
| 5 | 69.30 → 59.56 | -9.74 | 0.859 | -21.0% | -1.3% | 68.89 → 59.32 | 262.88 → 248.84 | -14.04 | 0.947 |
| 6 | 41.57 → 37.33 | -4.24 | 0.898 | +14.4% | -22.8% | 41.38 → 36.97 | 193.01 → 199.21 | +6.20 | 1.032 |
| 7 | 64.67 → 64.73 | +0.06 | 1.001 | +2.8% | +8.7% | 64.36 → 64.44 | 246.88 → 252.61 | +5.73 | 1.023 |
| 8 | 69.08 → 76.68 | +7.61 | 1.110 | +4.1% | +19.8% | 68.79 → 76.37 | 263.95 → 252.07 | -11.88 | 0.955 |
| 9 | 123.69 → 142.20 | +18.50 | 1.150 | +26.6% | +5.0% | 123.03 → 141.47 | 303.10 → 299.50 | -3.59 | 0.988 |
| 10 | 97.02 → 103.26 | +6.23 | 1.064 | +6.5% | +5.2% | 96.70 → 102.83 | 281.63 → 282.19 | +0.56 | 1.002 |
| 11 | 36.06 → 33.52 | -2.54 | 0.930 | -15.9% | +4.3% | 32.97 → 30.33 | 205.78 → 214.28 | +8.50 | 1.041 |
| 12 | 67.71 → 72.86 | +5.16 | 1.076 | +13.3% | +6.6% | 67.54 → 72.57 | 245.77 → 248.16 | +2.39 | 1.010 |
| 13 | 74.23 → 73.94 | -0.29 | 0.996 | +8.4% | -6.5% | 74.03 → 73.62 | 209.07 → 211.17 | +2.10 | 1.010 |
| 14 | 51.94 → 48.42 | -3.52 | 0.932 | -6.1% | -3.1% | 51.65 → 48.18 | 217.29 → 209.60 | -7.69 | 0.965 |
| 15 | 43.44 → 44.75 | +1.31 | 1.030 | +2.1% | +5.8% | 43.25 → 44.41 | 233.98 → 217.72 | -16.26 | 0.930 |
| 16 | 34.75 → 35.99 | +1.23 | 1.036 | +1.1% | +1.4% | 33.31 → 34.06 | 204.69 → 204.07 | -0.63 | 0.997 |
| 17 | 120.44 → 114.97 | -5.47 | 0.955 | -0.4% | -5.7% | 120.22 → 114.81 | 295.79 → 285.11 | -10.68 | 0.964 |
| 18 | 75.62 → 78.24 | +2.62 | 1.035 | +8.1% | +1.0% | 75.39 → 77.87 | 260.49 → 269.39 | +8.90 | 1.034 |
| 19 | 75.76 → 72.15 | -3.60 | 0.952 | -6.1% | +3.9% | 75.47 → 71.94 | 251.56 → 246.60 | -4.95 | 0.980 |
| 20 | 73.94 → 72.45 | -1.49 | 0.980 | +6.7% | -10.5% | 73.65 → 72.24 | 273.22 → 257.73 | -15.49 | 0.943 |
| 21 | 165.68 → 160.05 | -5.63 | 0.966 | -8.2% | -3.0% | 165.30 → 159.68 | 311.78 → 319.29 | +7.51 | 1.024 |
| 22 | 44.55 → 38.09 | -6.46 | 0.855 | -19.4% | -15.0% | 44.29 → 37.81 | 214.09 → 207.96 | -6.13 | 0.971 |

## Verification and resources

- The Release build passed 2,940 .NET tests including 916 Iceberg cases. [String comparison tests](../../tests/QEngine.Tests/Utf8ComparisonTests.cs) use UTF-8 bytes as an independent oracle, including supplementary characters, malformed surrogate sequences and embedded zeros. [External sort tests](../../tests/QEngine.Tests/SpillSortTests.cs) exercise threshold boundaries, multiple runs and top-k reuse.
- The installed candidate passed 2,018 Python tests. [Spill tests](../../tests/aggregates/test_presorted_runs.py) cover mixed directions, nulls, equal keys spanning runs, and inversions at a batch boundary or on the last row. Ruff, formatting, mypy and both Spark profile type checks passed.
- Spark Classic 3.5.8 with Java 17 passed 42 cases with nine deprecation warnings. Spark Classic 4.3.0 with Java 21 passed 46 cases. A minimal CPython 3.10.20 and PyArrow 18.0.0 install passed the 0.98 → 0.99 → 0.98 sequence. After rollback the check correctly rejected a request for the newer host.

The two matrices and focused comparisons covered 60 reports, 296 query results and 1,816 timed actions. The [comparison tool](compare-tpch.md) checked input identity, SQL, settings and answer digests. Each query profile released its tracked state and spill reservations. The [offline launcher](../../scripts/iceberg/offline.sh) isolated data tests to loopback with generated inputs or local fixtures. No production tables were accessed. The [supervisor](../../scripts/ci/watch_resources.py) required 16 GiB of available RAM and 20 GiB of free disk on both the checkout and temporary volumes. Process-tree RSS includes Python, generation, the reference engine and the worker. It can count shared pages more than once.

| Invocation group | Peak sampled tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| prefixsql | 569.0 | 99.7 | 448.4 |
| orderedfocus | 568.9 | 97.6 | 448.0 |
| again99 | 569.6 | 100.5 | 446.9 |
| par99 | 569.6 | 101.1 | 446.6 |
| same15 | 574.2 | 101.1 | 446.7 |
| prior15 | 573.9 | 101.8 | 446.7 |
| next15 | 574.2 | 101.7 | 446.7 |
| prior99 | 569.3 | 102.3 | 446.7 |
| check99 | 562.0 | 102.7 | 446.7 |
| mix44 | 573.0 | 102.7 | 446.7 |
| mix41 | 573.7 | 102.4 | 446.6 |
| mix14 | 573.7 | 102.5 | 446.6 |
| mix11 | 574.1 | 102.6 | 446.6 |
| bounded | 590.2 | 94.9 | 447.8 |
| parallel | 606.2 | 95.7 | 447.6 |

## Next target

Q9 remains the longest bounded query. Compare selective indexed join replay against its current path, including dense probes where additional key collection could cost more than it saves. Track duplicate order, nulls, peak memory, bytes reread and fallback as well as elapsed time. The [earlier coverage check](decimal-pair-spill.md#next-target) found that 85.5% of the two build inputs had no matching probe on this dataset.

## Reproduce the comparisons

Follow the [wheel build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0, PyArrow 26.0.1. Install each Release wheel in a separate virtual environment. These development wheels all carry package version 0.88.0. The hashes identify the archives used here. Rebuilding can change an archive hash.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| 0.97 | `645e7798d910d01d2de952ee47cf1fe63538bd95` | `b0b12c4c62b8601fc8f5fd6503b91222e46eb4f01d62f916538026afab8b2553` |
| 0.98 | `1c5f3787e3c7a292ef344f8620cfae5fe39adc61` | `3846566720d968ad2288ebd2926a2f9f5a03c9b79220e4c710182260fc02508a` |
| prefix | `78de99d361962ac77ce260d13698716bfb392c76` | `9c9cab7d72908dabd94f914a84d2ca8174b7ffe77ba3340d6fd1ff73b2067814` |
| 0.99 | `371afdb2828e7f81ef8edbaba1eab8cdec1df984` | `06ed6be20d050dd9dde71adca19920c8c5adca2d7cf8b62a57eee585bced581c` |

The [TPC-H-derived driver](tpch.md) regenerated inputs on every invocation. At SF 0.1 lineitem had 600,572 rows in 19 row groups with SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`.

Results cover one local client on an AMD Ryzen Threadripper 3970X. They do not establish performance on production data, larger scale factors or concurrent workloads.

Set `PRE`, `A`, `PREFIX` and `B` to absolute Python executable paths in the four environments in table order. Use the same checkout of the 0.99 driver for each installation. Keep interpreter symlinks intact. Put the .NET runtime on PATH and export `DOTNET_ROOT` if it is installed outside the default search paths. Choose available logical CPUs on separate physical cores. Keep the raw reports private. The script records CPU counters for the focused comparisons. Use `/sys/devices/system/cpu/cpuN/topology/thread_siblings_list` to identify the other logical CPU on a core. For each such CPU, divide the change in busy ticks by the change in total ticks.

```bash
set -eu
out=$(mktemp -d)
echo "$out"
cpus=(25 31 21 23)
scale=0.1
dotnet_root=$(dirname "$(readlink -f "$(command -v dotnet)")")
supervise_query_run() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="${DOTNET_ROOT:-$dotnet_root}" "$@"
}

record_cpu_ticks() {
  # Per logical CPU, print total and busy ticks without double counting guest time.
  awk '/^cpu[0-9]+ / {total=$2+$3+$4+$5+$6+$7+$8+$9; print $1,total,total-$5-$6}' /proc/stat
}

run_queries() {
  local id=$1 py=$2 affinity=$3 width=$4
  shift 4
  export DOTNET_PROCESSOR_COUNT=$width
  record_cpu_ticks >"$out/$id.start"
  supervise_query_run "$id" env ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
    taskset -c "$affinity" "$py" -I tools/benchmarks/tpch.py --scale-factor "${scale:-0.1}" \
    --phase-timings --duckdb-threads "$width" "$@" \
    --output "$out/$id.json" >"$out/$id.log"
  record_cpu_ticks >"$out/$id.end"
}

compare_queries() {
  local name=$1 earlier=$2 later=$3
  shift 3
  local run py pair
  local order=(a1 b1 b2 a2)
  case "$name" in
    prefixsql|again99|par99|next15|check99|mix*) order=(b1 a1 a2 b2) ;;
  esac
  for run in "${order[@]}"; do
    py=$earlier
    if [[ $run == b* ]]; then py=$later; fi
    run_queries "$name-$run" "$py" "$@"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$name-$1.json" "$out/$name-$2.json" \
      --output "$out/$name-$1-$2.json" >/dev/null
  done
}

limits=(--max-memory-bytes 67108864 --max-state-rows 32768)
one_worker=(--execution-parallelism 1 --parquet-parallelism 1)
four_workers=(--execution-parallelism 4 --parquet-parallelism 4)

compare_queries prefixsql "$A" "$PREFIX" 19 1 --queries 2,16,20 --runs 4 "${one_worker[@]}" "${limits[@]}"
compare_queries orderedfocus "$A" "$B" 11 1 --queries 2,16,20 --runs 4 "${one_worker[@]}" "${limits[@]}"
for mode in bounded parallel; do
  supervise_query_run "$mode" python3 -m tools.benchmarks.run_tpch_matrix \
    --mode "$mode" --cpus "${cpus[@]}" --runs 2 --baseline "$A" \
    --candidate "$B" --output-dir "$out/$mode"
done
compare_queries again99 "$A" "$B" 22 1 --queries 2,16,19,20 --runs 5 "${one_worker[@]}" "${limits[@]}"
compare_queries par99 "$A" "$B" 2,5,3,11 4 --queries 2,7,8,9,10,12,15,16,18 \
  --runs 3 --no-spill "${four_workers[@]}"

supplier=(25,17,18,27 4 --queries 15 --runs 8 --no-spill "${four_workers[@]}")
compare_queries same15 "$A" "$A" "${supplier[@]}"
compare_queries prior15 "$PRE" "$A" "${supplier[@]}"
compare_queries next15 "$A" "$B" "${supplier[@]}"

grouping=(6 1 --queries 2,16 --runs 5 "${one_worker[@]}" "${limits[@]}")
compare_queries prior99 "$PRE" "$B" "${grouping[@]}"
compare_queries check99 "$PREFIX" "$B" "${grouping[@]}"

for layout in 44 41 14 11; do
  compare_queries "mix$layout" "$A" "$B" 19,24,16,21 4 --queries 15 --runs 6 --no-spill \
    --execution-parallelism "${layout:0:1}" --parquet-parallelism "${layout:1:1}"
done
```
