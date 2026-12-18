# 0.98 decimal sums by two integer keys

**With 64 MiB of tracked state and 32,768 state rows, Q20 warm time fell from 410 to 170 ms on one core and from 570 to 215 ms on four.** Worker allocation fell by 60.5% on one core. The eight-way merge on a larger input reserved more tracked memory, rising from 14.70 to 18.60 MiB. Its worker high-water mark fell from 146 to 134 MiB.

## What changed

The [0.97 study](clustered-pair-replay.md#next-target) identified Q20 as the largest remaining bounded query. It sums shipped quantities by part and supplier, then joins the result to other tables. The previous ordered sort copied three values into an object array for each overflow row. It repeated that work during merges.

The new [C# reducer](../../src/QEngine/Operators/Aggregates/DecimalPairRuns.cs) sorts integer keys and signed 192-bit decimal totals in a typed array. It combines equal keys in each buffer. Compact spill runs store a single signed 64-bit coefficient per group if all sums fit. [Wider runs](../../src/QEngine/Operators/Aggregates/DecimalPairPages.cs) use three limbs so even a subtotal larger than the final decimal type can cancel later. A merge combines all matching subtotals before the output precision check. The [aggregation guide](../../docs/adaptive-aggregation.md#spilling-a-decimal-sum-by-two-integer-keys) describes admission, fallback and profile counters.

The SQL and Python interfaces are unchanged. The controls include Q21, which exercises the distinct-count and join spill paths, and a four-core suite with spill disabled.

## Q20 and Q21

A is 0.97 and B is 0.98. Scale factor (SF) 0.1 used A1, B1, B2, A2 order, three cold/warm pairs per invocation and six samples per wheel. The SF 0.25 comparison used B1, A1, A2, B2 on a different core with two pairs per invocation and four samples per wheel. All three comparisons had a 1 GiB spill allowance. CPU affinity, .NET processor count, execution workers, Parquet readers and DuckDB threads matched the indicated core count.

Times are milliseconds. Cold starts a worker, while warm uses a running worker. Timings include draining the result into Python rows. Input generation, answer checks and profiling are outside the timers. Each warm change uses the pooled medians. Pair 1 and Pair 2 compare medians separately within each order. The last two columns give the highest average busy percentage on any sibling logical CPU in either invocation of that wheel.

| SF / cores | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling A | Sibling B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.1 / 1 | 20 | 410.34 → 170.30 | -58.5% | -58.1% | -59.3% | 590.76 → 356.43 | 1.3% | 3.1% |
| 0.1 / 1 | 21 | 323.22 → 324.51 | +0.4% | +0.2% | +0.2% | 486.60 → 489.70 | 1.3% | 3.1% |
| 0.1 / 4 | 20 | 569.97 → 215.08 | -62.3% | -62.7% | -61.8% | 621.35 → 377.07 | 8.6% | 10.2% |
| 0.1 / 4 | 21 | 434.99 → 413.67 | -4.9% | -4.0% | +1.1% | 502.74 → 503.77 | 8.6% | 10.2% |
| 0.25 / 1 | 20 | 1,133.02 → 378.58 | -66.6% | -66.6% | -66.8% | 1,329.43 → 564.81 | 1.1% | 0.8% |

Q20 improved in all six pairs. The single-core time remained lower than the four-core time. Q21 was nearly unchanged on one core and the four-core orders disagreed. The larger Q20 comparison reduced warm time by 66.6%.

### Isolating the filtered sum

The [focused benchmark](decimal_pair_sum.py) reads the same SF 0.1 lineitem file on one core, filters ship dates to 1994 and groups by part and supplier. It omits the joins. Each timer starts with a bound DataFrame and ends when Python receives the Arrow table. We compare every group with DuckDB after stopping the timer. Each invocation warms the worker once and then measures five actions in the same session. The pooled warm median covers ten measurements per wheel in A1, B1, B2, A2 order.

| Warm A → B | Change | Pair 1 | Pair 2 | Sibling A | Sibling B |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 318.00 → 92.97 | -70.8% | -70.7% | -70.2% | 0.1% | 1.5% |

The filtered sum saved 225 ms warm. All 54,539 part and supplier pairs matched DuckDB exactly on each action. Both wheels produced the same verified totals (SHA-256 `c99d9866b744a9a72b4e47fff4aff02abb5dd34b3db85728b84401befe826a8d`). The allocation and spill figures below fell by 65.29 MB and 3.03 MB respectively. This comparison measures an independent query returning all groups to Python, so its timing cannot be subtracted directly from Q20.

### How much work changed

Each profile is a separate action. The table shows medians over two profiles per wheel. The first two columns of measurements are the new `orderedPairDecimalRows` and `pairDecimalCombinedRows` counters. Baseline zeros indicate the absence of this path. The last three columns cover the scan pipeline with the greatest exclusive time on each Q20 profile. Its allocation measurement covers the driving thread.

| SF / cores | Typed rows | Combined in initial buffers | Output batches | Exclusive ms | Exclusive MB |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.1 / 1 | 0 → 87,688 | 0 → 14,760 | 32 → 8 | 292.05 → 68.53 | 85.50 → 20.29 |
| 0.1 / 4 | 0 → 87,688 | 0 → 14,760 | 32 → 8 | 339.35 → 106.17 | 85.50 → 20.30 |
| 0.25 / 1 | 0 → 223,984 | 0 → 16,018 | 78 → 18 | 922.81 → 188.47 | 280.06 → 41.71 |

Both wheels admitted 2,048 resident groups at SF 0.1. Of the 87,688 remaining rows the new path combined 14,760 within the initial buffers. That left 72,928 partial groups for the merge. The larger input sent 223,984 rows through the typed reducer. The combined-row count excludes duplicates eliminated during merges.

The following tables cover the entire Q20 action or the isolated sum. Allocation and GC statistics include all worker threads. Run counts and bytes written include all operators. Peak columns show the largest measurement across profiles. Tracked state measures reservations. The worker process high-water mark includes the runtime and earlier activity.

| SF / cores or workload | Allocated MB | Runs | Written bytes | Peak spill MiB | Peak state MiB | Worker high-water MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.1 / 1 | 108.03 → 42.65 | 20 → 19 | 6,581,744 → 3,532,664 | 4.32 → 3.29 | 14.70 → 14.84 | 136.1 → 129.7 |
| 0.1 / 4 | 108.09 → 42.82 | 20 → 19 | 6,581,856 → 3,532,528 | 4.32 → 3.29 | 14.70 → 14.84 | 186.4 → 185.1 |
| 0.25 / 1 | 323.78 → 84.62 | 30 → 24 | 26,075,920 → 9,428,072 | 11.06 → 8.89 | 14.70 → 18.60 | 146.3 → 134.0 |
| Filtered SUM | 88.85 → 23.56 | 4 → 3 | 4,785,536 → 1,753,752 | 3.76 → 1.67 | 6.80 → 4.28 | 132.7 → 123.0 |

At SF 0.1 on one core, cumulative writes fell by 46.3%. At SF 0.25 they fell by 63.8%. The new merge can keep up to eight input pages live at once. This trades higher peak reservations for fewer passes over spilled data. The larger-input comparison stayed within the same limits.

| SF / cores or workload | GC pause ms | Gen 0 | Gen 1 | Gen 2 |
| --- | ---: | ---: | ---: | ---: |
| 0.1 / 1 | 52.78 → 24.54 | 17.5 → 8.0 | 11.0 → 7.0 | 8.0 → 5.0 |
| 0.1 / 4 | 60.16 → 24.36 | 17.0 → 8.5 | 11.5 → 8.0 | 9.0 → 7.0 |
| 0.25 / 1 | 110.66 → 39.33 | 50.0 → 22.0 | 34.0 → 20.0 | 28.5 → 18.0 |
| Filtered SUM | 28.23 → 5.21 | 14.0 → 5.5 | 10.5 → 5.0 | 8.5 → 5.0 |

## All 22 queries

We ran the [matrix](run_tpch_matrix.py) in A1, B1, B2, A2 order with one local client. Two cold/warm pairs per invocation give four observations per wheel and query. DuckDB supplied reference answers for every query at SF 0.1. The [comparison tool](compare-tpch.md) also checked input identity, SQL, settings and answer digests across wheels.

- Bounded uses the one-core limits from the focused comparison.
- Parallel uses four cores and four workers, 256 MiB of tracked memory and one million state rows with spill disabled. This configuration cannot use the new spill reducer.

Totals sum the 22 per-query medians in milliseconds. The last column lists all warm slowdowns observed in both orders.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both orders |
| --- | ---: | ---: | ---: | ---: | --- |
| bounded | 3,388.90 → 3,151.12 | -7.0% | 7,009.21 → 6,792.27 | -3.1% | 2, 4, 13, 16, 19, 21 |
| parallel | 1,696.09 → 1,665.54 | -1.8% | 5,357.39 → 5,344.64 | -0.2% | 3, 8, 11, 15, 19 |

Allocation, GC pauses and cumulative writes sum per-query profile medians. Peak columns show the largest individual measurement across profiles. All tracked memory and disk reservations returned to zero.

| Mode | Allocated MB | GC pause ms | Peak state MiB | Written MB | Peak live spill MB | Worker high-water MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| bounded | 738.0 → 672.6 | 340.5 → 301.1 | 19.0 → 19.0 | 38.6 → 35.5 | 7.4 → 7.2 | 181.9 → 181.3 |
| parallel | 345.5 → 345.2 | 208.0 → 204.8 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 226.8 → 234.7 |

Only Q20 used the new reducer. It saved 244.43 ms warm and accounted for almost the entire drop in allocation. The net saving was 237.78 ms. The other 21 queries together took about 6.65 ms longer. Q16 had the largest bounded warm increase (+4.96 ms), followed by Q21 (+4.09 ms).

With spill disabled the warm total fell 1.8%, including a 22.88 ms drop in Q10. Cold time changed by just 0.2%. The new code did not process any of those rows. A four-sample median on a shared host can vary appreciably, especially for parallel scans and joins.

### Repeating the slowdowns

We repeated all queries that got slower in both warm orders plus Q10, the largest parallel improvement. Each repeat used different physical cores from the original matrix, B1, A1, A2, B2 order and three cold/warm pairs per invocation. These six samples per wheel and query are separate from the suite totals.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling A | Sibling B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Bounded | 2 | 70.14 → 72.50 | +3.4% | +5.8% | +1.3% | 240.16 → 239.78 | 2.2% | 1.8% |
| Bounded | 4 | 163.37 → 162.20 | -0.7% | -2.9% | +1.7% | 323.69 → 328.59 | 2.2% | 1.8% |
| Bounded | 13 | 233.14 → 235.41 | +1.0% | +0.4% | +0.7% | 364.18 → 373.72 | 2.2% | 1.8% |
| Bounded | 16 | 112.30 → 117.48 | +4.6% | +2.0% | +5.0% | 261.59 → 268.21 | 2.2% | 1.8% |
| Bounded | 19 | 82.82 → 82.56 | -0.3% | +0.1% | -1.0% | 241.60 → 244.64 | 2.2% | 1.8% |
| Bounded | 21 | 324.57 → 325.76 | +0.4% | +0.4% | +0.4% | 485.60 → 491.78 | 2.2% | 1.8% |
| Parallel | 3 | 71.67 → 66.34 | -7.4% | -15.4% | +13.9% | 250.38 → 242.68 | 6.7% | 5.4% |
| Parallel | 8 | 69.57 → 77.70 | +11.7% | -13.4% | +14.5% | 259.07 → 253.56 | 6.7% | 5.4% |
| Parallel | 10 | 102.59 → 106.15 | +3.5% | +27.5% | -1.5% | 273.39 → 280.29 | 6.7% | 5.4% |
| Parallel | 11 | 33.95 → 33.97 | +0.1% | -0.0% | +0.1% | 208.89 → 207.04 | 6.7% | 5.4% |
| Parallel | 15 | 40.12 → 44.57 | +11.1% | +9.4% | +15.9% | 219.50 → 219.98 | 6.7% | 5.4% |
| Parallel | 19 | 86.44 → 89.52 | +3.6% | -12.7% | +9.8% | 254.98 → 252.74 | 6.7% | 5.4% |

On the second core, bounded Q2, Q13, Q16 and Q21 were slower in both orders. Q13 improved slightly in another repeat on CPU 10 below. Q21 added 1.19 ms here. Q4 and Q19 changed direction.

Parallel Q15 was slower in both orders again, with an 11.1% increase on the repeat compared with 1.1% in the matrix. Q8 also rose by 11.7% overall but the two orders disagreed. Q10’s large initial improvement did not recur. Keep Q15 on the watch list for future four-core comparisons. The no-spill results show substantial variation between CPU placements.

### Q2 and Q16 on a third core

Neither query spilled or used the new reducer. We tested the 0.97 wheel against itself on CPU 5 in A1, B1, B2, A2 order, then compared 0.97 to 0.98 in B1, A1, A2, B2 order. Both comparisons used the bounded limits with five cold/warm pairs per invocation.

| Wheels | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling A | Sibling B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.97 → 0.97 | 2 | 70.40 → 70.22 | -0.3% | -0.9% | +2.1% | 239.94 → 240.77 | 3.4% | 0.5% |
| 0.97 → 0.97 | 16 | 112.89 → 113.01 | +0.1% | -0.7% | +0.4% | 262.31 → 259.49 | 3.4% | 0.5% |
| 0.97 → 0.98 | 2 | 70.11 → 72.83 | +3.9% | +3.2% | +4.5% | 243.69 → 248.45 | 0.7% | 1.6% |
| 0.97 → 0.98 | 16 | 111.60 → 116.82 | +4.7% | +3.7% | +4.8% | 263.38 → 267.90 | 0.7% | 1.6% |

Both Q2 and Q16 were slower in all six paired comparisons across three cores. The third-core changes of +3.9% and +4.7% exceed the same-wheel differences of −0.3% and +0.1%. Treat both as open regressions.

For Q16 the third-core profiles showed 76.87 → 82.20 ms of exclusive aggregation time, 13.20 MB allocated by each worker and 5.71 → 5.67 ms of GC pauses. Aggregation also took longer on the other two cores. For Q2 the aggregation time moved in different directions across the three comparisons. These measurements do not identify a cause. Isolate the supplier distinct count in Q16 and the minimum-cost grouping in Q2 before drawing conclusions about other aggregation shapes.

## Revisiting Q13, Q17 and Q18

The [previous study](clustered-pair-replay.md#checking-activity-on-sibling-logical-cpus) saw very different loads on the other logical CPU sharing a physical core. We repeated Q13 on CPU 10 with bounded state and Q17 and Q18 on CPUs 1, 7, 10 and 16 without spill. Each row pools ten cold and ten warm observations per wheel. Same-wheel and historical comparisons ran in A1, B1, B2, A2 order. The new comparison ran in reverse wheel order, B1, A1, A2, B2.

| Wheels | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling A | Sibling B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.97 → 0.97 | 13 | 234.44 → 233.74 | -0.3% | +0.2% | +0.3% | 367.31 → 363.69 | 1.4% | 0.4% |
| 0.96 → 0.97 | 13 | 235.56 → 233.46 | -0.9% | -0.4% | -0.9% | 368.26 → 368.36 | 7.6% | 1.3% |
| 0.97 → 0.98 | 13 | 234.37 → 233.59 | -0.3% | -0.7% | -0.3% | 371.68 → 365.96 | 1.7% | 1.6% |
| 0.97 → 0.97 | 17 | 135.77 → 132.07 | -2.7% | -1.9% | +0.9% | 295.61 → 305.89 | 24.5% | 8.0% |
| 0.97 → 0.97 | 18 | 82.21 → 79.94 | -2.8% | -5.5% | +3.1% | 271.41 → 267.32 | 24.5% | 8.0% |
| 0.96 → 0.97 | 17 | 132.50 → 132.55 | +0.0% | +4.4% | -3.7% | 303.80 → 295.17 | 14.3% | 9.6% |
| 0.96 → 0.97 | 18 | 81.43 → 79.71 | -2.1% | +4.4% | -6.7% | 267.31 → 261.54 | 14.3% | 9.6% |
| 0.97 → 0.98 | 17 | 131.32 → 136.59 | +4.0% | -3.8% | +3.2% | 299.61 → 307.12 | 9.2% | 13.5% |
| 0.97 → 0.98 | 18 | 81.78 → 81.75 | -0.0% | +10.4% | -9.1% | 262.08 → 266.99 | 9.2% | 13.5% |

The earlier Q13 slowdown did not recur in the historical comparison. Both warm pairs improved slightly. Q17 and Q18 went in opposite directions across the two orders, even in the same-wheel comparison. For 0.98, Q17 took 4.0% longer by pooled median but improved in one order. Q18 was within 0.1% overall despite changes of +10.4% and −9.1% in the individual orders. These runs leave the parallel results unresolved.

Sibling load uses the change in the first eight tick counts for each sibling in `/proc/stat`, excluding idle and I/O wait from busy ticks. The tables show the maximum average busy share across the siblings and both invocations per wheel. Affinity selects CPUs on a shared machine. It does not isolate them or measure all sources of interference.

## Next target

Q9 is now the slowest bounded query at 361.16 ms, followed by Q21 at 325.93 ms. The two Q9 profiles spent 295.85 and 287.42 ms exclusively in the join chain. That operator allocated 73.71 and 73.42 MB on its driving thread. The two indexed joins together processed 230,000 build rows and 64,320 probe rows. Each qualifying line item probed both joins.

A separate DuckDB check on files with the same input hashes found that the 32,160 qualifying line items matched **29,020 of 150,000 orders and 4,299 of 80,000 part and supplier pairs**. That leaves 85.5% of the combined build rows with no match. It is an upper bound on the index entries we could avoid for this dataset. Reading the build rows and finding the needed keys still cost time.

To check coverage, run the following diagnostic in DuckDB with the generated SF 0.1 tables.

```sql
WITH probes AS (
    SELECT DISTINCT l_orderkey, l_partkey, l_suppkey
    FROM lineitem JOIN part ON l_partkey = p_partkey
    WHERE p_name LIKE '%green%'
)
SELECT
    (SELECT count(*) FROM orders SEMI JOIN probes ON o_orderkey = l_orderkey) AS matching_orders,
    (SELECT count(*) FROM partsupp SEMI JOIN probes
     ON ps_partkey = l_partkey AND ps_suppkey = l_suppkey) AS matching_pairs
```

Measure whether filtering the build rows by observed probe keys can reduce the cost of [indexed payload replay](../../src/QEngine/Operators/Joins/IndexedJoinReplay.cs). Compare against the current path with both selective and dense probes. Account for the extra key set and any replay under the same memory and spill limits. Check duplicate match order, null keys, timestamps, skew and fallback before enabling an optimization.

## Per-query timings

Times and deltas are milliseconds. First pull measures warm time to the first batch or end of an empty stream. Ratios below one favor B. Percentages and deltas use unrounded medians.

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 260.18 → 255.29 | -4.90 | 0.981 | -4.6% | +0.1% | 259.63 → 254.78 | 428.57 → 417.53 | -11.03 | 0.974 |
| 2 | 70.08 → 72.02 | +1.94 | 1.028 | +2.3% | +3.5% | 69.52 → 71.47 | 237.84 → 245.58 | +7.73 | 1.033 |
| 3 | 94.45 → 92.10 | -2.35 | 0.975 | -5.6% | +4.4% | 93.28 → 91.63 | 264.20 → 270.63 | +6.42 | 1.024 |
| 4 | 160.12 → 163.34 | +3.22 | 1.020 | +0.7% | +2.0% | 159.77 → 163.00 | 319.32 → 325.71 | +6.39 | 1.020 |
| 5 | 105.21 → 104.86 | -0.35 | 0.997 | -2.3% | +1.6% | 104.81 → 104.46 | 276.07 → 273.58 | -2.49 | 0.991 |
| 6 | 35.31 → 35.03 | -0.28 | 0.992 | -1.6% | -11.1% | 34.92 → 34.67 | 186.05 → 174.52 | -11.53 | 0.938 |
| 7 | 87.62 → 87.72 | +0.10 | 1.001 | -5.1% | +5.6% | 87.20 → 87.28 | 269.67 → 259.58 | -10.10 | 0.963 |
| 8 | 91.59 → 89.57 | -2.02 | 0.978 | -1.9% | -1.6% | 91.19 → 89.12 | 271.61 → 273.72 | +2.11 | 1.008 |
| 9 | 361.55 → 361.16 | -0.39 | 0.999 | +0.4% | -0.9% | 360.90 → 360.50 | 534.75 → 539.79 | +5.04 | 1.009 |
| 10 | 226.02 → 226.18 | +0.16 | 1.001 | -3.6% | +2.7% | 225.49 → 225.65 | 397.52 → 406.73 | +9.21 | 1.023 |
| 11 | 41.87 → 41.74 | -0.13 | 0.997 | -1.0% | +1.6% | 38.50 → 38.44 | 198.33 → 203.47 | +5.13 | 1.026 |
| 12 | 60.30 → 60.20 | -0.10 | 0.998 | +0.7% | -1.0% | 59.94 → 59.82 | 213.33 → 213.56 | +0.23 | 1.001 |
| 13 | 235.28 → 237.88 | +2.60 | 1.011 | +0.8% | +0.7% | 234.88 → 237.46 | 365.65 → 371.65 | +6.00 | 1.016 |
| 14 | 80.95 → 80.70 | -0.25 | 0.997 | -0.9% | +0.8% | 80.54 → 80.31 | 226.09 → 233.31 | +7.22 | 1.032 |
| 15 | 50.44 → 50.75 | +0.31 | 1.006 | +2.3% | -1.9% | 50.01 → 50.33 | 215.51 → 214.45 | -1.05 | 0.995 |
| 16 | 112.06 → 117.02 | +4.96 | 1.044 | +4.0% | +5.3% | 109.99 → 115.09 | 264.67 → 267.40 | +2.73 | 1.010 |
| 17 | 160.24 → 160.95 | +0.71 | 1.004 | -0.8% | +2.5% | 159.75 → 160.52 | 316.84 → 316.01 | -0.84 | 0.997 |
| 18 | 199.01 → 198.16 | -0.84 | 0.996 | +0.6% | -1.9% | 198.53 → 197.69 | 374.11 → 370.75 | -3.35 | 0.991 |
| 19 | 82.91 → 83.01 | +0.11 | 1.001 | +0.1% | +2.4% | 82.51 → 82.60 | 244.58 → 243.58 | -1.00 | 0.996 |
| 20 | 414.07 → 169.63 | -244.43 | 0.410 | -59.1% | -58.6% | 413.31 → 169.29 | 595.82 → 362.74 | -233.08 | 0.609 |
| 21 | 321.85 → 325.93 | +4.09 | 1.013 | +1.6% | +0.5% | 321.43 → 325.52 | 494.57 → 497.53 | +2.96 | 1.006 |
| 22 | 137.82 → 137.89 | +0.07 | 1.001 | +9.0% | -0.9% | 137.44 → 137.52 | 314.11 → 310.46 | -3.65 | 0.988 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 101.40 → 106.49 | +5.08 | 1.050 | -7.0% | +11.4% | 100.92 → 105.89 | 254.68 → 261.00 | +6.32 | 1.025 |
| 2 | 27.31 → 28.49 | +1.18 | 1.043 | -0.5% | +5.8% | 26.79 → 28.07 | 194.17 → 198.28 | +4.12 | 1.021 |
| 3 | 73.35 → 75.43 | +2.08 | 1.028 | +8.2% | +10.4% | 72.94 → 75.10 | 253.38 → 248.35 | -5.03 | 0.980 |
| 4 | 39.56 → 41.03 | +1.47 | 1.037 | +5.4% | -4.4% | 39.21 → 40.79 | 204.40 → 197.97 | -6.43 | 0.969 |
| 5 | 75.28 → 70.09 | -5.19 | 0.931 | -6.9% | -9.0% | 74.96 → 69.81 | 262.36 → 244.80 | -17.57 | 0.933 |
| 6 | 47.09 → 44.51 | -2.59 | 0.945 | -7.6% | -1.2% | 46.85 → 43.65 | 198.45 → 193.71 | -4.73 | 0.976 |
| 7 | 74.13 → 74.17 | +0.04 | 1.001 | +1.4% | -5.0% | 73.66 → 73.76 | 250.14 → 256.93 | +6.79 | 1.027 |
| 8 | 82.63 → 87.29 | +4.66 | 1.056 | +10.5% | +8.5% | 82.37 → 87.11 | 271.38 → 265.04 | -6.34 | 0.977 |
| 9 | 143.90 → 144.44 | +0.54 | 1.004 | -5.9% | +4.4% | 142.04 → 143.83 | 305.26 → 305.97 | +0.72 | 1.002 |
| 10 | 142.71 → 119.83 | -22.88 | 0.840 | -6.1% | -11.1% | 142.30 → 119.32 | 294.10 → 287.08 | -7.02 | 0.976 |
| 11 | 32.62 → 33.71 | +1.09 | 1.033 | +4.5% | +1.3% | 29.37 → 30.47 | 201.30 → 199.72 | -1.57 | 0.992 |
| 12 | 77.24 → 68.63 | -8.62 | 0.888 | +2.3% | -17.6% | 77.02 → 68.41 | 241.08 → 226.97 | -14.12 | 0.941 |
| 13 | 70.81 → 71.45 | +0.64 | 1.009 | -8.5% | +3.7% | 70.51 → 71.22 | 195.23 → 198.77 | +3.54 | 1.018 |
| 14 | 48.65 → 46.66 | -1.99 | 0.959 | -4.3% | -3.3% | 48.37 → 46.37 | 211.41 → 218.19 | +6.78 | 1.032 |
| 15 | 50.45 → 50.98 | +0.53 | 1.010 | +1.7% | +0.7% | 50.25 → 50.67 | 220.41 → 221.49 | +1.08 | 1.005 |
| 16 | 35.48 → 36.17 | +0.69 | 1.019 | -12.0% | +5.1% | 33.89 → 34.64 | 190.03 → 191.02 | +0.99 | 1.005 |
| 17 | 123.89 → 125.84 | +1.95 | 1.016 | -6.9% | +15.8% | 123.64 → 125.49 | 297.86 → 308.03 | +10.16 | 1.034 |
| 18 | 76.87 → 76.23 | -0.65 | 0.992 | +21.8% | -2.3% | 76.46 → 75.93 | 258.28 → 273.19 | +14.90 | 1.058 |
| 19 | 87.60 → 90.98 | +3.39 | 1.039 | +3.7% | +2.0% | 87.36 → 90.68 | 264.97 → 252.13 | -12.84 | 0.952 |
| 20 | 81.69 → 78.94 | -2.75 | 0.966 | +9.6% | -17.6% | 81.26 → 78.54 | 259.10 → 268.94 | +9.84 | 1.038 |
| 21 | 161.56 → 153.06 | -8.50 | 0.947 | -3.8% | -6.4% | 161.13 → 152.64 | 322.97 → 324.27 | +1.30 | 1.004 |
| 22 | 41.85 → 41.13 | -0.72 | 0.983 | -1.2% | -2.9% | 41.36 → 40.77 | 206.42 → 202.77 | -3.65 | 0.982 |

## Resource supervision

The [supervisor](../../scripts/ci/watch_resources.py) checked for at least 16 GiB of available RAM and 20 GiB of free disk on the checkout and temporary volumes. Sampled process-tree RSS includes Python, generation, the reference engine and the worker. Shared pages can count more than once. The [offline launcher](../../scripts/iceberg/offline.sh) restricted data tests to loopback and a temporary home directory. All inputs were generated data or local fixtures. No production tables were accessed.

| Condition | Peak sampled tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| 0.1 / 1 | 571.5 | 102.8 | 449.3 |
| 0.1 / 4 | 574.3 | 102.6 | 449.3 |
| 0.25 / 1 | 650.5 | 102.7 | 449.2 |
| 0.97 → 0.97 bounded | 571.5 | 102.1 | 449.4 |
| 0.96 → 0.97 bounded | 571.3 | 101.6 | 449.4 |
| 0.97 → 0.98 bounded | 569.8 | 102.7 | 449.1 |
| 0.97 → 0.97 parallel | 573.1 | 102.3 | 449.3 |
| 0.96 → 0.97 parallel | 574.8 | 102.1 | 449.3 |
| 0.97 → 0.98 parallel | 573.9 | 102.7 | 449.0 |
| Filtered SUM | 574.6 | 102.9 | 448.7 |
| Bounded repeat | 571.3 | 102.9 | 448.7 |
| Parallel repeat | 574.2 | 102.3 | 448.7 |
| 0.97 → 0.97 Q2 and Q16 | 569.7 | 102.2 | 448.8 |
| 0.97 → 0.98 Q2 and Q16 | 570.5 | 102.5 | 448.8 |
| bounded | 617.3 | 102.2 | 449.2 |
| parallel | 618.7 | 102.6 | 449.1 |

## Verification

The .NET 11 Release build finished with zero warnings and passed 2,932 tests, including 916 Iceberg tests. The [native cases](../../tests/QEngine.Tests/DecimalPairSpillTests.cs) check nullable keys at both widths against the general sort, cancellation of positive and negative subtotals beyond Int128 over two levels of merges, final overflow, cancellation of a running query and ownership of a retained batch.

The installed 0.98 wheel passed 2,015 Python tests. The [SQL and DataFrame cases](../../tests/aggregates/test_decimal_pair_spill.py) cover sliced batches, nulls, mixed widths, limits, fallback, early close, disk quota errors and worker recovery. The [benchmark test](../../tests/benchmarks/test_decimal_pair_benchmark.py) rejects repeated or missing groups, unexpected keys, floating-point results and a one-cent error in a large sum. Ruff, formatting, mypy and both Spark profile type checks passed.

Classic Spark 3.5.8 with Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 with Java 21 passed 46 cases. The minimal install check passed for 0.97 → 0.98 → 0.97 on CPython 3.10.20 and PyArrow 18.0.0. After rollback it correctly rejected the older host when given the newer wheel.

The checks covered 60 TPC-H-derived reports with 296 verified query results and 1,624 timed actions. Four additional filtered-SUM reports covered 20 timed actions and four warmups. Every profile released its tracked state and spill reservations. Only bounded Q20 and the isolated sum used the new reducer.

## Reproduce the comparisons

Follow the [wheel build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0, PyArrow 26.0.1, pandas 3.1.1 and Polars 2.2.0. Install each Release wheel in a separate virtual environment. These development wheels all carry package version 0.88.0. The hashes identify the archives used here. Rebuilding can change an archive hash.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| 0.96 | `fc381da2781c4b9bcdc0bf7629e1ea3c0467c065` | `7523fe373f5f4215763a3a469161bd41302e9bd5fc77f8e7325d0a48a23c116c` |
| 0.97 | `645e7798d910d01d2de952ee47cf1fe63538bd95` | `b0b12c4c62b8601fc8f5fd6503b91222e46eb4f01d62f916538026afab8b2553` |
| 0.98 | `1c5f3787e3c7a292ef344f8620cfae5fe39adc61` | `3846566720d968ad2288ebd2926a2f9f5a03c9b79220e4c710182260fc02508a` |

The [TPC-H-derived driver](tpch.md) regenerated inputs on every invocation. At SF 0.1 lineitem had 600,572 rows in 19 row groups with SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`.

At SF 0.25 lineitem had 1,499,579 rows in 46 row groups with SHA-256 `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda`.

Results cover one local client on an AMD Ryzen Threadripper 3970X. They do not establish performance on production data, larger scale factors or concurrent workloads.

Set `PRE`, `A` and `B` to absolute Python executable paths in the three environments above. Keep interpreter symlinks intact. Put the .NET runtime on PATH and export `DOTNET_ROOT` if it is installed outside the default search paths. Choose available logical CPUs on separate physical cores. Keep the raw reports private. The script records CPU counters for the focused comparisons. Use `/sys/devices/system/cpu/cpuN/topology/thread_siblings_list` to identify the other logical CPU on a core. For each such CPU, divide the change in busy ticks by the change in total ticks.

```bash
set -eu
out=$(mktemp -d)
echo "$out"
cpus=(10 1 7 16)
four=1,7,10,16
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
  if [[ $name == new* || $name == larger || $name == again* ]]; then order=(b1 a1 a2 b2); fi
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
for name in control history; do
  old=$A
  if [[ $name == history ]]; then old=$PRE; fi
  compare_queries "${name}bound" "$old" "$A" 10 1 --queries 13 --runs 5 "${one_worker[@]}" "${limits[@]}"
  compare_queries "${name}parallel" "$old" "$A" "$four" 4 --queries 17,18 --runs 5 --no-spill "${four_workers[@]}"
done

compare_queries focus1 "$A" "$B" 10 1 --queries 20,21 --runs 3 "${one_worker[@]}" "${limits[@]}"
compare_queries focus4 "$A" "$B" "$four" 4 --queries 20,21 --runs 3 "${four_workers[@]}" "${limits[@]}"
scale=0.25 compare_queries larger "$A" "$B" 5 1 --queries 20 --runs 2 "${one_worker[@]}" "${limits[@]}"
for mode in bounded parallel; do
  supervise_query_run "$mode" python3 -m tools.benchmarks.run_tpch_matrix \
    --mode "$mode" --cpus "${cpus[@]}" --runs 2 --baseline "$A" \
    --candidate "$B" --output-dir "$out/$mode"
done
compare_queries newbound "$A" "$B" 10 1 --queries 13 --runs 5 "${one_worker[@]}" "${limits[@]}"
compare_queries newparallel "$A" "$B" "$four" 4 --queries 17,18 --runs 5 --no-spill "${four_workers[@]}"

export DOTNET_PROCESSOR_COUNT=1
for run in a1 b1 b2 a2; do
  py=$A
  if [[ $run == b* ]]; then py=$B; fi
  id=isolated-$run
  record_cpu_ticks >"$out/$id.start"
  supervise_query_run "$id" env ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
    taskset -c 10 "$py" -m tools.benchmarks.decimal_pair_sum --runs 5 >"$out/$id.json"
  record_cpu_ticks >"$out/$id.end"
done

compare_queries againbound "$A" "$B" 8 1 --queries 2,4,13,16,19,21 --runs 3 "${one_worker[@]}" "${limits[@]}"
compare_queries againparallel "$A" "$B" 8,13,15,31 4 --queries 3,8,10,11,15,19 --runs 3 --no-spill "${four_workers[@]}"

compare_queries samebound "$A" "$A" 5 1 --queries 2,16 --runs 5 "${one_worker[@]}" "${limits[@]}"
compare_queries newshortbound "$A" "$B" 5 1 --queries 2,16 --runs 5 "${one_worker[@]}" "${limits[@]}"
```
