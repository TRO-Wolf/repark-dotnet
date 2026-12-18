# Counting unused integer keys before a left join

**At SF 0.5, warm Q13 fell from 2,112.88 to 557.10 ms (−73.6%) with one worker.** All 741,935 build rows fit in memory. Spill runs dropped from 16 to zero and peak tracked state fell from 57.89 to 51.71 MiB.

## When the full key range is too large

The [range check](left-join-key-range.md) let Q13 run in memory at SF 0.25. At SF 0.5 the same check still predicted a spill. The order data can contain several rows per customer and leave many customer keys unused. Counting the entire range of possible keys can therefore overestimate hash table storage.

The [buffer](../../src/QEngine/Operators/Joins/BufferedJoin.cs) starts with a distinct key per row. If that bound fails, the [range check](../../src/QEngine/Operators/Joins/BufferedJoinKeyRange.cs) considers the interval from the lowest to the highest non-null key. If even that fails, a fixed bitmap can mark which keys in this interval actually occur. It is only eligible when the interval spans at most two positions per observed row and at most 1,048,576 possible keys. The engine reserves the bitmap before allocation and charges it to the same staging allowance.

The bitmap marks all keys in the retained prefix and the incoming batch. The engine can subtract only the unmarked positions inside that initial interval. A later key can fill a gap. Beyond that interval, every additional position counts as occupied, even when the range expands across zero or near a signed limit. The calculation uses 128-bit subtraction. The row and owner charges stay in force, including rows with null keys. If a bound fails or scratch memory is unavailable, ordinary staging receives the prefix and the remaining source. The bitmap is released before either join path proceeds.

### How much of the interval was occupied?

At SF 0.5 the Q13 build contained 741,935 orders for 49,998 distinct customer keys. The keys ran from 1 to 74,999. Charging every key in that interval would count 25,001 extra entries. At 256 bytes per entry, those positions represent 6,400,256 bytes of potential overestimation. A bitmap covering the entire interval needs 1,172 64-bit words, or 9,376 bytes before its array header. The live bitmap can start on a smaller interval, so the full difference is an upper bound.

We checked the key distribution separately on generated files with the same hashes as the measured inputs. To repeat that check, use the same [generator](tpch.py) at SF 0.5 and run this query against the generated orders table.

```sql
SELECT COUNT(*), MIN(o_custkey), MAX(o_custkey), COUNT(DISTINCT o_custkey)
FROM orders
WHERE o_comment NOT LIKE '%special%requests%'
```

## Focused comparisons

A is the [direct Arrow staging build](direct-arrow-staging.md). B adds the occupancy check. Each comparison used one worker, installed Release wheels and generated Parquet data. At SF 0.5 we ran A1, B1, B2, A2 on CPU 23. We then ran SF 0.25 and SF 0.1 with default spill limits in the same order, followed by SF 0.1 with tighter limits in B1, A1, A2, B2 order. On CPU 6 we repeated SF 0.5 in B1, A1, A2, B2 order and tested SF 0.75 in A1, B1, B2, A2 order. Each invocation measured three cold and three warm actions per query at SF 0.5 and SF 0.75, four each at the smaller scales. The [mode guide](README.md#inner-joins-and-analytical-queries) gives the limits.

CPU selection used six three-second samples of both logical siblings per core, ranking cores by their average load plus half their busiest interval. Times in milliseconds include consuming Python results. Medians pool both invocations of each build. Pair columns show the warm change within each order. Sibling activity is the maximum across each set. The [timing guide](tpch.md#timing-and-evidence) describes the separate profiling and answer checks.

| Comparison | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 0.1 | 9 | 209.39 → 205.96 | -1.6% | -1.9% | -1.1% | 363.35 → 360.65 | 1.4% |
| Default | 0.1 | 13 | 80.64 → 81.28 | +0.8% | +1.0% | +0.2% | 194.08 → 194.07 | 1.4% |
| Default | 0.1 | 18 | 148.81 → 147.00 | -1.2% | -1.2% | -0.7% | 321.48 → 317.66 | 1.4% |
| Default | 0.1 | 21 | 162.82 → 160.99 | -1.1% | +2.0% | -0.7% | 336.38 → 338.40 | 1.4% |
| Bounded | 0.1 | 9 | 297.00 → 291.53 | -1.8% | -2.2% | -1.6% | 461.05 → 459.13 | 0.9% |
| Bounded | 0.1 | 13 | 201.83 → 202.10 | +0.1% | -0.3% | +0.7% | 341.20 → 342.55 | 0.9% |
| Bounded | 0.1 | 18 | 167.17 → 165.08 | -1.2% | -1.3% | -0.4% | 332.23 → 331.44 | 0.9% |
| Bounded | 0.1 | 21 | 292.09 → 291.80 | -0.1% | -1.3% | +0.4% | 457.23 → 455.46 | 0.9% |
| Middle | 0.25 | 13 | 234.49 → 234.49 | -0.0% | -0.8% | +0.7% | 348.22 → 346.21 | 1.4% |
| Middle | 0.25 | 18 | 401.19 → 388.40 | -3.2% | -0.8% | -3.4% | 564.68 → 562.09 | 1.4% |
| Larger | 0.5 | 13 | 2,112.88 → 557.10 | -73.6% | -73.1% | -75.4% | 1,912.28 → 665.62 | 2.0% |
| Scale repeat | 0.5 | 13 | 2,009.83 → 569.26 | -71.7% | -71.9% | -70.5% | 1,892.61 → 685.15 | 3.7% |
| SF 0.75 | 0.75 | 13 | 3,281.13 → 3,133.53 | -4.5% | -15.9% | +3.9% | 2,724.44 → 2,696.15 | 3.4% |

At SF 0.5 the two warm pairs improved by 73.1% and 75.4%. Cold time fell from 1,912.28 to 665.62 ms. The smaller builds already fit under the default limits. Q13 at SF 0.25 took 234.49 ms in both builds after rounding. At SF 0.1 it rose by 0.64 ms with default limits and 0.27 ms with tighter limits. Q18, which uses no buffered left build here, fell by 3.2% at SF 0.25 and by 1.2% under both SF 0.1 limits.

On a second physical core with reversed order, SF 0.5 Q13 fell from 2,009.83 to 569.26 ms warm (−71.7%) and from 1,892.61 to 685.15 ms cold. Both warm pairs improved by at least 70%.

At SF 0.75 the filtered orders scan returned 1,112,870 rows, above the one-million-row limit. Warm time fell 4.5% pooled but the pairs disagreed (−15.9% and +3.9%). The measurements do not establish a speedup at that scale.

## Join work

The tables include Q13 and Q18 and any other query whose buffered left row count changed. Buffered counts left join build rows transferred to a typed hash table. Partial input counts rows that went through the partial aggregator. Fallbacks count returns to sorting after detecting a decrease in partial keys. The last column counts spill runs across the whole query. A single value means all four profiles agreed. A slash separates invocations 1 and 2 if they differed within a build.

| Comparison | Q | Buffered | Partial input | Fallbacks | Spill runs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Default | 13 | 148,318 | 111,365 | 0 | 0 |
| Default | 18 | 0 | 584,179 | 0 | 0 |
| Bounded | 13 | 0 | 132,479 | 1 | 16 |
| Bounded | 18 | 0 | 592,388 | 0 | 1 |
| Middle | 13 | 370,919 | 341,734 | 0 | 0 |
| Middle | 18 | 0 | 1,483,186 | 0 | 0 |
| Larger | 13 | 0 → 741,935 | 725,139 → 725,353 | 1 → 0 | 16 → 0 |
| Scale repeat | 13 | 0 → 741,935 | 725,139 → 725,353 | 1 → 0 | 16 → 0 |
| SF 0.75 | 13 | 0 | 1,108,703 | 1 | 16 |
| spill | 13 | 148,318 | 111,365 | 0 | 0 |
| spill | 18 | 0 | 584,179 | 0 | 0 |
| bounded | 13 | 0 | 132,479 | 1 | 16 |
| bounded | 18 | 0 | 592,388 | 0 | 1 |
| parallel-spill | 13 | 148,318 | 111,365 | 0 | 0 |
| parallel-spill | 18 | 0 | 584,179 | 0 | 0 |
| parallel | 13 | 0 | 0 | 0 | 0 |
| parallel | 18 | 0 | 0 | 0 | 0 |
| Repeat spill | 13 | 148,318 | 111,365 | 0 | 0 |
| Repeat spill | 18 | 0 | 584,179 | 0 | 0 |
| Repeat bounded | 13 | 0 | 132,479 | 1 | 16 |
| Repeat bounded | 18 | 0 | 592,388 | 0 | 1 |
| Repeat parallel-spill | 13 | 148,318 | 111,365 | 0 | 0 |
| Repeat parallel-spill | 18 | 0 | 584,179 | 0 | 0 |
| Repeat parallel | 13 | 0 | 0 | 0 | 0 |
| Repeat parallel | 18 | 0 | 0 | 0 | 0 |

Join time sums exclusive work for join operators in a separate profile. Each value is the median of two profiles. Allocations are cumulative. Worker peak includes the runtime and libraries.

| Comparison | Q | Join ms | Allocated MB | Tracked peak MiB | Worker peak MiB | Written MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 13 | 39.85 → 39.45 | 17.27 → 17.24 | 13.57 → 13.57 | 124.22 → 130.28 | 0.00 → 0.00 |
| Default | 18 | 26.36 → 25.36 | 36.32 → 36.32 | 25.20 → 25.20 | 149.86 → 158.96 | 0.00 → 0.00 |
| Bounded | 13 | 136.00 → 140.96 | 59.43 → 59.43 | 9.71 → 9.71 | 125.37 → 127.52 | 2.52 → 2.52 |
| Bounded | 18 | 31.71 → 32.10 | 21.87 → 21.87 | 7.87 → 7.87 | 123.12 → 132.98 | 3.66 → 3.66 |
| Middle | 13 | 120.99 → 122.48 | 39.51 → 39.50 | 27.88 → 27.88 | 133.83 → 127.63 | 0.00 → 0.00 |
| Middle | 18 | 80.71 → 80.28 | 74.95 → 74.95 | 46.36 → 46.36 | 179.98 → 172.61 | 0.00 → 0.00 |
| Larger | 13 | 2,171.93 → 360.80 | 310.70 → 77.26 | 57.89 → 51.71 | 212.42 → 180.68 | 12.60 → 0.00 |
| Scale repeat | 13 | 1,767.06 → 376.58 | 310.68 → 77.26 | 57.89 → 51.71 | 200.53 → 182.40 | 12.60 → 0.00 |
| SF 0.75 | 13 | 3,185.93 → 2,971.71 | 438.42 → 437.92 | 55.30 → 57.89 | 196.62 → 197.53 | 18.91 → 18.91 |
| spill | 13 | 39.81 → 38.73 | 17.27 → 17.24 | 13.57 → 13.57 | 129.30 → 130.34 | 0.00 → 0.00 |
| spill | 18 | 27.75 → 29.01 | 36.32 → 36.33 | 25.20 → 25.20 | 157.27 → 147.70 | 0.00 → 0.00 |
| bounded | 13 | 139.93 → 139.90 | 59.43 → 59.43 | 9.71 → 9.71 | 131.54 → 131.65 | 2.52 → 2.52 |
| bounded | 18 | 35.40 → 31.09 | 21.86 → 21.86 | 7.87 → 7.87 | 132.00 → 131.81 | 3.66 → 3.66 |
| parallel-spill | 13 | 36.26 → 34.58 | 17.05 → 17.01 | 16.30 → 16.30 | 177.35 → 180.90 | 0.00 → 0.00 |
| parallel-spill | 18 | 39.68 → 29.86 | 36.43 → 36.42 | 25.20 → 25.20 | 199.61 → 207.88 | 0.00 → 0.00 |
| parallel | 13 | 38.22 → 26.18 | 19.41 → 19.38 | 13.28 → 13.28 | 181.76 → 182.08 | 0.00 → 0.00 |
| parallel | 18 | 14.38 → 13.89 | 30.60 → 30.31 | 53.33 → 53.33 | 217.48 → 206.17 | 0.00 → 0.00 |
| Repeat spill | 13 | 40.66 → 41.01 | 17.24 → 17.24 | 13.57 → 13.57 | 127.77 → 131.39 | 0.00 → 0.00 |
| Repeat spill | 18 | 28.84 → 25.54 | 36.33 → 36.32 | 25.20 → 25.20 | 145.56 → 155.18 | 0.00 → 0.00 |
| Repeat bounded | 13 | 140.87 → 138.55 | 59.43 → 59.45 | 9.71 → 9.71 | 124.42 → 127.75 | 2.52 → 2.52 |
| Repeat bounded | 18 | 31.03 → 31.65 | 21.86 → 21.86 | 7.87 → 7.87 | 134.90 → 127.07 | 3.66 → 3.66 |
| Repeat parallel-spill | 13 | 35.48 → 39.53 | 17.03 → 17.04 | 16.30 → 16.30 | 180.60 → 190.53 | 0.00 → 0.00 |
| Repeat parallel-spill | 18 | 35.75 → 33.55 | 36.41 → 36.42 | 25.20 → 25.20 | 201.06 → 200.07 | 0.00 → 0.00 |
| Repeat parallel | 13 | 23.21 → 31.57 | 19.38 → 19.39 | 13.28 → 13.28 | 186.86 → 177.55 | 0.00 → 0.00 |
| Repeat parallel | 18 | 14.98 → 14.44 | 30.61 → 30.59 | 53.33 → 53.33 | 210.74 → 216.93 | 0.00 → 0.00 |

At SF 0.5, Q13 avoided 12.60 MB of spill writes. Join work fell from 2,171.93 to 360.80 ms and total worker allocation from 310.70 to 77.26 MB. The worker peak fell by 31.74 MiB. The partial aggregate processed 214 more rows, but kept its ordered path throughout the query. The baseline returned to sorting once.

At SF 0.25 the same 370,919 rows fit in both builds. With default limits at SF 0.1, both buffered 148,318 rows. When capped at 32,768 rows, Q13 still spilled 16 runs. Worker peaks at SF 0.1 rose for both Q13 and Q18 in the focused tests, even though the tracked peaks were unchanged.

The SF 0.5 repeat again avoided all 16 spill runs with the same reduction in peak tracked state. In this run, join work fell from 1,767.06 to 376.58 ms. Allocation fell by 233.42 MB.

At SF 0.75 both builds spilled 16 runs and wrote 18.91 MB. The longer admission attempt came with a cost. Tracked peak rose from 55.30 to 57.89 MiB, and worker peak from 196.62 to 197.53 MiB.

### Reference time

These warm medians use the same B1 and B2 invocations. The DuckDB reference runs first, in process with a 512 MB limit. The worker uses Spark SQL, a separate .NET process and a retained-state limit. Both consume Python results. Query formulations, process boundaries and budgets differ.

| Comparison | Q | QEngine B ms | DuckDB ms | B / DuckDB |
| --- | ---: | ---: | ---: | ---: |
| Default | 13 | 81.28 | 29.24 | 2.78× |
| Default | 18 | 147.00 | 30.44 | 4.83× |
| Bounded | 13 | 202.10 | 29.31 | 6.89× |
| Bounded | 18 | 165.08 | 31.74 | 5.20× |
| Middle | 13 | 234.49 | 69.71 | 3.36× |
| Middle | 18 | 388.40 | 77.05 | 5.04× |
| Larger | 13 | 557.10 | 147.90 | 3.77× |
| Scale repeat | 13 | 569.26 | 164.67 | 3.46× |
| SF 0.75 | 13 | 3133.53 | 214.78 | 14.59× |
| spill | 13 | 80.99 | 29.30 | 2.76× |
| spill | 18 | 147.17 | 30.35 | 4.85× |
| bounded | 13 | 202.53 | 30.74 | 6.59× |
| bounded | 18 | 165.34 | 31.90 | 5.18× |
| parallel-spill | 13 | 80.31 | 15.93 | 5.04× |
| parallel-spill | 18 | 152.76 | 21.58 | 7.08× |
| parallel | 13 | 66.66 | 17.08 | 3.90× |
| parallel | 18 | 73.37 | 20.61 | 3.56× |
| Repeat spill | 13 | 82.08 | 29.46 | 2.79× |
| Repeat spill | 18 | 151.06 | 32.62 | 4.63× |
| Repeat bounded | 13 | 201.69 | 29.13 | 6.92× |
| Repeat bounded | 18 | 165.07 | 30.46 | 5.42× |
| Repeat parallel-spill | 13 | 78.04 | 16.72 | 4.67× |
| Repeat parallel-spill | 18 | 144.04 | 20.16 | 7.14× |
| Repeat parallel | 13 | 68.80 | 16.96 | 4.06× |
| Repeat parallel | 18 | 72.87 | 21.83 | 3.34× |

## All 22 queries

Each mode ran A1, B1, B2, A2 with two cold and two warm samples per query per invocation. Each total sums per-query medians in milliseconds over four samples per wheel. All modes used SF 0.1. The one-worker modes used CPU 5 and the four-worker modes used CPUs 5, 7, 10 and 26. The [mode guide](README.md#inner-joins-and-analytical-queries) lists the configured limits. The parallel control disabled spill.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 2,182.01 → 2,176.80 | -0.2% | 5,712.32 → 5,696.84 | -0.3% | 1, 6, 10, 13, 14, 15, 22 |
| bounded | 2,626.72 → 2,619.87 | -0.3% | 6,219.86 → 6,192.85 | -0.4% | 1, 10, 14, 22 |
| parallel-spill | 2,174.10 → 2,192.08 | +0.8% | 5,767.01 → 5,789.42 | +0.4% | 2, 4, 6, 7, 8, 9, 14 |
| parallel | 1,498.59 → 1,537.61 | +2.6% | 5,147.91 → 5,143.26 | -0.1% | 2, 6, 9, 10, 11, 15, 19 |

At SF 0.1 no query changed its number of buffered left rows. Both one-worker totals moved by less than 0.3% warm. The largest one-worker slowdown was Q1 under tighter limits (+7.9%). It does not use a left join.

With four workers, the warm total rose 0.8% with spill enabled and 2.6% without spill. Q9 was slower in both pairs in both modes (+9.2% and +7.0% pooled). The no-spill control bypasses this admission check entirely. There Q15 and Q19 rose 20.2% and 11.6%. Each Q15 pair rose about 4%. Pooling all four samples per build gave a much larger change because the baseline samples spanned 37.58 to 59.71 ms. We repeated these controls on other cores.

In bounded mode the peak spill footprint rose from 7.25 to 7.65 MB on Q9. Both builds indexed 230,000 rows for replay, wrote 32 runs and wrote about 10.61 MB in total. Neither buffered a left build. We could not attribute the higher peak to this change.

The allocation, GC pause and spill write columns sum per-query medians. Peak columns show the maximum over the two sets of 22 profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 497.4 → 497.3 | 204.8 → 200.8 | 68.9 → 68.9 | 0.0 → 0.0 | 0.0 → 0.0 | 177.6 → 185.8 |
| bounded | 554.2 → 554.2 | 255.2 → 260.1 | 19.0 → 19.0 | 33.7 → 33.7 | 7.3 → 7.6 | 185.7 → 181.4 |
| parallel-spill | 498.0 → 498.0 | 266.5 → 286.0 | 68.9 → 68.9 | 0.0 → 0.0 | 0.0 → 0.0 | 234.5 → 219.0 |
| parallel | 345.8 → 345.2 | 204.7 → 208.7 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 218.4 → 231.7 |

### Spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 173.68 → 176.66 | +2.98 | 1.017 | +2.7% | +1.4% | 173.18 → 176.16 | 336.54 → 339.74 | +3.19 | 1.009 |
| 2 | 69.60 → 67.64 | -1.96 | 0.972 | -1.4% | -2.9% | 69.04 → 67.04 | 232.70 → 227.91 | -4.80 | 0.979 |
| 3 | 91.40 → 89.49 | -1.91 | 0.979 | -2.1% | -0.2% | 90.93 → 89.07 | 267.49 → 267.33 | -0.15 | 0.999 |
| 4 | 44.85 → 43.57 | -1.28 | 0.971 | -2.8% | -3.1% | 44.54 → 43.25 | 196.05 → 192.66 | -3.39 | 0.983 |
| 5 | 103.58 → 102.52 | -1.06 | 0.990 | -1.0% | -2.2% | 103.17 → 102.12 | 279.82 → 273.12 | -6.70 | 0.976 |
| 6 | 35.05 → 35.56 | +0.51 | 1.015 | +1.4% | +2.1% | 34.68 → 35.19 | 178.08 → 175.13 | -2.96 | 0.983 |
| 7 | 87.50 → 86.92 | -0.58 | 0.993 | -0.2% | -2.3% | 87.08 → 86.50 | 259.73 → 261.52 | +1.78 | 1.007 |
| 8 | 92.76 → 92.82 | +0.06 | 1.001 | -0.2% | +8.5% | 92.30 → 92.44 | 272.56 → 262.06 | -10.50 | 0.961 |
| 9 | 208.07 → 206.73 | -1.34 | 0.994 | -1.8% | +2.6% | 207.24 → 206.02 | 358.36 → 364.73 | +6.36 | 1.018 |
| 10 | 189.75 → 192.86 | +3.11 | 1.016 | +2.0% | +1.0% | 189.25 → 192.33 | 364.47 → 366.85 | +2.38 | 1.007 |
| 11 | 39.52 → 39.41 | -0.11 | 0.997 | -1.0% | +0.6% | 36.38 → 36.30 | 197.99 → 198.85 | +0.87 | 1.004 |
| 12 | 60.48 → 60.07 | -0.41 | 0.993 | -0.7% | +3.2% | 60.11 → 59.69 | 209.90 → 214.19 | +4.29 | 1.020 |
| 13 | 80.93 → 80.99 | +0.05 | 1.001 | +0.8% | +1.0% | 80.57 → 80.57 | 195.73 → 195.08 | -0.65 | 0.997 |
| 14 | 79.93 → 80.00 | +0.07 | 1.001 | +0.3% | +1.0% | 79.54 → 79.59 | 227.93 → 225.82 | -2.11 | 0.991 |
| 15 | 49.70 → 50.53 | +0.83 | 1.017 | +2.6% | +1.7% | 49.27 → 50.10 | 210.25 → 211.72 | +1.47 | 1.007 |
| 16 | 72.88 → 72.10 | -0.78 | 0.989 | -1.5% | +0.1% | 71.00 → 70.19 | 223.22 → 221.18 | -2.04 | 0.991 |
| 17 | 159.17 → 156.69 | -2.49 | 0.984 | -0.7% | -2.1% | 158.74 → 156.26 | 316.05 → 313.37 | -2.69 | 0.991 |
| 18 | 150.19 → 147.17 | -3.01 | 0.980 | -3.5% | +0.1% | 149.66 → 146.69 | 318.64 → 319.92 | +1.28 | 1.004 |
| 19 | 83.30 → 82.91 | -0.39 | 0.995 | -1.0% | -0.0% | 82.90 → 82.53 | 243.31 → 244.19 | +0.88 | 1.004 |
| 20 | 102.14 → 103.39 | +1.25 | 1.012 | +1.3% | -0.2% | 101.73 → 102.98 | 282.57 → 281.02 | -1.55 | 0.995 |
| 21 | 165.65 → 165.72 | +0.07 | 1.000 | -0.1% | -0.7% | 165.22 → 165.27 | 339.48 → 340.86 | +1.39 | 1.004 |
| 22 | 41.87 → 43.04 | +1.17 | 1.028 | +2.7% | +3.6% | 41.47 → 42.63 | 201.45 → 199.62 | -1.83 | 0.991 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 169.66 → 182.98 | +13.32 | 1.079 | +6.0% | +6.7% | 169.07 → 182.46 | 336.85 → 335.78 | -1.07 | 0.997 |
| 2 | 66.60 → 65.05 | -1.55 | 0.977 | -1.7% | -1.9% | 66.06 → 64.44 | 240.10 → 237.88 | -2.21 | 0.991 |
| 3 | 91.16 → 88.31 | -2.85 | 0.969 | -2.7% | -2.7% | 90.10 → 87.80 | 265.31 → 259.03 | -6.28 | 0.976 |
| 4 | 98.86 → 96.38 | -2.48 | 0.975 | -2.0% | -3.3% | 98.49 → 96.01 | 257.87 → 255.60 | -2.26 | 0.991 |
| 5 | 103.37 → 104.80 | +1.42 | 1.014 | -0.5% | +2.4% | 102.97 → 104.41 | 275.62 → 278.15 | +2.53 | 1.009 |
| 6 | 35.23 → 34.94 | -0.29 | 0.992 | -1.9% | +0.7% | 34.88 → 34.58 | 176.84 → 171.34 | -5.51 | 0.969 |
| 7 | 88.19 → 86.33 | -1.86 | 0.979 | -1.7% | -2.7% | 87.77 → 85.90 | 262.45 → 259.89 | -2.56 | 0.990 |
| 8 | 88.91 → 85.95 | -2.96 | 0.967 | -7.2% | -0.9% | 88.45 → 85.50 | 276.51 → 267.87 | -8.64 | 0.969 |
| 9 | 296.79 → 290.13 | -6.66 | 0.978 | -2.2% | -2.0% | 296.13 → 289.49 | 465.99 → 460.01 | -5.98 | 0.987 |
| 10 | 215.97 → 216.86 | +0.89 | 1.004 | +3.7% | +0.4% | 215.03 → 216.35 | 382.70 → 388.89 | +6.19 | 1.016 |
| 11 | 40.75 → 40.69 | -0.06 | 0.998 | +1.5% | -2.1% | 37.58 → 37.53 | 200.08 → 200.90 | +0.82 | 1.004 |
| 12 | 59.42 → 60.03 | +0.61 | 1.010 | -0.4% | +2.6% | 59.02 → 59.66 | 210.24 → 215.78 | +5.55 | 1.026 |
| 13 | 201.66 → 202.53 | +0.87 | 1.004 | +2.5% | -1.0% | 201.25 → 202.11 | 342.46 → 342.33 | -0.14 | 1.000 |
| 14 | 79.99 → 80.30 | +0.32 | 1.004 | +2.0% | +0.9% | 79.59 → 79.90 | 228.82 → 230.85 | +2.03 | 1.009 |
| 15 | 50.23 → 50.10 | -0.13 | 0.997 | +1.2% | -1.5% | 49.82 → 49.68 | 211.36 → 214.21 | +2.85 | 1.013 |
| 16 | 72.34 → 72.63 | +0.30 | 1.004 | +0.1% | -0.1% | 70.37 → 70.67 | 224.38 → 224.04 | -0.34 | 0.998 |
| 17 | 161.89 → 160.03 | -1.86 | 0.989 | -4.0% | +1.0% | 161.48 → 159.61 | 319.57 → 314.87 | -4.70 | 0.985 |
| 18 | 166.15 → 165.34 | -0.81 | 0.995 | -0.5% | -1.4% | 165.67 → 164.86 | 337.62 → 329.00 | -8.62 | 0.974 |
| 19 | 82.75 → 82.12 | -0.63 | 0.992 | -2.0% | +0.8% | 82.36 → 81.73 | 241.48 → 241.67 | +0.18 | 1.001 |
| 20 | 120.83 → 120.86 | +0.03 | 1.000 | +0.5% | -0.6% | 120.47 → 120.50 | 305.39 → 303.74 | -1.65 | 0.995 |
| 21 | 293.86 → 290.55 | -3.31 | 0.989 | -0.4% | -1.6% | 293.46 → 290.14 | 456.38 → 459.07 | +2.69 | 1.006 |
| 22 | 42.09 → 42.97 | +0.88 | 1.021 | +0.1% | +2.5% | 41.70 → 42.55 | 201.83 → 201.95 | +0.12 | 1.001 |

### Parallel-spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 148.41 → 145.11 | -3.30 | 0.978 | -2.9% | +1.0% | 147.84 → 144.45 | 297.26 → 321.28 | +24.02 | 1.081 |
| 2 | 69.39 → 73.48 | +4.09 | 1.059 | +7.9% | +5.6% | 68.61 → 72.87 | 235.94 → 235.29 | -0.65 | 0.997 |
| 3 | 86.58 → 90.86 | +4.28 | 1.049 | +7.6% | -3.9% | 86.19 → 90.35 | 284.36 → 261.41 | -22.95 | 0.919 |
| 4 | 47.49 → 51.46 | +3.97 | 1.084 | +4.2% | +10.2% | 46.91 → 51.01 | 201.74 → 210.97 | +9.23 | 1.046 |
| 5 | 103.53 → 100.54 | -2.98 | 0.971 | +9.2% | -9.0% | 103.09 → 99.83 | 281.44 → 273.41 | -8.03 | 0.971 |
| 6 | 39.67 → 42.44 | +2.77 | 1.070 | +2.7% | +2.3% | 39.29 → 41.95 | 189.29 → 188.53 | -0.76 | 0.996 |
| 7 | 84.42 → 89.11 | +4.69 | 1.056 | +5.0% | +7.6% | 83.69 → 88.71 | 278.18 → 260.78 | -17.40 | 0.937 |
| 8 | 81.03 → 87.34 | +6.31 | 1.078 | +14.5% | +6.8% | 80.61 → 86.88 | 264.24 → 280.14 | +15.90 | 1.060 |
| 9 | 206.60 → 225.70 | +19.10 | 1.092 | +13.1% | +6.1% | 205.91 → 225.02 | 351.00 → 352.41 | +1.41 | 1.004 |
| 10 | 172.76 → 179.38 | +6.62 | 1.038 | +11.1% | -1.3% | 171.87 → 178.79 | 345.57 → 356.11 | +10.54 | 1.030 |
| 11 | 38.88 → 42.67 | +3.79 | 1.097 | +9.0% | -0.1% | 35.90 → 39.53 | 214.25 → 206.67 | -7.58 | 0.965 |
| 12 | 62.85 → 58.91 | -3.94 | 0.937 | +20.4% | -19.7% | 62.48 → 58.42 | 219.97 → 227.74 | +7.77 | 1.035 |
| 13 | 79.73 → 80.31 | +0.58 | 1.007 | -0.4% | +1.5% | 79.38 → 79.84 | 199.00 → 202.79 | +3.79 | 1.019 |
| 14 | 78.22 → 83.93 | +5.71 | 1.073 | +5.4% | +11.1% | 77.80 → 83.62 | 234.63 → 241.11 | +6.48 | 1.028 |
| 15 | 48.14 → 44.72 | -3.42 | 0.929 | -13.6% | +2.1% | 47.65 → 44.38 | 219.26 → 217.60 | -1.66 | 0.992 |
| 16 | 78.96 → 73.14 | -5.81 | 0.926 | +4.0% | -9.8% | 76.86 → 71.35 | 233.10 → 221.38 | -11.72 | 0.950 |
| 17 | 170.32 → 170.69 | +0.37 | 1.002 | +1.4% | -0.5% | 169.81 → 170.11 | 327.07 → 338.39 | +11.33 | 1.035 |
| 18 | 153.76 → 152.76 | -1.00 | 0.993 | +1.3% | -0.4% | 153.33 → 152.09 | 318.68 → 318.83 | +0.15 | 1.000 |
| 19 | 86.68 → 75.90 | -10.78 | 0.876 | -19.7% | -3.9% | 86.26 → 75.53 | 241.98 → 245.61 | +3.63 | 1.015 |
| 20 | 113.01 → 105.78 | -7.22 | 0.936 | -4.2% | -9.5% | 112.58 → 105.42 | 280.07 → 280.38 | +0.31 | 1.001 |
| 21 | 179.53 → 173.67 | -5.86 | 0.967 | -1.3% | -3.8% | 179.16 → 173.14 | 342.40 → 334.65 | -7.75 | 0.977 |
| 22 | 44.15 → 44.16 | +0.01 | 1.000 | -4.2% | +8.9% | 43.75 → 43.76 | 207.58 → 213.95 | +6.37 | 1.031 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 81.30 → 80.84 | -0.46 | 0.994 | +16.9% | -2.7% | 81.01 → 80.54 | 241.37 → 232.90 | -8.47 | 0.965 |
| 2 | 27.10 → 29.33 | +2.23 | 1.082 | +9.6% | +3.8% | 26.79 → 28.98 | 185.84 → 190.94 | +5.10 | 1.027 |
| 3 | 62.35 → 64.84 | +2.49 | 1.040 | -2.4% | +3.4% | 62.08 → 64.61 | 240.89 → 248.40 | +7.51 | 1.031 |
| 4 | 37.17 → 34.28 | -2.89 | 0.922 | -23.8% | +13.5% | 36.89 → 33.98 | 189.71 → 192.22 | +2.51 | 1.013 |
| 5 | 65.09 → 62.33 | -2.76 | 0.958 | -11.4% | +5.7% | 64.83 → 62.15 | 246.59 → 238.83 | -7.76 | 0.969 |
| 6 | 38.10 → 42.23 | +4.13 | 1.108 | +8.6% | +10.8% | 37.87 → 42.06 | 188.48 → 191.34 | +2.86 | 1.015 |
| 7 | 68.89 → 61.84 | -7.06 | 0.898 | -4.9% | -10.2% | 68.67 → 61.42 | 244.74 → 247.24 | +2.49 | 1.010 |
| 8 | 80.04 → 71.22 | -8.82 | 0.890 | -14.4% | -6.1% | 79.73 → 70.98 | 252.01 → 255.06 | +3.05 | 1.012 |
| 9 | 121.81 → 130.35 | +8.54 | 1.070 | +10.2% | +5.1% | 121.22 → 129.78 | 299.81 → 287.52 | -12.29 | 0.959 |
| 10 | 100.39 → 107.89 | +7.50 | 1.075 | +4.2% | +7.8% | 100.10 → 107.56 | 281.90 → 280.58 | -1.33 | 0.995 |
| 11 | 32.29 → 36.11 | +3.81 | 1.118 | +27.5% | +0.2% | 29.01 → 33.04 | 201.21 → 202.47 | +1.26 | 1.006 |
| 12 | 66.31 → 63.70 | -2.61 | 0.961 | -5.0% | +7.9% | 66.12 → 63.52 | 224.31 → 227.01 | +2.70 | 1.012 |
| 13 | 68.69 → 66.66 | -2.03 | 0.971 | +4.4% | -1.4% | 68.32 → 66.41 | 196.53 → 197.71 | +1.18 | 1.006 |
| 14 | 47.92 → 49.17 | +1.25 | 1.026 | +4.5% | -2.5% | 47.48 → 48.95 | 209.97 → 206.36 | -3.62 | 0.983 |
| 15 | 41.39 → 49.76 | +8.36 | 1.202 | +4.2% | +4.3% | 41.20 → 49.44 | 217.07 → 221.60 | +4.54 | 1.021 |
| 16 | 35.47 → 34.26 | -1.21 | 0.966 | -2.3% | -12.5% | 33.77 → 32.54 | 194.54 → 185.78 | -8.76 | 0.955 |
| 17 | 118.72 → 122.60 | +3.88 | 1.033 | -2.0% | +7.6% | 118.46 → 122.31 | 290.29 → 286.90 | -3.40 | 0.988 |
| 18 | 72.41 → 73.37 | +0.96 | 1.013 | +11.4% | -0.3% | 72.05 → 73.05 | 254.18 → 247.55 | -6.64 | 0.974 |
| 19 | 70.79 → 79.00 | +8.21 | 1.116 | +5.6% | +11.6% | 70.62 → 78.77 | 237.41 → 249.68 | +12.27 | 1.052 |
| 20 | 68.82 → 79.55 | +10.73 | 1.156 | +32.0% | -12.5% | 68.60 → 79.12 | 252.02 → 254.44 | +2.42 | 1.010 |
| 21 | 155.75 → 156.04 | +0.29 | 1.002 | -0.8% | -0.8% | 155.46 → 155.71 | 301.01 → 302.69 | +1.68 | 1.006 |
| 22 | 37.79 → 42.25 | +4.46 | 1.118 | -8.9% | +29.5% | 37.56 → 41.92 | 198.02 → 196.06 | -1.96 | 0.990 |

### Repeated comparisons

The repeat used CPU 6 for one worker and CPUs 6, 21, 2 and 1 for four. Each invocation measured four cold and four warm actions per query at SF 0.1. Every mode ran B1, A1, A2, B2, reversing the orders used for the first set.

We repeated Q9, Q13, Q18 and every query whose buffered left build count changed in each mode, adding Q15 and Q21 on four workers. A query also joined the repeat if both pairs were slower and the pooled increase reached 3 ms or 4%, or if the pooled increase reached 12 ms or 15% regardless of order. Selection used unrounded medians.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 9 | 214.01 → 211.77 | -1.0% | -2.3% | +4.1% | 368.57 → 369.09 | 6.1% |
| spill | 10 | 195.93 → 194.19 | -0.9% | +0.8% | +1.2% | 367.10 → 370.60 | 6.1% |
| spill | 13 | 83.75 → 82.08 | -2.0% | +1.6% | -4.7% | 200.95 → 197.46 | 6.1% |
| spill | 18 | 155.32 → 151.06 | -2.7% | -2.2% | -2.4% | 330.96 → 319.54 | 6.1% |
| bounded | 1 | 170.96 → 172.34 | +0.8% | +0.5% | +1.8% | 331.16 → 331.12 | 1.8% |
| bounded | 9 | 297.26 → 292.00 | -1.8% | -1.9% | -1.3% | 464.35 → 460.56 | 1.8% |
| bounded | 13 | 203.12 → 201.69 | -0.7% | -0.6% | -0.6% | 342.26 → 339.18 | 1.8% |
| bounded | 18 | 168.26 → 165.07 | -1.9% | -2.5% | -0.9% | 336.82 → 331.89 | 1.8% |
| parallel-spill | 2 | 72.13 → 70.97 | -1.6% | -0.3% | -2.9% | 230.67 → 230.39 | 7.3% |
| parallel-spill | 4 | 45.48 → 47.50 | +4.5% | -3.5% | +11.6% | 200.99 → 212.55 | 7.3% |
| parallel-spill | 6 | 44.98 → 38.95 | -13.4% | -17.5% | -6.6% | 198.71 → 189.85 | 7.3% |
| parallel-spill | 7 | 83.24 → 85.01 | +2.1% | +3.2% | -8.4% | 265.59 → 276.17 | 7.3% |
| parallel-spill | 8 | 83.74 → 88.54 | +5.7% | +3.2% | +6.6% | 276.46 → 275.65 | 7.3% |
| parallel-spill | 9 | 199.07 → 245.01 | +23.1% | +13.8% | +29.7% | 342.63 → 363.91 | 7.3% |
| parallel-spill | 13 | 80.44 → 78.04 | -3.0% | -4.9% | +0.8% | 204.10 → 197.88 | 7.3% |
| parallel-spill | 14 | 78.04 → 75.63 | -3.1% | +0.0% | -16.6% | 229.82 → 229.66 | 7.3% |
| parallel-spill | 15 | 45.55 → 45.37 | -0.4% | +4.8% | -3.3% | 217.28 → 215.74 | 7.3% |
| parallel-spill | 18 | 151.26 → 144.04 | -4.8% | -4.7% | -2.5% | 322.74 → 324.10 | 7.3% |
| parallel-spill | 21 | 178.84 → 174.17 | -2.6% | -5.2% | +7.0% | 345.40 → 346.29 | 7.3% |
| parallel | 2 | 29.77 → 28.54 | -4.2% | +0.1% | -7.4% | 195.58 → 190.23 | 17.4% |
| parallel | 6 | 37.77 → 40.99 | +8.5% | +7.0% | +6.0% | 199.65 → 189.28 | 17.4% |
| parallel | 9 | 121.49 → 127.24 | +4.7% | -2.1% | +11.5% | 302.66 → 282.91 | 17.4% |
| parallel | 10 | 106.16 → 100.53 | -5.3% | -5.4% | -5.3% | 282.08 → 280.05 | 17.4% |
| parallel | 11 | 34.37 → 34.11 | -0.8% | +18.4% | -7.8% | 215.29 → 201.83 | 17.4% |
| parallel | 13 | 71.12 → 68.80 | -3.3% | +5.7% | -8.2% | 194.29 → 197.71 | 17.4% |
| parallel | 15 | 48.99 → 43.60 | -11.0% | -15.8% | +1.2% | 224.98 → 215.97 | 17.4% |
| parallel | 18 | 76.78 → 72.87 | -5.1% | -4.1% | -0.3% | 252.88 → 251.07 | 17.4% |
| parallel | 19 | 88.96 → 83.23 | -6.4% | -6.4% | -9.3% | 259.73 → 243.39 | 17.4% |
| parallel | 20 | 79.15 → 78.38 | -1.0% | -4.4% | +2.9% | 257.51 → 258.68 | 17.4% |
| parallel | 21 | 158.02 → 172.17 | +9.0% | +1.9% | +10.9% | 312.66 → 303.88 | 17.4% |

The one-worker Q13 repeat fell 2.0% with default limits and 0.7% with tighter limits. The default pairs disagreed. Q10 rose slightly in each default pair even though the pooled median fell. The bounded Q1 increase shrank from 7.9% to 0.8%, with both pairs still slower. The higher Q9 peak spill footprint did not recur. The maximum over the two bounded profiles fell from 7.68 to 7.38 MB.

The four-worker repeat with spill enabled was 2.9% slower over the 11 selected queries. Q8 (+5.7%) and Q9 (+23.1%) were slower in both orders. Q9 rose by 45.94 ms, more than the increase in the 11-query sum. Q13 fell 3.0% with mixed orders.

Without spill, the 11 selected queries together fell 0.2%. Q15 fell 11.0% with mixed orders and Q19 fell 6.4% with both pairs faster. Q6 (+8.5%) and Q21 (+9.0%) were slower in both orders. Q9 rose 4.7% with mixed orders. The busiest sibling reached 17.4% in this comparison.

### Checking parallel Q8 and Q9 on a third set of cores

Both queries were slower in both warm orders with four workers and spill enabled, on two sets of cores. Neither uses a buffered left build. We ran three more comparisons at SF 0.1 on CPUs 14, 3, 13 and 12, each with eight cold and eight warm samples per query per invocation.

1. Run Q8 and Q9 together in A1, B1, B2, A2 order.
2. Run Q9 alone in B1, A1, A2, B2 order.
3. Repeat the first comparison with the baseline wheel in both positions. This control measures variation with unchanged code.

| Comparison | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q8 and Q9 | 8 | 79.02 → 76.72 | -2.9% | -6.3% | -2.0% | 271.60 → 257.95 | 9.1% |
| Q8 and Q9 | 9 | 223.87 → 185.88 | -17.0% | -17.7% | -12.7% | 347.28 → 338.41 | 9.1% |
| Q9 alone | 9 | 198.24 → 191.72 | -3.3% | +11.2% | -10.8% | 343.47 → 340.77 | 6.4% |
| A vs A | 8 | 72.55 → 71.54 | -1.4% | -7.1% | +6.4% | 261.84 → 258.67 | 8.3% |
| A vs A | 9 | 198.36 → 195.03 | -1.7% | -1.8% | -1.7% | 339.82 → 340.86 | 8.3% |

The third comparison reversed both earlier slowdowns. Q8 fell 2.9% and Q9 fell 17.0%, with both orders faster. When tested alone, Q9 fell 3.3% but the two pairs disagreed (+11.2% and −10.8%). All these Q9 profiles buffered 231,075 inner rows and rejected 568,412 rows through the join chain filter.

With the same baseline wheel in both positions, Q8 moved −1.4% overall with mixed orders. Q9 moved −1.7%, with both pairs within 2%. This control showed much less movement than the largest differences between wheels. The four-worker results remain unresolved. The earlier slowdowns were repeatable on two sets of cores and warrant further investigation, even though they reversed on the third set and neither query exercised the new admission check.

## Verification

The [native tests](../../tests/QEngine.Tests/BufferedLeftJoinTests.cs) exercise sliced integer arrays, duplicate order, cancellation, a late page filling the window, a refused spill and cleanup. The [Python tests](../../tests/joins/test_buffered_left_join.py) exercise both signed widths, nulls, row pressure, the two signed limits and keys that widen the observed range.

A separate comparison checked 72 generated joins per wheel against DuckDB. We ran 18 distributions with Int32 and Int64 keys through both Python DataFrames and Spark SQL. Each had 1,024 build rows, nullable payloads, 15 probes, 128-row input chunks, a batch size of 64 and a 512 KiB memory limit. The row limit was 1,024, reduced to 1,023 for cap tests. The checks compared key types and full result multisets, then checked released memory, spill bytes and temporary directories.

The number of fully buffered builds rose from 12 to 32. All 20 new admissions removed a spill. These included intervals crossing zero and cases where 12 more keys filled part of a gap. Adding 124 keys, filling every position, reaching the other signed limit or exceeding the row limit still triggered partitioning. In the newly admitted cases, the maximum tracked peak fell from 132,008 to 102,600 bytes. In the 16 cases with a late refusal after tracking gaps, the maximum rose from 132,008 to 151,232 bytes because a longer prefix could stay buffered before handoff. Their spill run counts did not change. Across all 72 cases the maximum stayed at 151,232 bytes.

Both installed Release wheels passed DuckDB answer checks in both execution orders. Comparisons checked the inputs, answers and release of tracked state. The Release build passed all 2,988 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,160 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. On CPython 3.10.20 with PyArrow 18.0.0 a minimal install passed A → B → A and rejected a check for the wrong host after rollback.

All data tests used generated data or local fixtures, loopback-only isolation and a resource supervisor with floors of 16 GiB available RAM and 20 GiB free disk. The table gives sampled extremes for the benchmark processes.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Default | 562.6 | 104.1 | 418.8 |
| Bounded | 562.7 | 104.4 | 418.8 |
| Middle | 642.0 | 103.7 | 418.7 |
| Larger | 839.1 | 104.1 | 418.7 |
| Scale repeat | 839.0 | 103.7 | 417.4 |
| SF 0.75 | 912.0 | 102.7 | 416.6 |
| spill | 595.8 | 104.0 | 418.7 |
| bounded | 595.1 | 104.1 | 418.7 |
| parallel-spill | 585.1 | 104.0 | 418.7 |
| parallel | 608.2 | 103.9 | 418.7 |
| Repeat spill | 562.6 | 104.2 | 418.2 |
| Repeat bounded | 562.4 | 103.6 | 418.2 |
| Repeat parallel-spill | 566.4 | 104.3 | 418.2 |
| Repeat parallel | 566.0 | 102.6 | 417.5 |
| Q8 and Q9 | 566.9 | 103.0 | 416.7 |
| Q9 alone | 566.4 | 102.7 | 416.7 |
| A vs A | 565.4 | 103.0 | 416.7 |

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. Both development wheels carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `c0316b3706ad6d575681fa6b784f8c60ec459559` | `59849cccc4ad1ff75d46f0e439d0f07abcefe1167d969d02d336e59068aed358` |
| B | `cb81ed7db5ea913efcd638737b0d3f17c86784d7` | `c1a1cf01a99ee2127e74fad5b80ec8672146dfd53c131349e3b125859f69539c` |

Set `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(5 7 10 26)

supervise_key_occupancy() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

compare_key_occupancy() {
  local name=$1 order=$2 affinity=$3 width=$4 queries=$5 scale=$6 runs=$7 id py pair
  shift 7
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_key_occupancy "$name-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
      taskset -c "$affinity" "$py" -I tools/benchmarks/tpch.py --scale-factor "$scale" \
      --queries "$queries" --runs "$runs" --phase-timings --duckdb-threads "$width" \
      --execution-parallelism "$width" --parquet-parallelism "$width" \
      "$@" \
      --output "$out/$name-$id.json" >"$out/$name-$id.log"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$name-$1.json" "$out/$name-$2.json" \
      --output "$out/$name-$1-$2.json"
  done
}

compare_key_occupancy larger 'a1 b1 b2 a2' 23 1 13 0.5 3
compare_key_occupancy middle 'a1 b1 b2 a2' 23 1 13,18 0.25 4
compare_key_occupancy focused 'a1 b1 b2 a2' 23 1 9,13,18,21 0.1 4
compare_key_occupancy tighter 'b1 a1 a2 b2' 23 1 9,13,18,21 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
for mode in spill bounded parallel-spill parallel; do
  supervise_key_occupancy "matrix-$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
compare_key_occupancy repeat-spill 'b1 a1 a2 b2' 6 1 9,10,13,18 0.1 4
compare_key_occupancy repeat-bounded 'b1 a1 a2 b2' 6 1 1,9,13,18 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
compare_key_occupancy repeat-four 'b1 a1 a2 b2' 6,21,2,1 4 2,4,6,7,8,9,13,14,15,18,21 0.1 4
compare_key_occupancy repeat-control 'b1 a1 a2 b2' 6,21,2,1 4 2,6,9,10,11,13,15,18,19,20,21 0.1 4 --no-spill
compare_key_occupancy scale-repeat 'b1 a1 a2 b2' 6 1 13 0.5 3
compare_key_occupancy stress 'a1 b1 b2 a2' 6 1 13 0.75 3
compare_key_occupancy paired 'a1 b1 b2 a2' 14,3,13,12 4 8,9 0.1 8
compare_key_occupancy isolated 'b1 a1 a2 b2' 14,3,13,12 4 9 0.1 8
B=$A compare_key_occupancy matched 'a1 b1 b2 a2' 14,3,13,12 4 8,9 0.1 8
```
