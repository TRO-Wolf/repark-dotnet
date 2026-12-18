# Using the observed key range to size a left join

**At SF 0.25, warm Q13 fell from 992.90 to 270.41 ms (−72.8%) with one worker and default spill limits.** The join buffered 370,919 rows. The query wrote no spill runs, down from 16. Peak tracked memory fell from 52.20 to 27.88 MiB.

## Why the larger input spilled

[Q13](tpch.py) counts orders per customer. Several orders can share one customer key. Each order still consumes a row slot, but only the first one needs a new hash entry. The [original buffered left join](buffered-left-join.md) assumed one entry per row before committing to an in-memory build. This fit at SF 0.1 and exceeded the allowance at SF 0.25.

The [buffer](../../src/QEngine/Operators/Joins/BufferedJoin.cs) now checks the minimum and maximum keys when that worst case first exceeds the allowance. With a single signed integer key, the number of hash entries cannot exceed either the row count or the number of integers in the inclusive range. The calculation widens the keys to 128 bits before subtraction. It ignores nulls for the range and counts every row against the limit.

The first range check includes all retained batches and the pending batch. Each subsequent batch updates the bound. A late outlier can still send the entire prefix and the live iterator to ordinary staging. The same memory allowance applies to both builds. The [planner](../../docs/join-planning.md#keeping-a-left-join-in-arrow) still charges the retained Arrow owners, row references and hash entries. The probe reserves each selected output and frame.

## Focused comparisons

A is the [integer key build](buffered-integer-keys.md). B adds the range bound. Both used installed Release wheels and generated Parquet data. At SF 0.25 we ran A1, B1, B2, A2 on CPU 30. We then used the same core at SF 0.1 with default limits in the same order, followed by tighter limits in B1, A1, A2, B2 order. We repeated SF 0.25 on CPU 19 in B1, A1, A2, B2 order. All four comparisons used one worker and four samples each of cold and warm actions per query per invocation. Finally, a one-worker Q13 run at SF 0.5 on CPU 19 used A1, B1, B2, A2 with three samples of each action per invocation. The [mode guide](README.md#inner-joins-and-analytical-queries) gives the limits.

CPU selection used six three-second samples of both logical siblings per core, ranking cores by their average load plus half their busiest interval. Times in milliseconds include consuming Python results. Medians pool both invocations of each build. Pair columns show the warm change within each order. Sibling activity is the maximum across each set. The [timing guide](tpch.md#timing-and-evidence) describes the separate profiling and answer checks.

| Comparison | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 0.1 | 9 | 212.36 → 212.83 | +0.2% | -0.5% | +1.3% | 375.05 → 365.96 | 3.1% |
| Default | 0.1 | 13 | 83.42 → 82.15 | -1.5% | -2.2% | +3.0% | 199.31 → 199.77 | 3.1% |
| Default | 0.1 | 18 | 150.87 → 150.74 | -0.1% | +0.8% | -1.3% | 327.65 → 328.09 | 3.1% |
| Default | 0.1 | 21 | 166.59 → 166.15 | -0.3% | -0.3% | +0.4% | 343.94 → 346.56 | 3.1% |
| Bounded | 0.1 | 9 | 340.15 → 319.47 | -6.1% | -4.7% | -6.4% | 524.21 → 502.50 | 5.4% |
| Bounded | 0.1 | 13 | 210.80 → 207.02 | -1.8% | -0.1% | -4.4% | 359.59 → 354.81 | 5.4% |
| Bounded | 0.1 | 18 | 171.80 → 166.78 | -2.9% | -2.4% | -6.4% | 359.42 → 338.04 | 5.4% |
| Bounded | 0.1 | 21 | 293.86 → 298.47 | +1.6% | +0.9% | +3.3% | 462.17 → 469.04 | 5.4% |
| Larger | 0.25 | 13 | 992.90 → 270.41 | -72.8% | -72.4% | -72.6% | 1,143.86 → 384.45 | 5.9% |
| Larger | 0.25 | 18 | 404.79 → 399.54 | -1.3% | -0.1% | -2.6% | 588.86 → 588.09 | 5.9% |
| Scale repeat | 0.25 | 13 | 942.29 → 240.47 | -74.5% | -74.9% | -74.0% | 1,075.07 → 347.06 | 2.0% |
| Scale repeat | 0.25 | 18 | 396.71 → 402.77 | +1.5% | +0.7% | +2.6% | 568.96 → 572.05 | 2.0% |
| SF 0.5 | 0.5 | 13 | 2,100.09 → 2,152.06 | +2.5% | +1.1% | +4.2% | 1,890.24 → 1,948.94 | 2.2% |

On the first SF 0.25 comparison Q13 improved by more than 72% in each warm pair. Cold time fell from 1,143.86 to 384.45 ms. Q18 improved by 1.3% warm.

At SF 0.1 under default limits, both builds already buffered all 148,318 build rows for Q13. The warm improvement was 1.5% and the orders disagreed. Q9, Q18 and Q21 each moved by 0.3% or less.

With a 32,768-row cap both builds returned to staging in Q13, which was 1.8% faster. Q9 and Q18 were also faster, while Q21 rose 1.6% with both orders slower. None of these comparisons demonstrated a switch to an in-memory left join at this cap.

The repeat on a different physical core reversed the run order. Q13 improved 74.5% warm, from 942.29 to 240.47 ms. Cold time fell from 1,075.07 to 347.06 ms. On that core Q18 rose 1.5% warm with both orders slower.

**At SF 0.5 the benefit disappeared.** The build outgrew even the range estimate. Both orders were slower, with a pooled increase of 2.5% warm and 3.1% cold.

## Join work

The tables include Q13 and Q18 and any other query whose buffered left row count changed. Buffered counts left join build rows transferred to a typed hash table. Partial input counts rows that went through the partial aggregator. Fallbacks count returns to sorting after detecting a decrease in partial keys. The last column counts spill runs across the whole query. A single value means all four profiles agreed. A slash separates invocations 1 and 2 if they differed within a build.

| Comparison | Q | Buffered | Partial input | Fallbacks | Spill runs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Default | 13 | 148,318 | 111,365 | 0 | 0 |
| Default | 18 | 0 | 584,179 | 0 | 0 |
| Bounded | 13 | 0 | 132,479 | 1 | 16 |
| Bounded | 18 | 0 | 592,388 | 0 | 1 |
| Larger | 13 | 0 → 370,919 | 341,263 → 341,734 | 1 → 0 | 16 → 0 |
| Larger | 18 | 0 | 1,483,186 | 0 | 0 |
| Scale repeat | 13 | 0 → 370,919 | 341,263 → 341,734 | 1 → 0 | 16 → 0 |
| Scale repeat | 18 | 0 | 1,483,186 | 0 | 0 |
| SF 0.5 | 13 | 0 | 725,139 | 1 | 16 |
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
| Default | 13 | 39.92 → 40.32 | 17.24 → 17.27 | 13.57 → 13.57 | 122.12 → 130.48 | 0.00 → 0.00 |
| Default | 18 | 27.30 → 30.85 | 36.32 → 36.33 | 25.20 → 25.20 | 159.34 → 147.90 | 0.00 → 0.00 |
| Bounded | 13 | 148.22 → 144.42 | 59.43 → 59.43 | 9.71 → 9.71 | 125.65 → 128.77 | 2.52 → 2.52 |
| Bounded | 18 | 33.93 → 33.40 | 21.87 → 21.87 | 7.87 → 7.87 | 123.07 → 122.32 | 3.66 → 3.66 |
| Larger | 13 | 776.90 → 144.70 | 185.10 → 39.51 | 52.20 → 27.88 | 200.96 → 125.75 | 6.29 → 0.00 |
| Larger | 18 | 99.52 → 82.78 | 74.95 → 74.95 | 46.36 → 46.36 | 170.52 → 168.03 | 0.00 → 0.00 |
| Scale repeat | 13 | 765.51 → 128.00 | 185.10 → 39.50 | 52.20 → 27.88 | 201.03 → 141.93 | 6.29 → 0.00 |
| Scale repeat | 18 | 91.90 → 102.48 | 74.95 → 74.95 | 46.36 → 46.36 | 174.09 → 176.99 | 0.00 → 0.00 |
| SF 0.5 | 13 | 2,097.22 → 2,182.29 | 312.05 → 310.70 | 52.20 → 57.89 | 173.54 → 214.76 | 12.60 → 12.60 |
| spill | 13 | 39.19 → 38.68 | 17.24 → 17.27 | 13.57 → 13.57 | 121.49 → 130.62 | 0.00 → 0.00 |
| spill | 18 | 26.08 → 25.71 | 36.32 → 36.32 | 25.20 → 25.20 | 152.04 → 154.40 | 0.00 → 0.00 |
| bounded | 13 | 137.03 → 140.81 | 59.43 → 59.43 | 9.71 → 9.71 | 131.90 → 127.78 | 2.52 → 2.52 |
| bounded | 18 | 33.13 → 30.42 | 21.87 → 21.86 | 7.87 → 7.87 | 124.79 → 132.23 | 3.66 → 3.66 |
| parallel-spill | 13 | 36.99 → 35.36 | 17.05 → 17.05 | 16.30 → 16.30 | 180.45 → 189.37 | 0.00 → 0.00 |
| parallel-spill | 18 | 35.15 → 35.44 | 36.39 → 36.41 | 25.20 → 25.20 | 218.79 → 215.71 | 0.00 → 0.00 |
| parallel | 13 | 27.97 → 32.81 | 19.38 → 19.36 | 13.28 → 13.28 | 177.90 → 179.02 | 0.00 → 0.00 |
| parallel | 18 | 18.42 → 14.52 | 30.62 → 30.30 | 53.33 → 53.33 | 207.04 → 227.12 | 0.00 → 0.00 |
| Repeat spill | 13 | 39.33 → 38.42 | 17.29 → 17.24 | 13.57 → 13.57 | 129.79 → 120.14 | 0.00 → 0.00 |
| Repeat spill | 18 | 27.19 → 26.91 | 36.32 → 36.32 | 25.20 → 25.20 | 148.92 → 144.94 | 0.00 → 0.00 |
| Repeat bounded | 13 | 139.82 → 141.95 | 59.43 → 59.43 | 9.71 → 9.71 | 122.81 → 124.72 | 2.52 → 2.52 |
| Repeat bounded | 18 | 32.15 → 31.59 | 21.87 → 21.86 | 7.87 → 7.87 | 124.56 → 132.61 | 3.66 → 3.66 |
| Repeat parallel-spill | 13 | 37.64 → 36.16 | 17.05 → 17.08 | 16.30 → 16.30 | 182.76 → 186.09 | 0.00 → 0.00 |
| Repeat parallel-spill | 18 | 43.30 → 39.58 | 36.42 → 36.43 | 25.20 → 25.20 | 201.31 → 202.21 | 0.00 → 0.00 |
| Repeat parallel | 13 | 31.49 → 31.77 | 19.39 → 19.39 | 13.28 → 13.28 | 183.73 → 179.54 | 0.00 → 0.00 |
| Repeat parallel | 18 | 13.88 → 14.20 | 30.30 → 30.60 | 53.33 → 53.33 | 206.30 → 212.27 | 0.00 → 0.00 |

At SF 0.25 Q13 wrote 6,288,224 bytes on A. On B the original probe order survived the join, avoiding both partition writes and a later sort. Join work fell from 776.90 to 144.70 ms. The worker allocated 145.59 MB less and its peak working set fell from 200.96 to 125.75 MiB.

The different row order also changed which customers entered the [adaptive groups](../../docs/adaptive-aggregation.md) first. Across the aggregates, both builds created 4,135 resident groups and processed 420,921 rows. On B, 471 more rows went to the partial aggregator. Both builds produced 33,404 partials. B verified every partial as a complete group. A returned to sorting once.

At SF 0.1 with default limits the peak tracked charge stayed at 13.57 MiB in Q13, but worker peak memory rose by 8.36 MiB. With the tighter limits both builds wrote 16 runs and 2.52 MB. Tracked state peaked at 9.71 MiB.

The SF 0.25 repeat showed the same switch from 16 runs to none. Join work fell from 765.51 to 128.00 ms, and the tracked peak again fell to 27.88 MiB.

At SF 0.5 both builds returned to staging, wrote 16 runs and needed a sort. The longer prefix increased peak tracked memory from 52.20 to 57.89 MiB. Worker peak rose from 173.54 to 214.76 MiB. Spill writes rose by 1,296 bytes, from 12,600,768 to 12,602,064. The interval still charges for every possible customer key between the extremes, including keys absent from the build.

### Reference time

These warm medians use the same B1 and B2 invocations. The DuckDB reference runs first, in process with a 512 MB limit. The worker uses Spark SQL, a separate .NET process and a retained-state limit. Both consume Python results. Query formulations, process boundaries and budgets differ.

| Comparison | Q | QEngine B ms | DuckDB ms | B / DuckDB |
| --- | ---: | ---: | ---: | ---: |
| Default | 13 | 82.15 | 29.84 | 2.75× |
| Default | 18 | 150.74 | 31.33 | 4.81× |
| Bounded | 13 | 207.02 | 29.55 | 7.01× |
| Bounded | 18 | 166.78 | 30.31 | 5.50× |
| Larger | 13 | 270.41 | 78.70 | 3.44× |
| Larger | 18 | 399.54 | 80.20 | 4.98× |
| Scale repeat | 13 | 240.47 | 70.98 | 3.39× |
| Scale repeat | 18 | 402.77 | 79.26 | 5.08× |
| SF 0.5 | 13 | 2152.06 | 153.28 | 14.04× |
| spill | 13 | 80.08 | 29.44 | 2.72× |
| spill | 18 | 151.87 | 33.20 | 4.57× |
| bounded | 13 | 204.38 | 32.06 | 6.37× |
| bounded | 18 | 168.92 | 29.91 | 5.65× |
| parallel-spill | 13 | 78.88 | 19.36 | 4.07× |
| parallel-spill | 18 | 143.82 | 22.09 | 6.51× |
| parallel | 13 | 65.76 | 17.53 | 3.75× |
| parallel | 18 | 74.17 | 23.73 | 3.13× |
| Repeat spill | 13 | 80.49 | 29.37 | 2.74× |
| Repeat spill | 18 | 147.73 | 30.34 | 4.87× |
| Repeat bounded | 13 | 203.45 | 29.44 | 6.91× |
| Repeat bounded | 18 | 167.49 | 31.61 | 5.30× |
| Repeat parallel-spill | 13 | 85.71 | 16.28 | 5.27× |
| Repeat parallel-spill | 18 | 151.14 | 23.62 | 6.40× |
| Repeat parallel | 13 | 73.40 | 18.73 | 3.92× |
| Repeat parallel | 18 | 78.78 | 22.34 | 3.53× |

## All 22 queries

Each mode ran A1, B1, B2, A2 with two cold and two warm samples per query per invocation. Each total sums per-query medians in milliseconds over four samples per wheel. All modes used SF 0.1. The one-worker modes used CPU 21 and the four-worker modes used CPUs 21, 27, 18 and 25. The [mode guide](README.md#inner-joins-and-analytical-queries) lists the configured limits. The parallel control disabled spill.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 2,184.93 → 2,177.00 | -0.4% | 5,735.63 → 5,699.07 | -0.6% | 3, 9, 10, 11, 12 |
| bounded | 2,678.79 → 2,691.01 | +0.5% | 6,283.73 → 6,240.54 | -0.7% | 9, 10 |
| parallel-spill | 2,158.93 → 2,210.20 | +2.4% | 5,843.92 → 5,749.17 | -1.6% | 1, 5, 7, 8, 10, 12, 14, 16, 19 |
| parallel | 1,546.33 → 1,487.25 | -3.8% | 5,199.58 → 5,190.45 | -0.2% | 11 |

At SF 0.1 the number of buffered left join rows was unchanged in all 88 mode and query combinations. Only Q13 used a buffered left join, with 148,318 rows at the default limits on both one and four workers. Its warm times changed by −0.2% and +1.8% respectively, with mixed directions in both modes.

Q9 and Q10 were slower in both orders with one worker under both budgets. The largest increase in the sum of warm medians was 2.4% on four workers with spill enabled. Q1, Q7 and Q8 accounted for 38.60 ms of the 51.27 ms increase. The no-spill control moved 3.8% in the opposite direction. This comparison shows no broad improvement at the smaller scale.

The allocation, GC pause and spill write columns sum per-query medians. Peak columns show the maximum over the two sets of 22 profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 497.3 → 497.4 | 210.0 → 202.7 | 68.9 → 68.9 | 0.0 → 0.0 | 0.0 → 0.0 | 178.4 → 180.8 |
| bounded | 572.0 → 571.9 | 261.9 → 262.0 | 19.0 → 19.0 | 33.7 → 33.7 | 7.7 → 7.6 | 173.8 → 184.7 |
| parallel-spill | 498.0 → 498.1 | 262.8 → 251.3 | 68.9 → 68.9 | 0.0 → 0.0 | 0.0 → 0.0 | 253.1 → 238.3 |
| parallel | 345.7 → 345.5 | 206.2 → 207.3 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 225.3 → 232.7 |

### Spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 178.20 → 173.06 | -5.14 | 0.971 | -3.8% | -1.7% | 177.67 → 172.12 | 329.60 → 331.41 | +1.81 | 1.005 |
| 2 | 68.90 → 68.40 | -0.51 | 0.993 | -0.7% | -0.2% | 68.28 → 67.84 | 234.72 → 233.85 | -0.86 | 0.996 |
| 3 | 89.01 → 93.18 | +4.16 | 1.047 | +6.0% | +2.1% | 88.53 → 92.72 | 262.38 → 265.77 | +3.39 | 1.013 |
| 4 | 44.02 → 43.13 | -0.89 | 0.980 | -2.7% | -1.4% | 43.61 → 42.77 | 192.28 → 188.04 | -4.24 | 0.978 |
| 5 | 103.86 → 103.87 | +0.01 | 1.000 | +0.7% | -1.2% | 103.45 → 103.41 | 273.67 → 277.54 | +3.87 | 1.014 |
| 6 | 35.57 → 34.98 | -0.59 | 0.983 | -1.1% | -2.6% | 35.17 → 34.61 | 178.07 → 174.79 | -3.28 | 0.982 |
| 7 | 87.19 → 86.60 | -0.59 | 0.993 | +1.3% | -3.5% | 86.76 → 86.17 | 258.18 → 257.99 | -0.20 | 0.999 |
| 8 | 88.40 → 87.11 | -1.29 | 0.985 | -2.3% | +2.3% | 87.96 → 86.61 | 271.32 → 271.74 | +0.42 | 1.002 |
| 9 | 201.73 → 206.36 | +4.63 | 1.023 | +0.4% | +8.6% | 201.03 → 205.70 | 362.31 → 363.87 | +1.57 | 1.004 |
| 10 | 194.53 → 198.45 | +3.92 | 1.020 | +2.1% | +1.7% | 194.00 → 197.92 | 378.46 → 369.49 | -8.97 | 0.976 |
| 11 | 38.88 → 40.05 | +1.17 | 1.030 | +0.6% | +4.6% | 35.74 → 36.90 | 199.56 → 197.48 | -2.08 | 0.990 |
| 12 | 60.86 → 61.39 | +0.53 | 1.009 | +0.3% | +0.0% | 60.47 → 61.02 | 218.67 → 213.19 | -5.48 | 0.975 |
| 13 | 80.28 → 80.08 | -0.20 | 0.998 | -0.9% | +0.2% | 79.86 → 79.72 | 195.79 → 194.73 | -1.06 | 0.995 |
| 14 | 81.04 → 80.05 | -0.99 | 0.988 | -2.5% | +0.0% | 80.65 → 79.65 | 231.21 → 227.92 | -3.29 | 0.986 |
| 15 | 50.69 → 50.57 | -0.12 | 0.998 | +0.2% | -0.3% | 49.82 → 50.15 | 214.60 → 212.11 | -2.49 | 0.988 |
| 16 | 72.93 → 72.21 | -0.72 | 0.990 | -1.8% | -0.3% | 71.09 → 70.32 | 225.15 → 225.42 | +0.27 | 1.001 |
| 17 | 161.82 → 155.73 | -6.09 | 0.962 | -2.5% | -4.6% | 161.41 → 155.28 | 316.59 → 315.34 | -1.25 | 0.996 |
| 18 | 149.75 → 151.87 | +2.12 | 1.014 | -0.5% | +3.7% | 149.24 → 151.36 | 321.87 → 321.21 | -0.66 | 0.998 |
| 19 | 84.28 → 82.14 | -2.15 | 0.975 | -12.6% | -2.0% | 83.86 → 81.75 | 249.71 → 242.71 | -7.01 | 0.972 |
| 20 | 105.00 → 102.68 | -2.32 | 0.978 | -1.2% | -1.8% | 104.61 → 102.26 | 281.67 → 278.97 | -2.70 | 0.990 |
| 21 | 165.91 → 162.55 | -3.36 | 0.980 | -2.0% | -2.2% | 165.48 → 162.07 | 337.74 → 336.14 | -1.60 | 0.995 |
| 22 | 42.08 → 42.57 | +0.49 | 1.012 | -1.1% | +3.0% | 41.69 → 42.14 | 202.08 → 199.36 | -2.72 | 0.987 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 173.30 → 171.91 | -1.39 | 0.992 | +0.2% | -2.2% | 172.76 → 171.39 | 331.13 → 327.26 | -3.88 | 0.988 |
| 2 | 65.82 → 65.97 | +0.15 | 1.002 | -0.9% | +0.8% | 65.23 → 65.41 | 240.91 → 236.79 | -4.12 | 0.983 |
| 3 | 91.70 → 92.80 | +1.10 | 1.012 | -1.2% | +12.7% | 91.23 → 92.34 | 266.21 → 271.06 | +4.85 | 1.018 |
| 4 | 99.59 → 97.44 | -2.15 | 0.978 | -2.0% | -2.1% | 99.23 → 97.08 | 262.63 → 253.17 | -9.46 | 0.964 |
| 5 | 104.41 → 105.12 | +0.71 | 1.007 | +0.7% | -0.4% | 103.99 → 104.73 | 276.14 → 274.35 | -1.79 | 0.994 |
| 6 | 35.60 → 35.12 | -0.48 | 0.987 | -1.1% | -3.5% | 35.20 → 34.72 | 176.78 → 180.09 | +3.31 | 1.019 |
| 7 | 86.80 → 86.75 | -0.05 | 0.999 | +3.4% | -3.0% | 86.38 → 85.75 | 260.59 → 264.67 | +4.08 | 1.016 |
| 8 | 90.76 → 88.35 | -2.41 | 0.973 | +1.4% | -4.9% | 90.30 → 87.87 | 275.16 → 269.19 | -5.97 | 0.978 |
| 9 | 308.42 → 317.10 | +8.68 | 1.028 | +2.2% | +1.6% | 307.78 → 316.48 | 482.73 → 485.46 | +2.73 | 1.006 |
| 10 | 205.18 → 216.07 | +10.88 | 1.053 | +4.5% | +5.1% | 204.66 → 215.55 | 386.15 → 385.15 | -1.00 | 0.997 |
| 11 | 40.24 → 40.53 | +0.29 | 1.007 | +1.7% | -0.5% | 37.10 → 37.39 | 202.37 → 198.56 | -3.81 | 0.981 |
| 12 | 60.59 → 60.86 | +0.27 | 1.005 | +1.3% | -1.7% | 60.21 → 60.48 | 215.88 → 207.91 | -7.97 | 0.963 |
| 13 | 202.34 → 204.38 | +2.04 | 1.010 | +1.8% | -2.5% | 201.92 → 203.95 | 341.36 → 346.42 | +5.07 | 1.015 |
| 14 | 80.76 → 80.58 | -0.18 | 0.998 | +0.6% | -0.6% | 80.37 → 80.15 | 228.59 → 229.17 | +0.58 | 1.003 |
| 15 | 51.21 → 49.52 | -1.69 | 0.967 | -1.8% | -4.3% | 50.78 → 49.14 | 214.61 → 208.43 | -6.18 | 0.971 |
| 16 | 72.95 → 72.72 | -0.24 | 0.997 | -2.0% | +0.1% | 70.99 → 71.00 | 223.51 → 219.85 | -3.66 | 0.984 |
| 17 | 158.84 → 160.61 | +1.76 | 1.011 | -0.3% | +1.7% | 158.43 → 160.19 | 317.25 → 312.35 | -4.89 | 0.985 |
| 18 | 168.09 → 168.92 | +0.83 | 1.005 | +0.8% | -1.0% | 167.64 → 168.45 | 337.97 → 333.39 | -4.59 | 0.986 |
| 19 | 83.12 → 82.42 | -0.69 | 0.992 | +0.5% | -3.7% | 82.73 → 82.04 | 242.14 → 241.36 | -0.79 | 0.997 |
| 20 | 164.04 → 159.50 | -4.54 | 0.972 | -2.2% | -15.4% | 163.62 → 159.13 | 345.87 → 342.12 | -3.75 | 0.989 |
| 21 | 291.99 → 290.86 | -1.13 | 0.996 | +1.2% | -1.5% | 291.59 → 290.45 | 459.35 → 453.78 | -5.57 | 0.988 |
| 22 | 43.03 → 43.49 | +0.46 | 1.011 | +3.1% | -2.0% | 42.62 → 43.01 | 196.38 → 200.01 | +3.62 | 1.018 |

### Parallel-spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 156.22 → 173.69 | +17.47 | 1.112 | +9.5% | +36.1% | 155.62 → 173.16 | 305.34 → 304.33 | -1.00 | 0.997 |
| 2 | 69.26 → 68.97 | -0.29 | 0.996 | -0.5% | -0.7% | 68.56 → 68.15 | 239.23 → 233.66 | -5.57 | 0.977 |
| 3 | 87.66 → 86.59 | -1.07 | 0.988 | -0.8% | -0.8% | 87.20 → 86.00 | 271.18 → 267.95 | -3.23 | 0.988 |
| 4 | 46.99 → 41.17 | -5.82 | 0.876 | -21.4% | -4.5% | 46.56 → 40.85 | 206.22 → 196.58 | -9.65 | 0.953 |
| 5 | 97.66 → 98.02 | +0.36 | 1.004 | +1.4% | +0.2% | 97.31 → 97.62 | 287.57 → 282.72 | -4.85 | 0.983 |
| 6 | 39.20 → 38.00 | -1.20 | 0.969 | +6.6% | -9.6% | 38.82 → 37.46 | 196.19 → 187.20 | -8.99 | 0.954 |
| 7 | 79.66 → 90.05 | +10.40 | 1.131 | +19.6% | +6.6% | 79.30 → 89.67 | 282.83 → 257.37 | -25.47 | 0.910 |
| 8 | 88.34 → 99.07 | +10.73 | 1.121 | +16.8% | +6.1% | 87.92 → 98.56 | 284.68 → 268.86 | -15.81 | 0.944 |
| 9 | 213.90 → 219.50 | +5.59 | 1.026 | -5.2% | +2.4% | 213.11 → 218.57 | 352.23 → 345.12 | -7.11 | 0.980 |
| 10 | 181.70 → 190.18 | +8.48 | 1.047 | +4.2% | +4.4% | 181.17 → 189.69 | 354.01 → 358.37 | +4.37 | 1.012 |
| 11 | 42.63 → 42.33 | -0.30 | 0.993 | -5.5% | +1.5% | 38.83 → 38.48 | 210.72 → 203.04 | -7.68 | 0.964 |
| 12 | 61.23 → 68.53 | +7.31 | 1.119 | +13.4% | +4.2% | 60.83 → 68.10 | 229.65 → 225.19 | -4.46 | 0.981 |
| 13 | 77.46 → 78.88 | +1.41 | 1.018 | -3.8% | +8.3% | 77.07 → 78.29 | 202.89 → 198.62 | -4.27 | 0.979 |
| 14 | 76.51 → 78.69 | +2.18 | 1.028 | +1.5% | +5.4% | 75.95 → 78.20 | 230.40 → 233.89 | +3.49 | 1.015 |
| 15 | 46.52 → 43.62 | -2.91 | 0.938 | +2.3% | -9.7% | 46.13 → 43.22 | 217.47 → 213.91 | -3.56 | 0.984 |
| 16 | 73.78 → 76.05 | +2.27 | 1.031 | +1.9% | +1.7% | 71.65 → 73.56 | 229.77 → 230.63 | +0.86 | 1.004 |
| 17 | 171.40 → 167.01 | -4.40 | 0.974 | +4.4% | -10.1% | 171.05 → 166.60 | 342.36 → 330.53 | -11.82 | 0.965 |
| 18 | 145.63 → 143.82 | -1.81 | 0.988 | -3.4% | +1.4% | 145.10 → 143.33 | 318.04 → 325.59 | +7.56 | 1.024 |
| 19 | 85.73 → 92.11 | +6.38 | 1.074 | +1.3% | +8.4% | 85.38 → 91.57 | 246.99 → 249.13 | +2.14 | 1.009 |
| 20 | 100.78 → 100.77 | -0.01 | 1.000 | -5.2% | +1.8% | 100.31 → 100.25 | 280.76 → 284.08 | +3.32 | 1.012 |
| 21 | 173.42 → 166.67 | -6.75 | 0.961 | -6.0% | -10.2% | 172.90 → 166.27 | 347.81 → 339.92 | -7.89 | 0.977 |
| 22 | 43.27 → 46.50 | +3.23 | 1.075 | +30.3% | -3.0% | 42.87 → 46.10 | 207.59 → 212.47 | +4.88 | 1.023 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 79.27 → 78.23 | -1.04 | 0.987 | +8.3% | -5.8% | 78.84 → 77.92 | 247.71 → 231.92 | -15.79 | 0.936 |
| 2 | 28.29 → 26.72 | -1.58 | 0.944 | -13.6% | -1.5% | 27.77 → 26.26 | 194.39 → 190.59 | -3.80 | 0.980 |
| 3 | 69.15 → 59.34 | -9.81 | 0.858 | -10.3% | -18.0% | 68.74 → 58.82 | 238.83 → 238.25 | -0.58 | 0.998 |
| 4 | 38.20 → 39.10 | +0.90 | 1.023 | +2.5% | -0.3% | 37.94 → 38.85 | 195.55 → 187.73 | -7.82 | 0.960 |
| 5 | 68.77 → 63.44 | -5.33 | 0.923 | -9.1% | -8.8% | 68.58 → 63.16 | 242.71 → 241.46 | -1.24 | 0.995 |
| 6 | 40.24 → 40.63 | +0.39 | 1.010 | +28.9% | -18.5% | 39.96 → 40.42 | 192.24 → 182.40 | -9.84 | 0.949 |
| 7 | 60.74 → 58.27 | -2.47 | 0.959 | -7.5% | -3.0% | 60.48 → 58.05 | 244.59 → 246.75 | +2.16 | 1.009 |
| 8 | 71.90 → 67.75 | -4.15 | 0.942 | -4.7% | -3.3% | 71.59 → 67.37 | 267.52 → 252.12 | -15.40 | 0.942 |
| 9 | 132.12 → 128.01 | -4.11 | 0.969 | +2.8% | -0.3% | 131.61 → 126.14 | 292.92 → 292.22 | -0.70 | 0.998 |
| 10 | 99.09 → 95.32 | -3.77 | 0.962 | +2.8% | -7.3% | 98.66 → 94.96 | 271.75 → 293.81 | +22.06 | 1.081 |
| 11 | 31.37 → 32.13 | +0.76 | 1.024 | +0.3% | +1.1% | 27.69 → 29.24 | 195.24 → 198.06 | +2.82 | 1.014 |
| 12 | 65.96 → 65.37 | -0.60 | 0.991 | +5.5% | -10.5% | 65.65 → 65.14 | 233.73 → 236.17 | +2.44 | 1.010 |
| 13 | 68.57 → 65.76 | -2.81 | 0.959 | -13.1% | +6.1% | 68.27 → 65.52 | 198.35 → 197.21 | -1.14 | 0.994 |
| 14 | 49.71 → 47.11 | -2.60 | 0.948 | -11.7% | -6.2% | 49.45 → 46.90 | 208.76 → 201.94 | -6.82 | 0.967 |
| 15 | 43.32 → 42.92 | -0.40 | 0.991 | -6.4% | +4.3% | 43.13 → 42.67 | 217.39 → 224.01 | +6.62 | 1.030 |
| 16 | 34.79 → 33.52 | -1.26 | 0.964 | -7.1% | +1.4% | 33.44 → 32.10 | 198.12 → 190.52 | -7.60 | 0.962 |
| 17 | 124.87 → 122.40 | -2.47 | 0.980 | -4.3% | +10.7% | 124.50 → 122.17 | 290.48 → 284.11 | -6.37 | 0.978 |
| 18 | 78.08 → 74.17 | -3.91 | 0.950 | -8.5% | -4.4% | 77.78 → 73.82 | 260.70 → 256.89 | -3.81 | 0.985 |
| 19 | 77.15 → 77.77 | +0.62 | 1.008 | +7.0% | -2.7% | 76.89 → 77.52 | 248.30 → 263.66 | +15.36 | 1.062 |
| 20 | 73.13 → 74.96 | +1.83 | 1.025 | +8.0% | -3.5% | 72.88 → 74.66 | 255.42 → 257.23 | +1.81 | 1.007 |
| 21 | 168.23 → 154.02 | -14.21 | 0.916 | -12.2% | +14.2% | 168.03 → 153.66 | 307.08 → 316.34 | +9.26 | 1.030 |
| 22 | 43.37 → 40.33 | -3.04 | 0.930 | -9.2% | -3.5% | 43.05 → 39.91 | 197.80 → 207.07 | +9.27 | 1.047 |

### Repeated comparisons

The repeat used CPU 19 for one worker and CPUs 19, 10, 22 and 6 for four. Each invocation measured four cold and four warm actions per query at SF 0.1. Every mode ran B1, A1, A2, B2, reversing the orders used for the first set.

We repeated Q9, Q13, Q18 and every query whose buffered left build count changed in each mode, adding Q15 and Q21 on four workers. A query also joined the repeat if both pairs were slower and the pooled increase reached 3 ms or 4%, or if the pooled increase reached 12 ms or 15% regardless of order. Selection used unrounded medians.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 3 | 90.54 → 91.08 | +0.6% | +3.0% | -2.6% | 263.34 → 265.27 | 2.3% |
| spill | 9 | 204.32 → 206.61 | +1.1% | +1.2% | -2.0% | 361.96 → 364.18 | 2.3% |
| spill | 10 | 193.24 → 195.11 | +1.0% | +3.3% | -0.6% | 363.59 → 366.05 | 2.3% |
| spill | 13 | 79.48 → 80.49 | +1.3% | +0.1% | +2.1% | 193.80 → 195.54 | 2.3% |
| spill | 18 | 149.49 → 147.73 | -1.2% | -1.7% | -1.2% | 324.72 → 322.31 | 2.3% |
| bounded | 9 | 307.30 → 314.37 | +2.3% | +1.5% | +3.6% | 479.77 → 490.91 | 2.2% |
| bounded | 10 | 214.45 → 216.76 | +1.1% | +1.4% | +1.9% | 386.57 → 390.54 | 2.2% |
| bounded | 13 | 201.93 → 203.45 | +0.8% | +0.9% | +0.5% | 347.39 → 344.94 | 2.2% |
| bounded | 18 | 167.24 → 167.49 | +0.2% | -3.1% | +0.3% | 338.22 → 337.12 | 2.2% |
| parallel-spill | 1 | 157.95 → 159.62 | +1.1% | +6.2% | +1.8% | 316.40 → 311.90 | 8.1% |
| parallel-spill | 7 | 97.03 → 102.05 | +5.2% | +4.8% | +5.8% | 296.36 → 295.60 | 8.1% |
| parallel-spill | 8 | 102.56 → 97.29 | -5.1% | -2.2% | -6.0% | 287.83 → 296.42 | 8.1% |
| parallel-spill | 9 | 252.74 → 267.71 | +5.9% | -5.5% | +16.4% | 379.58 → 369.62 | 8.1% |
| parallel-spill | 10 | 195.63 → 183.16 | -6.4% | -0.4% | -9.8% | 385.76 → 378.08 | 8.1% |
| parallel-spill | 12 | 72.83 → 72.25 | -0.8% | -1.7% | +2.9% | 237.64 → 233.35 | 8.1% |
| parallel-spill | 13 | 87.64 → 85.71 | -2.2% | -3.2% | +0.8% | 218.79 → 215.66 | 8.1% |
| parallel-spill | 15 | 54.67 → 57.04 | +4.3% | +7.4% | +4.3% | 231.60 → 238.77 | 8.1% |
| parallel-spill | 18 | 150.36 → 151.14 | +0.5% | +3.7% | -5.4% | 335.78 → 332.15 | 8.1% |
| parallel-spill | 19 | 89.72 → 93.21 | +3.9% | -2.5% | +11.5% | 256.64 → 267.01 | 8.1% |
| parallel-spill | 21 | 190.54 → 182.99 | -4.0% | +5.2% | -8.8% | 352.75 → 357.83 | 8.1% |
| parallel | 9 | 150.00 → 150.92 | +0.6% | +2.5% | -1.7% | 307.82 → 302.71 | 12.6% |
| parallel | 13 | 74.23 → 73.40 | -1.1% | -1.8% | -4.7% | 203.25 → 204.12 | 12.6% |
| parallel | 15 | 54.60 → 47.49 | -13.0% | -12.9% | -15.2% | 233.56 → 227.08 | 12.6% |
| parallel | 18 | 81.39 → 78.78 | -3.2% | -6.4% | -3.7% | 265.67 → 263.40 | 12.6% |
| parallel | 21 | 167.10 → 165.40 | -1.0% | +1.5% | -2.1% | 326.31 → 328.65 | 12.6% |

The five selected single-worker queries took 0.6% longer in total on the second core. At default limits Q9 and Q10 rose by about 1% with mixed directions. The increases persisted under the tighter budget. Q9 rose 2.3% and Q10 rose 1.1%, with both orders slower again. Neither query buffered a left join. Q13 rose 1.3% at default limits and 0.8% under the tighter limit, with both orders slower. The scale at which a previously spilling build fits in memory matters.

With four workers and spill enabled the 11 selected queries totaled 1,451.67 → 1,452.16 ms. The increases in Q1 and Q7 narrowed to 1.1% and 5.2%. Both remained slower in each order. Q8 and Q10 reversed direction. Q9 rose 5.9% with conflicting orders. Q15 rose 4.3% in this repeat after falling 6.2% in the first run.

The five no-spill controls fell 2.1% in total. Q15 fell 13.0% in this repeat even though the control bypasses the new admission check. Its results varied too much across comparisons to attribute a change to the range check.

## Verification

The [native tests](../../tests/QEngine.Tests/BufferedLeftJoinTests.cs) exercise sliced integer inputs, the admission boundary at 80 and 96 KiB, one-pass handoff, a wide parent, cancellation, output limits and cleanup. The [Python tests](../../tests/joins/test_buffered_left_join.py) span both signed widths, duplicates across batches, all-null inputs, sparse keys, row pressure and extreme keys at the start, middle or end of a build.

We also checked both installed wheels against DuckDB on 36 generated cases per build. These used the nine key distributions and both widths from the Python range test, once with the DataFrame join and once with Spark SQL. We made the Int64 payload null at every index divisible by 31 and compared multisets of keys, probe ordinals and payloads. Both builds used a 512 KiB memory limit.

B buffered 12 builds and A buffered none. For those 12 cases the maximum tracked peak fell from 132,008 to 100,416 bytes. Holding a longer prefix can cost more on fallback. The peak across the late outlier and row limit cases rose from 132,008 to 151,232 bytes. All cases released the tracked reservations and left no files in the spill directory.

Both installed Release wheels passed DuckDB answer checks in both execution orders. Comparisons checked the inputs, answers and release of tracked state. The Release build passed all 2,982 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,125 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. On CPython 3.10.20 with PyArrow 18.0.0 a minimal install passed A → B → A and rejected a check for the wrong host after rollback.

All data tests used generated data or local fixtures, loopback-only isolation and a resource supervisor with floors of 16 GiB available RAM and 20 GiB free disk. The table gives sampled extremes for the benchmark processes.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Default | 562.4 | 104.1 | 420.3 |
| Bounded | 562.4 | 99.4 | 420.3 |
| Larger | 640.7 | 83.0 | 416.9 |
| Scale repeat | 641.2 | 103.4 | 424.9 |
| SF 0.5 | 843.0 | 103.1 | 424.8 |
| spill | 591.3 | 99.7 | 426.5 |
| bounded | 580.4 | 104.4 | 426.5 |
| parallel-spill | 615.9 | 103.9 | 426.5 |
| parallel | 594.9 | 103.0 | 426.0 |
| Repeat spill | 562.7 | 98.5 | 425.3 |
| Repeat bounded | 562.5 | 99.4 | 425.2 |
| Repeat parallel-spill | 565.5 | 100.9 | 425.0 |
| Repeat parallel | 564.6 | 102.9 | 424.6 |

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. Both development wheels carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `d7599df9cb4dd2ddc6713b467c6047c3d0900a0c` | `fc4a96eb0b00ef40fcf9e6b8e868dd16b69961bd4a0f8bd91bfd6f61d6b12073` |
| B | `c1b7116b04d59de8c10a921dc474e34ebd972009` | `d6a17d136398953ab75da959c7dea822615e1fd9364f188d18b58d6abce3483d` |

Set `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(21 27 18 25)

supervise_left_range() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

compare_left_range() {
  local name=$1 order=$2 affinity=$3 width=$4 queries=$5 scale=$6 runs=$7 id py pair
  shift 7
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_left_range "$name-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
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

compare_left_range larger 'a1 b1 b2 a2' 30 1 13,18 0.25 4
compare_left_range focused 'a1 b1 b2 a2' 30 1 9,13,18,21 0.1 4
compare_left_range tighter 'b1 a1 a2 b2' 30 1 9,13,18,21 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
for mode in spill bounded parallel-spill parallel; do
  supervise_left_range "matrix-$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
compare_left_range repeat-spill 'b1 a1 a2 b2' 19 1 3,9,10,13,18 0.1 4
compare_left_range repeat-bounded 'b1 a1 a2 b2' 19 1 9,10,13,18 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
compare_left_range repeat-four 'b1 a1 a2 b2' 19,10,22,6 4 1,7,8,9,10,12,13,15,18,19,21 0.1 4
compare_left_range repeat-control 'b1 a1 a2 b2' 19,10,22,6 4 9,13,15,18,21 0.1 4 --no-spill
compare_left_range scale-repeat 'b1 a1 a2 b2' 19 1 13,18 0.25 4
compare_left_range stress 'a1 b1 b2 a2' 19 1 13 0.5 3
```
