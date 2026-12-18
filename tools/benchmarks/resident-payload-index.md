# Keeping a large fixed-width payload index in memory

**With a 256 MiB state limit at SF 0.25, warm Q9 fell from 617.67 to 457.38 ms (−26.0%).** Keeping both large builds in memory removed all 32 spill runs. The tradeoff was a rise in tracked peak from 10.46 to 83.51 MiB. Peak worker memory also rose, from 146.57 to 201.55 MiB.

## Reusing the spill index

The [direct Arrow staging study](direct-arrow-staging.md) found that Q9 at SF 0.25 still partitioned 375,000 order rows and 200,000 supply rows. Each disk partition then used a compact replay index. This comparison asks whether the entire build can sometimes use that same data structure in memory.

The [index](../../src/QEngine/Operators/Joins/IndexedJoinReplay.cs) keeps one dictionary position for each key, one link per build row and a fixed-width Arrow payload. The links form a circular list for each key so duplicate matches retain build order. Null payloads keep their validity bits. The probe starts after the last build page has been consumed.

The [prefix reader](../../src/QEngine/Operators/Joins/BufferedJoin.cs) checks this alternative only when a null-free prefix already exceeds the scalar byte allowance and the planner chose the right input. Eligibility also requires a single date or decimal payload, one or two integer keys, batch probing and the existing Arrow prefix checks. The first prefix that proves scalar staging would spill must contain more than 32,768 rows. The index is capped at 1,048,576 rows, subject to the configured row limit. The reader reserves 2,048 bytes plus 128 per row while all retained Arrow pages are still charged. The sum must fit the same one-fifth allowance. A late null, exhausted limit or failed reservation leaves the prefix available to the partitioner.

## Focused comparisons

A is the [left join occupancy build](left-join-key-occupancy.md). B can also admit a resident payload index. Both used installed Release wheels and generated Parquet data. At SF 0.25 we ran A1, B1, B2, A2 on CPU 0. We then used the same core at SF 0.1 with default limits in the same order, followed by tighter limits in B1, A1, A2, B2 order. We repeated SF 0.25 on CPU 14 in B1, A1, A2, B2 order. All four comparisons used one worker and four samples each of cold and warm actions per query per invocation. Q9 at SF 0.5 used CPU 14 in A1, B1, B2, A2 order with three samples of each action per invocation. On that core we also measured Q9 at SF 0.25 under 192 MiB (B1, A1, A2, B2) and 128 MiB (A1, B1, B2, A2) state limits. Each invocation again used three samples of each action. Both kept the one-million-row cap. The [mode guide](README.md#inner-joins-and-analytical-queries) gives the limits.

CPU selection used six three-second samples of both logical siblings per core, ranking cores by their average load plus half their busiest interval. Times in milliseconds include consuming Python results. Medians pool both invocations of each build. Pair columns show the warm change within each order. Sibling activity is the maximum across each set. The [timing guide](tpch.md#timing-and-evidence) describes the separate profiling and answer checks.

| Comparison | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 0.1 | 9 | 206.92 → 204.60 | -1.1% | +1.2% | -3.8% | 360.55 → 363.02 | 0.7% |
| Default | 0.1 | 13 | 80.05 → 80.49 | +0.5% | +5.0% | +0.3% | 193.17 → 197.01 | 0.7% |
| Default | 0.1 | 20 | 102.37 → 103.49 | +1.1% | -0.2% | +1.8% | 278.05 → 280.35 | 0.7% |
| Default | 0.1 | 21 | 166.30 → 164.17 | -1.3% | -0.5% | -2.7% | 335.83 → 338.28 | 0.7% |
| Bounded | 0.1 | 9 | 294.35 → 294.11 | -0.1% | +0.3% | -0.6% | 463.68 → 461.38 | 0.9% |
| Bounded | 0.1 | 13 | 201.52 → 201.75 | +0.1% | +0.2% | +0.4% | 343.94 → 341.09 | 0.9% |
| Bounded | 0.1 | 20 | 121.31 → 120.47 | -0.7% | -0.7% | -1.0% | 301.04 → 299.68 | 0.9% |
| Bounded | 0.1 | 21 | 292.71 → 293.03 | +0.1% | +0.5% | +0.4% | 456.57 → 461.72 | 0.9% |
| Larger | 0.25 | 9 | 617.67 → 457.38 | -26.0% | -26.2% | -24.9% | 795.67 → 611.72 | 1.2% |
| Larger | 0.25 | 20 | 232.49 → 228.83 | -1.6% | -3.2% | +0.0% | 431.54 → 430.76 | 1.2% |
| Scale repeat | 0.25 | 9 | 612.89 → 462.20 | -24.6% | -25.0% | -24.2% | 782.34 → 622.14 | 1.5% |
| Scale repeat | 0.25 | 20 | 229.73 → 229.38 | -0.2% | -0.1% | -0.2% | 431.51 → 435.12 | 1.5% |
| SF 0.5 | 0.5 | 9 | 2,548.63 → 2,539.80 | -0.3% | +0.4% | -2.5% | 2,360.56 → 2,350.39 | 0.7% |
| 192 MiB | 0.25 | 9 | 609.46 → 540.86 | -11.3% | -10.7% | -12.0% | 779.57 → 708.38 | 1.7% |
| 128 MiB | 0.25 | 9 | 626.05 → 623.27 | -0.4% | -0.5% | +0.5% | 794.67 → 790.96 | 0.9% |

At SF 0.25 with the default limits, the two Q9 warm pairs improved by 26.2% and 24.9%. Cold time fell from 795.67 to 611.72 ms. Q20 kept the same 136,486 buffered rows and ran 1.6% faster overall, with little change in the second pair.

At SF 0.1, Q9 moved −1.1% at default limits and −0.1% under tighter limits, with mixed orders in each case. Q20 rose 1.1% with default limits and fell 0.7% under tighter limits. Q13 rose 0.5% and 0.1%, respectively, with both pairs slower in both comparisons.

On a second core in the opposite order, SF 0.25 Q9 fell from 612.89 to 462.20 ms warm (−24.6%). Both warm pairs improved by at least 24%. Cold time fell from 782.34 to 622.14 ms. Q20 changed by −0.2% warm.

At SF 0.5, warm Q9 moved from 2,548.63 to 2,539.80 ms (−0.3%) with mixed orders. Both builds still spilled. The in-memory optimization gave no clear benefit at this scale.

At SF 0.25 with the state limit reduced to 192 MiB, Q9 fell from 609.46 to 540.86 ms warm (−11.3%). Both orders improved.

At 128 MiB, both large builds spilled again. Warm Q9 moved −0.4% overall, with the orders going in opposite directions.

## Join work

The tables include Q9, Q20 and any query whose Arrow partition or buffered inner row counts varied. Buffered counts build rows admitted to in-memory inner joins. Integer rows include both sides selected for Arrow partitioning. Indexed counts build rows in disk-backed replay. The final column counts all runs written for the query. A single value means all four profiles agreed. A slash separates invocations 1 and 2 if they differed within a build.

| Comparison | Q | Buffered | Integer rows | Indexed | Spill runs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Default | 9 | 231,075 | 0 | 0 | 0 |
| Default | 20 | 54,729 | 0 | 0 | 0 |
| Bounded | 9 | 1,075 | 261,552 | 230,000 | 32 |
| Bounded | 20 | 190 | 55,065/55,062 → 55,062/55,065 | 54,539 | 19 |
| Larger | 9 | 2,653 → 577,653 | 734,264 → 0 | 575,000 → 0 | 32 → 0 |
| Larger | 20 | 136,486 | 0 | 0 | 0 |
| Scale repeat | 9 | 2,653 → 577,653 | 734,264 → 0 | 575,000 → 0 | 32 → 0 |
| Scale repeat | 20 | 136,486 | 0 | 0 | 0 |
| SF 0.5 | 9 | 5,364 | 1,471,270 | 400,000 | 32 |
| 192 MiB | 9 | 2,653 → 202,653 | 734,264 → 454,632 | 575,000 → 375,000 | 32 → 16 |
| 128 MiB | 9 | 2,653 | 734,264 | 575,000 | 32 |
| spill | 9 | 231,075 | 0 | 0 | 0 |
| spill | 20 | 54,729 | 0 | 0 | 0 |
| bounded | 9 | 1,075 | 261,552 | 230,000 | 32 |
| bounded | 20 | 190 | 55,064/55,064 → 55,064/55,069 | 54,539 | 19 |
| parallel-spill | 9 | 231,075 | 0 | 0 | 0 |
| parallel-spill | 20 | 54,729 | 0 | 0 | 0 |
| parallel | 9 | 0 | 0 | 0 | 0 |
| parallel | 20 | 0 | 0 | 0 | 0 |
| Repeat spill | 9 | 231,075 | 0 | 0 | 0 |
| Repeat spill | 20 | 54,729 | 0 | 0 | 0 |
| Repeat bounded | 9 | 1,075 | 261,552 | 230,000 | 32 |
| Repeat bounded | 20 | 190 | 55,065/55,065 → 55,067/55,064 | 54,539 | 19 |
| Repeat parallel-spill | 9 | 231,075 | 0 | 0 | 0 |
| Repeat parallel-spill | 20 | 54,729 | 0 | 0 | 0 |
| Repeat parallel | 9 | 0 | 0 | 0 | 0 |
| Repeat parallel | 20 | 0 | 0 | 0 | 0 |

Join time sums exclusive work for join operators in a separate profile. Each value is the median of two profiles. Allocations are cumulative. Worker peak includes the runtime and libraries.

| Comparison | Q | Join ms | Allocated MB | Tracked peak MiB | Worker peak MiB | Written MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 9 | 136.65 → 131.99 | 39.78 → 39.77 | 68.91 → 68.91 | 154.68 → 163.41 | 0.00 → 0.00 |
| Default | 20 | 8.23 → 8.61 | 45.49 → 45.48 | 16.79 → 16.79 | 141.23 → 139.08 | 0.00 → 0.00 |
| Bounded | 9 | 209.15 → 211.84 | 61.02 → 61.15 | 10.64 → 10.64 | 146.62 → 145.44 | 10.61 → 10.61 |
| Bounded | 20 | 18.59 → 18.32 | 29.88 → 29.85 | 4.23 → 4.23 | 115.34 → 120.35 | 3.54 → 3.54 |
| Larger | 9 | 451.78 → 282.13 | 126.40 → 74.77 | 10.46 → 83.51 | 146.57 → 201.55 | 26.34 → 0.00 |
| Larger | 20 | 22.31 → 20.22 | 97.68 → 97.68 | 41.76 → 41.76 | 168.12 → 172.16 | 0.00 → 0.00 |
| Scale repeat | 9 | 450.66 → 289.21 | 126.78 → 74.81 | 10.48 → 83.51 | 148.20 → 189.68 | 26.34 → 0.00 |
| Scale repeat | 20 | 23.49 → 24.05 | 97.67 → 97.67 | 41.76 → 41.76 | 178.47 → 173.08 | 0.00 → 0.00 |
| SF 0.5 | 9 | 3,347.44 → 3,190.37 | 486.58 → 486.46 | 37.07 → 37.09 | 181.60 → 195.06 | 52.93 → 52.93 |
| 192 MiB | 9 | 445.46 → 370.76 | 126.44 → 98.82 | 8.96 → 32.57 | 148.43 → 153.94 | 26.34 → 12.87 |
| 128 MiB | 9 | 431.34 → 437.19 | 124.35 → 124.61 | 7.01 → 7.47 | 144.97 → 134.27 | 26.34 → 26.34 |
| spill | 9 | 133.95 → 121.57 | 39.77 → 39.79 | 68.91 → 68.91 | 157.46 → 144.56 | 0.00 → 0.00 |
| spill | 20 | 8.85 → 8.49 | 45.48 → 45.48 | 16.79 → 16.79 | 137.18 → 136.11 | 0.00 → 0.00 |
| bounded | 9 | 209.98 → 206.32 | 61.01 → 61.00 | 10.64 → 10.64 | 128.02 → 131.85 | 10.61 → 10.61 |
| bounded | 20 | 18.65 → 18.67 | 29.87 → 29.86 | 4.23 → 4.23 | 117.93 → 120.09 | 3.54 → 3.54 |
| parallel-spill | 9 | 246.28 → 296.61 | 39.96 → 39.88 | 68.91 → 68.91 | 231.65 → 236.88 | 0.00 → 0.00 |
| parallel-spill | 20 | 9.17 → 8.91 | 45.60 → 45.59 | 16.79 → 16.79 | 182.20 → 185.23 | 0.00 → 0.00 |
| parallel | 9 | 45.33 → 68.21 | 38.87 → 38.90 | 68.22 → 68.22 | 231.61 → 223.10 | 0.00 → 0.00 |
| parallel | 20 | 11.18 → 11.93 | 23.46 → 23.50 | 33.30 → 33.30 | 178.06 → 190.64 | 0.00 → 0.00 |
| Repeat spill | 9 | 125.44 → 126.99 | 39.77 → 39.78 | 68.91 → 68.91 | 154.78 → 160.51 | 0.00 → 0.00 |
| Repeat spill | 20 | 10.39 → 9.21 | 45.48 → 45.49 | 16.79 → 16.79 | 140.64 → 141.23 | 0.00 → 0.00 |
| Repeat bounded | 9 | 209.61 → 210.68 | 61.23 → 61.27 | 10.64 → 10.64 | 146.69 → 146.65 | 10.61 → 10.61 |
| Repeat bounded | 20 | 18.80 → 18.84 | 29.86 → 29.87 | 4.23 → 4.23 | 117.39 → 117.06 | 3.54 → 3.54 |
| Repeat parallel-spill | 9 | 271.21 → 302.46 | 40.00 → 39.94 | 68.91 → 68.91 | 236.12 → 228.18 | 0.00 → 0.00 |
| Repeat parallel-spill | 20 | 8.37 → 11.29 | 45.56 → 45.59 | 16.79 → 16.79 | 193.21 → 178.19 | 0.00 → 0.00 |
| Repeat parallel | 9 | 64.93 → 66.09 | 38.93 → 38.88 | 68.22 → 68.22 | 221.00 → 224.36 | 0.00 → 0.00 |
| Repeat parallel | 20 | 11.69 → 11.15 | 23.47 → 23.48 | 33.30 → 33.30 | 178.86 → 182.74 | 0.00 → 0.00 |

At SF 0.25 with the default state limit, the 375,000 order rows and 200,000 supply rows moved from disk-backed replay into in-memory indexes. The smaller 2,653-row build stayed in memory. No rows needed partitioning. The chain filter rejected 1,419,947 of 1,502,079 rows in both builds. The spill filters had rejected none of the 159,264 rows they checked in A.

Join work fell from 451.78 to 282.13 ms. The worker allocated 51.63 MB less, and GC pause time fell from 18.91 to 7.54 ms. Avoiding 26.34 MB of writes and the corresponding reads cost 73.05 MiB more peak tracked state. Each build is checked separately against its share of remaining memory. The two indexes alone reserve 48,002,048 and 25,602,048 bytes. They can coexist while the outer join pulls rows from the inner join, so the overall peak can exceed the allowance for a single build.

The smaller SF 0.1 comparisons kept the same build choices. Q9 already buffered 231,075 rows at the default limit. With the 32,768-row cap, 230,000 rows still needed indexed replay across 32 spill runs. The tracked peaks were unchanged in both comparisons. The default worker peak rose by 8.73 MiB.

The SF 0.25 repeat again avoided all 32 runs. Join work fell from 450.66 to 289.21 ms. Tracked peak rose from 10.48 to 83.51 MiB and worker peak from 148.20 to 189.68 MiB.

At SF 0.5, the 750,000-row order build alone would require 96,002,048 bytes for its index. That exceeds one fifth of 256 MiB even before accounting for Arrow storage. The 400,000-row supply build also spilled. Both wheels wrote 52.93 MB across 32 runs and used indexed replay for 400,000 build rows. Tracked peak barely changed, but the worker peak rose from 181.60 to 195.06 MiB. GC pause time rose from 352.85 to 386.38 ms.

The [disk replay check](../../src/QEngine/Operators/Joins/IndexedJoinReplay.cs) accepts at most 65,536 rows per partition. With eight partitions that puts at least some of the 750,000 order rows outside its range. A follow-up should separate partition size from [memory admission](../../src/QEngine/Operators/Joins/JoinSpill.cs) and measure the cost of the remaining replay work.

At 192 MiB only the 200,000-row supply build moved into memory. The 375,000 order rows still went through indexed replay. Spill writes fell from 26.34 to 12.87 MB across half as many runs. The tracked peak rose from 8.96 to 32.57 MiB and worker peak from 148.43 to 153.94 MiB.

With the 128 MiB limit both wheels replayed the same 575,000 rows from disk and wrote 26.34 MB across 32 runs. The tracked peak rose from 7.01 to 7.47 MiB, while the worker peak fell from 144.97 to 134.27 MiB.

### Reference time

These warm medians use the same B1 and B2 invocations. The DuckDB reference runs first, in process with a 512 MB limit. The worker uses Spark SQL, a separate .NET process and a retained-state limit. Both consume Python results. Query formulations, process boundaries and budgets differ.

| Comparison | Q | QEngine B ms | DuckDB ms | B / DuckDB |
| --- | ---: | ---: | ---: | ---: |
| Default | 9 | 204.60 | 46.84 | 4.37× |
| Default | 20 | 103.49 | 23.94 | 4.32× |
| Bounded | 9 | 294.11 | 46.80 | 6.28× |
| Bounded | 20 | 120.47 | 23.69 | 5.08× |
| Larger | 9 | 457.38 | 112.09 | 4.08× |
| Larger | 20 | 228.83 | 47.85 | 4.78× |
| Scale repeat | 9 | 462.20 | 111.97 | 4.13× |
| Scale repeat | 20 | 229.38 | 48.45 | 4.73× |
| SF 0.5 | 9 | 2539.80 | 213.98 | 11.87× |
| 192 MiB | 9 | 540.86 | 109.80 | 4.93× |
| 128 MiB | 9 | 623.27 | 110.80 | 5.63× |
| spill | 9 | 206.63 | 47.38 | 4.36× |
| spill | 20 | 103.07 | 23.40 | 4.41× |
| bounded | 9 | 295.75 | 46.78 | 6.32× |
| bounded | 20 | 122.13 | 23.79 | 5.13× |
| parallel-spill | 9 | 243.69 | 28.22 | 8.64× |
| parallel-spill | 20 | 103.06 | 16.13 | 6.39× |
| parallel | 9 | 117.56 | 28.28 | 4.16× |
| parallel | 20 | 83.18 | 16.06 | 5.18× |
| Repeat spill | 9 | 208.65 | 46.50 | 4.49× |
| Repeat spill | 20 | 102.46 | 24.13 | 4.25× |
| Repeat bounded | 9 | 293.71 | 47.00 | 6.25× |
| Repeat bounded | 20 | 119.56 | 23.37 | 5.12× |
| Repeat parallel-spill | 9 | 209.19 | 31.58 | 6.62× |
| Repeat parallel-spill | 20 | 107.60 | 16.37 | 6.57× |
| Repeat parallel | 9 | 124.58 | 28.54 | 4.37× |
| Repeat parallel | 20 | 72.72 | 16.83 | 4.32× |

## All 22 queries

Each mode ran A1, B1, B2, A2 with two cold and two warm samples per query per invocation. Each total sums per-query medians in milliseconds over four samples per wheel. All modes used SF 0.1. The one-worker modes used CPU 9 and the four-worker modes used CPUs 9, 13, 15 and 7. The [mode guide](README.md#inner-joins-and-analytical-queries) lists the configured limits. The parallel control disabled spill.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 2,216.53 → 2,202.04 | -0.7% | 5,830.38 → 5,787.41 | -0.7% | 2, 5, 21, 22 |
| bounded | 2,632.20 → 2,632.15 | -0.0% | 6,296.92 → 6,227.74 | -1.1% | 4, 8, 17, 18 |
| parallel-spill | 2,128.40 → 2,201.64 | +3.4% | 5,805.07 → 5,759.03 | -0.8% | 4, 5, 14, 20, 22 |
| parallel | 1,539.77 → 1,470.63 | -4.5% | 5,159.91 → 5,110.84 | -1.0% | 11, 18 |

At SF 0.1 no query changed its counts of buffered inner rows, indexed replay rows or spill runs. Both one-worker warm totals changed by less than 1%. Q21 was 3.9% slower under default limits and Q8 was 6.6% slower with tighter limits.

With four workers and spill enabled, the total rose 3.4% warm but fell 0.8% cold. Q9 accounted for 34.37 ms of the 73.24 ms warm increase. Its two orders disagreed (−4.4% and +25.3%). Q22 (+24.6%), Q4 (+15.9%) and Q20 (+7.2%) were slower in both orders. With spill disabled the total fell 4.5% warm. That mode bypasses the new path. Q11 was still 19.0% slower, while Q10 and Q12 improved by 13.1% and 18.8%.

All four modes had unchanged maximum tracked state at the precision shown. Peak worker memory fell in three modes and rose by 1.2 MiB with one worker at default limits. These small inputs do not illustrate the memory cost seen on the larger Q9 builds.

The allocation, GC pause and spill write columns sum per-query medians. Peak columns show the maximum over the two sets of 22 profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 497.3 → 497.3 | 214.3 → 202.4 | 68.9 → 68.9 | 0.0 → 0.0 | 0.0 → 0.0 | 184.7 → 185.9 |
| bounded | 554.2 → 554.1 | 265.6 → 255.6 | 19.0 → 19.0 | 33.7 → 33.7 | 7.6 → 7.3 | 177.9 → 151.6 |
| parallel-spill | 498.3 → 498.0 | 247.3 → 271.3 | 68.9 → 68.9 | 0.0 → 0.0 | 0.0 → 0.0 | 273.6 → 239.5 |
| parallel | 345.3 → 345.4 | 198.1 → 195.2 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 237.2 → 224.2 |

### Spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 183.73 → 176.28 | -7.44 | 0.959 | -8.2% | +4.2% | 183.21 → 175.77 | 333.15 → 340.34 | +7.19 | 1.022 |
| 2 | 68.81 → 69.83 | +1.02 | 1.015 | +2.7% | +1.1% | 68.19 → 69.27 | 235.63 → 240.36 | +4.72 | 1.020 |
| 3 | 93.97 → 91.19 | -2.78 | 0.970 | -7.5% | +3.4% | 93.48 → 90.13 | 266.08 → 269.10 | +3.01 | 1.011 |
| 4 | 44.11 → 44.64 | +0.53 | 1.012 | -0.6% | +2.1% | 43.77 → 44.23 | 198.02 → 193.51 | -4.51 | 0.977 |
| 5 | 104.91 → 107.99 | +3.08 | 1.029 | +3.2% | +3.5% | 104.49 → 107.58 | 280.55 → 280.34 | -0.21 | 0.999 |
| 6 | 35.53 → 35.18 | -0.35 | 0.990 | -0.5% | -0.7% | 35.16 → 34.80 | 180.56 → 177.82 | -2.74 | 0.985 |
| 7 | 86.58 → 88.73 | +2.15 | 1.025 | -0.7% | +3.5% | 86.15 → 88.31 | 263.37 → 267.71 | +4.34 | 1.016 |
| 8 | 90.73 → 90.77 | +0.04 | 1.000 | -6.1% | +4.7% | 90.26 → 90.33 | 276.89 → 276.67 | -0.22 | 0.999 |
| 9 | 212.04 → 206.63 | -5.40 | 0.975 | -8.2% | +3.8% | 211.34 → 205.95 | 375.49 → 369.03 | -6.47 | 0.983 |
| 10 | 198.89 → 197.59 | -1.30 | 0.993 | -2.8% | +2.2% | 198.28 → 197.04 | 373.09 → 362.43 | -10.66 | 0.971 |
| 11 | 40.51 → 39.56 | -0.95 | 0.977 | -4.5% | -0.9% | 37.36 → 36.41 | 205.94 → 205.33 | -0.61 | 0.997 |
| 12 | 61.69 → 61.19 | -0.50 | 0.992 | -2.8% | +1.3% | 61.31 → 60.78 | 220.38 → 218.82 | -1.56 | 0.993 |
| 13 | 82.36 → 80.33 | -2.04 | 0.975 | -5.4% | +0.5% | 81.93 → 79.90 | 198.50 → 194.36 | -4.14 | 0.979 |
| 14 | 80.99 → 80.53 | -0.45 | 0.994 | -1.2% | -0.1% | 80.59 → 80.14 | 228.55 → 234.35 | +5.79 | 1.025 |
| 15 | 50.04 → 49.43 | -0.60 | 0.988 | -1.1% | -1.9% | 49.62 → 49.02 | 217.18 → 214.31 | -2.87 | 0.987 |
| 16 | 74.72 → 71.51 | -3.21 | 0.957 | -3.7% | -16.0% | 72.60 → 69.63 | 228.66 → 227.16 | -1.50 | 0.993 |
| 17 | 158.35 → 158.50 | +0.15 | 1.001 | -1.0% | +1.6% | 157.93 → 158.08 | 323.28 → 316.57 | -6.71 | 0.979 |
| 18 | 152.48 → 151.15 | -1.33 | 0.991 | -2.1% | +0.6% | 151.97 → 150.63 | 328.10 → 324.81 | -3.29 | 0.990 |
| 19 | 83.67 → 82.80 | -0.87 | 0.990 | -0.8% | -1.3% | 83.28 → 82.37 | 250.55 → 238.78 | -11.77 | 0.953 |
| 20 | 104.09 → 103.07 | -1.02 | 0.990 | -1.4% | -0.6% | 103.70 → 101.97 | 291.53 → 279.89 | -11.63 | 0.960 |
| 21 | 165.13 → 171.58 | +6.45 | 1.039 | +1.0% | +6.0% | 164.70 → 171.10 | 352.44 → 344.23 | -8.20 | 0.977 |
| 22 | 43.21 → 43.53 | +0.32 | 1.008 | +3.3% | +1.5% | 42.79 → 43.11 | 202.44 → 211.49 | +9.06 | 1.045 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 183.30 → 178.85 | -4.45 | 0.976 | -4.7% | +1.3% | 182.61 → 178.30 | 336.77 → 333.92 | -2.85 | 0.992 |
| 2 | 68.31 → 65.35 | -2.96 | 0.957 | -3.9% | -2.6% | 67.73 → 64.78 | 251.82 → 238.74 | -13.07 | 0.948 |
| 3 | 93.96 → 92.56 | -1.40 | 0.985 | -8.0% | -0.2% | 93.50 → 91.82 | 273.33 → 264.02 | -9.30 | 0.966 |
| 4 | 97.15 → 98.87 | +1.73 | 1.018 | +0.7% | +2.2% | 96.83 → 98.52 | 257.73 → 255.37 | -2.36 | 0.991 |
| 5 | 102.83 → 103.84 | +1.01 | 1.010 | -1.8% | +0.8% | 102.41 → 103.41 | 283.26 → 280.23 | -3.03 | 0.989 |
| 6 | 34.54 → 35.09 | +0.55 | 1.016 | -4.9% | +2.8% | 34.23 → 34.73 | 177.92 → 176.31 | -1.61 | 0.991 |
| 7 | 87.52 → 86.74 | -0.78 | 0.991 | -1.3% | +0.3% | 87.11 → 86.32 | 268.83 → 261.42 | -7.41 | 0.972 |
| 8 | 86.65 → 92.40 | +5.75 | 1.066 | +4.6% | +3.9% | 86.21 → 91.94 | 272.97 → 272.26 | -0.71 | 0.997 |
| 9 | 294.61 → 295.75 | +1.14 | 1.004 | -0.3% | +1.1% | 293.96 → 295.11 | 463.67 → 465.33 | +1.65 | 1.004 |
| 10 | 214.25 → 215.15 | +0.90 | 1.004 | +5.5% | -4.4% | 213.71 → 214.62 | 396.69 → 387.11 | -9.58 | 0.976 |
| 11 | 41.51 → 40.81 | -0.70 | 0.983 | +0.6% | -2.8% | 38.39 → 37.58 | 205.24 → 202.14 | -3.10 | 0.985 |
| 12 | 60.80 → 61.05 | +0.25 | 1.004 | -0.2% | +0.0% | 60.41 → 60.66 | 224.53 → 213.14 | -11.39 | 0.949 |
| 13 | 203.52 → 199.30 | -4.21 | 0.979 | -0.9% | -2.4% | 203.12 → 198.90 | 348.31 → 342.08 | -6.23 | 0.982 |
| 14 | 80.44 → 80.23 | -0.21 | 0.997 | +2.0% | -1.5% | 80.04 → 79.82 | 233.91 → 231.28 | -2.63 | 0.989 |
| 15 | 50.44 → 49.79 | -0.66 | 0.987 | -1.3% | -4.5% | 50.04 → 49.37 | 216.11 → 214.90 | -1.21 | 0.994 |
| 16 | 72.66 → 72.22 | -0.44 | 0.994 | +1.1% | -0.6% | 70.64 → 70.25 | 223.41 → 226.11 | +2.70 | 1.012 |
| 17 | 156.79 → 158.09 | +1.31 | 1.008 | +1.3% | +2.7% | 156.34 → 157.69 | 318.95 → 316.10 | -2.85 | 0.991 |
| 18 | 165.66 → 166.90 | +1.24 | 1.007 | +0.9% | +0.5% | 164.96 → 166.42 | 340.23 → 338.14 | -2.09 | 0.994 |
| 19 | 83.09 → 82.80 | -0.29 | 0.996 | -1.6% | +0.6% | 82.71 → 82.42 | 246.40 → 246.47 | +0.08 | 1.000 |
| 20 | 120.61 → 122.13 | +1.52 | 1.013 | +3.3% | -0.2% | 120.26 → 121.77 | 298.16 → 307.07 | +8.91 | 1.030 |
| 21 | 290.56 → 292.72 | +2.16 | 1.007 | +1.5% | -0.3% | 290.17 → 292.33 | 457.38 → 455.41 | -1.97 | 0.996 |
| 22 | 42.98 → 41.49 | -1.49 | 0.965 | -1.7% | -2.0% | 42.57 → 41.11 | 201.32 → 200.20 | -1.12 | 0.994 |

### Parallel-spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 159.12 → 151.45 | -7.68 | 0.952 | -6.8% | -0.4% | 158.68 → 150.94 | 309.68 → 305.08 | -4.60 | 0.985 |
| 2 | 69.63 → 70.31 | +0.68 | 1.010 | -2.6% | +0.4% | 69.02 → 69.81 | 246.84 → 243.84 | -3.00 | 0.988 |
| 3 | 85.86 → 86.59 | +0.74 | 1.009 | +0.9% | -0.3% | 85.34 → 86.20 | 274.05 → 258.54 | -15.51 | 0.943 |
| 4 | 42.14 → 48.82 | +6.68 | 1.159 | +11.3% | +32.1% | 41.77 → 48.33 | 206.45 → 200.39 | -6.06 | 0.971 |
| 5 | 93.36 → 99.04 | +5.68 | 1.061 | +12.8% | +1.7% | 92.90 → 98.69 | 267.34 → 289.80 | +22.46 | 1.084 |
| 6 | 37.10 → 36.40 | -0.70 | 0.981 | -3.1% | -1.3% | 36.66 → 36.03 | 201.21 → 191.70 | -9.51 | 0.953 |
| 7 | 85.62 → 88.65 | +3.03 | 1.035 | +14.2% | -3.7% | 85.22 → 88.25 | 284.74 → 282.94 | -1.80 | 0.994 |
| 8 | 94.42 → 89.16 | -5.26 | 0.944 | +4.5% | -7.1% | 94.01 → 88.72 | 280.90 → 270.64 | -10.26 | 0.963 |
| 9 | 209.32 → 243.69 | +34.37 | 1.164 | -4.4% | +25.3% | 208.69 → 242.85 | 352.96 → 350.71 | -2.25 | 0.994 |
| 10 | 170.65 → 179.81 | +9.16 | 1.054 | +11.8% | -5.0% | 170.20 → 179.17 | 347.80 → 338.25 | -9.55 | 0.973 |
| 11 | 40.52 → 38.02 | -2.50 | 0.938 | -5.0% | -6.1% | 37.34 → 34.95 | 207.75 → 207.89 | +0.14 | 1.001 |
| 12 | 56.79 → 62.54 | +5.75 | 1.101 | +21.1% | -1.7% | 56.46 → 62.24 | 214.34 → 225.08 | +10.75 | 1.050 |
| 13 | 81.83 → 76.84 | -4.99 | 0.939 | -0.2% | -14.5% | 81.34 → 76.56 | 198.51 → 199.62 | +1.10 | 1.006 |
| 14 | 75.23 → 77.98 | +2.75 | 1.037 | +1.1% | +3.7% | 74.93 → 77.61 | 232.55 → 224.93 | -7.62 | 0.967 |
| 15 | 48.44 → 47.36 | -1.08 | 0.978 | -8.0% | +8.0% | 48.09 → 46.98 | 219.75 → 219.07 | -0.68 | 0.997 |
| 16 | 75.11 → 73.98 | -1.13 | 0.985 | -17.8% | +0.9% | 72.59 → 71.99 | 227.19 → 221.18 | -6.00 | 0.974 |
| 17 | 157.93 → 161.33 | +3.40 | 1.022 | -2.0% | +9.4% | 157.58 → 161.01 | 328.60 → 333.47 | +4.87 | 1.015 |
| 18 | 152.15 → 146.34 | -5.82 | 0.962 | +2.1% | -7.1% | 151.44 → 145.86 | 320.93 → 321.88 | +0.96 | 1.003 |
| 19 | 79.65 → 83.87 | +4.21 | 1.053 | +7.8% | -0.3% | 79.30 → 83.51 | 261.68 → 243.78 | -17.89 | 0.932 |
| 20 | 96.09 → 103.06 | +6.96 | 1.072 | +8.8% | +0.6% | 95.61 → 102.63 | 281.12 → 277.61 | -3.51 | 0.988 |
| 21 | 174.77 → 183.26 | +8.49 | 1.049 | +4.3% | -1.3% | 174.28 → 182.57 | 342.32 → 345.71 | +3.39 | 1.010 |
| 22 | 42.64 → 53.14 | +10.51 | 1.246 | +21.0% | +39.6% | 42.25 → 52.59 | 198.38 → 206.92 | +8.54 | 1.043 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 81.23 → 80.94 | -0.29 | 0.996 | -22.1% | +20.8% | 80.88 → 80.69 | 226.65 → 235.44 | +8.79 | 1.039 |
| 2 | 28.37 → 27.46 | -0.90 | 0.968 | -2.1% | -3.2% | 27.92 → 26.90 | 192.00 → 190.57 | -1.42 | 0.993 |
| 3 | 61.90 → 63.61 | +1.71 | 1.028 | +0.7% | -0.7% | 61.49 → 63.20 | 244.83 → 238.78 | -6.05 | 0.975 |
| 4 | 34.38 → 35.50 | +1.12 | 1.033 | -8.6% | +14.3% | 33.87 → 35.25 | 192.42 → 188.68 | -3.74 | 0.981 |
| 5 | 64.50 → 59.68 | -4.81 | 0.925 | -4.9% | -12.1% | 64.24 → 59.49 | 245.05 → 233.07 | -11.98 | 0.951 |
| 6 | 42.44 → 43.62 | +1.18 | 1.028 | -8.5% | +9.8% | 42.26 → 43.38 | 181.15 → 188.03 | +6.87 | 1.038 |
| 7 | 69.30 → 62.34 | -6.96 | 0.900 | -16.7% | +0.2% | 68.93 → 62.04 | 249.01 → 240.80 | -8.21 | 0.967 |
| 8 | 76.03 → 65.99 | -10.05 | 0.868 | -20.2% | -11.2% | 75.70 → 65.68 | 255.33 → 257.91 | +2.58 | 1.010 |
| 9 | 123.42 → 117.56 | -5.85 | 0.953 | -4.7% | -9.3% | 122.38 → 116.76 | 280.39 → 275.79 | -4.60 | 0.984 |
| 10 | 104.12 → 90.45 | -13.67 | 0.869 | -4.7% | -18.5% | 103.69 → 90.06 | 267.00 → 277.28 | +10.27 | 1.038 |
| 11 | 31.12 → 37.03 | +5.91 | 1.190 | +11.6% | +20.9% | 28.04 → 33.71 | 206.22 → 198.15 | -8.07 | 0.961 |
| 12 | 75.83 → 61.58 | -14.25 | 0.812 | -6.6% | -18.8% | 75.53 → 61.36 | 229.52 → 224.97 | -4.55 | 0.980 |
| 13 | 73.35 → 65.81 | -7.54 | 0.897 | -0.2% | -17.6% | 73.01 → 65.57 | 191.03 → 201.10 | +10.07 | 1.053 |
| 14 | 54.62 → 46.70 | -7.92 | 0.855 | -10.4% | -2.6% | 54.36 → 46.54 | 208.63 → 203.07 | -5.56 | 0.973 |
| 15 | 45.99 → 43.20 | -2.79 | 0.939 | -8.7% | -2.8% | 45.71 → 42.85 | 225.45 → 214.00 | -11.44 | 0.949 |
| 16 | 34.01 → 34.04 | +0.03 | 1.001 | +2.0% | -1.0% | 32.16 → 32.71 | 192.32 → 195.79 | +3.47 | 1.018 |
| 17 | 117.67 → 118.14 | +0.46 | 1.004 | -3.6% | +6.7% | 117.21 → 117.85 | 296.21 → 276.31 | -19.90 | 0.933 |
| 18 | 73.33 → 74.99 | +1.67 | 1.023 | +8.3% | +1.2% | 72.90 → 74.73 | 249.13 → 255.44 | +6.32 | 1.025 |
| 19 | 81.90 → 73.06 | -8.84 | 0.892 | -5.3% | -11.9% | 81.60 → 72.88 | 258.78 → 237.61 | -21.17 | 0.918 |
| 20 | 79.66 → 83.18 | +3.52 | 1.044 | -6.3% | +20.6% | 79.43 → 82.97 | 264.49 → 257.10 | -7.39 | 0.972 |
| 21 | 146.91 → 146.26 | -0.66 | 0.996 | -6.7% | +5.5% | 146.72 → 145.82 | 305.72 → 318.31 | +12.60 | 1.041 |
| 22 | 39.71 → 39.48 | -0.22 | 0.994 | +13.1% | -13.2% | 39.53 → 39.26 | 198.58 → 202.63 | +4.05 | 1.020 |

### Repeated comparisons

The repeat used CPU 14 for one worker and CPUs 14, 1, 29 and 28 for four. Each invocation measured four cold and four warm actions per query at SF 0.1. Every mode ran B1, A1, A2, B2, reversing the orders used for the first set.

We repeated Q9, Q13, Q20 and Q21 and any query whose buffered inner build count changed in each mode, adding Q15 on four workers. A query also joined the repeat if both pairs were slower and the pooled increase reached 3 ms or 4%, or if the pooled increase reached 12 ms or 15% regardless of order. Selection used unrounded medians.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 5 | 105.68 → 104.85 | -0.8% | +0.6% | -1.0% | 274.75 → 273.41 | 2.7% |
| spill | 9 | 208.07 → 208.65 | +0.3% | +0.1% | +1.5% | 365.04 → 359.72 | 2.7% |
| spill | 13 | 80.65 → 79.72 | -1.2% | -0.8% | -1.6% | 193.43 → 192.45 | 2.7% |
| spill | 20 | 100.80 → 102.46 | +1.6% | -0.8% | +4.2% | 281.53 → 281.20 | 2.7% |
| spill | 21 | 162.09 → 167.62 | +3.4% | +5.1% | +1.8% | 341.11 → 342.37 | 2.7% |
| bounded | 8 | 86.42 → 91.84 | +6.3% | +2.7% | +7.6% | 272.95 → 272.18 | 2.8% |
| bounded | 9 | 292.81 → 293.71 | +0.3% | -0.0% | +0.4% | 458.37 → 461.42 | 2.8% |
| bounded | 13 | 201.94 → 203.04 | +0.5% | +1.7% | -0.1% | 338.51 → 346.74 | 2.8% |
| bounded | 20 | 120.68 → 119.56 | -0.9% | -1.1% | -0.9% | 302.33 → 298.07 | 2.8% |
| bounded | 21 | 291.54 → 294.42 | +1.0% | -1.7% | +1.1% | 457.07 → 457.28 | 2.8% |
| parallel-spill | 4 | 47.95 → 44.63 | -6.9% | -7.5% | -3.8% | 207.34 → 201.79 | 7.8% |
| parallel-spill | 5 | 99.02 → 95.38 | -3.7% | +1.0% | -13.9% | 276.59 → 280.13 | 7.8% |
| parallel-spill | 9 | 225.23 → 209.19 | -7.1% | +4.6% | -11.1% | 358.23 → 355.90 | 7.8% |
| parallel-spill | 13 | 76.93 → 79.31 | +3.1% | +3.2% | -1.0% | 206.90 → 207.01 | 7.8% |
| parallel-spill | 15 | 49.47 → 49.06 | -0.8% | -5.5% | +0.9% | 219.95 → 235.84 | 7.8% |
| parallel-spill | 20 | 103.88 → 107.60 | +3.6% | +6.8% | +1.0% | 290.26 → 287.22 | 7.8% |
| parallel-spill | 21 | 177.36 → 177.61 | +0.1% | -4.9% | -0.1% | 350.85 → 359.52 | 7.8% |
| parallel-spill | 22 | 49.01 → 45.71 | -6.7% | -2.5% | -11.5% | 210.21 → 214.95 | 7.8% |
| parallel | 9 | 124.34 → 124.58 | +0.2% | -2.0% | +1.1% | 293.54 → 288.54 | 8.2% |
| parallel | 11 | 32.93 → 32.15 | -2.4% | -6.9% | +1.0% | 206.26 → 206.23 | 8.2% |
| parallel | 13 | 66.20 → 74.38 | +12.4% | +12.6% | +2.8% | 203.55 → 198.90 | 8.2% |
| parallel | 15 | 43.68 → 44.24 | +1.3% | +9.9% | -4.4% | 224.45 → 220.46 | 8.2% |
| parallel | 20 | 78.88 → 72.72 | -7.8% | -10.7% | -2.7% | 259.33 → 265.81 | 8.2% |
| parallel | 21 | 156.60 → 152.63 | -2.5% | +1.9% | -6.9% | 331.02 → 306.33 | 8.2% |

The five repeated queries on one worker took 0.9% longer in total under both limits. At the default limit Q21 rose 3.4%, again slower in both orders. Under tighter limits Q8 rose 6.3%, also slower in both orders. Q9 rose 0.3% under each limit. Neither Q8 nor Q21 spilled or changed build choices in the affected mode.

With four workers and spill enabled, the sum of the eight selected warm medians fell 2.5%. Q4 and Q22 both reversed direction and were faster in both orders. Q9 fell 7.1% overall with mixed orders. Q20 remained slower in both orders (+3.6% pooled).

With spill disabled, the six selected warm medians summed to 0.4% less. Q11 reversed direction with mixed orders. Q13 was 12.4% slower in this repeat, with both pairs slower. The no-spill path cannot use the new index.

### Checking repeat slowdowns

We selected queries that were slower in both orders of both the full matrix and its repeat, with a pooled increase of at least 3 ms or 4% in each comparison. Each selected query ran on its own on a third set of cores. We used CPU 11 for one worker and CPUs 11, 4, 5 and 17 for four. Each invocation ran eight cold and eight warm actions at SF 0.1. For each mode we ran A1, B1, B2, A2 and then repeated that sequence with the baseline wheel in both positions.

| Mode | Comparison | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | A vs B | 21 | 165.46 → 165.66 | +0.1% | -0.2% | +1.7% | 339.41 → 338.97 | 1.5% |
| spill | A vs A | 21 | 162.93 → 164.43 | +0.9% | +0.2% | +1.5% | 336.94 → 335.36 | 1.0% |
| bounded | A vs B | 8 | 90.85 → 88.50 | -2.6% | +1.6% | -5.8% | 271.00 → 269.29 | 3.6% |
| bounded | A vs A | 8 | 91.82 → 92.68 | +0.9% | +2.8% | -2.6% | 276.37 → 274.85 | 3.3% |
| parallel-spill | A vs B | 20 | 104.36 → 99.05 | -5.1% | -2.5% | -6.8% | 285.25 → 285.64 | 8.1% |
| parallel-spill | A vs A | 20 | 104.31 → 100.16 | -4.0% | -4.3% | -3.5% | 294.38 → 288.76 | 20.1% |

The three increases did not persist across both orders on the third set of cores. Q21 moved +0.1% at default limits and Q8 moved −2.6% under tighter limits, each with mixed orders. The unchanged-wheel comparisons moved +0.9% for each query. Q20 with four workers was 5.1% faster with both orders improving.

The same baseline wheel in both Q20 positions produced a 4.0% decrease. Its busiest sibling reached 20.1%. These results leave the smaller-input timing differences uncertain, including the earlier slowdowns. The repeatable benefit here was confined to Q9 at SF 0.25 with enough memory for at least one new index.

## Verification

The [native tests](../../tests/QEngine.Tests/BufferedInnerJoinTests.cs) check one-pass builds, cancellation, early disposal, output lifetime, late row limits and cleanup. The [Python tests](../../tests/joins/test_buffered_inner_join.py) check duplicates, type preservation, nullable payloads, late null keys, row and memory pressure, disabled batch probes and successful completion with a one-byte spill budget.

A separate DuckDB check covered 48 generated joins per installed wheel. We combined one or two integer keys with Date32 or Decimal128 payloads and exercised both Python DataFrames and Spark SQL. Inputs included duplicate keys, null payloads and probe misses. The checks compared complete result multisets and payload types, then checked zero outstanding reservations and empty spill directories.

The right build used 4,096-row pages with a 64 MiB state limit. In the eight eligible cases with 81,920 rows, spill writes fell from 699,160–2,347,096 bytes to zero. The highest tracked peak rose from 2,164,960 to 12,812,288 bytes. In the one-key date case through Python it rose from 1,525,632 to 11,169,408 bytes.

Both wheels still spilled in the other 40 cases. These included an early or late null key, a cap of 80,000 rows, a larger 122,880-row input and disabled batch probing. The highest tracked peak in the late-null cases rose from 2,173,856 to 2,989,184 bytes. The maximum across all 48 cases was 14,994,736 bytes in both wheels.

A second set of 32 comparisons per wheel used Int64 keys alternating near the signed minimum and maximum. The date and decimal payloads included nulls, and the decimals included positive and negative 22-digit coefficients. Each of the eight key, payload and API combinations used four builds. The base case had twenty full 4,096-row pages. Two cases added a last page of 73 or 513 rows. The fourth inserted a null in the penultimate key, using the second component for a composite key.

All 32 matched DuckDB on both wheels. A spilled throughout. B kept the full pages and the 513-row tail cases in memory, with a maximum tracked peak of 13,223,144 bytes. The short final page and late null still sent the entire build to partitioning.

Both installed Release wheels passed DuckDB answer checks in both execution orders. Comparisons checked the inputs, answers and release of tracked state. The Release build passed all 2,992 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,170 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. On CPython 3.10.20 with PyArrow 18.0.0 a minimal install passed A → B → A and rejected a check for the wrong host after rollback.

All data tests used generated data or local fixtures, loopback-only isolation and a resource supervisor with floors of 16 GiB available RAM and 20 GiB free disk. The table gives sampled extremes for the benchmark processes.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Default | 562.6 | 104.1 | 416.6 |
| Bounded | 562.6 | 103.7 | 416.6 |
| Larger | 640.9 | 102.9 | 416.5 |
| Scale repeat | 639.6 | 103.6 | 415.9 |
| SF 0.5 | 839.3 | 103.7 | 415.7 |
| 192 MiB | 641.1 | 103.9 | 415.8 |
| 128 MiB | 640.8 | 103.7 | 415.8 |
| spill | 583.9 | 103.5 | 416.4 |
| bounded | 577.4 | 103.0 | 416.4 |
| parallel-spill | 621.2 | 103.6 | 416.4 |
| parallel | 585.5 | 103.6 | 416.3 |
| Repeat spill | 562.5 | 103.4 | 415.9 |
| Repeat bounded | 562.6 | 104.0 | 415.9 |
| Repeat parallel-spill | 566.2 | 104.0 | 415.9 |
| Repeat parallel | 565.7 | 103.6 | 415.9 |
| spill A vs B | 562.7 | 103.8 | 415.9 |
| spill A vs A | 564.2 | 104.1 | 415.9 |
| bounded A vs B | 562.6 | 103.8 | 415.9 |
| bounded A vs A | 562.6 | 103.8 | 415.9 |
| parallel-spill A vs B | 566.9 | 103.2 | 415.7 |
| parallel-spill A vs A | 566.2 | 103.2 | 415.7 |

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. Both development wheels carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `cb81ed7db5ea913efcd638737b0d3f17c86784d7` | `c1a1cf01a99ee2127e74fad5b80ec8672146dfd53c131349e3b125859f69539c` |
| B | `3de43a3dd840b8ca9f6d83cb9d030ed0a3459108` | `455cc3848c77d5938b268ce1357f278d3f826962972466f898dd6dfa943c0e54` |

Set `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(9 13 15 7)

supervise_payload_index() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

compare_payload_index() {
  local name=$1 order=$2 affinity=$3 width=$4 queries=$5 scale=$6 runs=$7 id py pair
  shift 7
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_payload_index "$name-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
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

compare_payload_index larger 'a1 b1 b2 a2' 0 1 9,20 0.25 4
compare_payload_index focused 'a1 b1 b2 a2' 0 1 9,13,20,21 0.1 4
compare_payload_index tighter 'b1 a1 a2 b2' 0 1 9,13,20,21 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
for mode in spill bounded parallel-spill parallel; do
  supervise_payload_index "matrix-$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
compare_payload_index repeat-spill 'b1 a1 a2 b2' 14 1 5,9,13,20,21 0.1 4
compare_payload_index repeat-bounded 'b1 a1 a2 b2' 14 1 8,9,13,20,21 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
compare_payload_index repeat-four 'b1 a1 a2 b2' 14,1,29,28 4 4,5,9,13,15,20,21,22 0.1 4
compare_payload_index repeat-control 'b1 a1 a2 b2' 14,1,29,28 4 9,11,13,15,20,21 0.1 4 --no-spill
compare_payload_index scale-repeat 'b1 a1 a2 b2' 14 1 9,20 0.25 4
compare_payload_index stress 'a1 b1 b2 a2' 14 1 9 0.5 3
compare_payload_index mem192 'b1 a1 a2 b2' 14 1 9 0.25 3 --max-memory-bytes 201326592
compare_payload_index mem128 'a1 b1 b2 a2' 14 1 9 0.25 3 --max-memory-bytes 134217728
compare_payload_index isolate-spill 'a1 b1 b2 a2' 11 1 21 0.1 8
B=$A compare_payload_index unchanged-spill 'a1 b1 b2 a2' 11 1 21 0.1 8
compare_payload_index isolate-bounded 'a1 b1 b2 a2' 11 1 8 0.1 8 --max-state-rows 32768 --max-memory-bytes 67108864
B=$A compare_payload_index unchanged-bounded 'a1 b1 b2 a2' 11 1 8 0.1 8 --max-state-rows 32768 --max-memory-bytes 67108864
compare_payload_index isolate-parallel-spill 'a1 b1 b2 a2' 11,4,5,17 4 20 0.1 8
B=$A compare_payload_index unchanged-parallel-spill 'a1 b1 b2 a2' 11,4,5,17 4 20 0.1 8
```
