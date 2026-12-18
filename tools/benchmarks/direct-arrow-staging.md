# Staging an observed join prefix directly from Arrow

**At SF 0.25, warm Q9 fell from 1,288.77 to 665.58 ms (−48.4%) with one worker.** The same two joins spilled, with 32 runs in both builds. Staging more of the build inputs directly from Arrow reduced peak tracked state from 55.81 to 10.47 MiB. The tradeoff was 29,840 more bytes of spill writes.

## Deciding when a spill is inevitable

Q9 joins line items to order dates and supply costs. An integer-keyed right build with one date or decimal column can use a [buffered hash table](buffered-inner-joins.md). When the conservative hash estimate exceeds the allowance, ordinary staging can still fit. In the earlier build, that handoff copied rows to managed objects, then converted them back to Arrow if the input grew too large.

The [prefix reader](../../src/QEngine/Operators/Joins/BufferedJoin.cs) now checks whether the **observed** matching-capable rows already require a spill. It can keep more of these rows in Arrow while staying within the original allowance. A null key hands off to ordinary staging before the proof. The observed row count must exceed the state limit, or the lower bound for at least two rows must exceed one fifth of the full memory limit. That bound counts the row array, staging overhead and each key in both the row and the hash key. It assigns zero bytes to the payload.

For small batches this can turn a single input into eight small IPC pages. To limit that overhead, a batch below 512 rows in the observed prefix disables this optimization.

When either test succeeds on an eligible prefix the [partitioner](../../src/QEngine/Operators/Joins/JoinPartitions.cs) reads the buffered prefix and the remaining rows directly from Arrow. The optional runtime filter starts before the first row. It must include every matching key in the prefix. The partition order, row charges and complete equality checks still apply. The [join guide](../../docs/join-planning.md#keeping-an-inner-join-in-arrow) explains the existing eligibility rules.

## Focused comparisons

A is the [left join range build](left-join-key-range.md). B adds early Arrow staging. Both used installed Release wheels and generated Parquet data. At SF 0.25 we ran A1, B1, B2, A2 on CPU 31. We then used the same core at SF 0.1 with default limits in the same order, followed by tighter limits in B1, A1, A2, B2 order. We repeated SF 0.25 on CPU 23 in B1, A1, A2, B2 order. All four comparisons used one worker and four samples each of cold and warm actions per query per invocation. The [mode guide](README.md#inner-joins-and-analytical-queries) gives the limits.

CPU selection used six three-second samples of both logical siblings per core, ranking cores by their average load plus half their busiest interval. Times in milliseconds include consuming Python results. Medians pool both invocations of each build. Pair columns show the warm change within each order. Sibling activity is the maximum across each set. The [timing guide](tpch.md#timing-and-evidence) describes the separate profiling and answer checks.

| Comparison | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 0.1 | 9 | 219.83 → 220.40 | +0.3% | +0.1% | -0.5% | 380.01 → 393.32 | 11.0% |
| Default | 0.1 | 13 | 84.03 → 84.85 | +1.0% | +2.0% | +2.2% | 205.77 → 205.66 | 11.0% |
| Default | 0.1 | 20 | 107.31 → 111.03 | +3.5% | +5.0% | +1.7% | 294.43 → 295.74 | 11.0% |
| Default | 0.1 | 21 | 169.84 → 167.03 | -1.7% | -2.4% | -0.1% | 350.10 → 352.97 | 11.0% |
| Bounded | 0.1 | 9 | 327.50 → 309.91 | -5.4% | -4.0% | -7.3% | 503.22 → 482.60 | 4.5% |
| Bounded | 0.1 | 13 | 208.24 → 210.92 | +1.3% | +3.7% | -0.6% | 353.11 → 361.88 | 4.5% |
| Bounded | 0.1 | 20 | 167.52 → 127.19 | -24.1% | -21.4% | -25.1% | 352.79 → 314.30 | 4.5% |
| Bounded | 0.1 | 21 | 301.06 → 299.40 | -0.5% | +3.0% | -2.0% | 474.41 → 476.25 | 4.5% |
| Larger | 0.25 | 9 | 1,288.77 → 665.58 | -48.4% | -50.4% | -47.8% | 1,476.48 → 837.00 | 5.2% |
| Larger | 0.25 | 20 | 238.57 → 237.58 | -0.4% | -3.0% | +2.5% | 451.07 → 452.23 | 5.2% |
| Scale repeat | 0.25 | 9 | 1,277.39 → 625.46 | -51.0% | -50.6% | -51.1% | 1,455.39 → 790.26 | 2.6% |
| Scale repeat | 0.25 | 20 | 233.66 → 229.55 | -1.8% | -3.2% | +0.2% | 436.36 → 434.15 | 2.6% |

On the first SF 0.25 comparison Q9 fell 50.4% and 47.8% in the two warm pairs. Cold time fell from 1,476.48 to 837.00 ms. Q20, which did not partition any integer rows at this scale, changed by −0.4% warm with mixed directions.

At SF 0.1 with default limits neither Q9 nor Q20 spilled. Q9 moved 0.3% with mixed directions. Q20 was 3.5% slower and Q13 was 1.0% slower, both with increases in each pair. Q21 improved 1.7%.

With the 32,768-row cap, Q9 and Q20 both wrote partitions. Q9 fell from 327.50 to 309.91 ms (−5.4%) and Q20 from 167.52 to 127.19 ms (−24.1%). Both orders improved for both queries. Q13 rose 1.3% and Q21 fell 0.5% with mixed orders.

The SF 0.25 repeat reversed the order on another physical core. Q9 fell from 1,277.39 to 625.46 ms warm (−51.0%) and 1,455.39 to 790.26 ms cold. Both warm pairs improved by more than 50%. Q20 fell 1.8% warm with mixed directions.

## Join work

The tables include Q9 and Q20 and any query whose number of integer partition rows varied. The integer row count includes selected build and probe rows partitioned using Arrow integer keys. The indexed count covers build rows in the replay index. The filter count covers probe rows tested by the runtime filter. The last column counts spill runs across the query. A single value means all four profiles agreed. A slash separates invocations 1 and 2 if they differed within a build.

| Comparison | Q | Integer rows | Indexed | Filter | Spill runs |
| --- | ---: | ---: | ---: | ---: | ---: |
| Default | 9 | 0 | 0 | 0 | 0 |
| Default | 20 | 0 | 0 | 0 | 0 |
| Bounded | 9 | 228,784 → 261,552 | 230,000 | 64,320 | 32 |
| Bounded | 20 | 22,299/22,297 → 55,066/55,063 | 54,539 | 760 | 19 |
| Larger | 9 | 300,958 → 734,264 | 575,000 | 159,264 | 32 |
| Larger | 20 | 0 | 0 | 0 | 0 |
| Scale repeat | 9 | 300,958 → 734,264 | 575,000 | 159,264 | 32 |
| Scale repeat | 20 | 0 | 0 | 0 | 0 |
| spill | 9 | 0 | 0 | 0 | 0 |
| spill | 20 | 0 | 0 | 0 | 0 |
| bounded | 9 | 228,784 → 261,552 | 230,000 | 64,320 | 32 |
| bounded | 20 | 22,295/22,296 → 55,065/55,065 | 54,539 | 760 | 19 |
| parallel-spill | 9 | 0 | 0 | 0 | 0 |
| parallel-spill | 20 | 0 | 0 | 0 | 0 |
| parallel | 9 | 0 | 0 | 0 | 0 |
| parallel | 20 | 0 | 0 | 0 | 0 |
| Repeat spill | 9 | 0 | 0 | 0 | 0 |
| Repeat spill | 20 | 0 | 0 | 0 | 0 |
| Repeat bounded | 9 | 228,784 → 261,552 | 230,000 | 64,320 | 32 |
| Repeat bounded | 20 | 22,296/22,299 → 55,065/55,064 | 54,539 | 760 | 19 |
| Repeat parallel-spill | 9 | 0 | 0 | 0 | 0 |
| Repeat parallel-spill | 20 | 0 | 0 | 0 | 0 |
| Repeat parallel | 9 | 0 | 0 | 0 | 0 |
| Repeat parallel | 20 | 0 | 0 | 0 | 0 |

Join time sums exclusive work for join operators in a separate profile. Each value is the median of two profiles. Allocations are cumulative. Worker peak includes the runtime and libraries.

| Comparison | Q | Join ms | Allocated MB | Tracked peak MiB | Worker peak MiB | Written MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 9 | 133.42 → 138.09 | 39.77 → 39.79 | 68.91 → 68.91 | 153.84 → 154.97 | 0.00 → 0.00 |
| Default | 20 | 8.21 → 8.93 | 45.48 → 45.48 | 16.79 → 16.79 | 137.12 → 144.55 | 0.00 → 0.00 |
| Bounded | 9 | 250.82 → 231.71 | 67.96 → 61.07 | 10.64 → 10.64 | 137.08 → 146.89 | 10.61 → 10.61 |
| Bounded | 20 | 53.52 → 19.83 | 40.86 → 29.89 | 13.15 → 4.23 | 130.85 → 120.24 | 3.54 → 3.54 |
| Larger | 9 | 1,118.20 → 477.46 | 238.86 → 126.67 | 55.81 → 10.47 | 211.51 → 147.42 | 26.31 → 26.34 |
| Larger | 20 | 23.03 → 24.92 | 97.67 → 97.68 | 41.76 → 41.76 | 181.41 → 168.83 | 0.00 → 0.00 |
| Scale repeat | 9 | 1,114.78 → 454.92 | 238.76 → 126.61 | 55.81 → 10.47 | 227.71 → 136.16 | 26.31 → 26.34 |
| Scale repeat | 20 | 19.85 → 22.51 | 97.67 → 97.68 | 41.76 → 41.76 | 170.47 → 169.89 | 0.00 → 0.00 |
| spill | 9 | 142.24 → 129.48 | 39.78 → 39.77 | 68.91 → 68.91 | 158.06 → 149.38 | 0.00 → 0.00 |
| spill | 20 | 8.13 → 9.58 | 45.48 → 45.48 | 16.79 → 16.79 | 134.16 → 136.33 | 0.00 → 0.00 |
| bounded | 9 | 239.41 → 214.77 | 67.98 → 61.02 | 10.64 → 10.64 | 148.99 → 146.53 | 10.61 → 10.61 |
| bounded | 20 | 52.25 → 19.15 | 40.86 → 29.83 | 13.15 → 4.23 | 127.36 → 118.98 | 3.54 → 3.54 |
| parallel-spill | 9 | 205.14 → 225.61 | 39.94 → 39.92 | 68.91 → 68.91 | 234.12 → 231.37 | 0.00 → 0.00 |
| parallel-spill | 20 | 9.48 → 8.09 | 45.56 → 45.60 | 16.79 → 16.79 | 187.66 → 192.98 | 0.00 → 0.00 |
| parallel | 9 | 59.29 → 83.66 | 38.86 → 38.91 | 68.22 → 68.22 | 227.64 → 229.75 | 0.00 → 0.00 |
| parallel | 20 | 10.97 → 11.62 | 23.48 → 23.46 | 33.30 → 33.30 | 179.47 → 186.93 | 0.00 → 0.00 |
| Repeat spill | 9 | 127.15 → 136.82 | 39.78 → 39.77 | 68.91 → 68.91 | 156.08 → 154.90 | 0.00 → 0.00 |
| Repeat spill | 20 | 7.90 → 8.38 | 45.49 → 45.48 | 16.79 → 16.79 | 139.21 → 136.70 | 0.00 → 0.00 |
| Repeat bounded | 9 | 237.38 → 213.72 | 67.97 → 61.12 | 10.64 → 10.64 | 150.30 → 134.93 | 10.61 → 10.61 |
| Repeat bounded | 20 | 58.05 → 19.02 | 40.83 → 29.88 | 13.15 → 4.23 | 126.43 → 119.73 | 3.54 → 3.54 |
| Repeat parallel-spill | 9 | 265.17 → 242.22 | 39.97 → 39.99 | 68.91 → 68.91 | 222.44 → 218.28 | 0.00 → 0.00 |
| Repeat parallel-spill | 20 | 20.41 → 8.77 | 45.63 → 45.59 | 16.79 → 16.79 | 184.01 → 190.46 | 0.00 → 0.00 |
| Repeat parallel | 9 | 62.83 → 77.84 | 38.89 → 38.94 | 68.22 → 68.22 | 232.15 → 222.35 | 0.00 → 0.00 |
| Repeat parallel | 20 | 12.06 → 10.71 | 23.48 → 23.49 | 33.30 → 33.30 | 172.67 → 178.55 | 0.00 → 0.00 |

At SF 0.25 both builds spilled 375,000 order rows and 200,000 supply rows in Q9. Both indexed all 575,000 build rows for replay. Both tested 159,264 probe rows against the filters and rejected none. The count partitioned from Arrow rose by 433,306 rows to 734,264, covering both full builds and the probe rows.

Measured join work fell from 1,118.20 to 477.46 ms. The worker allocated 112.19 MB less and its GC pause time fell from 174.81 to 20.58 ms. Median spill writes rose from 26,312,980 to 26,342,820 bytes (+0.11%). Direct staging can write more IPC pages, which matters if a disk allowance is close to the peak.

At SF 0.1 with tighter limits, Q9 partitioned 32,768 more rows from Arrow and allocated 6.89 MB less. The tracked peak was unchanged and the worker peak rose from 137.08 to 146.89 MiB. Q20 still indexed 54,539 rows and wrote 19 runs. Its tracked peak fell from 13.15 to 4.23 MiB, with join work falling from 53.52 to 19.83 ms.

On the second core the larger Q9 again wrote 32 runs and indexed the same 575,000 rows. Median writes rose by 29,892 bytes. Tracked peak again fell from 55.81 to 10.47 MiB, and the worker peak fell from 227.71 to 136.16 MiB.

### Reference time

These warm medians use the same B1 and B2 invocations. The DuckDB reference runs first, in process with a 512 MB limit. The worker uses Spark SQL, a separate .NET process and a retained-state limit. Both consume Python results. Query formulations, process boundaries and budgets differ.

| Comparison | Q | QEngine B ms | DuckDB ms | B / DuckDB |
| --- | ---: | ---: | ---: | ---: |
| Default | 9 | 220.40 | 50.40 | 4.37× |
| Default | 20 | 111.03 | 25.85 | 4.30× |
| Bounded | 9 | 309.91 | 47.42 | 6.53× |
| Bounded | 20 | 127.19 | 24.36 | 5.22× |
| Larger | 9 | 665.58 | 114.97 | 5.79× |
| Larger | 20 | 237.58 | 50.72 | 4.68× |
| Scale repeat | 9 | 625.46 | 111.68 | 5.60× |
| Scale repeat | 20 | 229.55 | 48.97 | 4.69× |
| spill | 9 | 206.95 | 46.96 | 4.41× |
| spill | 20 | 100.93 | 23.45 | 4.30× |
| bounded | 9 | 298.43 | 47.22 | 6.32× |
| bounded | 20 | 121.09 | 23.48 | 5.16× |
| parallel-spill | 9 | 211.37 | 28.44 | 7.43× |
| parallel-spill | 20 | 101.33 | 16.98 | 5.97× |
| parallel | 9 | 130.33 | 28.02 | 4.65× |
| parallel | 20 | 77.90 | 15.10 | 5.16× |
| Repeat spill | 9 | 208.32 | 47.13 | 4.42× |
| Repeat spill | 20 | 103.87 | 23.45 | 4.43× |
| Repeat bounded | 9 | 299.11 | 47.34 | 6.32× |
| Repeat bounded | 20 | 121.17 | 23.72 | 5.11× |
| Repeat parallel-spill | 9 | 248.32 | 29.89 | 8.31× |
| Repeat parallel-spill | 20 | 112.00 | 16.07 | 6.97× |
| Repeat parallel | 9 | 143.31 | 29.23 | 4.90× |
| Repeat parallel | 20 | 83.70 | 16.67 | 5.02× |

## All 22 queries

Each mode ran A1, B1, B2, A2 with two cold and two warm samples per query per invocation. Each total sums per-query medians in milliseconds over four samples per wheel. All modes used SF 0.1. The one-worker modes used CPU 6 and the four-worker modes used CPUs 6, 3, 5 and 14. The [mode guide](README.md#inner-joins-and-analytical-queries) lists the configured limits. The parallel control disabled spill.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 2,185.21 → 2,184.33 | -0.0% | 5,776.14 → 5,735.50 | -0.7% | 4, 12, 13, 14, 15, 16, 17, 18, 19, 21 |
| bounded | 2,678.11 → 2,632.68 | -1.7% | 6,283.22 → 6,214.93 | -1.1% | 1, 2, 4, 12, 13, 15, 19, 22 |
| parallel-spill | 2,171.34 → 2,232.17 | +2.8% | 5,811.64 → 5,949.00 | +2.4% | 1, 3, 4, 6, 7, 8, 10, 12, 14, 16 |
| parallel | 1,527.92 → 1,532.98 | +0.3% | 5,132.38 → 5,138.98 | +0.1% | 3, 6, 8, 11, 14 |

At the default limits one worker took almost the same total warm time on A and B. Under the tighter limits, Q9 and Q20 were the only queries with different integer partition counts. Both were faster in each order. Together they saved 52.85 ms warm. The entire set saved 45.43 ms (1.7%) and allocated 17.9 MB less. The highest tracked peak in the set stayed at 19.0 MiB.

With four workers and spill enabled the sum of warm medians rose 2.8%. No query wrote a partition. The largest increases in both orders included Q10 (+19.81 ms), Q8 (+14.79 ms) and Q4 (+11.23 ms). Q9 was down 0.3% in the pooled result, but the individual orders differed sharply (−22.7% and +27.1%). The total across queries fell 2.0% in the first order and rose 6.4% in the second. The DuckDB reference also varied, rising 9.7% in the first order and falling 0.8% in the second. We report both sets of observations without adjusting one by the other.

The four-worker control without spill rose 0.3%. The sums of warm per-query medians changed by −0.2% and +2.4% across its two orders. The earlier improvements in Q9 and Q20 were concentrated in the tighter mode and the larger spilling build.

The allocation, GC pause and spill write columns sum per-query medians. Peak columns show the maximum over the two sets of 22 profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 497.3 → 497.3 | 208.2 → 205.1 | 68.9 → 68.9 | 0.0 → 0.0 | 0.0 → 0.0 | 182.6 → 179.2 |
| bounded | 572.0 → 554.1 | 270.1 → 263.0 | 19.0 → 19.0 | 33.7 → 33.7 | 7.7 → 7.6 | 181.5 → 185.6 |
| parallel-spill | 498.2 → 498.3 | 265.3 → 261.9 | 68.9 → 68.9 | 0.0 → 0.0 | 0.0 → 0.0 | 235.3 → 242.9 |
| parallel | 345.6 → 345.6 | 197.6 → 195.5 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 230.2 → 234.9 |

### Spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 175.19 → 173.23 | -1.96 | 0.989 | -1.1% | +1.5% | 174.30 → 172.74 | 335.12 → 340.81 | +5.69 | 1.017 |
| 2 | 69.25 → 69.30 | +0.05 | 1.001 | -0.5% | +1.5% | 68.69 → 68.71 | 238.74 → 235.07 | -3.66 | 0.985 |
| 3 | 92.46 → 91.51 | -0.96 | 0.990 | -4.5% | +1.3% | 92.00 → 91.01 | 274.39 → 265.19 | -9.20 | 0.966 |
| 4 | 43.98 → 44.91 | +0.93 | 1.021 | +1.9% | +2.4% | 43.58 → 44.59 | 207.18 → 198.04 | -9.14 | 0.956 |
| 5 | 105.54 → 105.42 | -0.12 | 0.999 | -0.1% | -0.2% | 105.06 → 105.00 | 280.91 → 273.83 | -7.08 | 0.975 |
| 6 | 35.73 → 35.38 | -0.34 | 0.990 | -1.4% | -1.3% | 35.33 → 35.00 | 177.97 → 175.06 | -2.91 | 0.984 |
| 7 | 91.33 → 87.31 | -4.02 | 0.956 | -7.0% | -0.7% | 90.89 → 86.88 | 263.61 → 257.79 | -5.82 | 0.978 |
| 8 | 88.90 → 87.44 | -1.46 | 0.984 | -2.8% | +1.8% | 88.44 → 86.97 | 273.25 → 269.02 | -4.22 | 0.985 |
| 9 | 211.46 → 206.95 | -4.51 | 0.979 | -3.3% | +1.2% | 208.16 → 206.23 | 356.25 → 361.50 | +5.25 | 1.015 |
| 10 | 194.00 → 194.06 | +0.06 | 1.000 | -2.7% | -0.3% | 193.44 → 193.53 | 368.45 → 364.05 | -4.40 | 0.988 |
| 11 | 41.16 → 39.69 | -1.47 | 0.964 | -6.9% | -4.2% | 37.94 → 36.54 | 221.08 → 200.59 | -20.50 | 0.907 |
| 12 | 60.12 → 61.03 | +0.91 | 1.015 | +1.1% | +1.5% | 59.74 → 60.64 | 218.54 → 217.05 | -1.49 | 0.993 |
| 13 | 80.41 → 81.19 | +0.78 | 1.010 | +1.5% | +1.5% | 79.99 → 80.72 | 197.33 → 195.31 | -2.02 | 0.990 |
| 14 | 80.12 → 80.54 | +0.42 | 1.005 | +0.2% | +0.5% | 79.71 → 80.13 | 232.67 → 229.65 | -3.02 | 0.987 |
| 15 | 49.58 → 50.58 | +1.00 | 1.020 | +1.5% | +2.3% | 49.17 → 50.14 | 210.00 → 216.01 | +6.00 | 1.029 |
| 16 | 71.26 → 72.38 | +1.11 | 1.016 | +3.0% | +0.6% | 69.48 → 70.42 | 221.07 → 227.97 | +6.90 | 1.031 |
| 17 | 155.44 → 158.26 | +2.82 | 1.018 | +2.2% | +0.4% | 155.02 → 157.85 | 312.59 → 319.96 | +7.37 | 1.024 |
| 18 | 147.54 → 154.96 | +7.42 | 1.050 | +8.4% | +2.1% | 147.05 → 154.45 | 317.05 → 318.41 | +1.36 | 1.004 |
| 19 | 82.65 → 82.73 | +0.08 | 1.001 | +0.4% | +1.1% | 82.26 → 82.30 | 241.05 → 247.07 | +6.02 | 1.025 |
| 20 | 101.64 → 100.93 | -0.71 | 0.993 | +0.1% | -1.4% | 101.24 → 100.53 | 282.42 → 280.90 | -1.51 | 0.995 |
| 21 | 164.06 → 162.80 | -1.27 | 0.992 | +1.8% | +0.7% | 163.63 → 162.35 | 345.81 → 341.93 | -3.89 | 0.989 |
| 22 | 43.38 → 43.74 | +0.36 | 1.008 | -1.8% | +3.4% | 42.96 → 43.32 | 200.64 → 200.30 | -0.35 | 0.998 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 168.43 → 173.11 | +4.68 | 1.028 | +4.4% | +3.3% | 167.91 → 172.59 | 333.60 → 342.26 | +8.66 | 1.026 |
| 2 | 64.77 → 65.75 | +0.98 | 1.015 | +1.5% | +0.0% | 64.20 → 65.18 | 236.65 → 238.46 | +1.81 | 1.008 |
| 3 | 93.32 → 88.62 | -4.70 | 0.950 | -3.6% | -4.6% | 92.84 → 88.13 | 262.75 → 265.25 | +2.51 | 1.010 |
| 4 | 97.75 → 99.42 | +1.68 | 1.017 | +0.8% | +1.4% | 97.38 → 99.02 | 251.60 → 255.37 | +3.77 | 1.015 |
| 5 | 104.88 → 105.51 | +0.63 | 1.006 | +1.6% | -0.6% | 104.47 → 105.08 | 274.44 → 275.02 | +0.58 | 1.002 |
| 6 | 35.29 → 34.90 | -0.39 | 0.989 | -1.3% | -2.1% | 34.93 → 34.53 | 172.58 → 174.02 | +1.44 | 1.008 |
| 7 | 87.98 → 88.72 | +0.74 | 1.008 | -0.8% | +2.4% | 87.56 → 88.30 | 258.76 → 265.29 | +6.53 | 1.025 |
| 8 | 89.71 → 87.54 | -2.17 | 0.976 | +4.1% | -6.0% | 89.26 → 87.09 | 271.27 → 274.99 | +3.72 | 1.014 |
| 9 | 313.90 → 298.43 | -15.48 | 0.951 | -5.7% | -4.3% | 313.27 → 297.80 | 485.71 → 462.02 | -23.69 | 0.951 |
| 10 | 208.32 → 211.30 | +2.98 | 1.014 | -1.6% | +4.2% | 207.80 → 210.79 | 388.05 → 386.45 | -1.60 | 0.996 |
| 11 | 41.14 → 40.84 | -0.31 | 0.993 | -2.3% | +0.5% | 38.00 → 37.61 | 202.41 → 202.46 | +0.05 | 1.000 |
| 12 | 60.59 → 61.52 | +0.93 | 1.015 | +1.4% | +2.7% | 60.21 → 61.11 | 212.12 → 213.78 | +1.66 | 1.008 |
| 13 | 202.89 → 206.18 | +3.29 | 1.016 | +2.4% | +1.0% | 202.47 → 205.78 | 350.88 → 346.78 | -4.10 | 0.988 |
| 14 | 81.76 → 80.79 | -0.97 | 0.988 | -0.1% | -1.3% | 81.36 → 80.38 | 234.85 → 228.26 | -6.59 | 0.972 |
| 15 | 49.20 → 50.95 | +1.74 | 1.035 | +3.6% | +2.7% | 48.79 → 50.52 | 213.54 → 213.97 | +0.43 | 1.002 |
| 16 | 72.61 → 73.21 | +0.59 | 1.008 | -0.5% | +1.6% | 70.67 → 71.36 | 224.52 → 221.79 | -2.73 | 0.988 |
| 17 | 160.86 → 159.42 | -1.44 | 0.991 | -0.8% | -0.5% | 160.46 → 159.02 | 313.94 → 316.67 | +2.73 | 1.009 |
| 18 | 168.58 → 166.98 | -1.60 | 0.990 | -0.8% | -1.0% | 168.10 → 166.48 | 335.54 → 334.74 | -0.80 | 0.998 |
| 19 | 82.05 → 82.86 | +0.82 | 1.010 | +0.8% | +0.9% | 81.68 → 82.47 | 242.89 → 243.61 | +0.73 | 1.003 |
| 20 | 158.46 → 121.09 | -37.37 | 0.764 | -23.6% | -22.9% | 158.08 → 120.73 | 344.75 → 297.97 | -46.78 | 0.864 |
| 21 | 293.95 → 291.68 | -2.27 | 0.992 | +1.7% | -1.9% | 293.54 → 291.29 | 462.08 → 456.99 | -5.10 | 0.989 |
| 22 | 41.65 → 43.86 | +2.21 | 1.053 | +6.7% | +2.4% | 41.26 → 43.45 | 210.31 → 198.76 | -11.54 | 0.945 |

### Parallel-spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 146.61 → 154.23 | +7.62 | 1.052 | +1.7% | +7.8% | 146.05 → 153.61 | 300.14 → 314.22 | +14.08 | 1.047 |
| 2 | 70.79 → 68.86 | -1.93 | 0.973 | -6.5% | -2.9% | 69.99 → 68.40 | 235.77 → 245.15 | +9.39 | 1.040 |
| 3 | 89.33 → 95.97 | +6.64 | 1.074 | +9.5% | +2.7% | 88.88 → 95.48 | 265.33 → 282.15 | +16.82 | 1.063 |
| 4 | 47.38 → 58.61 | +11.23 | 1.237 | +20.1% | +21.4% | 47.03 → 58.21 | 198.60 → 221.03 | +22.43 | 1.113 |
| 5 | 104.15 → 101.23 | -2.93 | 0.972 | +4.4% | -5.8% | 103.73 → 100.81 | 280.47 → 283.95 | +3.49 | 1.012 |
| 6 | 37.95 → 44.64 | +6.69 | 1.176 | +7.3% | +30.9% | 37.49 → 44.22 | 193.25 → 193.68 | +0.44 | 1.002 |
| 7 | 85.37 → 88.12 | +2.75 | 1.032 | +7.8% | +0.3% | 84.98 → 87.62 | 258.30 → 274.24 | +15.94 | 1.062 |
| 8 | 79.79 → 94.58 | +14.79 | 1.185 | +13.0% | +24.6% | 79.41 → 94.14 | 272.18 → 285.88 | +13.70 | 1.050 |
| 9 | 212.03 → 211.37 | -0.65 | 0.997 | -22.7% | +27.1% | 211.35 → 210.56 | 345.87 → 368.59 | +22.72 | 1.066 |
| 10 | 177.11 → 196.92 | +19.81 | 1.112 | +14.1% | +9.3% | 176.65 → 196.09 | 354.05 → 370.94 | +16.89 | 1.048 |
| 11 | 40.92 → 39.45 | -1.47 | 0.964 | -0.6% | -12.0% | 37.59 → 36.11 | 211.98 → 210.75 | -1.23 | 0.994 |
| 12 | 59.29 → 70.32 | +11.02 | 1.186 | +1.9% | +24.5% | 58.83 → 69.81 | 225.98 → 233.27 | +7.29 | 1.032 |
| 13 | 80.69 → 77.97 | -2.72 | 0.966 | +4.6% | -6.9% | 80.22 → 77.64 | 206.30 → 205.95 | -0.36 | 0.998 |
| 14 | 76.94 → 76.84 | -0.10 | 0.999 | +1.1% | +0.5% | 76.58 → 76.55 | 229.26 → 235.73 | +6.46 | 1.028 |
| 15 | 52.52 → 51.48 | -1.04 | 0.980 | -12.8% | +0.0% | 52.13 → 51.14 | 219.98 → 219.19 | -0.79 | 0.996 |
| 16 | 73.46 → 74.62 | +1.16 | 1.016 | +1.6% | +0.8% | 71.77 → 72.11 | 234.76 → 229.16 | -5.60 | 0.976 |
| 17 | 180.41 → 192.59 | +12.18 | 1.068 | -8.3% | +9.8% | 179.94 → 192.27 | 348.41 → 343.30 | -5.11 | 0.985 |
| 18 | 145.88 → 144.57 | -1.30 | 0.991 | -3.1% | +7.3% | 145.32 → 144.08 | 325.00 → 327.63 | +2.63 | 1.008 |
| 19 | 79.59 → 78.05 | -1.54 | 0.981 | -13.2% | +15.6% | 79.12 → 77.66 | 253.22 → 254.49 | +1.26 | 1.005 |
| 20 | 108.51 → 101.33 | -7.18 | 0.934 | -7.7% | -1.0% | 108.16 → 100.92 | 289.13 → 286.15 | -2.99 | 0.990 |
| 21 | 179.07 → 165.50 | -13.57 | 0.924 | -6.9% | -12.6% | 178.65 → 165.13 | 351.04 → 356.81 | +5.77 | 1.016 |
| 22 | 43.54 → 44.91 | +1.37 | 1.032 | -6.4% | +3.9% | 43.20 → 44.35 | 212.61 → 206.73 | -5.87 | 0.972 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 78.57 → 75.51 | -3.06 | 0.961 | -9.2% | +10.1% | 78.23 → 75.07 | 246.52 → 233.54 | -12.98 | 0.947 |
| 2 | 28.25 → 28.15 | -0.11 | 0.996 | +7.6% | -3.9% | 27.84 → 27.64 | 192.63 → 189.82 | -2.82 | 0.985 |
| 3 | 62.14 → 67.30 | +5.16 | 1.083 | +6.2% | +6.7% | 61.76 → 66.93 | 238.26 → 242.89 | +4.63 | 1.019 |
| 4 | 31.68 → 32.35 | +0.67 | 1.021 | -1.3% | +17.8% | 31.29 → 32.06 | 184.94 → 192.24 | +7.30 | 1.039 |
| 5 | 64.85 → 64.30 | -0.54 | 0.992 | +9.2% | -11.7% | 64.55 → 63.99 | 239.22 → 244.37 | +5.15 | 1.022 |
| 6 | 38.07 → 44.96 | +6.88 | 1.181 | +14.8% | +21.0% | 37.85 → 44.71 | 192.25 → 188.27 | -3.97 | 0.979 |
| 7 | 71.40 → 64.13 | -7.28 | 0.898 | -9.0% | -8.7% | 71.16 → 63.89 | 237.69 → 240.15 | +2.45 | 1.010 |
| 8 | 66.42 → 73.79 | +7.37 | 1.111 | +12.9% | +16.3% | 66.24 → 73.55 | 245.25 → 249.41 | +4.16 | 1.017 |
| 9 | 134.63 → 130.33 | -4.30 | 0.968 | +6.4% | -3.2% | 133.95 → 129.71 | 283.65 → 280.03 | -3.62 | 0.987 |
| 10 | 97.50 → 100.20 | +2.70 | 1.028 | -1.1% | +5.9% | 97.03 → 99.77 | 281.67 → 267.52 | -14.15 | 0.950 |
| 11 | 31.19 → 32.71 | +1.51 | 1.048 | +14.6% | +3.4% | 27.89 → 29.75 | 197.24 → 199.49 | +2.25 | 1.011 |
| 12 | 69.69 → 64.76 | -4.93 | 0.929 | -9.9% | -0.7% | 69.48 → 64.52 | 234.82 → 224.06 | -10.76 | 0.954 |
| 13 | 67.22 → 71.18 | +3.96 | 1.059 | -0.7% | +11.7% | 66.93 → 70.92 | 198.38 → 205.29 | +6.92 | 1.035 |
| 14 | 47.30 → 58.05 | +10.75 | 1.227 | +8.1% | +24.2% | 46.99 → 57.78 | 203.16 → 204.96 | +1.79 | 1.009 |
| 15 | 44.51 → 41.31 | -3.20 | 0.928 | +12.7% | -15.3% | 44.12 → 40.72 | 210.97 → 224.45 | +13.49 | 1.064 |
| 16 | 35.34 → 36.11 | +0.77 | 1.022 | -0.8% | +0.8% | 33.44 → 34.40 | 202.22 → 196.34 | -5.88 | 0.971 |
| 17 | 125.53 → 122.36 | -3.17 | 0.975 | -6.1% | +4.0% | 125.21 → 122.18 | 286.65 → 281.94 | -4.71 | 0.984 |
| 18 | 74.33 → 69.74 | -4.59 | 0.938 | -6.7% | -5.3% | 74.08 → 69.45 | 253.09 → 250.95 | -2.14 | 0.992 |
| 19 | 88.14 → 86.92 | -1.22 | 0.986 | -3.0% | -7.6% | 87.85 → 86.66 | 250.93 → 249.98 | -0.96 | 0.996 |
| 20 | 69.78 → 77.90 | +8.12 | 1.116 | -4.9% | +21.0% | 69.37 → 77.54 | 256.42 → 252.01 | -4.41 | 0.983 |
| 21 | 163.52 → 152.72 | -10.80 | 0.934 | -7.5% | -4.1% | 163.18 → 152.42 | 298.02 → 317.79 | +19.78 | 1.066 |
| 22 | 37.84 → 38.21 | +0.37 | 1.010 | +3.0% | -1.3% | 37.54 → 37.87 | 198.38 → 203.47 | +5.08 | 1.026 |

### Repeated comparisons

The repeat used CPU 23 for one worker and CPUs 23, 7, 13 and 28 for four. Each invocation measured four cold and four warm actions per query at SF 0.1. Every mode ran B1, A1, A2, B2, reversing the orders used for the first set.

We repeated Q9, Q13, Q20 and Q21 and any query whose integer partition count changed in each mode, adding Q15 on four workers. A query also joined the repeat if both pairs were slower and the pooled increase reached 3 ms or 4%, or if the pooled increase reached 12 ms or 15% regardless of order. Selection used unrounded medians.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 9 | 209.95 → 208.32 | -0.8% | +3.6% | -2.0% | 358.64 → 361.46 | 2.8% |
| spill | 13 | 80.68 → 81.61 | +1.1% | -0.0% | +1.6% | 194.68 → 197.35 | 2.8% |
| spill | 18 | 147.79 → 147.78 | -0.0% | +0.0% | +0.4% | 323.85 → 321.59 | 2.8% |
| spill | 20 | 101.26 → 103.87 | +2.6% | +3.0% | +1.2% | 275.91 → 280.49 | 2.8% |
| spill | 21 | 161.93 → 164.21 | +1.4% | +4.2% | +0.1% | 336.20 → 339.03 | 2.8% |
| bounded | 1 | 173.50 → 173.13 | -0.2% | +2.2% | -1.1% | 330.11 → 335.11 | 1.6% |
| bounded | 9 | 315.76 → 299.11 | -5.3% | -4.7% | -5.4% | 485.53 → 465.96 | 1.6% |
| bounded | 13 | 202.65 → 202.45 | -0.1% | -0.8% | +0.8% | 343.40 → 340.95 | 1.6% |
| bounded | 20 | 159.72 → 121.17 | -24.1% | -24.2% | -24.1% | 343.58 → 298.16 | 1.6% |
| bounded | 21 | 291.11 → 293.65 | +0.9% | +0.4% | +1.1% | 455.83 → 456.57 | 1.6% |
| bounded | 22 | 42.37 → 42.80 | +1.0% | +2.5% | -0.7% | 198.65 → 198.32 | 1.6% |
| parallel-spill | 1 | 156.87 → 150.43 | -4.1% | -1.4% | -4.8% | 308.98 → 312.49 | 10.8% |
| parallel-spill | 3 | 97.39 → 95.07 | -2.4% | +8.6% | -7.4% | 282.04 → 281.56 | 10.8% |
| parallel-spill | 4 | 56.06 → 52.79 | -5.8% | -2.0% | -7.7% | 213.09 → 209.73 | 10.8% |
| parallel-spill | 6 | 45.52 → 46.28 | +1.7% | +4.3% | -5.4% | 198.20 → 194.48 | 10.8% |
| parallel-spill | 8 | 92.72 → 97.01 | +4.6% | +6.6% | +2.4% | 294.72 → 284.04 | 10.8% |
| parallel-spill | 9 | 241.93 → 248.32 | +2.6% | -12.4% | +11.5% | 358.35 → 362.34 | 10.8% |
| parallel-spill | 10 | 191.68 → 193.08 | +0.7% | +7.0% | -2.7% | 368.99 → 368.41 | 10.8% |
| parallel-spill | 12 | 72.78 → 71.33 | -2.0% | -2.8% | -0.0% | 236.09 → 231.97 | 10.8% |
| parallel-spill | 13 | 77.83 → 81.43 | +4.6% | +1.1% | +6.9% | 209.57 → 206.99 | 10.8% |
| parallel-spill | 15 | 52.48 → 50.71 | -3.4% | -1.7% | +0.6% | 228.87 → 223.97 | 10.8% |
| parallel-spill | 17 | 201.30 → 191.62 | -4.8% | -13.1% | +2.6% | 344.29 → 352.57 | 10.8% |
| parallel-spill | 20 | 112.59 → 112.00 | -0.5% | +4.0% | -7.4% | 301.68 → 296.65 | 10.8% |
| parallel-spill | 21 | 180.68 → 181.73 | +0.6% | -0.7% | +4.2% | 346.34 → 345.36 | 10.8% |
| parallel | 3 | 74.96 → 73.61 | -1.8% | -7.8% | +1.5% | 248.22 → 250.09 | 5.6% |
| parallel | 6 | 47.26 → 47.90 | +1.4% | -4.4% | +1.4% | 194.31 → 201.38 | 5.6% |
| parallel | 8 | 84.34 → 80.96 | -4.0% | -9.2% | -0.5% | 261.52 → 260.12 | 5.6% |
| parallel | 9 | 143.08 → 143.31 | +0.2% | -2.4% | +7.3% | 291.07 → 304.19 | 5.6% |
| parallel | 11 | 35.65 → 36.45 | +2.2% | +7.1% | +1.8% | 212.15 → 209.15 | 5.6% |
| parallel | 13 | 78.98 → 76.11 | -3.6% | -8.4% | -0.8% | 206.91 → 203.76 | 5.6% |
| parallel | 14 | 48.62 → 48.12 | -1.0% | -2.0% | -2.4% | 205.84 → 207.95 | 5.6% |
| parallel | 15 | 47.35 → 49.50 | +4.5% | +3.9% | +4.4% | 224.88 → 224.29 | 5.6% |
| parallel | 20 | 84.66 → 83.70 | -1.1% | +6.8% | -6.3% | 265.53 → 269.78 | 5.6% |
| parallel | 21 | 162.75 → 167.32 | +2.8% | +2.1% | +3.6% | 318.22 → 318.08 | 5.6% |

The five selected queries at default limits took 0.6% longer in total on the second core. Q20 rose 2.6% with both orders slower, following a 3.5% increase on the first core and a 0.7% decrease in the full matrix. This query wrote no runs at these limits. Q21 rose 1.4% with both orders slower.

At the tighter limit the six selected queries fell 4.5% in total. The reductions in Q9 (5.3%) and Q20 (24.1%) held in both orders, with the busiest sibling at 1.6%. Q21 rose 0.9% with both orders slower.

With spill available on four workers the 13 selected queries fell 0.5% in total. Q4 reversed direction, falling 5.8%. Q10 rose 0.7% with mixed orders. Q8 remained slower in both orders, rising 4.6% after an 18.5% increase in the first set. Q13 also rose 4.6% in the repeat, following a 3.4% decrease in the first set. Q9 still varied substantially by order.

With spill disabled the ten controls fell 0.1% in total. Q8 fell 4.0% after rising 11.1% in the first control. Q11, Q15 and Q21 rose 2.2%, 4.5% and 2.8% respectively with both orders slower. The no-spill path bypasses the new staging decision.

## Verification

The [native tests](../../tests/QEngine.Tests/BufferedInnerJoinTests.cs) cover a single build pass, row pressure, cancellation and spill refusal. [Python tests](../../tests/joins/test_buffered_inner_join.py) check nullable payloads, signed integer pairs, runtime filters and a build whose index is too large but whose scalar rows fit. Two boundary cases use a staging allowance of exactly 1,024 rows. The null date payload contributes zero bytes. Each row costs 184 bytes. The build succeeds with a one-byte spill budget at 1,024 rows, then spills directly from Arrow at 1,025 rows with a larger disk allowance.

Each wheel also matched DuckDB on 56 generated joins with a 1 MiB memory limit. We crossed two APIs (Spark SQL and Python DataFrames), one or two integer keys, date or decimal payloads and seven input patterns. Those included null keys before or after the spill decision, a disabled filter, 128-row batches, full 512-row batches and cases immediately below and above the byte threshold. All comparisons checked the complete output multiset and payload type, the reported build side and usable row count, the spill decision, the memory limit and cleanup.

For the single-key DataFrame join with 1,568 rows and a date payload, peak tracked state fell from 271,616 to 80,248 bytes on the larger batches. Spill writes fell from 22,480 to 22,080 bytes. With 128-row batches both builds wrote 27,248 bytes and peaked at 271,616 bytes. The earlier prototype without the small-batch check wrote 36,384 bytes on this input. That increase motivated the 512-row threshold. Paired keys can vary in partition distribution across processes. The maximum write volume in the small-batch cases rose from 66,784 to 67,088 bytes.

Both installed Release wheels passed DuckDB answer checks in both execution orders. Comparisons checked the inputs, answers and release of tracked state. The Release build passed all 2,985 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,144 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. On CPython 3.10.20 with PyArrow 18.0.0 a minimal install passed A → B → A and rejected a check for the wrong host after rollback.

All data tests used generated data or local fixtures, loopback-only isolation and a resource supervisor with floors of 16 GiB available RAM and 20 GiB free disk. The table gives sampled extremes for the benchmark processes.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Default | 562.1 | 101.6 | 423.5 |
| Bounded | 562.0 | 101.7 | 422.5 |
| Larger | 637.9 | 101.3 | 424.3 |
| Scale repeat | 640.9 | 103.9 | 418.7 |
| spill | 600.3 | 99.6 | 420.3 |
| bounded | 585.1 | 104.1 | 420.3 |
| parallel-spill | 632.0 | 103.1 | 420.3 |
| parallel | 583.0 | 103.7 | 420.3 |
| Repeat spill | 562.2 | 103.8 | 418.8 |
| Repeat bounded | 562.7 | 104.3 | 418.8 |
| Repeat parallel-spill | 564.7 | 104.3 | 418.8 |
| Repeat parallel | 566.2 | 104.2 | 418.8 |

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. Both development wheels carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `c1b7116b04d59de8c10a921dc474e34ebd972009` | `d6a17d136398953ab75da959c7dea822615e1fd9364f188d18b58d6abce3483d` |
| B | `c0316b3706ad6d575681fa6b784f8c60ec459559` | `59849cccc4ad1ff75d46f0e439d0f07abcefe1167d969d02d336e59068aed358` |

Set `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(6 3 5 14)

supervise_arrow_staging() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

compare_arrow_staging() {
  local name=$1 order=$2 affinity=$3 width=$4 queries=$5 scale=$6 runs=$7 id py pair
  shift 7
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_arrow_staging "$name-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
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

compare_arrow_staging larger 'a1 b1 b2 a2' 31 1 9,20 0.25 4
compare_arrow_staging focused 'a1 b1 b2 a2' 31 1 9,13,20,21 0.1 4
compare_arrow_staging tighter 'b1 a1 a2 b2' 31 1 9,13,20,21 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
for mode in spill bounded parallel-spill parallel; do
  supervise_arrow_staging "matrix-$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
compare_arrow_staging repeat-spill 'b1 a1 a2 b2' 23 1 9,13,18,20,21 0.1 4
compare_arrow_staging repeat-bounded 'b1 a1 a2 b2' 23 1 1,9,13,20,21,22 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
compare_arrow_staging repeat-four 'b1 a1 a2 b2' 23,7,13,28 4 1,3,4,6,8,9,10,12,13,15,17,20,21 0.1 4
compare_arrow_staging repeat-control 'b1 a1 a2 b2' 23,7,13,28 4 3,6,8,9,11,13,14,15,20,21 0.1 4 --no-spill
compare_arrow_staging scale-repeat 'b1 a1 a2 b2' 23 1 9,20 0.25 4
```
