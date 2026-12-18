# Indexed replay for larger date partitions

**At SF 0.5 with one worker, warm Q9 fell from 2,658.53 to 1,269.30 ms (−52.3%).** Indexing the extra 750,000 order rows during replay reduced peak tracked state from 37.06 to 14.49 MiB. Both builds wrote 32 spill runs and about 52.93 MB.

## Where the previous limit applied

The [resident payload study](resident-payload-index.md) found that Q9 at SF 0.5 still spilled both the 750,000-row order build and the 400,000-row supply build. It wrote 32 runs and indexed only 400,000 build rows during replay. The other 750,000 rows carried a date payload and used a single integer order key.

The [partitioner](../../src/QEngine/Operators/Joins/JoinPartitions.cs) uses eight partitions. At 65,536 rows per partition the old replay index could cover at most 524,288 rows of a single build. The [new limit](../../src/QEngine/Operators/Joins/IndexedJoinReplay.cs) is 131,072 rows for one Int32 or Int64 key and a Date32 payload. Other supported payloads and pairs of keys keep the previous limit. The minimum remains 512 rows.

This change affects the readback of spilled partitions. The [replay planner](../../src/QEngine/Operators/Joins/JoinSpill.cs) still checks the configured row limit and the estimated partition bytes after allowing room for both input frames. The index must then reserve 2,048 bytes plus 128 per row, up to 16,779,264 bytes. A refused index can fall back before emitting output. Partitions that exceed the ordinary hash budget continue through block replay.

## Focused comparisons

A is the resident payload build. B changes the upper bound for date replay. Both used installed Release wheels, generated Parquet data, one worker and the default 256 MiB memory and one-million-row limits. We ran Q9 at SF 0.5 on CPU 10 in A1, B1, B2, A2 order, then repeated it on CPU 26 in B1, A1, A2, B2 order after the full matrix. Every invocation measured three cold and three warm actions.

CPU selection used six three-second samples of both logical siblings per core, ranking cores by their average load plus half their busiest interval. Times in milliseconds include consuming Python results. Medians pool both invocations of each build. Pair columns show the warm change within each order. Sibling activity is the maximum across each set. The [timing guide](tpch.md#timing-and-evidence) describes the separate profiling and answer checks.

| Comparison | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| First | 0.5 | 9 | 2,658.53 → 1,269.30 | -52.3% | -53.1% | -51.4% | 2,454.07 → 1,431.11 | 7.4% |
| Repeat | 0.5 | 9 | 2,582.64 → 1,235.79 | -52.2% | -51.3% | -52.5% | 2,364.39 → 1,395.26 | 4.7% |

The two warm pairs improved by 53.1% and 51.4%. Cold time fell from 2,454.07 to 1,431.11 ms. In B the warm median still took 5.92 times the in-process DuckDB reference time.

On a different core, warm time fell from 2,582.64 to 1,235.79 ms (−52.2%). The two pairs improved by 51.3% and 52.5%. Cold time fell from 2,364.39 to 1,395.26 ms.

## Join work

The tables include Q9 and any query whose indexed or buffered inner row counts varied. Buffered counts build rows admitted to in-memory inner joins. Integer rows include both sides selected for Arrow partitioning. Indexed counts build rows in disk-backed replay. The final column counts all runs written for the query. A single value means all four profiles agreed. A slash separates invocations 1 and 2 if they differed within a build.

| Comparison | Q | Buffered | Integer rows | Indexed | Spill runs |
| --- | ---: | ---: | ---: | ---: | ---: |
| First | 9 | 5,364 | 1,471,270 | 400,000 → 1,150,000 | 32 |
| Repeat | 9 | 5,364 | 1,471,270 | 400,000 → 1,150,000 | 32 |
| spill | 9 | 231,075 | 0 | 0 | 0 |
| bounded | 9 | 1,075 | 261,552 | 230,000 | 32 |
| parallel-spill | 9 | 231,075 | 0 | 0 | 0 |
| parallel | 9 | 0 | 0 | 0 | 0 |
| Repeat spill | 9 | 231,075 | 0 | 0 | 0 |
| Repeat bounded | 9 | 1,075 | 261,552 | 230,000 | 32 |
| Repeat parallel-spill | 9 | 231,075 | 0 | 0 | 0 |
| Repeat parallel | 9 | 0 | 0 | 0 | 0 |

Join time sums exclusive work for join operators in a separate profile. Each value is the median of two profiles. Allocations are cumulative. Worker peak includes the runtime and libraries.

| Comparison | Q | Join ms | Allocated MB | Tracked peak MiB | Worker peak MiB | Written MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| First | 9 | 3,157.05 → 952.36 | 486.42 → 249.99 | 37.06 → 14.49 | 182.15 → 149.74 | 52.93 → 52.93 |
| Repeat | 9 | 3,409.37 → 925.04 | 486.57 → 250.08 | 37.06 → 14.50 | 183.27 → 156.71 | 52.93 → 52.93 |
| spill | 9 | 130.40 → 132.69 | 39.81 → 39.78 | 68.91 → 68.91 | 152.79 → 147.57 | 0.00 → 0.00 |
| bounded | 9 | 219.12 → 215.12 | 61.23 → 61.12 | 10.64 → 10.64 | 138.37 → 133.24 | 10.61 → 10.61 |
| parallel-spill | 9 | 253.12 → 233.02 | 39.97 → 39.95 | 68.91 → 68.91 | 240.58 → 223.87 | 0.00 → 0.00 |
| parallel | 9 | 69.39 → 74.08 | 38.90 → 38.88 | 68.22 → 68.22 | 218.37 → 226.88 | 0.00 → 0.00 |
| Repeat spill | 9 | 122.01 → 126.16 | 39.80 → 39.78 | 68.91 → 68.91 | 146.59 → 156.93 | 0.00 → 0.00 |
| Repeat bounded | 9 | 207.74 → 206.35 | 61.14 → 61.15 | 10.64 → 10.64 | 145.35 → 134.00 | 10.61 → 10.61 |
| Repeat parallel-spill | 9 | 280.12 → 317.84 | 39.94 → 39.98 | 68.91 → 68.91 | 226.67 → 235.48 | 0.00 → 0.00 |
| Repeat parallel | 9 | 66.32 → 70.67 | 38.97 → 38.88 | 68.22 → 68.22 | 230.69 → 228.51 | 0.00 → 0.00 |

Both builds partitioned the same 1,471,270 integer rows. The two spilled inputs accounted for 1,150,000 build rows, and the spill filters checked 321,270 probe rows without rejecting any. The join chain filter rejected 2,839,036 of 3,004,671 rows on each wheel. The difference was how the engine read back the build partitions.

Across the two profiles per wheel, join work fell from 3,157.05 to 952.36 ms. The worker allocated 236.43 MB less and its GC pause time fell from 385.64 to 37.95 ms. Its peak working set fell from 182.15 to 149.74 MiB. These are separate executions from the timed actions.

The repeat again indexed all 1,150,000 spilled build rows. Join work fell from 3,409.37 to 925.04 ms and tracked peak state fell from 37.06 to 14.50 MiB. The 32 runs wrote 2,264 more bytes on average. The gain came from replaying the partitions more cheaply.

### Reference time

These warm medians use the same B1 and B2 invocations. The DuckDB reference runs first, in process with a 512 MB limit. The worker uses Spark SQL, a separate .NET process and a retained-state limit. Both consume Python results. Query formulations, process boundaries and budgets differ.

| Comparison | Q | QEngine B ms | DuckDB ms | B / DuckDB |
| --- | ---: | ---: | ---: | ---: |
| First | 9 | 1269.30 | 214.59 | 5.92× |
| Repeat | 9 | 1235.79 | 217.64 | 5.68× |
| spill | 9 | 213.45 | 48.86 | 4.37× |
| bounded | 9 | 303.05 | 47.81 | 6.34× |
| parallel-spill | 9 | 241.94 | 27.93 | 8.66× |
| parallel | 9 | 118.39 | 28.22 | 4.20× |
| Repeat spill | 9 | 209.89 | 46.86 | 4.48× |
| Repeat bounded | 9 | 293.74 | 47.44 | 6.19× |
| Repeat parallel-spill | 9 | 206.11 | 33.39 | 6.17× |
| Repeat parallel | 9 | 152.95 | 29.24 | 5.23× |

## All 22 queries

Each mode ran A1, B1, B2, A2 with two cold and two warm samples per query per invocation. Each total sums per-query medians in milliseconds over four samples per wheel. All modes used SF 0.1. The one-worker modes used CPU 28 and the four-worker modes used CPUs 28, 29, 30 and 14. The [mode guide](README.md#inner-joins-and-analytical-queries) lists the configured limits. The parallel control disabled spill.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 2,258.76 → 2,236.09 | -1.0% | 5,958.55 → 5,891.46 | -1.1% | 9 |
| bounded | 2,693.72 → 2,691.37 | -0.1% | 6,383.64 → 6,388.52 | +0.1% | 1, 2, 6, 10, 12, 14, 16 |
| parallel-spill | 2,135.86 → 2,126.87 | -0.4% | 5,841.11 → 5,828.92 | -0.2% | 6, 8, 9, 10, 11 |
| parallel | 1,505.11 → 1,445.96 | -3.9% | 5,475.92 → 5,369.51 | -1.9% | 1, 2, 4, 5, 6, 8, 12 |

At SF 0.1, no query changed its number of indexed build rows or spill runs. Q9 had no partitions to replay at the default limits. With the tighter 32,768-row cap, both builds indexed 230,000 rows across partitions and wrote 32 runs.

The one-worker warm totals fell by 1.0% with default limits and 0.1% with tighter limits. Q9 rose by 0.8% and 0.9%, respectively. Under tighter limits, Q1 rose 4.3%, Q2 rose 1.3% and Q16 rose 0.5%. The highest worker peak in that mode rose from 153.5 to 178.6 MiB while the highest tracked peak remained at 19.0 MiB.

With four workers and spill enabled, the warm total fell 0.4%. Q9 and Q10 were slower in both orders, by 18.2% and 9.1% overall. Q20 fell 9.8%. With spill disabled, the warm total fell 3.9%. Q5 rose 17.7%, Q6 rose 15.1% and Q4 rose 15.0% in that control, which bypasses replay entirely.

The allocation, GC pause and spill write columns sum per-query medians. Peak columns show the maximum over the two sets of 22 profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 497.3 → 497.3 | 219.1 → 207.3 | 68.9 → 68.9 | 0.0 → 0.0 | 0.0 → 0.0 | 221.5 → 181.6 |
| bounded | 554.4 → 554.2 | 265.4 → 257.8 | 19.0 → 19.0 | 33.7 → 33.7 | 7.6 → 7.3 | 153.5 → 178.6 |
| parallel-spill | 498.2 → 498.1 | 252.7 → 271.8 | 68.9 → 68.9 | 0.0 → 0.0 | 0.0 → 0.0 | 244.9 → 231.2 |
| parallel | 345.7 → 345.4 | 209.4 → 208.8 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 232.2 → 235.1 |

### Spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 187.17 → 188.31 | +1.14 | 1.006 | +4.0% | -1.4% | 186.66 → 187.82 | 346.31 → 346.96 | +0.65 | 1.002 |
| 2 | 69.69 → 70.07 | +0.38 | 1.005 | +3.8% | -4.0% | 69.14 → 69.50 | 243.99 → 243.43 | -0.57 | 0.998 |
| 3 | 91.74 → 97.58 | +5.84 | 1.064 | +26.2% | -0.9% | 91.28 → 97.08 | 272.37 → 283.00 | +10.63 | 1.039 |
| 4 | 45.70 → 45.50 | -0.20 | 0.996 | +2.4% | -1.8% | 45.30 → 45.09 | 202.27 → 202.54 | +0.28 | 1.001 |
| 5 | 107.83 → 106.06 | -1.77 | 0.984 | +1.3% | -4.1% | 107.41 → 105.63 | 287.95 → 286.67 | -1.27 | 0.996 |
| 6 | 36.67 → 35.10 | -1.57 | 0.957 | -2.3% | -5.2% | 36.29 → 34.78 | 187.29 → 178.65 | -8.64 | 0.954 |
| 7 | 92.11 → 89.32 | -2.79 | 0.970 | -2.2% | -3.1% | 91.68 → 88.90 | 269.40 → 267.45 | -1.94 | 0.993 |
| 8 | 97.90 → 95.04 | -2.86 | 0.971 | -6.0% | -1.0% | 97.42 → 94.59 | 276.60 → 280.63 | +4.03 | 1.015 |
| 9 | 211.71 → 213.45 | +1.74 | 1.008 | +0.3% | +1.1% | 211.01 → 212.72 | 381.42 → 382.04 | +0.62 | 1.002 |
| 10 | 200.70 → 197.74 | -2.96 | 0.985 | -4.0% | -0.6% | 200.17 → 197.20 | 383.86 → 378.27 | -5.59 | 0.985 |
| 11 | 40.74 → 39.36 | -1.38 | 0.966 | -4.1% | -2.2% | 37.61 → 36.21 | 209.98 → 206.22 | -3.76 | 0.982 |
| 12 | 61.95 → 62.05 | +0.10 | 1.002 | -2.5% | +1.4% | 61.55 → 61.66 | 223.60 → 218.21 | -5.39 | 0.976 |
| 13 | 84.00 → 81.28 | -2.73 | 0.968 | -6.8% | -2.7% | 83.58 → 80.85 | 205.96 → 201.06 | -4.90 | 0.976 |
| 14 | 84.44 → 80.23 | -4.21 | 0.950 | -4.7% | -4.6% | 84.04 → 79.84 | 241.57 → 232.14 | -9.43 | 0.961 |
| 15 | 52.27 → 50.51 | -1.76 | 0.966 | -5.4% | -2.0% | 51.83 → 50.09 | 220.80 → 218.00 | -2.80 | 0.987 |
| 16 | 73.58 → 72.79 | -0.80 | 0.989 | -1.0% | -1.0% | 71.57 → 70.76 | 229.66 → 227.13 | -2.52 | 0.989 |
| 17 | 159.91 → 160.22 | +0.31 | 1.002 | -3.6% | +6.5% | 159.50 → 159.79 | 324.25 → 323.62 | -0.63 | 0.998 |
| 18 | 154.51 → 151.98 | -2.54 | 0.984 | -5.6% | +5.6% | 154.01 → 151.46 | 332.27 → 326.74 | -5.52 | 0.983 |
| 19 | 83.64 → 84.49 | +0.85 | 1.010 | -1.5% | +3.0% | 83.25 → 84.09 | 249.46 → 248.84 | -0.62 | 0.998 |
| 20 | 104.35 → 105.52 | +1.17 | 1.011 | -2.7% | +5.6% | 103.95 → 104.45 | 292.85 → 287.84 | -5.01 | 0.983 |
| 21 | 173.32 → 165.74 | -7.57 | 0.956 | -5.6% | +0.7% | 172.84 → 165.27 | 360.57 → 351.85 | -8.71 | 0.976 |
| 22 | 44.82 → 43.75 | -1.07 | 0.976 | -7.6% | +4.9% | 44.40 → 43.33 | 216.14 → 200.15 | -15.98 | 0.926 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 177.42 → 185.09 | +7.67 | 1.043 | +5.2% | +4.3% | 176.84 → 184.38 | 339.61 → 346.79 | +7.18 | 1.021 |
| 2 | 66.73 → 67.57 | +0.85 | 1.013 | +0.4% | +1.4% | 66.19 → 67.03 | 238.79 → 245.40 | +6.61 | 1.028 |
| 3 | 91.10 → 91.09 | -0.00 | 1.000 | -0.7% | -0.4% | 90.62 → 90.67 | 270.41 → 272.25 | +1.84 | 1.007 |
| 4 | 98.94 → 99.80 | +0.86 | 1.009 | -0.6% | +1.8% | 98.57 → 99.44 | 263.06 → 261.28 | -1.78 | 0.993 |
| 5 | 108.67 → 109.27 | +0.60 | 1.006 | -0.0% | -0.8% | 108.27 → 108.85 | 285.16 → 289.08 | +3.92 | 1.014 |
| 6 | 35.73 → 36.93 | +1.20 | 1.034 | +5.6% | +1.7% | 35.37 → 36.55 | 182.06 → 186.58 | +4.52 | 1.025 |
| 7 | 88.81 → 90.33 | +1.53 | 1.017 | -0.6% | +2.7% | 88.38 → 89.87 | 266.11 → 270.90 | +4.79 | 1.018 |
| 8 | 98.32 → 95.80 | -2.53 | 0.974 | -4.7% | -1.1% | 97.86 → 95.34 | 277.96 → 279.62 | +1.66 | 1.006 |
| 9 | 300.38 → 303.05 | +2.67 | 1.009 | -1.5% | +1.8% | 299.69 → 302.45 | 472.71 → 476.19 | +3.48 | 1.007 |
| 10 | 219.74 → 223.68 | +3.95 | 1.018 | +2.1% | +1.9% | 219.22 → 223.15 | 396.48 → 399.91 | +3.42 | 1.009 |
| 11 | 40.92 → 41.49 | +0.58 | 1.014 | -0.9% | +4.9% | 37.75 → 38.31 | 211.15 → 211.10 | -0.05 | 1.000 |
| 12 | 61.63 → 62.68 | +1.05 | 1.017 | +1.6% | +1.7% | 61.24 → 62.28 | 214.69 → 223.56 | +8.87 | 1.041 |
| 13 | 206.37 → 205.71 | -0.66 | 0.997 | -2.2% | +1.6% | 205.96 → 205.26 | 352.97 → 355.30 | +2.33 | 1.007 |
| 14 | 81.86 → 82.54 | +0.69 | 1.008 | +0.5% | +2.3% | 81.45 → 82.13 | 240.57 → 242.70 | +2.13 | 1.009 |
| 15 | 51.61 → 51.23 | -0.38 | 0.993 | -0.7% | -0.2% | 51.16 → 50.81 | 221.77 → 217.57 | -4.20 | 0.981 |
| 16 | 72.98 → 73.33 | +0.35 | 1.005 | +0.7% | +1.2% | 71.06 → 71.38 | 231.40 → 228.24 | -3.16 | 0.986 |
| 17 | 167.06 → 160.71 | -6.35 | 0.962 | -4.2% | -3.0% | 166.66 → 160.31 | 330.86 → 318.41 | -12.45 | 0.962 |
| 18 | 173.37 → 167.53 | -5.83 | 0.966 | -2.2% | -4.8% | 172.88 → 167.05 | 348.71 → 343.19 | -5.52 | 0.984 |
| 19 | 84.05 → 83.17 | -0.88 | 0.989 | +2.5% | -13.2% | 83.64 → 82.78 | 251.56 → 244.98 | -6.58 | 0.974 |
| 20 | 123.09 → 122.46 | -0.63 | 0.995 | +2.7% | -4.1% | 122.70 → 122.08 | 310.41 → 306.27 | -4.14 | 0.987 |
| 21 | 300.83 → 293.56 | -7.27 | 0.976 | +0.2% | -5.0% | 300.42 → 293.19 | 473.23 → 466.40 | -6.83 | 0.986 |
| 22 | 44.13 → 44.32 | +0.19 | 1.004 | +1.7% | -0.1% | 43.68 → 43.88 | 203.98 → 202.79 | -1.19 | 0.994 |

### Parallel-spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 158.18 → 144.98 | -13.20 | 0.917 | -2.4% | -3.9% | 157.70 → 144.48 | 302.06 → 303.04 | +0.99 | 1.003 |
| 2 | 71.87 → 70.38 | -1.49 | 0.979 | -1.3% | -4.4% | 71.16 → 69.77 | 230.44 → 242.60 | +12.15 | 1.053 |
| 3 | 79.76 → 84.13 | +4.36 | 1.055 | +14.1% | -2.3% | 79.38 → 83.62 | 264.98 → 275.55 | +10.57 | 1.040 |
| 4 | 50.52 → 43.11 | -7.41 | 0.853 | -17.1% | -8.3% | 50.00 → 42.65 | 204.11 → 202.28 | -1.83 | 0.991 |
| 5 | 88.59 → 92.35 | +3.77 | 1.043 | +8.2% | -2.0% | 88.22 → 91.99 | 278.17 → 276.63 | -1.54 | 0.994 |
| 6 | 33.96 → 35.46 | +1.51 | 1.044 | +3.8% | +1.8% | 33.57 → 35.16 | 180.71 → 185.58 | +4.87 | 1.027 |
| 7 | 77.94 → 81.45 | +3.50 | 1.045 | -2.2% | +7.9% | 77.60 → 81.10 | 265.75 → 272.14 | +6.40 | 1.024 |
| 8 | 79.63 → 81.54 | +1.90 | 1.024 | +5.3% | +1.4% | 79.30 → 81.19 | 270.31 → 276.25 | +5.94 | 1.022 |
| 9 | 204.62 → 241.94 | +37.32 | 1.182 | +10.5% | +23.1% | 203.68 → 241.08 | 359.24 → 359.76 | +0.52 | 1.001 |
| 10 | 167.56 → 182.87 | +15.31 | 1.091 | +9.1% | +16.6% | 167.00 → 182.06 | 350.90 → 350.19 | -0.71 | 0.998 |
| 11 | 42.57 → 42.92 | +0.34 | 1.008 | +4.2% | +2.5% | 38.39 → 39.82 | 221.39 → 221.17 | -0.23 | 0.999 |
| 12 | 52.63 → 53.24 | +0.61 | 1.012 | +5.1% | -18.3% | 52.30 → 52.84 | 233.81 → 219.07 | -14.74 | 0.937 |
| 13 | 75.60 → 74.60 | -1.00 | 0.987 | +12.0% | -11.5% | 75.19 → 74.20 | 208.41 → 203.84 | -4.56 | 0.978 |
| 14 | 87.63 → 80.31 | -7.32 | 0.916 | -7.0% | -11.3% | 87.30 → 79.97 | 235.06 → 245.22 | +10.17 | 1.043 |
| 15 | 44.12 → 46.43 | +2.31 | 1.052 | +6.4% | -0.4% | 43.74 → 46.04 | 227.55 → 230.78 | +3.23 | 1.014 |
| 16 | 77.13 → 78.38 | +1.25 | 1.016 | -0.4% | +10.3% | 74.53 → 76.47 | 244.49 → 247.49 | +3.00 | 1.012 |
| 17 | 167.96 → 160.09 | -7.87 | 0.953 | -3.0% | -3.7% | 167.61 → 159.62 | 329.98 → 341.09 | +11.11 | 1.034 |
| 18 | 148.05 → 145.57 | -2.48 | 0.983 | -5.7% | +11.5% | 147.57 → 145.13 | 328.66 → 334.01 | +5.35 | 1.016 |
| 19 | 92.10 → 73.17 | -18.92 | 0.795 | -28.2% | +6.4% | 91.75 → 72.81 | 252.53 → 233.28 | -19.25 | 0.924 |
| 20 | 103.68 → 93.52 | -10.17 | 0.902 | -7.7% | -10.8% | 103.29 → 93.17 | 278.73 → 276.37 | -2.36 | 0.992 |
| 21 | 173.51 → 164.27 | -9.23 | 0.947 | -8.0% | -4.9% | 173.11 → 163.90 | 345.81 → 331.51 | -14.30 | 0.959 |
| 22 | 58.26 → 56.18 | -2.08 | 0.964 | +9.0% | -10.7% | 57.84 → 55.78 | 228.04 → 201.06 | -26.97 | 0.882 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 71.38 → 76.67 | +5.29 | 1.074 | +1.7% | +6.2% | 71.02 → 76.32 | 241.45 → 239.71 | -1.74 | 0.993 |
| 2 | 27.41 → 29.93 | +2.52 | 1.092 | +6.5% | +10.1% | 26.88 → 29.53 | 199.17 → 211.54 | +12.37 | 1.062 |
| 3 | 64.11 → 58.61 | -5.51 | 0.914 | +16.4% | -17.2% | 63.83 → 58.28 | 244.72 → 250.26 | +5.54 | 1.023 |
| 4 | 26.46 → 30.42 | +3.96 | 1.150 | +27.0% | +6.1% | 26.29 → 30.25 | 179.56 → 198.60 | +19.05 | 1.106 |
| 5 | 57.62 → 67.80 | +10.18 | 1.177 | +3.9% | +20.8% | 57.29 → 67.60 | 237.81 → 261.29 | +23.48 | 1.099 |
| 6 | 34.63 → 39.85 | +5.22 | 1.151 | +20.1% | +4.5% | 34.37 → 39.65 | 178.99 → 199.05 | +20.06 | 1.112 |
| 7 | 55.76 → 55.94 | +0.18 | 1.003 | +7.4% | -12.2% | 55.57 → 55.70 | 232.66 → 252.91 | +20.25 | 1.087 |
| 8 | 63.37 → 64.05 | +0.67 | 1.011 | +11.6% | +7.2% | 63.19 → 63.57 | 242.37 → 274.89 | +32.52 | 1.134 |
| 9 | 121.49 → 118.39 | -3.10 | 0.974 | +8.2% | -7.6% | 121.03 → 117.92 | 286.48 → 297.92 | +11.44 | 1.040 |
| 10 | 100.08 → 99.32 | -0.76 | 0.992 | -8.8% | +4.7% | 99.80 → 98.96 | 302.34 → 290.38 | -11.96 | 0.960 |
| 11 | 35.42 → 30.78 | -4.64 | 0.869 | -8.9% | -14.9% | 31.62 → 27.71 | 233.58 → 216.94 | -16.64 | 0.929 |
| 12 | 61.49 → 65.39 | +3.90 | 1.063 | +0.5% | +8.5% | 61.32 → 65.00 | 240.39 → 238.29 | -2.10 | 0.991 |
| 13 | 80.97 → 81.91 | +0.93 | 1.012 | +7.8% | -1.9% | 80.77 → 81.64 | 226.23 → 213.95 | -12.28 | 0.946 |
| 14 | 58.12 → 52.89 | -5.24 | 0.910 | -8.8% | -9.6% | 57.92 → 52.70 | 234.25 → 227.86 | -6.39 | 0.973 |
| 15 | 39.96 → 36.47 | -3.49 | 0.913 | +1.9% | -5.7% | 39.77 → 36.28 | 243.36 → 221.29 | -22.08 | 0.909 |
| 16 | 42.40 → 37.59 | -4.80 | 0.887 | -11.3% | +0.1% | 40.86 → 35.76 | 224.09 → 215.58 | -8.51 | 0.962 |
| 17 | 115.03 → 94.76 | -20.27 | 0.824 | -14.5% | -13.9% | 114.78 → 94.61 | 313.24 → 277.77 | -35.47 | 0.887 |
| 18 | 79.99 → 69.58 | -10.41 | 0.870 | -8.3% | -15.7% | 79.73 → 69.32 | 277.45 → 261.70 | -15.75 | 0.943 |
| 19 | 77.26 → 63.19 | -14.07 | 0.818 | -1.6% | -23.8% | 77.01 → 63.03 | 277.25 → 241.48 | -35.77 | 0.871 |
| 20 | 72.66 → 75.02 | +2.35 | 1.032 | -4.0% | +6.7% | 72.40 → 74.84 | 285.66 → 252.95 | -32.72 | 0.885 |
| 21 | 166.10 → 155.88 | -10.23 | 0.938 | -14.5% | -1.6% | 165.81 → 155.58 | 341.83 → 317.06 | -24.77 | 0.928 |
| 22 | 53.40 → 41.56 | -11.84 | 0.778 | -21.4% | -21.8% | 53.06 → 41.28 | 233.02 → 208.09 | -24.94 | 0.893 |

### Repeated comparisons

The repeat used CPU 26 for one worker and CPUs 26, 9, 19 and 23 for four. Each invocation measured three cold and three warm actions per query at SF 0.1. Every mode ran B1, A1, A2, B2, reversing the orders used for the first set.

We repeated Q9 in each mode, along with any query whose indexed row count changed. A query also joined the repeat if both pairs were slower and the pooled increase reached 3 ms or 4%, or if the pooled increase reached 12 ms or 15% regardless of order. Selection used unrounded medians.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 9 | 213.04 → 209.89 | -1.5% | -4.9% | +1.7% | 359.72 → 359.33 | 3.0% |
| bounded | 1 | 180.27 → 183.70 | +1.9% | +0.6% | +2.3% | 334.84 → 333.52 | 2.1% |
| bounded | 9 | 293.35 → 293.74 | +0.1% | -0.2% | +0.8% | 465.66 → 462.74 | 2.1% |
| bounded | 10 | 213.33 → 210.42 | -1.4% | -0.5% | -2.5% | 383.46 → 383.20 | 2.1% |
| parallel-spill | 6 | 44.02 → 47.00 | +6.8% | +5.1% | +13.4% | 199.85 → 192.36 | 6.5% |
| parallel-spill | 9 | 286.63 → 206.11 | -28.1% | -31.2% | -27.7% | 376.75 → 366.39 | 6.5% |
| parallel-spill | 10 | 179.30 → 203.45 | +13.5% | +18.6% | +16.5% | 377.21 → 379.24 | 6.5% |
| parallel | 1 | 108.98 → 96.53 | -11.4% | -18.8% | -9.1% | 254.64 → 253.55 | 24.8% |
| parallel | 2 | 29.35 → 27.97 | -4.7% | -9.8% | +0.7% | 203.49 → 195.85 | 24.8% |
| parallel | 4 | 42.36 → 35.70 | -15.7% | -4.8% | -21.0% | 196.42 → 200.69 | 24.8% |
| parallel | 5 | 73.59 → 66.86 | -9.1% | -4.8% | -13.5% | 262.16 → 272.48 | 24.8% |
| parallel | 6 | 47.66 → 47.69 | +0.1% | -5.5% | +4.7% | 200.22 → 203.20 | 24.8% |
| parallel | 9 | 145.28 → 152.95 | +5.3% | +2.3% | +8.5% | 310.08 → 297.83 | 24.8% |
| parallel | 12 | 76.04 → 68.71 | -9.6% | +1.9% | -27.3% | 242.91 → 237.55 | 24.8% |

At SF 0.1 the one-worker Q9 comparison moved −1.5% with the default limits and +0.1% with tighter limits. Q1 under the tighter limits was 1.9% slower than A in the repeat. Q10 fell 1.4% in the same mode.

With four workers and spill enabled, Q9 moved from an 18.2% slowdown in the first set to a 28.1% speedup in the repeat. It wrote no runs in either set. Q6 and Q10 were slower again, by 6.8% and 13.5%. With spill disabled, Q9 rose 5.3% while Q4 and Q5 fell 15.7% and 9.1%. That repeat had up to 24.8% sibling activity. These controls do not establish a speedup at SF 0.1.

### Checking repeat slowdowns

We selected queries that were slower in both orders of both the full matrix and its repeat, with a pooled increase of at least 3 ms or 4% in each comparison. We ran these queries on a third set of cores, grouped by mode. We used CPU 5 for one worker and CPUs 5, 1, 6 and 31 for four. Each invocation ran eight cold and eight warm actions at SF 0.1. For each mode we ran A1, B1, B2, A2 and then repeated that sequence with the baseline wheel in both positions.

| Mode | Comparison | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| bounded | A vs B | 1 | 179.90 → 181.14 | +0.7% | -0.1% | +1.8% | 330.58 → 331.26 | 1.0% |
| bounded | A vs A | 1 | 181.43 → 180.40 | -0.6% | +1.0% | -2.5% | 338.83 → 340.45 | 13.1% |
| parallel-spill | A vs B | 6 | 43.17 → 44.31 | +2.6% | +10.0% | -8.0% | 192.81 → 198.26 | 12.5% |
| parallel-spill | A vs B | 10 | 194.69 → 199.95 | +2.7% | +11.3% | -7.1% | 364.27 → 365.63 | 12.5% |
| parallel-spill | A vs A | 6 | 42.43 → 42.37 | -0.1% | -0.5% | +12.5% | 194.16 → 201.57 | 16.4% |
| parallel-spill | A vs A | 10 | 176.46 → 177.25 | +0.4% | +0.5% | -1.6% | 364.31 → 350.59 | 16.4% |

All three pooled warm medians remained slower on the third set of cores. The differences narrowed to 0.7% for Q1, 2.6% for Q6 and 2.7% for Q10. In each case the direction changed between orders. The baseline against itself moved −0.6%, −0.1% and +0.4%, respectively. None of the third comparisons partitioned integer join rows or indexed build rows during replay. A small slowdown remains possible. The evidence for the improvement applies to the larger date partitions in Q9.

## Verification

The [native tests](../../tests/QEngine.Tests/ArrowJoinSpillTests.cs) stop a 65,537-row partition during replay and verify cancellation, disposal and the lifetime of the returned date buffer. The [Python tests](../../tests/joins/test_join_replay.py) cover both old and new upper bounds and the first row above each. They check duplicate order, null dates, the integer payload control, disabled batch probing, a tight budget and released spill files.

A separate generated comparison ran 24 cases per installed wheel against DuckDB. Each case joined seven probe rows to a build with one large partition and a single row in a second partition. For a signed key of either width we used the minimum value plus eight times the row number modulo 4,093, with the final key one above the signed minimum. Each thirteenth date was null. The row limit equaled the size of the larger partition, so the extra row forced a spill. The checks compared all result tuples with multiplicity, verified key and date types, and required clean spill directories and zero outstanding reservations.

We ran each combination through both DataFrames and Spark SQL. With 256 MiB the large partition contained 65,536, 65,537, 98,304, 131,072 or 131,073 rows. Another case used 98,304 rows with 32 MiB. The number of indexed cases rose from four to sixteen. The 131,073-row partition and the 32 MiB case still used fallback in both builds. For 131,072 rows, peak tracked state fell from 30,886,840 to 30,166,664 bytes. At 65,537 rows the same peak of 16,656,368 bytes was observed in both builds.

Both installed Release wheels passed DuckDB answer checks in both execution orders. Comparisons checked the inputs, answers and release of tracked state. The Release build passed all 2,994 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,177 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. On CPython 3.10.20 with PyArrow 18.0.0 a minimal install passed A → B → A and rejected a check for the wrong host after rollback.

All data tests used generated data or local fixtures, loopback-only isolation and a resource supervisor with floors of 16 GiB available RAM and 20 GiB free disk. The table gives sampled extremes for the benchmark processes.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| First | 837.7 | 102.9 | 415.4 |
| Repeat | 840.0 | 103.6 | 415.2 |
| spill | 593.7 | 103.6 | 415.6 |
| bounded | 595.1 | 103.6 | 415.5 |
| parallel-spill | 583.0 | 103.5 | 415.6 |
| parallel | 590.9 | 103.0 | 415.6 |
| Repeat spill | 562.8 | 104.0 | 415.5 |
| Repeat bounded | 562.7 | 104.0 | 415.5 |
| Repeat parallel-spill | 566.1 | 103.9 | 415.4 |
| Repeat parallel | 564.7 | 103.6 | 415.4 |
| bounded A vs B | 562.8 | 103.7 | 415.4 |
| bounded A vs A | 562.4 | 103.9 | 415.3 |
| parallel-spill A vs B | 566.0 | 104.0 | 415.3 |
| parallel-spill A vs A | 566.4 | 103.7 | 415.2 |

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. Both development wheels carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `3de43a3dd840b8ca9f6d83cb9d030ed0a3459108` | `455cc3848c77d5938b268ce1357f278d3f826962972466f898dd6dfa943c0e54` |
| B | `3a1ab0082642521227876462909e78390b58130b` | `00eb62d0a54a280826ddbb7f9892b5f582523b9abbcd008bdfbaa4d6e873b225` |

Set `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(28 29 30 14)

supervise_date_replay() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

compare_date_replay() {
  local name=$1 order=$2 affinity=$3 width=$4 queries=$5 scale=$6 runs=$7 id py pair
  shift 7
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_date_replay "$name-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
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

compare_date_replay first 'a1 b1 b2 a2' 10 1 9 0.5 3
for mode in spill bounded parallel-spill parallel; do
  supervise_date_replay "matrix-$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
compare_date_replay scale-repeat 'b1 a1 a2 b2' 26 1 9 0.5 3
compare_date_replay repeat-spill 'b1 a1 a2 b2' 26 1 9 0.1 3
compare_date_replay repeat-bounded 'b1 a1 a2 b2' 26 1 1,9,10 0.1 3 --max-memory-bytes 67108864 --max-state-rows 32768
compare_date_replay repeat-four 'b1 a1 a2 b2' 26,9,19,23 4 6,9,10 0.1 3
compare_date_replay repeat-control 'b1 a1 a2 b2' 26,9,19,23 4 1,2,4,5,6,9,12 0.1 3 --no-spill
compare_date_replay isolate-bounded 'a1 b1 b2 a2' 5 1 1 0.1 8 --max-state-rows 32768 --max-memory-bytes 67108864
B=$A compare_date_replay unchanged-bounded 'a1 b1 b2 a2' 5 1 1 0.1 8 --max-state-rows 32768 --max-memory-bytes 67108864
compare_date_replay isolate-parallel-spill 'a1 b1 b2 a2' 5,1,6,31 4 6,10 0.1 8
B=$A compare_date_replay unchanged-parallel-spill 'a1 b1 b2 a2' 5,1,6,31 4 6,10 0.1 8
```
