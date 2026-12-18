# Compact integer membership for semi and anti joins

**With spill enabled, single-worker warm Q4 fell from 604.19 to 44.34 ms (−92.7%) and Q22 from 187.27 to 42.29 ms (−77.4%).** Both improvements held in both execution orders at the default limits on generated SF 0.1 data. Q4 avoided all 16 spill runs. Q22 retained 10,000 distinct keys instead of staging 150,000 orders.

## What changed

A left semi join keeps a probe row if any build row matches. A left anti join keeps it if none match. Repeated build keys cannot change this decision. The [previous spill path](buffered-left-join.md#next-target) staged full rows to prepare for possible partitioning. For Q4 it staged hundreds of thousands of rows and eventually spilled. Its probe contained just 5,552 rows.

The C# [partitioner](../../src/QEngine/Operators/Joins/JoinSpill.cs) now uses the [compact integer set](../../src/QEngine/Operators/Joins/CompactJoinKeySet.cs) when the build consists of one Int32 or Int64 key and both compact keys and Arrow spill are enabled. A duplicate at capacity still succeeds. A new key that fails admission sends the retained keys through the Arrow writer and continues from the rejected key in the current batch. The source is read once. The suffix can repeat any earlier key, so ordinary duplicate-aware partition replay handles this case.

A null build key never matches. A null probe survives an anti join. A successful [in-memory probe](../../src/QEngine/Operators/Joins/CompactKeyJoin.cs) retains the order and multiplicity of qualifying left rows. The compact path for an inner join without a right payload still requires a proven unique build key. All three modes use the same output reservations. The [join guide](../../docs/join-planning.md#unique-integer-keys) describes the memory accounting, profile counters and switches.

## Focused comparisons

A is the [buffered left join build](buffered-left-join.md). B adds compact membership for spill-enabled semi and anti joins. All runs used installed Release wheels and DuckDB answer checks. Cold and warm times in milliseconds include consuming the result in Python. Setup, profiling and verification ran separately. Each pair compares warm medians in its execution order. The overall times pool the two invocations per wheel. The last column reports maximum sibling CPU activity.

- **Default** used CPU 3, 256 MiB, 1,000,000 state rows and A1, B1, B2, A2 order.
- **Bounded** used the same CPU, 64 MiB, 32,768 state rows and B1, A1, A2, B2 order.
- **Larger** used CPU 0 and the default limits at SF 0.25 in B1, A1, A2, B2 order.
- **Four workers** used CPUs 0, 1, 15 and 13 with default limits and A1, B1, B2, A2 order. Q1, Q9, Q13 and Q15 are controls. Q21 checks the cost of reserving output for unique inner builds. Q20 uses a small compact build.

All four comparisons allowed 1 GiB of spill. Each invocation measured four cold and four warm actions per query at SF 0.1 and three of each at SF 0.25.

| Setting | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 0.1 | 4 | 604.19 → 44.34 | -92.7% | -92.6% | -92.7% | 813.47 → 187.68 | 1.6% |
| Default | 0.1 | 21 | 235.97 → 244.28 | +3.5% | -0.2% | +6.0% | 396.92 → 404.02 | 1.6% |
| Default | 0.1 | 22 | 187.27 → 42.29 | -77.4% | -77.4% | -77.1% | 320.85 → 198.00 | 1.6% |
| Bounded | 0.1 | 4 | 111.78 → 97.07 | -13.2% | -13.1% | -13.7% | 272.22 → 251.46 | 1.3% |
| Bounded | 0.1 | 21 | 292.85 → 296.47 | +1.2% | +1.1% | +1.3% | 456.46 → 460.26 | 1.3% |
| Bounded | 0.1 | 22 | 129.81 → 41.90 | -67.7% | -68.0% | -66.8% | 293.55 → 196.95 | 1.3% |
| Larger | 0.25 | 4 | 1,297.57 → 104.86 | -91.9% | -92.1% | -92.0% | 1,471.09 → 256.22 | 3.2% |
| Larger | 0.25 | 22 | 649.47 → 80.72 | -87.6% | -87.4% | -87.6% | 744.30 → 241.51 | 3.2% |
| Four workers | 0.1 | 1 | 377.59 → 344.09 | -8.9% | -2.5% | -22.2% | 409.76 → 397.84 | 4.1% |
| Four workers | 0.1 | 2 | 69.90 → 69.45 | -0.6% | -1.2% | -0.8% | 235.28 → 237.57 | 4.1% |
| Four workers | 0.1 | 4 | 791.29 → 45.12 | -94.3% | -93.6% | -94.8% | 824.52 → 199.16 | 4.1% |
| Four workers | 0.1 | 7 | 78.16 → 70.39 | -9.9% | -4.0% | -15.7% | 271.05 → 270.41 | 4.1% |
| Four workers | 0.1 | 9 | 672.02 → 675.12 | +0.5% | +8.5% | -2.0% | 694.06 → 688.92 | 4.1% |
| Four workers | 0.1 | 10 | 166.00 → 165.37 | -0.4% | -2.4% | +5.0% | 349.14 → 350.24 | 4.1% |
| Four workers | 0.1 | 11 | 40.37 → 38.54 | -4.5% | -13.6% | -1.4% | 212.71 → 209.32 | 4.1% |
| Four workers | 0.1 | 13 | 79.88 → 78.85 | -1.3% | -1.9% | -3.7% | 203.61 → 203.72 | 4.1% |
| Four workers | 0.1 | 15 | 43.70 → 42.84 | -1.9% | -2.6% | -4.5% | 220.40 → 223.41 | 4.1% |
| Four workers | 0.1 | 16 | 73.21 → 75.11 | +2.6% | +7.1% | +0.9% | 227.89 → 227.95 | 4.1% |
| Four workers | 0.1 | 18 | 186.82 → 180.92 | -3.2% | -3.6% | -1.3% | 353.44 → 346.81 | 4.1% |
| Four workers | 0.1 | 19 | 73.86 → 73.39 | -0.6% | -6.8% | +3.1% | 238.78 → 242.77 | 4.1% |
| Four workers | 0.1 | 20 | 197.98 → 196.20 | -0.9% | -10.9% | +0.9% | 374.44 → 365.32 | 4.1% |
| Four workers | 0.1 | 21 | 266.19 → 275.54 | +3.5% | +5.3% | +0.9% | 379.07 → 387.50 | 4.1% |
| Four workers | 0.1 | 22 | 178.57 → 42.52 | -76.2% | -76.0% | -76.6% | 327.27 → 209.94 | 4.1% |

### Cost of retaining the build

These are medians from two separate profiles per wheel. The compact counters include only completed in-memory sets. Join time sums exclusive time for join operators and join chains. Allocations are cumulative across the worker. Its working set also includes runtime and library memory.

| Setting | Q | Retained keys A → B | Probe rows A → B | Join ms | Allocated MB | Peak tracked MiB | Peak worker MiB | Written MB | Runs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 4 | 0 → 137,574 | 0 → 5,552 | 617.81 → 20.13 | 148.17 → 7.90 | 54.21 → 3.02 | 195.07 → 104.28 | 3.22 → 0.00 | 16 → 0 |
| Default | 21 | 162,314 → 162,314 | 16,885 → 16,885 | 108.49 → 97.91 | 116.43 → 116.43 | 34.23 → 34.23 | 192.77 → 192.43 | 0.00 → 0.00 | 0 → 0 |
| Default | 22 | 0 → 10,000 | 0 → 4,115 | 122.29 → 6.83 | 38.08 → 7.46 | 29.79 → 0.77 | 168.21 → 107.26 | 0.00 → 0.00 | 0 → 0 |
| Bounded | 4 | 0 → 0 | 0 → 0 | 92.04 → 71.50 | 30.57 → 23.67 | 6.58 → 1.05 | 111.80 → 107.14 | 3.26 → 2.79 | 16 → 16 |
| Bounded | 21 | 0 → 0 | 0 → 0 | 145.52 → 137.31 | 100.75 → 100.76 | 6.78 → 6.78 | 126.56 → 124.06 | 10.57 → 10.57 | 52 → 52 |
| Bounded | 22 | 0 → 10,000 | 0 → 4,115 | 95.60 → 6.92 | 43.60 → 7.46 | 6.52 → 0.77 | 127.29 → 119.29 | 1.37 → 0.00 | 16 → 0 |
| Larger | 4 | 0 → 344,005 | 0 → 14,076 | 1,189.90 → 51.76 | 309.90 → 17.51 | 54.21 → 6.02 | 189.65 → 119.14 | 8.10 → 0.00 | 16 → 0 |
| Larger | 22 | 0 → 24,998 | 0 → 10,428 | 504.42 → 17.78 | 146.99 → 18.76 | 52.22 → 1.19 | 185.36 → 113.97 | 3.40 → 0.00 | 16 → 0 |
| Four workers | 4 | 0 → 137,574 | 0 → 5,552 | 651.62 → 23.16 | 148.25 → 7.99 | 54.21 → 3.02 | 250.33 → 149.83 | 3.22 → 0.00 | 16 → 0 |
| Four workers | 21 | 162,314 → 162,314 | 16,885 → 16,885 | 133.26 → 128.74 | 116.57 → 116.60 | 34.23 → 34.23 | 225.54 → 225.07 | 0.00 → 0.00 | 0 → 0 |
| Four workers | 22 | 0 → 10,000 | 0 → 4,115 | 121.98 → 6.88 | 38.12 → 7.52 | 29.79 → 0.77 | 206.12 → 146.16 | 0.00 → 0.00 | 0 → 0 |

At SF 0.1 Q4 received 379,809 build rows and retained 137,574 distinct keys with the default limits. Peak tracked state fell by 94.4% and spill writes fell from 3,216,696 bytes to zero. Q22 fit even at the lower cap. With default limits neither Q22 build spilled and worker allocation fell from 38.08 to 7.46 MB.

The Q21 build has a proven unique key. Both versions retained 162,314 keys and checked 16,885 probe rows. Charging selected rows raised the default peak by 3,488 bytes. Warm time rose 3.5% overall, with the two orders split between −0.2% and +6.0%. The median join chain time in the separate profiles was lower on B. They do not establish the cause of the higher warm median.

Under the lower cap, Q4 still created 16 runs. The earlier and revised builds wrote 3,260,608 and 2,787,784 bytes respectively (−14.5%). The retained prefix sends only distinct keys to disk. Peak tracked state fell from 6.58 to 1.05 MiB. Q22 avoided all 16 runs. Q21 wrote 52 runs in both versions and had a 1.2% warm slowdown, with both pairs slower. This case uses disk replay and does not reach the revised in-memory probe.

At SF 0.25 the Q4 build contained 948,463 rows and 344,005 distinct keys. The Q22 build contained 375,000 rows and 24,998 distinct keys. Each baseline query created 16 runs. Both candidate builds stayed in memory, avoiding 8,099,464 bytes of spill writes on Q4 and 3,401,360 on Q22. Their warm medians fell by 91.9% and 87.6%, respectively. The distinct counts remained well below the default one-million-row cap. The bounded comparison above shows what happens when Q4 outgrows a smaller cap.

### Gap to the reference queries

For context, these are the warm medians from the candidate and its DuckDB reference in the same B1 and B2 invocations. Both materialize Python results from the same generated Parquet files. The [driver](tpch.md#timing-and-evidence) runs the DuckDB reference first, in process with a 512 MB limit. QEngine uses Spark SQL, a separate .NET worker and the retained-state limits listed above. The query formulations, process boundaries and budget definitions differ. The execution orders alternate the two QEngine wheels only. These data help identify remaining costs and cannot establish an overall engine ranking.

| Setting | Q | QEngine B ms | DuckDB ms | B / DuckDB |
| --- | ---: | ---: | ---: | ---: |
| Default | 4 | 44.34 | 18.39 | 2.41× |
| Default | 22 | 42.29 | 12.02 | 3.52× |
| Bounded | 4 | 97.07 | 17.51 | 5.54× |
| Bounded | 22 | 41.90 | 12.66 | 3.31× |
| Larger | 4 | 104.86 | 36.34 | 2.89× |
| Larger | 22 | 80.72 | 20.87 | 3.87× |
| Four workers | 4 | 45.12 | 10.25 | 4.40× |
| Four workers | 22 | 42.52 | 12.03 | 3.54× |

## All 22 queries

Each mode ran A1, B1, B2, A2 with two cold and two warm samples per query per invocation. Each total sums per-query medians in milliseconds over four samples per wheel. All modes used SF 0.1. The one-worker modes used CPU 9 and the four-worker modes used CPUs 9, 10, 21 and 11. The [mode guide](README.md#inner-joins-and-analytical-queries) lists the configured limits. The parallel control disabled spill.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 3,588.53 → 2,866.44 | -20.1% | 7,285.34 → 6,472.90 | -11.2% | 7, 21 |
| bounded | 2,943.15 → 2,838.40 | -3.6% | 6,587.68 → 6,439.06 | -2.3% | 6, 16 |
| parallel-spill | 3,890.08 → 2,903.21 | -25.4% | 6,878.84 → 6,089.25 | -11.5% | 10, 11, 21 |
| parallel | 1,370.56 → 1,300.84 | -5.1% | 4,937.79 → 4,849.15 | -1.8% | 2, 3, 5, 9, 13 |

With default spill settings on one worker the sum of warm medians fell by 722.09 ms. Q4 and Q22 saved 695.97 ms together. The two queries were also responsible for most of the reduction under the tighter limits, saving 101.67 ms of 104.75 ms. Q4 avoided the entire spill in the default run and wrote fewer bytes in the bounded run.

Q7 and Q21 were slower in both orders with default spill settings, adding 2.52 and 8.99 ms respectively. Under tighter limits Q6 and Q16 were slower in both orders. Q10 and Q17 each added more than 5 ms overall but changed direction between orders. The additional one-worker runs below check these changes.

Beyond Q4 and Q22, the candidate used the new membership path for Q16, Q18 and Q20. They retained 1, 5 and 405 distinct keys respectively. Q21 kept its existing unique inner builds with the revised output reservations. Under the bounded limits it overflowed to partition replay in both wheels.

With four workers and spill enabled, Q4 fell from 772.97 to 38.00 ms and Q22 from 196.48 to 46.60 ms. Together they saved 884.85 ms of the overall 986.87 ms difference. Q1 accounted for another 65.32 ms even though it has no join. The other extreme was Q21, which added 20.13 ms with both orders slower. Q10 added 19.43 ms and Q11 added 2.25 ms. Q10 and Q11 did not use a compact set. The repeated comparisons below check whether these differences persist on other cores.

The no-spill control reduced its total warm time by 5.1% even though this change did not run. Q21 saved 18.90 ms, moving in the opposite direction from the four-worker spill run. Q2, Q3, Q5, Q9 and Q13 were slower in both orders. Q15 combined a 31.8% slowdown with a 19.3% improvement. This variation limits what the totals tell us about the engine as a whole.

The allocation, GC pause and spill write columns sum per-query medians. Peak columns show the maximum over the two sets of 22 profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 805.8 → 634.7 | 690.2 → 421.9 | 101.8 → 101.8 | 3.2 → 0.0 | 3.2 → 0.0 | 301.7 → 300.3 |
| bounded | 640.6 → 597.3 | 300.7 → 292.9 | 19.0 → 19.0 | 35.5 → 33.7 | 7.6 → 7.2 | 184.4 → 181.5 |
| parallel-spill | 806.6 → 635.6 | 722.7 → 462.3 | 101.8 → 101.8 | 3.2 → 0.0 | 3.2 → 0.0 | 355.2 → 370.8 |
| parallel | 345.4 → 345.3 | 202.3 → 188.6 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 241.4 → 225.8 |

### Spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 268.47 → 263.78 | -4.69 | 0.983 | -3.8% | +0.1% | 267.94 → 263.06 | 432.32 → 430.98 | -1.33 | 0.997 |
| 2 | 68.90 → 68.85 | -0.05 | 0.999 | +1.5% | -1.0% | 68.24 → 68.29 | 230.92 → 233.84 | +2.92 | 1.013 |
| 3 | 95.48 → 97.00 | +1.52 | 1.016 | -0.8% | +5.0% | 93.90 → 96.02 | 263.45 → 270.68 | +7.23 | 1.027 |
| 4 | 591.57 → 44.48 | -547.09 | 0.075 | -92.5% | -92.5% | 591.20 → 44.10 | 811.63 → 198.52 | -613.10 | 0.245 |
| 5 | 106.31 → 106.02 | -0.29 | 0.997 | -1.1% | +0.9% | 105.92 → 105.61 | 276.53 → 275.93 | -0.60 | 0.998 |
| 6 | 34.93 → 34.97 | +0.04 | 1.001 | +2.9% | -0.7% | 34.57 → 34.59 | 176.42 → 176.90 | +0.48 | 1.003 |
| 7 | 86.11 → 88.63 | +2.52 | 1.029 | +5.1% | +2.4% | 85.69 → 88.21 | 256.50 → 262.62 | +6.12 | 1.024 |
| 8 | 91.81 → 91.73 | -0.08 | 0.999 | -1.5% | +2.8% | 91.38 → 91.31 | 267.79 → 271.26 | +3.47 | 1.013 |
| 9 | 591.33 → 588.97 | -2.36 | 0.996 | -1.9% | -0.3% | 590.63 → 588.25 | 775.80 → 793.32 | +17.53 | 1.023 |
| 10 | 198.64 → 194.81 | -3.84 | 0.981 | -2.8% | -0.1% | 198.12 → 194.30 | 376.35 → 366.64 | -9.71 | 0.974 |
| 11 | 40.12 → 39.30 | -0.82 | 0.980 | -5.4% | -0.1% | 36.94 → 36.19 | 211.49 → 202.14 | -9.35 | 0.956 |
| 12 | 61.70 → 59.66 | -2.04 | 0.967 | -6.3% | -0.4% | 61.31 → 59.26 | 220.97 → 215.35 | -5.62 | 0.975 |
| 13 | 85.47 → 81.34 | -4.12 | 0.952 | -9.9% | +0.8% | 85.03 → 80.93 | 208.90 → 197.48 | -11.42 | 0.945 |
| 14 | 82.76 → 80.09 | -2.68 | 0.968 | -6.6% | +0.4% | 82.36 → 79.66 | 244.66 → 231.84 | -12.83 | 0.948 |
| 15 | 52.30 → 49.91 | -2.39 | 0.954 | -6.9% | -1.3% | 51.86 → 49.55 | 225.43 → 212.21 | -13.22 | 0.941 |
| 16 | 76.64 → 72.80 | -3.84 | 0.950 | -5.3% | -9.6% | 74.49 → 70.83 | 233.27 → 226.17 | -7.10 | 0.970 |
| 17 | 164.73 → 158.77 | -5.95 | 0.964 | -8.4% | -0.7% | 164.30 → 158.37 | 332.31 → 319.95 | -12.36 | 0.963 |
| 18 | 185.79 → 184.30 | -1.49 | 0.992 | -3.2% | -1.8% | 185.34 → 183.84 | 363.45 → 359.23 | -4.22 | 0.988 |
| 19 | 83.92 → 82.92 | -1.00 | 0.988 | -2.4% | -0.2% | 83.52 → 82.54 | 248.01 → 245.38 | -2.63 | 0.989 |
| 20 | 193.86 → 190.32 | -3.54 | 0.982 | -4.4% | +1.2% | 193.42 → 189.92 | 378.76 → 369.90 | -8.86 | 0.977 |
| 21 | 235.65 → 244.64 | +8.99 | 1.038 | +1.4% | +5.6% | 235.19 → 244.19 | 413.05 → 407.82 | -5.22 | 0.987 |
| 22 | 192.03 → 43.15 | -148.88 | 0.225 | -78.3% | -76.7% | 188.62 → 42.78 | 337.32 → 204.72 | -132.60 | 0.607 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 268.42 → 260.68 | -7.74 | 0.971 | +0.8% | -4.9% | 267.91 → 260.18 | 429.46 → 411.23 | -18.23 | 0.958 |
| 2 | 65.57 → 65.30 | -0.27 | 0.996 | +0.3% | -0.8% | 65.01 → 64.70 | 234.54 → 241.11 | +6.57 | 1.028 |
| 3 | 95.05 → 94.64 | -0.41 | 0.996 | -2.7% | +3.9% | 94.56 → 94.22 | 260.50 → 259.87 | -0.63 | 0.998 |
| 4 | 110.57 → 98.16 | -12.41 | 0.888 | -11.6% | -11.4% | 110.22 → 97.81 | 272.64 → 253.83 | -18.82 | 0.931 |
| 5 | 105.12 → 104.29 | -0.83 | 0.992 | -3.6% | +4.5% | 104.73 → 103.89 | 274.05 → 278.30 | +4.25 | 1.015 |
| 6 | 35.04 → 35.40 | +0.36 | 1.010 | +0.1% | +1.8% | 34.68 → 35.02 | 174.11 → 174.93 | +0.82 | 1.005 |
| 7 | 87.97 → 87.55 | -0.42 | 0.995 | +2.3% | -2.8% | 87.54 → 87.10 | 262.57 → 254.80 | -7.77 | 0.970 |
| 8 | 89.73 → 86.32 | -3.41 | 0.962 | -4.9% | +0.2% | 89.33 → 85.92 | 264.85 → 269.76 | +4.91 | 1.019 |
| 9 | 312.76 → 314.32 | +1.56 | 1.005 | +3.0% | -0.1% | 312.12 → 313.68 | 487.44 → 492.64 | +5.20 | 1.011 |
| 10 | 216.27 → 221.32 | +5.05 | 1.023 | +3.4% | -1.6% | 215.74 → 220.80 | 391.71 → 395.46 | +3.75 | 1.010 |
| 11 | 41.30 → 40.82 | -0.49 | 0.988 | -0.0% | -0.8% | 38.17 → 37.68 | 209.60 → 203.59 | -6.01 | 0.971 |
| 12 | 60.74 → 62.18 | +1.45 | 1.024 | +4.7% | -0.3% | 60.33 → 61.78 | 223.46 → 221.48 | -1.98 | 0.991 |
| 13 | 204.23 → 202.70 | -1.53 | 0.993 | +0.9% | -1.8% | 203.79 → 202.29 | 353.38 → 349.11 | -4.26 | 0.988 |
| 14 | 81.03 → 81.62 | +0.59 | 1.007 | -0.4% | +0.2% | 80.62 → 81.23 | 238.32 → 227.56 | -10.76 | 0.955 |
| 15 | 50.70 → 49.72 | -0.98 | 0.981 | -0.4% | -5.7% | 50.26 → 49.29 | 214.41 → 210.31 | -4.10 | 0.981 |
| 16 | 72.21 → 72.79 | +0.57 | 1.008 | +0.8% | +0.5% | 70.24 → 70.81 | 221.53 → 226.67 | +5.15 | 1.023 |
| 17 | 158.50 → 164.12 | +5.61 | 1.035 | +8.5% | -2.2% | 158.11 → 163.71 | 312.49 → 325.01 | +12.52 | 1.040 |
| 18 | 204.14 → 203.98 | -0.16 | 0.999 | +3.8% | -7.3% | 203.65 → 203.49 | 377.99 → 377.81 | -0.18 | 1.000 |
| 19 | 83.24 → 82.95 | -0.29 | 0.996 | -2.3% | +1.2% | 82.85 → 82.55 | 241.18 → 246.15 | +4.98 | 1.021 |
| 20 | 167.67 → 168.06 | +0.39 | 1.002 | +2.5% | -4.6% | 167.13 → 167.68 | 359.43 → 354.56 | -4.87 | 0.986 |
| 21 | 301.10 → 298.96 | -2.15 | 0.993 | -4.6% | +2.3% | 300.73 → 298.55 | 477.21 → 467.54 | -9.67 | 0.980 |
| 22 | 131.78 → 42.53 | -89.26 | 0.323 | -67.5% | -67.9% | 131.39 → 42.12 | 306.83 → 197.33 | -109.49 | 0.643 |

### Parallel-spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 395.34 → 330.02 | -65.32 | 0.835 | -19.5% | -16.5% | 394.83 → 329.29 | 395.65 → 386.04 | -9.62 | 0.976 |
| 2 | 75.66 → 72.28 | -3.39 | 0.955 | -1.4% | -3.9% | 75.04 → 71.71 | 229.50 → 228.30 | -1.20 | 0.995 |
| 3 | 87.63 → 79.22 | -8.42 | 0.904 | -11.1% | -11.4% | 87.12 → 78.76 | 253.09 → 260.20 | +7.12 | 1.028 |
| 4 | 772.97 → 38.00 | -734.97 | 0.049 | -95.0% | -95.2% | 772.53 → 37.70 | 820.89 → 191.50 | -629.39 | 0.233 |
| 5 | 92.74 → 86.75 | -5.99 | 0.935 | -14.3% | -4.5% | 92.37 → 86.39 | 265.70 → 257.09 | -8.61 | 0.968 |
| 6 | 32.26 → 30.31 | -1.95 | 0.940 | -10.6% | -20.2% | 31.83 → 29.99 | 177.33 → 180.55 | +3.21 | 1.018 |
| 7 | 92.06 → 73.64 | -18.42 | 0.800 | -26.0% | -4.2% | 91.61 → 73.29 | 255.39 → 249.05 | -6.34 | 0.975 |
| 8 | 72.44 → 67.87 | -4.57 | 0.937 | -12.9% | -6.3% | 72.11 → 67.54 | 260.04 → 262.45 | +2.41 | 1.009 |
| 9 | 653.88 → 651.44 | -2.44 | 0.996 | -4.1% | +2.1% | 653.04 → 650.63 | 681.70 → 673.97 | -7.72 | 0.989 |
| 10 | 167.30 → 186.74 | +19.43 | 1.116 | +12.2% | +4.4% | 166.82 → 186.06 | 337.81 → 336.90 | -0.91 | 0.997 |
| 11 | 38.63 → 40.88 | +2.25 | 1.058 | +5.8% | +4.1% | 35.50 → 36.84 | 206.02 → 203.64 | -2.38 | 0.988 |
| 12 | 46.94 → 45.54 | -1.40 | 0.970 | -2.5% | -4.1% | 46.61 → 45.24 | 202.60 → 203.00 | +0.41 | 1.002 |
| 13 | 79.42 → 78.32 | -1.09 | 0.986 | -6.0% | +9.5% | 79.05 → 77.96 | 196.33 → 197.43 | +1.11 | 1.006 |
| 14 | 92.39 → 78.05 | -14.34 | 0.845 | -26.7% | +17.8% | 92.03 → 77.68 | 223.52 → 226.42 | +2.90 | 1.013 |
| 15 | 40.63 → 36.13 | -4.50 | 0.889 | -6.2% | -13.1% | 40.29 → 35.78 | 211.77 → 203.02 | -8.74 | 0.959 |
| 16 | 73.65 → 71.80 | -1.85 | 0.975 | -2.0% | -2.4% | 71.14 → 69.45 | 219.05 → 221.88 | +2.82 | 1.013 |
| 17 | 163.47 → 156.54 | -6.93 | 0.958 | -3.0% | -9.7% | 163.09 → 156.19 | 314.86 → 305.39 | -9.47 | 0.970 |
| 18 | 174.22 → 180.28 | +6.06 | 1.035 | -1.1% | +12.4% | 173.71 → 179.82 | 340.87 → 340.33 | -0.53 | 0.998 |
| 19 | 73.94 → 78.12 | +4.18 | 1.056 | -24.4% | +38.2% | 73.60 → 77.74 | 228.08 → 229.47 | +1.40 | 1.006 |
| 20 | 199.95 → 186.49 | -13.46 | 0.933 | -6.1% | -11.4% | 199.61 → 186.11 | 352.06 → 353.91 | +1.84 | 1.005 |
| 21 | 268.07 → 288.20 | +20.13 | 1.075 | +7.2% | +11.3% | 267.66 → 287.65 | 384.22 → 380.24 | -3.98 | 0.990 |
| 22 | 196.48 → 46.60 | -149.88 | 0.237 | -76.4% | -76.1% | 196.06 → 46.20 | 322.35 → 198.42 | -123.93 | 0.616 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 65.68 → 66.05 | +0.37 | 1.006 | -0.4% | +6.9% | 65.38 → 65.73 | 217.67 → 212.06 | -5.61 | 0.974 |
| 2 | 25.41 → 25.82 | +0.41 | 1.016 | +4.6% | +1.0% | 25.00 → 25.48 | 187.68 → 185.14 | -2.54 | 0.986 |
| 3 | 51.52 → 52.36 | +0.84 | 1.016 | +10.2% | +2.4% | 51.26 → 52.09 | 229.60 → 224.17 | -5.43 | 0.976 |
| 4 | 26.75 → 25.39 | -1.36 | 0.949 | +1.9% | -8.9% | 26.58 → 25.22 | 179.32 → 178.44 | -0.88 | 0.995 |
| 5 | 55.26 → 60.78 | +5.52 | 1.100 | +15.1% | +9.3% | 55.04 → 60.51 | 228.47 → 227.10 | -1.37 | 0.994 |
| 6 | 38.87 → 31.53 | -7.34 | 0.811 | -18.8% | -18.0% | 38.71 → 31.37 | 174.95 → 181.93 | +6.98 | 1.040 |
| 7 | 54.62 → 46.22 | -8.40 | 0.846 | -13.0% | -13.6% | 54.40 → 46.03 | 224.10 → 220.70 | -3.40 | 0.985 |
| 8 | 59.39 → 57.10 | -2.29 | 0.961 | -21.2% | +9.1% | 59.22 → 56.92 | 234.69 → 234.61 | -0.08 | 1.000 |
| 9 | 108.05 → 117.50 | +9.45 | 1.087 | +16.4% | +1.6% | 107.44 → 116.85 | 270.05 → 272.60 | +2.56 | 1.009 |
| 10 | 97.20 → 90.81 | -6.39 | 0.934 | -6.6% | -1.0% | 96.82 → 90.47 | 254.78 → 261.12 | +6.34 | 1.025 |
| 11 | 29.44 → 28.62 | -0.82 | 0.972 | +17.4% | -0.4% | 26.45 → 25.65 | 194.83 → 196.64 | +1.81 | 1.009 |
| 12 | 54.07 → 52.32 | -1.75 | 0.968 | +20.6% | -16.9% | 53.90 → 52.15 | 211.92 → 215.59 | +3.67 | 1.017 |
| 13 | 63.15 → 66.09 | +2.94 | 1.047 | +3.4% | +7.0% | 62.97 → 65.91 | 183.72 → 188.09 | +4.37 | 1.024 |
| 14 | 63.38 → 50.77 | -12.61 | 0.801 | -35.2% | +4.0% | 63.20 → 50.60 | 204.58 → 198.39 | -6.19 | 0.970 |
| 15 | 34.79 → 37.47 | +2.68 | 1.077 | +31.8% | -19.3% | 34.52 → 37.27 | 207.41 → 202.93 | -4.48 | 0.978 |
| 16 | 33.73 → 33.13 | -0.60 | 0.982 | -8.2% | -2.8% | 32.20 → 31.36 | 190.47 → 189.47 | -1.00 | 0.995 |
| 17 | 97.30 → 92.01 | -5.29 | 0.946 | -4.2% | -5.4% | 97.14 → 91.86 | 271.35 → 253.87 | -17.48 | 0.936 |
| 18 | 67.62 → 67.28 | -0.34 | 0.995 | +0.8% | -21.5% | 67.35 → 67.03 | 243.64 → 239.50 | -4.14 | 0.983 |
| 19 | 78.56 → 61.39 | -17.18 | 0.781 | -1.8% | -33.5% | 78.25 → 61.22 | 253.95 → 233.61 | -20.34 | 0.920 |
| 20 | 67.04 → 61.92 | -5.12 | 0.924 | +10.2% | -15.2% | 66.86 → 61.74 | 259.12 → 243.90 | -15.22 | 0.941 |
| 21 | 156.20 → 137.30 | -18.90 | 0.879 | -9.8% | -11.6% | 156.02 → 137.08 | 307.47 → 294.56 | -12.91 | 0.958 |
| 22 | 42.53 → 38.98 | -3.55 | 0.917 | -10.3% | +14.6% | 42.25 → 38.79 | 208.01 → 194.72 | -13.29 | 0.936 |

### Checking regressions on other cores

The single-worker repeats used CPU 17. The no-spill control used CPUs 0, 1, 15 and 13. All three ran B1, A1, A2, B2 with four cold and four warm samples per query and invocation. Bounded limits were 64 MiB and 32,768 rows. The four-worker spill repeat appears in the focused results above.

We repeated Q7 and Q21 on one worker at the default limits. The bounded run included Q6, Q10, Q16, Q17, Q18, Q20 and Q21. On four workers we included Q2, Q15, Q16 and Q21 in both modes. We also included Q3 without spill and Q1, Q4, Q7, Q9, Q13, Q18, Q19, Q20 and Q22 with spill. We added any query with a pooled warm increase of at least 3 ms or 4% when both orders were slower. We also included any increase of at least 12 ms or 15% even when the orders disagreed. The selection uses unrounded times.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| bounded | 6 | 34.99 → 35.19 | +0.6% | +0.5% | -0.2% | 170.39 → 175.34 | 0.6% |
| bounded | 10 | 212.15 → 212.78 | +0.3% | +0.4% | +1.1% | 383.22 → 383.61 | 0.6% |
| bounded | 16 | 72.17 → 72.28 | +0.1% | +0.2% | -0.4% | 219.76 → 223.00 | 0.6% |
| bounded | 17 | 155.86 → 161.21 | +3.4% | +2.6% | +3.7% | 311.02 → 309.11 | 0.6% |
| bounded | 18 | 199.39 → 199.35 | -0.0% | -1.7% | +0.8% | 368.18 → 370.62 | 0.6% |
| bounded | 20 | 164.13 → 161.17 | -1.8% | -3.7% | +2.7% | 350.02 → 345.95 | 0.6% |
| bounded | 21 | 291.73 → 294.65 | +1.0% | +1.5% | +0.7% | 458.30 → 457.33 | 0.6% |
| spill | 7 | 86.05 → 87.57 | +1.8% | +1.3% | +2.1% | 256.78 → 259.66 | 2.9% |
| spill | 21 | 239.48 → 243.11 | +1.5% | +7.0% | +0.0% | 396.63 → 398.98 | 2.9% |
| parallel | 2 | 26.58 → 28.55 | +7.4% | +2.8% | +11.2% | 192.94 → 199.19 | 18.3% |
| parallel | 3 | 57.27 → 56.70 | -1.0% | -1.1% | +0.7% | 236.47 → 237.93 | 18.3% |
| parallel | 5 | 54.07 → 60.36 | +11.6% | +11.2% | +11.9% | 235.45 → 242.16 | 18.3% |
| parallel | 9 | 120.71 → 109.77 | -9.1% | +0.8% | -17.4% | 274.33 → 277.81 | 18.3% |
| parallel | 13 | 65.55 → 69.50 | +6.0% | +4.6% | +3.9% | 191.81 → 192.12 | 18.3% |
| parallel | 15 | 38.92 → 39.76 | +2.2% | +2.2% | +2.4% | 214.27 → 216.88 | 18.3% |
| parallel | 16 | 34.30 → 34.80 | +1.5% | +1.2% | +4.2% | 192.92 → 195.75 | 18.3% |
| parallel | 21 | 143.06 → 150.85 | +5.4% | +0.4% | +5.2% | 310.08 → 304.30 | 18.3% |

The four-worker spill repeat retained large gains on Q4 and Q22 in both orders. Q10 split by order and Q11 improved in both. Q15 improved by 1.9%, while Q16 went from a 2.5% improvement in the matrix to a 2.6% slowdown here. The earlier one-worker Q7 slowdown repeated at 1.8%.

Q21 warrants follow-up. With default spill limits the repeat was 1.5% slower on one worker and 3.5% slower on four. The latter increased in both orders. The profiled join chain time moved from 102.28 to 107.74 ms on one worker and from 133.26 to 128.74 ms on four. Output reservation is required for the memory limit. These measurements do not isolate how much of the difference comes from that change.

Under bounded limits Q6 and Q16 split by order. Q10 rose 0.3% and Q17 rose 3.4%, each slower in both orders. Q21 rose 1.0% in this repeat even though it spilled in both wheels. That case uses the existing partition replay.

In the no-spill repeat Q2, Q5 and Q13 were again slower in both orders, by 7.4%, 11.6% and 6.0% overall. Q3 and Q9 split. Q15, Q16 and Q21 were also slower in both orders, with Q21 reversing the matrix result. Sibling CPU activity reached 18.3%. This control does not use the new code. The results are too variable to infer a change in general parallel performance. Recheck these queries on an idle machine.

## Verification

The [set tests](../../tests/QEngine.Tests/CompactJoinKeySetTests.cs) cover duplicate insertion at capacity, strict duplicate rejection for unique inner builds, cancellation, growth refusal and release. A skew fixture containing only a repeated build key now stays resident on semi and anti joins. To keep the [disk replay tests](../../tests/QEngine.Tests/ArrowJoinSpillTests.cs) exercising the skewed partition, the input first exceeds the row cap with nonmatching distinct keys. All 24 copies of the hot key then reach disk.

The [installed Python tests](../../tests/joins/test_compact_membership.py) cover both integer widths, signed extremes and zero, nulls, empty membership, duplicates across batches, early close, memory-driven and row-driven fallback, the compact key switch and disk refusal. The memory test checks that each side is scanned once. [Native quota and cancellation tests](../../tests/QEngine.Tests/SpillProbeKernelTests.cs) cover oversized probe output with compact keys enabled and disabled. They check a unique inner join that must discard a selection already in its output buffer, as well as semi and anti joins whose returned batches must survive early close and cancellation.

An additional installed test uses a unique inner build with two keys, three probe rows and a gap between the two matches. A selected text value contains 100,000 copies of a three-byte UTF-8 character. With a 128 KiB cap, the earlier compact path returned both rows and reported a peak of just 1,888 bytes. Scalar staging correctly rejected a 200,120-byte reservation. The test checks refusal with compact keys on and off, then runs a smaller join on the same worker. Q21 measures the effect on a query with a proven unique build.

Both installed Release wheels passed DuckDB answer checks in both execution orders. Comparisons checked the inputs, answers and release of tracked state. The Release build passed all 2,962 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,059 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. On CPython 3.10.20 with PyArrow 18.0.0 a minimal install passed A → B → A and rejected a check for the wrong host after rollback.

All data tests used generated data or local fixtures, loopback-only isolation and a resource supervisor with floors of 16 GiB available RAM and 20 GiB free disk. The table gives sampled extremes for the benchmark processes.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Default | 564.0 | 102.7 | 442.3 |
| Bounded | 562.7 | 103.0 | 442.3 |
| Larger | 641.9 | 102.3 | 442.1 |
| Four workers | 587.0 | 102.2 | 442.1 |
| spill | 632.5 | 101.7 | 442.3 |
| bounded | 622.2 | 102.5 | 442.3 |
| parallel-spill | 627.8 | 102.9 | 442.3 |
| parallel | 588.2 | 102.7 | 442.3 |
| Repeat bounded | 564.0 | 102.7 | 442.1 |
| Repeat spill | 562.6 | 102.5 | 442.1 |
| Repeat parallel | 567.7 | 102.7 | 442.1 |

## Next targets

Investigate Q1's repeated decimal work under spill-enabled grouping. Q9 also spends substantial time staging integer joins that can finish in memory. Keep the forced-spill cases in both comparisons so a resident speedup cannot hide an expensive handoff.

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. The development wheels both carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `32e417d2debb89b195c665bc85578da59f5f9383` | `845327337b562999f4fa7b8a7f048aa96646a660d5243246e7c31f38380303ca` |
| B | `2f82cb535da743e0da1d943e4a68a5e82c0aeb86` | `4d0382df31f66f8a5d743f4a61995cd6d767c5160c8a0f4b3329be95dbb8d6a8` |

Set `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(9 10 21 11)

supervise_membership() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

compare_membership() {
  local name=$1 order=$2 affinity=$3 width=$4 queries=$5 scale=$6 runs=$7 id py pair
  shift 7
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_membership "$name-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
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

compare_membership default 'a1 b1 b2 a2' 3 1 4,21,22 0.1 4
compare_membership bounded 'b1 a1 a2 b2' 3 1 4,21,22 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
for mode in spill bounded parallel-spill parallel; do
  supervise_membership "matrix-$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
compare_membership large 'b1 a1 a2 b2' 0 1 4,22 0.25 3
compare_membership four 'a1 b1 b2 a2' 0,1,15,13 4 1,2,4,7,9,10,11,13,15,16,18,19,20,21,22 0.1 4
compare_membership again 'b1 a1 a2 b2' 17 1 6,10,16,17,18,20,21 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
compare_membership check-default 'b1 a1 a2 b2' 17 1 7,21 0.1 4
compare_membership control 'b1 a1 a2 b2' 0,1,15,13 4 2,3,5,9,13,15,16,21 0.1 4 --no-spill
```
