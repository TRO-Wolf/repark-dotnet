# Buffering fixed-width inner join builds

**With spill enabled at the default limits, warm Q9 fell from 582.79 to 214.52 ms (−63.2%) and Q20 from 191.34 to 104.14 ms (−45.6%).** Both improved in both execution orders on a single worker at SF 0.1. Neither wheel wrote a spill file on these two queries. With the lower state cap, the new builds fell back to staging. Q9 then took 0.4% longer overall.

## What changed

Q9 looks up order dates by a single integer key and supply costs by a pair of integer keys. Q20 looks up a grouped quantity by two integer keys. With spill enabled the worker used to stage these build rows as scalar values, even when they all fit. The [earlier left join measurements](buffered-left-join.md#rechecking-regressions) also found a one-worker regression on Q9. This study checks both the immediate change and the cumulative effect since that earlier baseline.

The [spill planner](../../src/QEngine/Operators/Joins/SpillInnerJoin.cs) chooses the physical build side once. An eligible right input can now use the same [Arrow reader](../../src/QEngine/Operators/Joins/BufferedJoin.cs) as a buffered left join. The reader reserves retained buffers and checks space for a distinct key at each row. If admission fails, the partitioner consumes the buffered prefix, the rejected batch and the rest of the iterator. The [join guide](../../docs/join-planning.md#keeping-an-inner-join-in-arrow) explains eligibility and fallback.

## Focused comparisons

A is the [compact membership build](compact-existence-joins.md). B adds inner join buffering. The earlier base and earlier bounded comparisons use the [decimal merge page build](decimal-merge-pages.md) as A to measure the cumulative change. All comparisons use installed Release wheels and generated inputs. Times in milliseconds include consuming the result in Python. Setup, profiling and DuckDB verification ran separately. Columns for each order use the warm medians within that pair. Overall times pool both invocations per wheel. Sibling activity is the maximum across each set.

- Default and bounded used CPU 14. Default ran A1, B1, B2, A2. Bounded ran B1, A1, A2, B2.
- Earlier base and earlier bounded used CPU 2, with the orders reversed for both.
- Larger used CPU 11 with default limits at SF 0.25 in B1, A1, A2, B2 order.
- Four workers used CPUs 11, 3, 7 and 9 with default limits in A1, B1, B2, A2 order.

The default limits were 256 MiB and 1,000,000 state rows. The bounded runs used 64 MiB and 32,768 rows. All focused comparisons allowed 1 GiB of spill. Each invocation measured four cold and four warm actions per query at SF 0.1 and three of each at SF 0.25.

| Setting | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 0.1 | 9 | 582.79 → 214.52 | -63.2% | -61.6% | -64.0% | 787.23 → 372.36 | 3.0% |
| Default | 0.1 | 13 | 81.43 → 83.89 | +3.0% | +2.7% | +3.1% | 197.80 → 204.41 | 3.0% |
| Default | 0.1 | 20 | 191.34 → 104.14 | -45.6% | -45.8% | -46.3% | 367.78 → 279.84 | 3.0% |
| Bounded | 0.1 | 9 | 313.05 → 314.16 | +0.4% | +0.1% | -0.3% | 482.26 → 486.98 | 0.8% |
| Bounded | 0.1 | 13 | 202.85 → 198.59 | -2.1% | +1.4% | -2.5% | 344.75 → 346.65 | 0.8% |
| Bounded | 0.1 | 20 | 170.06 → 160.63 | -5.5% | -6.3% | -1.5% | 350.28 → 345.17 | 0.8% |
| Larger | 0.25 | 9 | 1,245.54 → 1,220.43 | -2.0% | -1.4% | -2.3% | 1,423.63 → 1,395.54 | 3.3% |
| Larger | 0.25 | 20 | 520.71 → 229.62 | -55.9% | -55.9% | -55.9% | 701.08 → 430.64 | 3.3% |
| Four workers | 0.1 | 1 | 331.53 → 375.97 | +13.4% | +6.2% | +16.9% | 405.92 → 394.69 | 4.9% |
| Four workers | 0.1 | 4 | 48.04 → 45.20 | -5.9% | -13.3% | +0.5% | 209.13 → 197.30 | 4.9% |
| Four workers | 0.1 | 9 | 686.99 → 230.00 | -66.5% | -65.0% | -67.6% | 693.37 → 346.54 | 4.9% |
| Four workers | 0.1 | 13 | 78.61 → 79.75 | +1.5% | +0.3% | +0.1% | 204.90 → 202.16 | 4.9% |
| Four workers | 0.1 | 15 | 46.63 → 42.88 | -8.1% | +4.8% | -10.3% | 216.70 → 213.62 | 4.9% |
| Four workers | 0.1 | 16 | 74.07 → 74.68 | +0.8% | +0.0% | +2.3% | 225.35 → 232.61 | 4.9% |
| Four workers | 0.1 | 18 | 187.61 → 196.66 | +4.8% | +8.4% | -2.9% | 350.74 → 353.55 | 4.9% |
| Four workers | 0.1 | 20 | 209.68 → 97.98 | -53.3% | -50.8% | -52.9% | 378.84 → 276.04 | 4.9% |
| Four workers | 0.1 | 21 | 298.05 → 257.52 | -13.6% | -16.6% | -14.7% | 394.09 → 388.39 | 4.9% |
| Four workers | 0.1 | 22 | 51.12 → 46.49 | -9.1% | -16.0% | -3.0% | 205.39 → 203.45 | 4.9% |
| Earlier base | 0.1 | 9 | 579.15 → 209.59 | -63.8% | -63.3% | -64.5% | 766.29 → 364.90 | 1.0% |
| Earlier base | 0.1 | 13 | 277.49 → 82.23 | -70.4% | -70.4% | -70.4% | 365.28 → 197.93 | 1.0% |
| Earlier base | 0.1 | 20 | 191.71 → 101.13 | -47.2% | -47.5% | -46.7% | 365.96 → 278.05 | 1.0% |
| Earlier base | 0.1 | 21 | 237.29 → 240.22 | +1.2% | +1.3% | +0.3% | 394.59 → 397.43 | 1.0% |
| Earlier bounded | 0.1 | 9 | 312.78 → 315.93 | +1.0% | +2.3% | +0.6% | 484.72 → 482.63 | 0.6% |
| Earlier bounded | 0.1 | 13 | 209.86 → 198.81 | -5.3% | -5.0% | -6.0% | 341.95 → 342.75 | 0.6% |
| Earlier bounded | 0.1 | 20 | 162.78 → 160.96 | -1.1% | -1.0% | -1.9% | 352.41 → 343.41 | 0.6% |
| Earlier bounded | 0.1 | 21 | 292.68 → 293.74 | +0.4% | +0.9% | -0.4% | 461.72 → 453.94 | 0.6% |

### Build, probe and spill costs

Counters describe completed buffered builds and rows tested by batch probes. The costs are medians across two profiles per wheel. Join time sums exclusive time for joins and join chains. Allocations are cumulative. Worker peak also includes runtime and library memory.

| Setting | Q | Buffered inner rows | Buffered left rows | Batch probe rows | Join ms | Allocated MB | Peak tracked MiB | Peak worker MiB | Written MB | Runs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 9 | 0 → 230,000 | 0 → 0 | 128,640 → 128,640 | 485.99 → 133.82 | 116.27 → 39.96 | 101.76 → 68.95 | 299.82 → 164.46 | 0.00 → 0.00 | 0 → 0 |
| Default | 13 | 0 → 0 | 148,318 → 148,318 | 0 → 0 | 37.79 → 37.51 | 18.77 → 18.74 | 13.57 → 13.57 | 130.31 → 128.12 | 0.00 → 0.00 | 0 → 0 |
| Default | 20 | 0 → 54,539 | 0 → 0 | 1,000 → 1,760 | 103.21 → 9.24 | 65.11 → 45.52 | 26.27 → 16.79 | 156.43 → 132.88 | 0.00 → 0.00 | 0 → 0 |
| Bounded | 9 | 0 → 0 | 0 → 0 | 160,800 → 160,800 | 233.16 → 234.44 | 68.00 → 68.14 | 10.64 → 10.64 | 145.49 → 127.70 | 10.61 → 10.61 | 32 → 32 |
| Bounded | 13 | 0 → 0 | 0 → 0 | 0 → 0 | 155.30 → 156.08 | 61.21 → 61.21 | 9.71 → 9.71 | 131.64 → 128.02 | 2.52 → 2.52 | 16 → 16 |
| Bounded | 20 | 0 → 0 | 0 → 0 | 1,524/1,523 → 1,528/1,525 | 51.65 → 52.37 | 40.83 → 40.91 | 13.15 → 13.15 | 129.17 → 128.31 | 3.54 → 3.54 | 19 → 19 |
| Larger | 9 | 0 → 0 | 0 → 0 | 398,160 → 398,160 | 1,095.31 → 1,059.92 | 239.41 → 239.41 | 55.81 → 55.81 | 216.39 → 224.51 | 26.31 → 26.31 | 32 → 32 |
| Larger | 20 | 0 → 135,985 | 0 → 0 | 2,500 → 4,504 | 281.26 → 26.40 | 148.68 → 97.76 | 64.57 → 41.79 | 231.62 → 173.45 | 0.00 → 0.00 | 0 → 0 |
| Four workers | 9 | 0 → 230,000 | 0 → 0 | 128,640 → 128,640 | 416.28 → 222.40 | 116.38 → 40.12 | 101.76 → 68.95 | 360.26 → 229.07 | 0.00 → 0.00 | 0 → 0 |
| Four workers | 13 | 0 → 0 | 148,318 → 148,318 | 0 → 0 | 34.26 → 36.01 | 18.55 → 18.52 | 16.30 → 16.30 | 181.30 → 173.81 | 0.00 → 0.00 | 0 → 0 |
| Four workers | 20 | 0 → 54,539 | 0 → 0 | 1,000 → 1,760 | 92.96 → 8.17 | 65.21 → 45.63 | 26.27 → 16.79 | 203.53 → 188.63 | 0.00 → 0.00 | 0 → 0 |
| Four workers | 21 | 0 → 0 | 0 → 0 | 397,561 → 397,561 | 113.49 → 109.91 | 116.60 → 116.57 | 34.23 → 34.23 | 232.12 → 226.64 | 0.00 → 0.00 | 0 → 0 |
| Earlier base | 9 | 0 → 230,000 | 0 → 0 | 128,640 → 128,640 | 480.50 → 127.35 | 116.30 → 39.95 | 101.76 → 68.95 | 296.28 → 164.43 | 0.00 → 0.00 | 0 → 0 |
| Earlier base | 13 | 0 → 0 | 0 → 148,318 | 0 → 0 | 189.86 → 37.95 | 46.06 → 18.74 | 37.68 → 13.57 | 185.47 → 132.16 | 0.00 → 0.00 | 0 → 0 |
| Earlier base | 20 | 0 → 54,539 | 0 → 0 | 1,000 → 1,760 | 107.78 → 7.93 | 65.23 → 45.52 | 26.27 → 16.79 | 156.75 → 136.46 | 0.00 → 0.00 | 0 → 0 |
| Earlier base | 21 | 0 → 0 | 0 → 0 | 397,561 → 397,561 | 101.01 → 98.72 | 116.44 → 116.43 | 34.23 → 34.23 | 180.78 → 193.08 | 0.00 → 0.00 | 0 → 0 |
| Earlier bounded | 9 | 0 → 0 | 0 → 0 | 160,800 → 160,800 | 232.25 → 234.79 | 68.20 → 68.04 | 10.64 → 10.64 | 137.10 → 147.05 | 10.61 → 10.61 | 32 → 32 |
| Earlier bounded | 13 | 0 → 0 | 0 → 0 | 0 → 0 | 150.97 → 154.24 | 61.21 → 61.21 | 9.71 → 9.71 | 125.55 → 132.07 | 2.52 → 2.52 | 16 → 16 |
| Earlier bounded | 20 | 0 → 0 | 0 → 0 | 1,528/1,527 → 1,525/1,527 | 55.22 → 53.56 | 40.91 → 40.82 | 13.15 → 13.15 | 132.82 → 124.63 | 3.54 → 3.54 | 19 → 19 |
| Earlier bounded | 21 | 0 → 0 | 0 → 0 | 406,442 → 406,442 | 141.51 → 137.72 | 100.77 → 100.76 | 6.78 → 6.78 | 116.62 → 134.69 | 10.57 → 10.57 | 52 → 52 |

At the default limits Q9 buffered 150,000 order dates and 80,000 supply costs. The same five right-side build decisions reported the same row counts. The join chain time fell from 485.99 to 133.82 ms. Peak tracked state fell from 101.76 to 68.95 MiB and worker allocations from 116.27 to 39.96 MB.

Q20 buffered 54,539 rows of grouped quantities. Its join time fell from 103.21 to 9.24 ms and the batch probe counter increased from 1,000 to 1,760. Peak tracked state fell from 26.27 to 16.79 MiB. The two wheels preserved all three build decisions.

At 32,768 state rows neither query completed a buffered inner build. Q9 wrote 32 runs and Q20 wrote 19 on each wheel. The range across all four Q9 profiles was 10,607,480 to 10,607,648 bytes. For Q20 it was 3,538,648 to 3,538,936 bytes. Their respective peak charges were unchanged. Q20's shorter end-to-end warm time in this run came with a slightly higher profiled join time.

Q13 checks the shared probe on a left join. The default profiles each recorded 148,318 buffered left rows, with the same peak charge. The warm median rose by 3.0%, with both orders slower. Under the tighter limits Q13 spilled in both versions and the warm change split by order.

Compared with the earlier decimal merge build at the default limits, Q9 took 63.8% less time, Q13 took 70.4% less and Q20 took 47.2% less. That closes the earlier Q9 gap in this configuration. Q21 was 1.2% slower and took longer in both pairs. Its tracked peak and count of batch probe rows were unchanged. The cumulative comparison includes three changes, so it cannot isolate the cause of that increase.

The comparison against the same earlier build at 32,768 state rows left a smaller Q9 regression. Both orders were slower, with a 1.0% increase overall and at most 0.6% sibling activity. Both builds wrote 32 runs and used 10.64 MiB of tracked state at peak. Q13 and Q20 improved by 5.3% and 1.1%. Q21 was 0.4% slower with mixed directions.

At SF 0.25 Q9 needed the partitioner on both builds. Both wrote 32 runs, about 26.31 MB, with a 55.81 MiB tracked peak. Neither completed a buffered inner build. The 2.0% reduction in warm time at this size is small compared with the gain at SF 0.1. Q20 still buffered all 135,985 grouped rows. Its peak tracked memory fell from 64.57 to 41.79 MiB, allocations fell by 50.92 MB and the query took 55.9% less time.

With four workers at SF 0.1 the two target queries improved in both orders. Q9 took 66.5% less time and Q20 took 53.3% less. Q1 took 13.4% longer and Q13 took 1.5% longer, also with both orders agreeing. Q15 and Q18 changed direction between orders. Q22 improved by 9.1% after slowing down in the full matrix.

### Gap to the reference queries

For context, these are the warm medians from the candidate and its DuckDB reference in the same B1 and B2 invocations. Both materialize Python results from the same generated Parquet files. The [driver](tpch.md#timing-and-evidence) runs the DuckDB reference first, in process with a 512 MB limit. QEngine uses Spark SQL, a separate .NET worker and the retained-state limits listed above. The query formulations, process boundaries and budget definitions differ. The execution orders alternate the two QEngine wheels only. These data help identify remaining costs and cannot establish an overall engine ranking.

| Setting | Q | QEngine B ms | DuckDB ms | B / DuckDB |
| --- | ---: | ---: | ---: | ---: |
| Default | 9 | 214.52 | 47.02 | 4.56× |
| Default | 20 | 104.14 | 23.68 | 4.40× |
| Bounded | 9 | 314.16 | 46.57 | 6.75× |
| Bounded | 20 | 160.63 | 23.43 | 6.86× |
| Larger | 9 | 1220.43 | 110.42 | 11.05× |
| Larger | 20 | 229.62 | 48.82 | 4.70× |
| Four workers | 9 | 230.00 | 27.25 | 8.44× |
| Four workers | 20 | 97.98 | 15.69 | 6.25× |

## All 22 queries

Each mode ran A1, B1, B2, A2 with two cold and two warm samples per query per invocation. Each total sums per-query medians in milliseconds over four samples per wheel. All modes used SF 0.1. The one-worker modes used CPU 10 and the four-worker modes used CPUs 10, 6, 0 and 1. The [mode guide](README.md#inner-joins-and-analytical-queries) lists the configured limits. The parallel control disabled spill.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 2,853.62 → 2,399.47 | -15.9% | 6,434.50 → 5,913.99 | -8.1% | 2, 5, 6, 7 |
| bounded | 2,841.51 → 2,796.08 | -1.6% | 6,456.74 → 6,364.09 | -1.4% | 6, 9 |
| parallel-spill | 3,027.52 → 2,519.87 | -16.8% | 6,364.21 → 5,915.76 | -7.0% | 1, 18, 22 |
| parallel | 1,517.11 → 1,531.23 | +0.9% | 5,089.70 → 5,118.90 | +0.6% | 1, 5, 11, 18, 19, 20 |

Only Q9 and Q20 completed buffered inner builds in these matrices. The spill planner reported the same build sides, reasons, row counts and spill decisions for all 22 queries within each mode. With default spill limits, Q9 and Q20 together saved 463 ms on one worker and 601 ms on four workers. Other queries gave back about 9 and 94 ms respectively. The allocation reduction of about 96 MB in each mode came almost entirely from the two target queries.

With tighter limits the buffered path completed no builds. Q9 was slightly slower in both pairs even though its pooled median fell by 0.48 ms. The four-worker control with spill disabled was 0.9% slower in total, including an 8.3% increase for Q20. These results give no evidence of a general improvement when the new path is inactive.

Q1 has no join. Its four-worker warm time increased by 27.4% with spill enabled and 21.1% with spill disabled. The baseline with spill enabled ranged from 231 to 410 ms across four warm samples. Q18 and Q22 were also slower in both four-worker pairs with spill enabled. The focused four-worker comparison repeats these three queries on a second set of cores.

The allocation, GC pause and spill write columns sum per-query medians. Peak columns show the maximum over the two sets of 22 profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 634.8 → 538.8 | 413.2 → 243.6 | 101.8 → 69.0 | 0.0 → 0.0 | 0.0 → 0.0 | 300.3 → 192.9 |
| bounded | 597.5 → 597.2 | 290.6 → 278.9 | 19.0 → 19.0 | 33.7 → 33.7 | 7.7 → 7.2 | 185.0 → 184.8 |
| parallel-spill | 635.7 → 539.7 | 459.2 → 292.9 | 101.8 → 69.0 | 0.0 → 0.0 | 0.0 → 0.0 | 352.5 → 231.7 |
| parallel | 345.2 → 345.7 | 189.4 → 210.1 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 232.2 → 220.8 |

### Spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 261.46 → 259.97 | -1.49 | 0.994 | -1.0% | -0.4% | 260.92 → 259.46 | 431.25 → 412.16 | -19.09 | 0.956 |
| 2 | 68.39 → 69.95 | +1.56 | 1.023 | +2.0% | +1.6% | 67.83 → 69.39 | 232.04 → 231.11 | -0.93 | 0.996 |
| 3 | 92.59 → 93.77 | +1.18 | 1.013 | +4.2% | -1.7% | 91.64 → 93.12 | 270.65 → 263.26 | -7.39 | 0.973 |
| 4 | 44.38 → 44.16 | -0.22 | 0.995 | -0.5% | -0.9% | 43.99 → 43.83 | 198.08 → 198.79 | +0.71 | 1.004 |
| 5 | 103.05 → 106.83 | +3.78 | 1.037 | +0.4% | +5.4% | 102.61 → 106.39 | 276.32 → 276.14 | -0.17 | 0.999 |
| 6 | 35.19 → 35.62 | +0.42 | 1.012 | +5.8% | +0.3% | 34.83 → 35.25 | 177.89 → 180.93 | +3.04 | 1.017 |
| 7 | 86.34 → 89.33 | +2.99 | 1.035 | +4.0% | +2.2% | 85.90 → 88.90 | 264.33 → 260.67 | -3.66 | 0.986 |
| 8 | 89.51 → 92.81 | +3.30 | 1.037 | -1.6% | +5.5% | 89.10 → 92.40 | 263.67 → 271.50 | +7.82 | 1.030 |
| 9 | 582.51 → 214.19 | -368.32 | 0.368 | -63.0% | -63.4% | 581.77 → 213.51 | 776.05 → 366.61 | -409.44 | 0.472 |
| 10 | 196.92 → 194.29 | -2.63 | 0.987 | -2.5% | -0.0% | 196.37 → 193.81 | 363.40 → 368.28 | +4.87 | 1.013 |
| 11 | 39.77 → 39.26 | -0.51 | 0.987 | -1.8% | -1.3% | 36.64 → 36.09 | 201.22 → 203.54 | +2.32 | 1.012 |
| 12 | 59.91 → 61.02 | +1.11 | 1.019 | -1.2% | +3.7% | 59.58 → 60.62 | 214.05 → 213.86 | -0.18 | 0.999 |
| 13 | 81.68 → 82.83 | +1.15 | 1.014 | +2.9% | -1.2% | 81.31 → 82.45 | 199.69 → 201.95 | +2.26 | 1.011 |
| 14 | 81.07 → 80.44 | -0.62 | 0.992 | +0.4% | -1.8% | 80.66 → 80.04 | 228.96 → 233.91 | +4.96 | 1.022 |
| 15 | 50.83 → 49.74 | -1.09 | 0.979 | +22.4% | -4.4% | 50.41 → 49.33 | 213.22 → 213.21 | -0.01 | 1.000 |
| 16 | 72.38 → 72.85 | +0.46 | 1.006 | +2.2% | -0.4% | 70.53 → 71.10 | 223.32 → 226.41 | +3.09 | 1.014 |
| 17 | 159.20 → 158.25 | -0.95 | 0.994 | -0.9% | -0.9% | 158.80 → 157.84 | 316.58 → 316.33 | -0.25 | 0.999 |
| 18 | 182.52 → 184.72 | +2.21 | 1.012 | +2.4% | -1.4% | 182.04 → 183.21 | 357.15 → 354.42 | -2.74 | 0.992 |
| 19 | 83.26 → 82.81 | -0.45 | 0.995 | +0.1% | -1.7% | 82.88 → 82.41 | 242.33 → 243.74 | +1.41 | 1.006 |
| 20 | 194.72 → 99.81 | -94.91 | 0.513 | -47.0% | -50.5% | 194.27 → 99.41 | 375.93 → 280.59 | -95.34 | 0.746 |
| 21 | 244.26 → 243.56 | -0.70 | 0.997 | -0.3% | -2.4% | 243.83 → 243.02 | 405.12 → 395.51 | -9.61 | 0.976 |
| 22 | 43.68 → 43.26 | -0.42 | 0.990 | -1.3% | -0.0% | 43.26 → 42.84 | 203.23 → 201.06 | -2.18 | 0.989 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 259.11 → 260.91 | +1.80 | 1.007 | -2.6% | +2.2% | 258.58 → 260.37 | 415.21 → 419.36 | +4.15 | 1.010 |
| 2 | 66.14 → 66.10 | -0.03 | 0.999 | -3.8% | +2.2% | 65.51 → 65.53 | 243.88 → 234.23 | -9.64 | 0.960 |
| 3 | 96.17 → 94.13 | -2.04 | 0.979 | -8.2% | +0.1% | 95.69 → 93.66 | 268.48 → 261.48 | -7.00 | 0.974 |
| 4 | 98.79 → 97.93 | -0.85 | 0.991 | -3.1% | +0.7% | 98.36 → 97.54 | 263.45 → 256.68 | -6.77 | 0.974 |
| 5 | 110.18 → 106.56 | -3.62 | 0.967 | +1.0% | -19.9% | 109.69 → 106.14 | 291.10 → 272.38 | -18.72 | 0.936 |
| 6 | 34.72 → 35.27 | +0.55 | 1.016 | +1.3% | +1.4% | 34.39 → 34.91 | 177.18 → 177.19 | +0.01 | 1.000 |
| 7 | 85.98 → 85.74 | -0.24 | 0.997 | +0.6% | -2.7% | 85.55 → 85.32 | 266.83 → 261.80 | -5.02 | 0.981 |
| 8 | 90.31 → 88.15 | -2.15 | 0.976 | -1.1% | -1.3% | 89.88 → 87.74 | 268.85 → 266.25 | -2.59 | 0.990 |
| 9 | 315.99 → 315.51 | -0.48 | 0.998 | +0.1% | +0.9% | 315.33 → 314.88 | 491.78 → 483.15 | -8.63 | 0.982 |
| 10 | 220.59 → 210.17 | -10.43 | 0.953 | -6.2% | -4.5% | 220.06 → 209.65 | 391.51 → 380.52 | -10.99 | 0.972 |
| 11 | 40.55 → 40.67 | +0.12 | 1.003 | -1.7% | +0.6% | 37.43 → 37.58 | 198.87 → 200.32 | +1.45 | 1.007 |
| 12 | 60.92 → 59.89 | -1.03 | 0.983 | -3.3% | +0.8% | 60.58 → 59.53 | 215.24 → 216.75 | +1.51 | 1.007 |
| 13 | 208.51 → 199.59 | -8.92 | 0.957 | -5.5% | -4.3% | 208.07 → 199.19 | 350.57 → 343.41 | -7.16 | 0.980 |
| 14 | 82.42 → 80.69 | -1.73 | 0.979 | +0.3% | -4.3% | 82.00 → 80.30 | 230.83 → 230.87 | +0.04 | 1.000 |
| 15 | 49.97 → 50.02 | +0.05 | 1.001 | +0.1% | -0.5% | 49.56 → 49.61 | 208.57 → 212.00 | +3.43 | 1.016 |
| 16 | 72.76 → 72.52 | -0.24 | 0.997 | -1.4% | +0.3% | 70.64 → 70.52 | 223.62 → 226.51 | +2.89 | 1.013 |
| 17 | 163.87 → 156.50 | -7.36 | 0.955 | -5.4% | -1.6% | 163.44 → 156.08 | 323.97 → 312.60 | -11.37 | 0.965 |
| 18 | 200.61 → 196.89 | -3.73 | 0.981 | -1.4% | -2.2% | 200.11 → 196.39 | 379.09 → 372.85 | -6.24 | 0.984 |
| 19 | 83.05 → 82.43 | -0.62 | 0.993 | -1.3% | -0.7% | 82.64 → 82.06 | 237.87 → 237.80 | -0.06 | 1.000 |
| 20 | 161.16 → 162.51 | +1.35 | 1.008 | -0.3% | +2.1% | 160.80 → 162.15 | 350.27 → 340.84 | -9.43 | 0.973 |
| 21 | 296.75 → 291.82 | -4.93 | 0.983 | -1.7% | -1.2% | 296.36 → 291.39 | 458.73 → 456.44 | -2.30 | 0.995 |
| 22 | 42.96 → 42.07 | -0.89 | 0.979 | +0.4% | -4.5% | 42.60 → 41.67 | 200.86 → 200.66 | -0.21 | 0.999 |

### Parallel-spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 317.93 → 405.10 | +87.18 | 1.274 | +2.2% | +62.4% | 317.30 → 404.49 | 388.43 → 390.95 | +2.52 | 1.006 |
| 2 | 69.30 → 70.92 | +1.62 | 1.023 | -0.4% | +4.3% | 68.61 → 70.34 | 232.39 → 229.42 | -2.97 | 0.987 |
| 3 | 95.15 → 88.03 | -7.12 | 0.925 | -9.8% | -8.0% | 94.65 → 87.59 | 268.05 → 268.65 | +0.60 | 1.002 |
| 4 | 51.92 → 48.26 | -3.67 | 0.929 | -6.8% | -16.2% | 51.55 → 47.96 | 205.66 → 198.48 | -7.17 | 0.965 |
| 5 | 96.05 → 95.67 | -0.38 | 0.996 | -1.3% | +3.5% | 95.67 → 95.22 | 270.28 → 265.72 | -4.56 | 0.983 |
| 6 | 38.10 → 40.83 | +2.73 | 1.072 | -1.4% | +15.2% | 37.74 → 40.33 | 183.56 → 191.72 | +8.16 | 1.044 |
| 7 | 89.40 → 84.15 | -5.25 | 0.941 | -2.1% | -10.2% | 89.00 → 83.70 | 268.88 → 262.16 | -6.72 | 0.975 |
| 8 | 87.02 → 89.55 | +2.54 | 1.029 | +2.1% | -1.4% | 86.64 → 89.09 | 270.00 → 280.90 | +10.90 | 1.040 |
| 9 | 694.93 → 197.48 | -497.46 | 0.284 | -70.3% | -65.8% | 694.18 → 196.57 | 693.59 → 357.12 | -336.47 | 0.515 |
| 10 | 176.26 → 180.91 | +4.64 | 1.026 | -18.1% | +11.7% | 175.75 → 180.34 | 349.88 → 341.28 | -8.61 | 0.975 |
| 11 | 40.05 → 38.72 | -1.33 | 0.967 | -3.6% | -4.6% | 36.48 → 35.22 | 205.84 → 205.49 | -0.35 | 0.998 |
| 12 | 59.23 → 60.19 | +0.96 | 1.016 | -3.0% | -1.3% | 58.78 → 59.75 | 215.33 → 225.60 | +10.27 | 1.048 |
| 13 | 76.36 → 78.03 | +1.67 | 1.022 | +10.0% | -4.3% | 75.98 → 77.53 | 203.26 → 206.09 | +2.83 | 1.014 |
| 14 | 76.99 → 76.62 | -0.37 | 0.995 | +0.7% | -1.0% | 76.62 → 76.16 | 232.52 → 232.05 | -0.46 | 0.998 |
| 15 | 48.47 → 44.10 | -4.37 | 0.910 | -12.6% | -5.0% | 48.00 → 43.69 | 225.29 → 215.05 | -10.23 | 0.955 |
| 16 | 75.11 → 74.00 | -1.12 | 0.985 | -2.1% | -3.1% | 72.49 → 71.53 | 234.21 → 226.69 | -7.52 | 0.968 |
| 17 | 167.82 → 162.67 | -5.15 | 0.969 | +3.2% | -9.3% | 167.38 → 162.24 | 326.03 → 342.11 | +16.08 | 1.049 |
| 18 | 184.16 → 196.74 | +12.58 | 1.068 | +7.2% | +3.4% | 183.53 → 196.27 | 351.11 → 348.82 | -2.28 | 0.993 |
| 19 | 83.86 → 89.31 | +5.45 | 1.065 | +19.4% | -12.6% | 83.47 → 88.88 | 260.74 → 247.12 | -13.62 | 0.948 |
| 20 | 209.94 → 106.31 | -103.63 | 0.506 | -49.7% | -48.5% | 209.57 → 105.87 | 377.33 → 281.03 | -96.30 | 0.745 |
| 21 | 247.23 → 245.88 | -1.35 | 0.995 | -14.1% | +6.1% | 246.61 → 245.39 | 398.41 → 391.37 | -7.04 | 0.982 |
| 22 | 42.23 → 46.40 | +4.17 | 1.099 | +2.7% | +12.0% | 41.84 → 45.82 | 203.42 → 207.93 | +4.50 | 1.022 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 77.14 → 93.39 | +16.25 | 1.211 | +23.5% | +25.9% | 76.76 → 93.03 | 224.52 → 229.75 | +5.23 | 1.023 |
| 2 | 29.99 → 27.05 | -2.94 | 0.902 | -13.9% | -11.4% | 29.50 → 26.65 | 193.84 → 185.12 | -8.72 | 0.955 |
| 3 | 66.37 → 66.75 | +0.38 | 1.006 | -3.9% | +9.5% | 65.99 → 66.51 | 242.34 → 238.95 | -3.39 | 0.986 |
| 4 | 34.30 → 33.02 | -1.29 | 0.963 | -18.1% | +3.2% | 34.05 → 32.85 | 184.70 → 190.77 | +6.07 | 1.033 |
| 5 | 60.06 → 63.94 | +3.88 | 1.065 | +0.4% | +15.1% | 59.70 → 63.55 | 244.81 → 247.97 | +3.16 | 1.013 |
| 6 | 35.74 → 35.25 | -0.49 | 0.986 | -8.8% | +6.4% | 35.58 → 34.97 | 189.09 → 190.93 | +1.85 | 1.010 |
| 7 | 66.00 → 65.45 | -0.56 | 0.992 | -2.8% | +2.4% | 65.73 → 65.17 | 237.11 → 240.55 | +3.44 | 1.015 |
| 8 | 69.05 → 68.96 | -0.09 | 0.999 | +15.6% | -14.4% | 68.87 → 68.79 | 248.02 → 252.46 | +4.44 | 1.018 |
| 9 | 124.10 → 134.47 | +10.37 | 1.084 | +12.3% | -2.8% | 123.55 → 133.92 | 277.68 → 281.38 | +3.70 | 1.013 |
| 10 | 111.51 → 98.05 | -13.47 | 0.879 | -5.6% | -5.6% | 111.09 → 97.54 | 269.95 → 283.49 | +13.54 | 1.050 |
| 11 | 31.63 → 33.37 | +1.74 | 1.055 | +2.1% | +24.5% | 28.77 → 29.73 | 207.26 → 201.18 | -6.08 | 0.971 |
| 12 | 68.22 → 65.12 | -3.10 | 0.955 | -9.6% | +1.1% | 68.00 → 64.89 | 236.15 → 232.29 | -3.86 | 0.984 |
| 13 | 77.26 → 72.37 | -4.88 | 0.937 | -13.8% | -6.1% | 76.96 → 72.08 | 193.43 → 193.09 | -0.35 | 0.998 |
| 14 | 59.79 → 48.34 | -11.45 | 0.809 | -4.2% | -30.7% | 59.58 → 48.05 | 213.31 → 202.83 | -10.48 | 0.951 |
| 15 | 44.15 → 41.98 | -2.17 | 0.951 | -5.1% | -3.7% | 43.86 → 41.79 | 206.40 → 212.01 | +5.61 | 1.027 |
| 16 | 36.18 → 34.81 | -1.37 | 0.962 | -1.2% | -2.9% | 34.19 → 32.93 | 189.41 → 194.69 | +5.28 | 1.028 |
| 17 | 113.60 → 128.81 | +15.21 | 1.134 | -5.0% | +20.4% | 113.31 → 128.62 | 283.66 → 286.65 | +3.00 | 1.011 |
| 18 | 72.61 → 74.65 | +2.04 | 1.028 | +1.7% | +3.5% | 72.30 → 74.25 | 246.96 → 252.91 | +5.95 | 1.024 |
| 19 | 72.86 → 81.01 | +8.15 | 1.112 | +3.1% | +11.2% | 72.68 → 80.79 | 236.42 → 252.16 | +15.73 | 1.067 |
| 20 | 67.15 → 72.71 | +5.56 | 1.083 | +8.3% | +12.3% | 66.87 → 72.51 | 248.48 → 241.96 | -6.52 | 0.974 |
| 21 | 159.45 → 154.49 | -4.95 | 0.969 | -0.6% | -1.0% | 159.25 → 154.09 | 310.51 → 311.06 | +0.55 | 1.002 |
| 22 | 39.96 → 37.24 | -2.71 | 0.932 | -8.7% | -5.4% | 39.71 → 36.92 | 205.63 → 196.69 | -8.94 | 0.957 |

### Additional controls

The shared probe change can also affect buffered left joins and joins running without spill. We repeated Q9, Q13, Q20 and Q21 on CPU 8 with both limits. We also checked Q2, Q9, Q13, Q15, Q16, Q20 and Q21 with spill disabled on CPUs 11, 3, 7 and 9. We included queries from the corresponding matrix that were slower in both orders by at least 3 ms or 4% overall, plus any that were slower by at least 12 ms or 15% regardless of order. Selection used unrounded medians.

Each invocation measured four cold and four warm samples at SF 0.1. The default and no-spill runs used B1, A1, A2, B2 order and the bounded run used A1, B1, B2, A2.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 5 | 104.82 → 106.88 | +2.0% | +1.2% | +2.1% | 270.49 → 272.80 | 1.2% |
| spill | 9 | 580.70 → 209.51 | -63.9% | -64.3% | -63.1% | 772.56 → 359.73 | 1.2% |
| spill | 13 | 81.33 → 82.76 | +1.8% | +1.5% | +1.8% | 196.06 → 196.17 | 1.2% |
| spill | 20 | 188.88 → 103.16 | -45.4% | -45.4% | -45.3% | 363.80 → 277.29 | 1.2% |
| spill | 21 | 242.96 → 239.01 | -1.6% | +0.1% | -1.5% | 396.68 → 395.34 | 1.2% |
| bounded | 9 | 310.22 → 315.69 | +1.8% | +1.0% | +2.4% | 482.17 → 484.03 | 1.2% |
| bounded | 13 | 201.16 → 198.92 | -1.1% | -2.2% | +0.8% | 342.62 → 342.34 | 1.2% |
| bounded | 20 | 162.67 → 161.77 | -0.6% | -1.4% | +0.7% | 348.51 → 343.58 | 1.2% |
| bounded | 21 | 295.35 → 295.68 | +0.1% | +0.2% | +0.3% | 457.48 → 459.88 | 1.2% |
| parallel | 1 | 84.69 → 80.30 | -5.2% | -8.2% | -3.8% | 240.64 → 232.04 | 10.6% |
| parallel | 2 | 25.96 → 28.30 | +9.0% | +9.2% | +7.7% | 189.52 → 184.51 | 10.6% |
| parallel | 5 | 62.21 → 65.63 | +5.5% | -3.8% | +11.0% | 236.15 → 240.65 | 10.6% |
| parallel | 9 | 130.45 → 122.26 | -6.3% | -9.1% | -4.1% | 291.70 → 280.80 | 10.6% |
| parallel | 11 | 33.06 → 32.92 | -0.4% | -2.2% | +0.3% | 198.14 → 199.41 | 10.6% |
| parallel | 13 | 69.42 → 70.61 | +1.7% | +0.8% | +3.3% | 196.43 → 194.70 | 10.6% |
| parallel | 15 | 45.03 → 41.63 | -7.5% | -9.8% | +2.9% | 215.86 → 212.82 | 10.6% |
| parallel | 16 | 35.55 → 35.45 | -0.3% | -0.2% | -0.6% | 189.22 → 192.61 | 10.6% |
| parallel | 17 | 121.06 → 122.42 | +1.1% | +10.4% | -1.6% | 284.88 → 282.04 | 10.6% |
| parallel | 19 | 72.03 → 82.37 | +14.4% | +16.8% | +8.0% | 250.81 → 250.21 | 10.6% |
| parallel | 20 | 70.76 → 70.24 | -0.7% | +1.7% | -2.1% | 248.36 → 246.24 | 10.6% |
| parallel | 21 | 161.40 → 144.71 | -10.3% | -10.0% | -8.0% | 301.20 → 305.52 | 10.6% |

The one-worker repeat at default limits kept the gains for Q9 and Q20. Q5 and Q13 both slowed by about 2%. At the tighter limits Q9 took 1.8% longer and both pairs were slower. The bounded Q20 result was mixed. The data support the gain for builds that fit. The small Q9 slowdown under forced spill remains open.

In the four-worker no-spill control Q1 and Q9 improved in both orders, reversing the increases in the matrix. Q20 was mixed. Q2, Q13 and Q19 were slower in both orders. Q19 also slowed in the matrix. Its profiles used a filtered join and spent most of their time in scans. Neither the new build path nor its probe handled Q19. The busiest sibling in that repeat was active 10.6% of the time.

### Third set of cores

We repeated the slower no-spill queries on CPUs 18, 21, 25 and 27 and checked Q1, Q13, Q15, Q18 and Q19 with spill enabled. The two runs used SF 0.1 and five samples of each action per invocation. The no-spill order was A1, B1, B2, A2. The default spill order was B1, A1, A2, B2.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| parallel | 2 | 27.52 → 27.04 | -1.7% | -1.9% | -3.0% | 190.66 → 191.42 | 5.2% |
| parallel | 13 | 66.15 → 68.30 | +3.2% | +2.3% | -7.5% | 194.51 → 192.00 | 5.2% |
| parallel | 19 | 70.46 → 82.47 | +17.0% | +3.4% | +19.0% | 244.43 → 240.25 | 5.2% |
| parallel-spill | 1 | 389.91 → 394.33 | +1.1% | -3.3% | +3.0% | 386.69 → 387.81 | 3.8% |
| parallel-spill | 13 | 80.48 → 79.90 | -0.7% | -1.1% | +0.9% | 202.37 → 209.75 | 3.8% |
| parallel-spill | 15 | 46.55 → 46.91 | +0.8% | -1.9% | +8.6% | 212.46 → 214.12 | 3.8% |
| parallel-spill | 18 | 186.18 → 189.73 | +1.9% | +2.6% | +1.2% | 349.71 → 350.26 | 3.8% |
| parallel-spill | 19 | 77.73 → 82.70 | +6.4% | +6.6% | +8.9% | 248.20 → 257.20 | 3.8% |

Q2 now improved in both orders without spill. Q13 was mixed in both configurations. The earlier Q1 increases with spill enabled narrowed to 1.1% with the orders disagreeing. The parallel Q15 comparisons remain variable. Q18 took 1.9% longer in this run and both orders agreed.

Q19 took 17.0% longer without spill and 6.4% longer with spill enabled. Both orders agreed in both configurations. This result warrants follow-up even though the query does not use the new join path.

### Isolating Q19

Q19 was slower in both orders on all three sets of cores without spill. We ran it alone with eight cold and eight warm samples per invocation on the last set. Four workers ran B1, A1, A2, B2. One worker on CPU 18 ran A1, B1, B2, A2. We then repeated the four-worker comparison with the candidate on both sides, alternating the labels A1, B1, B2, A2. This last run estimates the spread possible without a code change.

| Comparison | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Four workers | 84.03 → 84.41 | +0.5% | -6.5% | +6.1% | 247.48 → 252.96 | 4.6% |
| One worker | 82.02 → 81.76 | -0.3% | -0.0% | -0.9% | 239.55 → 238.45 | 3.6% |
| Four workers, B on both sides | 78.97 → 87.08 | +10.3% | +7.6% | +12.5% | 243.14 → 249.78 | 7.5% |

The isolated four-worker comparison showed a 0.5% increase and the orders disagreed. With one worker the median fell 0.3%. All twelve profiles processed 41,136 rows in the pre-join filter, rejected 28,459 and peaked at 24,208 tracked bytes. The larger scan took 57.3 to 80.0 ms in the first four profiles. Filtered join time ranged from 3.49 to 4.07 ms.

The same candidate wheel on both sides produced a 10.3% difference in the four-worker control. This shows how much the parallel timing can move without a code change. It does not explain the three earlier increases. Retain Q19 as a scan and scheduling regression check along with Q1 and Q18.

## Verification

The [native tests](../../tests/QEngine.Tests/BufferedInnerJoinTests.cs) exercise a single-use source, build and probe cancellation, the state cap, spill refusal and oversized probe rows. The [installed Python tests](../../tests/joins/test_buffered_inner_join.py) cover null keys, signed extrema, duplicate matches, nullable Date32 and Decimal128 payloads, both physical orientations and early close. They also check the batch probe and Arrow spill switches, the planner’s build counts, and fallback when the final page is too short to justify retaining its buffers.

Both installed Release wheels passed DuckDB answer checks in both execution orders. Comparisons checked the inputs, answers and release of tracked state. The Release build passed all 2,968 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,084 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. On CPython 3.10.20 with PyArrow 18.0.0 a minimal install passed A → B → A and rejected a check for the wrong host after rollback.

All data tests used generated data or local fixtures, loopback-only isolation and a resource supervisor with floors of 16 GiB available RAM and 20 GiB free disk. The table gives sampled extremes for the benchmark processes.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Default | 562.6 | 102.0 | 442.2 |
| Bounded | 562.6 | 102.3 | 442.1 |
| Larger | 641.7 | 102.8 | 441.9 |
| Four workers | 590.7 | 102.6 | 441.9 |
| Earlier base | 564.1 | 102.9 | 442.0 |
| Earlier bounded | 562.6 | 103.1 | 441.9 |
| spill | 591.2 | 102.0 | 442.1 |
| bounded | 602.5 | 102.7 | 442.1 |
| parallel-spill | 608.1 | 102.6 | 442.1 |
| parallel | 596.6 | 102.8 | 442.1 |
| Repeat spill | 564.0 | 103.0 | 441.9 |
| Repeat bounded | 562.7 | 103.0 | 441.9 |
| Repeat parallel | 564.1 | 102.6 | 441.9 |
| Third parallel | 566.3 | 102.9 | 441.9 |
| Third parallel-spill | 566.7 | 103.0 | 441.9 |
| Q19 Four workers | 566.0 | 102.9 | 441.9 |
| Q19 One worker | 562.7 | 102.9 | 441.9 |
| Q19 Four workers, B on both sides | 566.3 | 102.9 | 441.9 |

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. All three development wheels carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| Earlier A | `e9e9adcfba9aa67f5bc0d07c6a079cc527c70205` | `b612c894abc5e6343884569b06faa413405f9fe5484f416646ff8736f5ec67cf` |
| A | `2f82cb535da743e0da1d943e4a68a5e82c0aeb86` | `4d0382df31f66f8a5d743f4a61995cd6d767c5160c8a0f4b3329be95dbb8d6a8` |
| B | `d351eefc11617de6d53822be175c76201c70a095` | `264d15f682fbfc2c32e571724909a7f78e5b19c1a34cf74994e55c0dfad66639` |

Set `EARLIER`, `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(10 6 0 1)

supervise_inner_joins() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

compare_inner_joins() {
  local name=$1 order=$2 affinity=$3 width=$4 queries=$5 scale=$6 runs=$7 id py pair
  shift 7
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_inner_joins "$name-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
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

compare_inner_joins default 'a1 b1 b2 a2' 14 1 9,13,20 0.1 4
compare_inner_joins bounded 'b1 a1 a2 b2' 14 1 9,13,20 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
for mode in spill bounded parallel-spill parallel; do
  supervise_inner_joins "matrix-$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
A="$EARLIER" compare_inner_joins earlier 'b1 a1 a2 b2' 2 1 9,13,20,21 0.1 4
A="$EARLIER" compare_inner_joins earlier-bounded 'a1 b1 b2 a2' 2 1 9,13,20,21 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
compare_inner_joins larger 'b1 a1 a2 b2' 11 1 9,20 0.25 3
compare_inner_joins four 'a1 b1 b2 a2' 11,3,7,9 4 1,4,9,13,15,16,18,20,21,22 0.1 4
compare_inner_joins repeat-default 'b1 a1 a2 b2' 8 1 5,9,13,20,21 0.1 4
compare_inner_joins repeat-bounded 'a1 b1 b2 a2' 8 1 9,13,20,21 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
compare_inner_joins repeat-control 'b1 a1 a2 b2' 11,3,7,9 4 1,2,5,9,11,13,15,16,17,19,20,21 0.1 4 --no-spill
compare_inner_joins third-control 'a1 b1 b2 a2' 18,21,25,27 4 2,13,19 0.1 5 --no-spill
compare_inner_joins third-spill 'b1 a1 a2 b2' 18,21,25,27 4 1,13,15,18,19 0.1 5
compare_inner_joins q19-four 'b1 a1 a2 b2' 18,21,25,27 4 19 0.1 8 --no-spill
compare_inner_joins q19-one 'a1 b1 b2 a2' 18 1 19 0.1 8 --no-spill
A="$B" compare_inner_joins q19-same 'a1 b1 b2 a2' 18,21,25,27 4 19 0.1 8 --no-spill
```
