# Typed pages for partial aggregation

**Warm Q18 fell from 190.42 to 155.01 ms (−18.6%) on one worker at SF 0.1 with default spill limits.** Both orders improved. Managed allocations fell from 58.87 to 36.33 MB. The peak tracked charge stayed at 25.20 MiB.

## Where the work goes

Q18 combines adjacent integer order keys and decimal quantities before applying a quantity threshold. Q13 combines counts for customers. The [ordered partial reducer](../../docs/adaptive-aggregation.md#combining-runs-before-sort) can feed either aggregate with a smaller set of rows. The [earlier study](partial-replay.md) measured how verifying those rows in order can avoid sorting them again.

The [partial page builder](../../src/QEngine/Operators/Aggregates/PartialAggregate.cs) holds nullable integer keys and a contiguous array of accumulators. Every page reuses those slots. A partial still spans at most 65,536 input rows and may cross input batches. The builder writes counts and exact decimal sums directly to Arrow and keeps the same capacity and memory allowance. The order check, stable sort fallback and output precision checks are unchanged.

## Focused comparisons

A is the [adaptive decimal build](adaptive-decimal-inputs.md). B adds typed partial pages. Both used installed Release wheels, generated Parquet data and both comparison orders. The default run used CPU 27 in A1, B1, B2, A2 order. The bounded run on the same core reversed the orders. Both used SF 0.1 with four cold and four warm samples per query per invocation. The larger comparison used the default limits, CPU 18, SF 0.25 and three samples of each action in B1, A1, A2, B2 order. All three allowed spill. The [mode guide](README.md#inner-joins-and-analytical-queries) gives the limits.

CPU selection used six three-second samples of both logical siblings per core, ranking cores by their average load plus half their busiest interval. Times in milliseconds include consuming Python results. Medians pool both invocations of each build. Pair columns show the warm change within each order. Sibling activity is the maximum across each set. The [timing guide](tpch.md#timing-and-evidence) describes the separate profiling and answer checks.

| Comparison | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 0.1 | 1 | 177.27 → 173.02 | -2.4% | -2.8% | -1.6% | 338.61 → 338.86 | 2.9% |
| Default | 0.1 | 9 | 213.98 → 215.88 | +0.9% | +0.3% | +1.6% | 371.23 → 378.06 | 2.9% |
| Default | 0.1 | 13 | 83.88 → 81.00 | -3.4% | -1.1% | -6.6% | 202.63 → 199.83 | 2.9% |
| Default | 0.1 | 18 | 190.42 → 155.01 | -18.6% | -15.2% | -21.3% | 370.34 → 333.77 | 2.9% |
| Default | 0.1 | 21 | 248.71 → 250.78 | +0.8% | +3.0% | -1.7% | 410.65 → 415.46 | 2.9% |
| Bounded | 0.1 | 1 | 175.33 → 171.75 | -2.0% | +0.6% | -5.7% | 347.39 → 344.24 | 4.8% |
| Bounded | 0.1 | 9 | 325.30 → 322.68 | -0.8% | +0.6% | -0.8% | 501.14 → 515.42 | 4.8% |
| Bounded | 0.1 | 13 | 204.41 → 204.42 | +0.0% | -2.9% | +2.2% | 345.99 → 346.98 | 4.8% |
| Bounded | 0.1 | 18 | 203.39 → 171.24 | -15.8% | -17.7% | -14.6% | 375.75 → 348.09 | 4.8% |
| Bounded | 0.1 | 21 | 297.43 → 302.29 | +1.6% | +0.6% | -4.5% | 471.98 → 472.89 | 4.8% |
| Larger | 0.25 | 13 | 915.05 → 935.67 | +2.3% | +3.0% | +1.6% | 1,093.45 → 1,072.61 | 4.6% |
| Larger | 0.25 | 18 | 474.23 → 398.64 | -15.9% | -15.7% | -16.2% | 650.00 → 574.06 | 4.6% |

At the default limits Q18 took 35.41 ms less time warm and 36.57 ms less cold. Q13 took 3.4% less time warm and both orders improved. Q9 took 0.9% longer overall and both orders were slower. Q21 was 0.8% slower with mixed directions. Neither Q9 nor Q21 formed partial groups in these runs.

With the tighter limits Q18 fell from 203.39 to 171.24 ms warm (−15.8%). Both orders improved. Q13 differed by just 0.01 ms overall and the two orders disagreed. Q21 was 1.6% slower overall, also with mixed directions.

At SF 0.25 Q18 fell from 474.23 to 398.64 ms (−15.9%). Both orders improved. Q13 was 2.3% slower warm in this comparison, with both orders slower. Its cold median fell by 20.84 ms. We repeated both queries on a different core below.

## Partial rows and costs

The first two counts show rows entering and leaving the combiner. Ordered counts the rows in the verified prefix. Final counts partials that could be used as complete groups. Fallbacks count returns to sorting after a decrease. A single value means every profile agreed. The slash separates invocations 1 and 2 if they differed within a build.

| Comparison | Q | Input | Output | Ordered | Final | Fallbacks | Spill runs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 13 | 111,365 | 10,904 | 10,904 | 10,904 | 0 | 0 |
| Default | 18 | 584,179 | 145,904 | 145,904 | 145,904 | 0 | 0 |
| Bounded | 13 | 132,479 | 12,952 | 0 | 0 | 1 | 16 |
| Bounded | 18 | 592,388 | 147,952 | 147,952 | 147,952 | 0 | 1 |
| Larger | 13 | 341,263 | 33,404 | 0 | 0 | 1 | 16 |
| Larger | 18 | 1,483,186 | 370,904 | 370,904 | 370,904 | 0 | 0 |
| spill | 13 | 111,365 | 10,904 | 10,904 | 10,904 | 0 | 0 |
| spill | 18 | 584,179 | 145,904 | 145,904 | 145,904 | 0 | 0 |
| bounded | 13 | 132,479 | 12,952 | 0 | 0 | 1 | 16 |
| bounded | 18 | 592,388 | 147,952 | 147,952 | 147,952 | 0 | 1 |
| parallel-spill | 13 | 111,365 | 10,904 | 10,904 | 10,904 | 0 | 0 |
| parallel-spill | 18 | 584,179 | 145,904 | 145,904 | 145,904 | 0 | 0 |
| parallel | 13 | 0 | 0 | 0 | 0 | 0 | 0 |
| parallel | 18 | 0 | 0 | 0 | 0 | 0 | 0 |
| Repeat spill | 13 | 111,365 | 10,904 | 10,904 | 10,904 | 0 | 0 |
| Repeat spill | 18 | 584,179 | 145,904 | 145,904 | 145,904 | 0 | 0 |
| Repeat bounded | 13 | 132,479 | 12,952 | 0 | 0 | 1 | 16 |
| Repeat bounded | 18 | 592,388 | 147,952 | 147,952 | 147,952 | 0 | 1 |
| Repeat parallel-spill | 13 | 111,365 | 10,904 | 10,904 | 10,904 | 0 | 0 |
| Repeat parallel-spill | 18 | 584,179 | 145,904 | 145,904 | 145,904 | 0 | 0 |
| Repeat parallel | 13 | 0 | 0 | 0 | 0 | 0 | 0 |
| Repeat parallel | 18 | 0 | 0 | 0 | 0 | 0 | 0 |
| Four with spill | 18 | 584,179 | 145,904 | 145,904 | 145,904 | 0 | 0 |
| Four without spill | 18 | 0 | 0 | 0 | 0 | 0 | 0 |
| Scale repeat | 13 | 341,263 | 33,404 | 0 | 0 | 1 | 16 |
| Scale repeat | 18 | 1,483,186 | 370,904 | 370,904 | 370,904 | 0 | 0 |

Times sum exclusive work in the scan pipeline and aggregate stages for each profile. These costs use medians over two profiles per build. Allocations are cumulative. Peak working set includes runtime and library memory.

| Comparison | Q | Scan ms | Aggregate ms | Allocated MB | Tracked peak MiB | Worker peak MiB | Written MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 13 | 29.35 → 29.83 | 10.43 → 8.56 | 18.74 → 17.24 | 13.57 → 13.57 | 127.60 → 126.64 | 0.00 → 0.00 |
| Default | 18 | 124.56 → 101.52 | 0.11 → 0.11 | 58.87 → 36.33 | 25.20 → 25.20 | 171.37 → 153.73 | 0.00 → 0.00 |
| Bounded | 13 | 26.37 → 28.98 | 34.29 → 31.84 | 61.21 → 59.43 | 9.71 → 9.71 | 125.73 → 127.90 | 2.52 → 2.52 |
| Bounded | 18 | 154.87 → 120.67 | 0.12 → 0.14 | 44.74 → 21.87 | 7.87 → 7.87 | 129.26 → 118.25 | 3.66 → 3.66 |
| Larger | 13 | 82.00 → 68.75 | 142.06 → 95.22 | 189.70 → 185.10 | 52.20 → 52.20 | 198.69 → 199.89 | 6.29 → 6.29 |
| Larger | 18 | 341.09 → 258.06 | 0.22 → 0.21 | 132.29 → 74.95 | 46.36 → 46.36 | 182.53 → 177.87 | 0.00 → 0.00 |
| spill | 13 | 32.12 → 29.83 | 11.44 → 8.73 | 18.79 → 17.24 | 13.57 → 13.57 | 128.14 → 125.47 | 0.00 → 0.00 |
| spill | 18 | 125.39 → 95.55 | 0.12 → 0.11 | 58.88 → 36.33 | 25.20 → 25.20 | 164.38 → 141.35 | 0.00 → 0.00 |
| bounded | 13 | 27.57 → 28.70 | 34.66 → 31.39 | 61.21 → 59.43 | 9.71 → 9.71 | 121.88 → 129.99 | 2.52 → 2.52 |
| bounded | 18 | 153.71 → 114.19 | 0.12 → 0.11 | 44.74 → 21.86 | 7.87 → 7.87 | 135.85 → 116.37 | 3.66 → 3.66 |
| parallel-spill | 13 | 27.96 → 29.08 | 10.17 → 8.58 | 18.53 → 17.07 | 16.30 → 16.30 | 180.35 → 192.65 | 0.00 → 0.00 |
| parallel-spill | 18 | 175.14 → 98.91 | 0.13 → 0.48 | 58.99 → 36.41 | 25.20 → 25.20 | 226.03 → 205.67 | 0.00 → 0.00 |
| parallel | 13 | 25.83 → 24.01 | 11.83 → 15.59 | 19.39 → 19.41 | 13.28 → 13.28 | 176.05 → 178.00 | 0.00 → 0.00 |
| parallel | 18 | 45.39 → 47.04 | 0.11 → 0.10 | 30.88 → 30.88 | 53.33 → 53.33 | 210.07 → 221.66 | 0.00 → 0.00 |
| Repeat spill | 13 | 29.28 → 29.06 | 10.29 → 8.33 | 18.76 → 17.24 | 13.57 → 13.57 | 126.75 → 131.72 | 0.00 → 0.00 |
| Repeat spill | 18 | 120.29 → 97.88 | 0.11 → 0.11 | 58.88 → 36.32 | 25.20 → 25.20 | 161.52 → 160.12 | 0.00 → 0.00 |
| Repeat bounded | 13 | 26.51 → 28.38 | 33.73 → 31.40 | 61.21 → 59.43 | 9.71 → 9.71 | 132.01 → 121.82 | 2.52 → 2.52 |
| Repeat bounded | 18 | 141.29 → 115.99 | 0.12 → 0.11 | 44.74 → 21.87 | 7.87 → 7.87 | 128.38 → 124.72 | 3.66 → 3.66 |
| Repeat parallel-spill | 13 | 32.04 → 30.93 | 9.00 → 8.32 | 18.55 → 17.04 | 16.30 → 16.30 | 185.48 → 183.20 | 0.00 → 0.00 |
| Repeat parallel-spill | 18 | 153.90 → 108.61 | 0.12 → 0.18 | 58.98 → 36.43 | 25.20 → 25.20 | 217.97 → 205.12 | 0.00 → 0.00 |
| Repeat parallel | 13 | 26.66 → 20.45 | 14.25 → 10.61 | 19.38 → 19.41 | 13.28 → 13.28 | 181.79 → 189.87 | 0.00 → 0.00 |
| Repeat parallel | 18 | 45.09 → 50.89 | 0.11 → 0.12 | 30.32 → 30.88 | 53.33 → 53.33 | 215.36 → 218.68 | 0.00 → 0.00 |
| Four with spill | 18 | 186.53 → 112.54 | 0.15 → 1.10 | 58.99 → 36.43 | 25.20 → 25.20 | 224.99 → 201.52 | 0.00 → 0.00 |
| Four without spill | 18 | 48.33 → 45.53 | 0.14 → 0.13 | 30.87 → 30.90 | 53.33 → 53.33 | 221.03 → 209.88 | 0.00 → 0.00 |
| Scale repeat | 13 | 76.34 → 72.97 | 106.32 → 94.14 | 189.70 → 185.09 | 52.20 → 52.20 | 205.73 → 203.80 | 6.29 → 6.29 |
| Scale repeat | 18 | 333.57 → 271.46 | 0.23 → 0.27 | 132.29 → 74.95 | 46.36 → 46.36 | 169.44 → 157.31 | 0.00 → 0.00 |

At the default limits the Q18 combiner reduced 584,179 input rows to 145,904 partials on both builds. Every partial was already a complete group. The scan pipeline, including partial aggregation, fell from 124.56 to 101.52 ms. The worker allocated 22.54 MB less and its peak working set fell by 17.64 MiB. The change reduced the number of temporary objects while retaining the conservative memory charge for a full page.

For Q13 both builds produced 10,904 partials from 111,365 input rows. The aggregate stage fell from 10.43 to 8.56 ms. Allocations fell by 1.50 MB.

With the smaller state allowance Q18 still formed 147,952 complete partial groups, writing one ordered run of 3,662,024 bytes in all four profiles. Allocations fell from 44.74 to 21.87 MB while peak tracked state stayed at 7.87 MiB. Q13 fell back to sorting once per profile and wrote 16 runs totalling 2,524,832 bytes on each build. Its allocation savings did not translate into a consistent latency change at this limit.

At SF 0.25 Q18 produced 370,904 final groups. Allocations fell by 57.34 MB and tracked state peaked at 46.36 MiB for each build. Q13 returned to sorting on both builds, with 16 runs and 6.29 MB written. It allocated 4.60 MB less but still took longer in the first warm comparison.

### Reference time

These warm medians for Q13 and Q18 use the same B1 and B2 invocations. The DuckDB reference runs first, in process with a 512 MB limit. The worker uses Spark SQL, a separate .NET process and a retained-state limit. Both consume Python results. Query formulations, process boundaries and budgets differ.

| Comparison | Q | QEngine B ms | DuckDB ms | B / DuckDB |
| --- | ---: | ---: | ---: | ---: |
| Default | 13 | 81.00 | 29.82 | 2.72× |
| Default | 18 | 155.01 | 32.02 | 4.84× |
| Bounded | 13 | 204.42 | 29.92 | 6.83× |
| Bounded | 18 | 171.24 | 33.38 | 5.13× |
| Larger | 13 | 935.67 | 69.97 | 13.37× |
| Larger | 18 | 398.64 | 78.52 | 5.08× |
| spill | 13 | 82.68 | 29.58 | 2.79× |
| spill | 18 | 148.53 | 31.04 | 4.79× |
| bounded | 13 | 199.83 | 29.30 | 6.82× |
| bounded | 18 | 163.87 | 30.51 | 5.37× |
| parallel-spill | 13 | 81.18 | 22.30 | 3.64× |
| parallel-spill | 18 | 145.46 | 19.19 | 7.58× |
| parallel | 13 | 79.53 | 15.74 | 5.05× |
| parallel | 18 | 79.74 | 21.21 | 3.76× |
| Repeat spill | 13 | 80.96 | 29.27 | 2.77× |
| Repeat spill | 18 | 149.90 | 30.42 | 4.93× |
| Repeat bounded | 13 | 200.21 | 29.30 | 6.83× |
| Repeat bounded | 18 | 164.95 | 30.04 | 5.49× |
| Repeat parallel-spill | 13 | 74.98 | 18.64 | 4.02× |
| Repeat parallel-spill | 18 | 151.13 | 23.00 | 6.57× |
| Repeat parallel | 13 | 74.18 | 19.93 | 3.72× |
| Repeat parallel | 18 | 78.32 | 22.86 | 3.43× |
| Four with spill | 18 | 153.03 | 23.12 | 6.62× |
| Four without spill | 18 | 76.96 | 22.70 | 3.39× |
| Scale repeat | 13 | 985.26 | 74.35 | 13.25× |
| Scale repeat | 18 | 465.52 | 82.12 | 5.67× |

## All 22 queries

Each mode ran A1, B1, B2, A2 with two cold and two warm samples per query per invocation. Each total sums per-query medians in milliseconds over four samples per wheel. All modes used SF 0.1. The one-worker modes used CPU 25 and the four-worker modes used CPUs 25, 22, 19 and 30. The [mode guide](README.md#inner-joins-and-analytical-queries) lists the configured limits. The parallel control disabled spill.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 2,421.49 → 2,293.07 | -5.3% | 6,223.15 → 5,920.25 | -4.9% | 15, 22 |
| bounded | 2,753.12 → 2,676.30 | -2.8% | 6,472.73 → 6,290.31 | -2.8% | 2, 3, 4 |
| parallel-spill | 2,484.73 → 2,536.07 | +2.1% | 6,133.26 → 6,143.33 | +0.2% | 9, 10, 14, 16, 17, 21 |
| parallel | 1,686.14 → 1,673.17 | -0.8% | 5,444.65 → 5,455.29 | +0.2% | 3, 10, 12 |

Q18 was faster in both orders in all three spill modes. Its warm median fell by 22.4% with one worker, 19.9% under the smaller limits and 23.9% with four workers. Q13 and Q18 were the only queries that used partial pages. Their combined allocation savings account for nearly all of the 24 to 25 MB reduction in each spill mode. The control without spill skipped this code, with Q18 up 1.6% and the 22-query total down 0.8%.

The four-worker spill total was **2.1% slower**. Q21 rose 43.43 ms (+16.0%) and Q9 rose 16.45 ms (+6.1%). Both orders were slower on these two queries even though both cold medians fell. Shared-host timing can vary on unaffected queries. The repeats below check these changes on different cores.

The allocation, GC pause and spill write columns sum per-query medians. Peak columns show the maximum over the two sets of 22 profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 538.8 → 514.8 | 259.3 → 247.9 | 69.0 → 69.0 | 0.0 → 0.0 | 0.0 → 0.0 | 191.6 → 194.3 |
| bounded | 597.4 → 572.6 | 285.3 → 262.7 | 19.0 → 19.0 | 33.7 → 33.7 | 7.7 → 7.4 | 177.2 → 183.6 |
| parallel-spill | 539.7 → 515.7 | 293.8 → 298.7 | 69.0 → 69.0 | 0.0 → 0.0 | 0.0 → 0.0 | 242.1 → 233.7 |
| parallel | 345.4 → 345.9 | 203.9 → 215.9 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 224.1 → 232.9 |

### Spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 174.80 → 173.73 | -1.07 | 0.994 | -2.0% | -0.3% | 174.22 → 173.19 | 360.97 → 336.45 | -24.52 | 0.932 |
| 2 | 69.18 → 68.76 | -0.42 | 0.994 | -3.1% | +1.3% | 68.56 → 68.21 | 241.43 → 230.22 | -11.21 | 0.954 |
| 3 | 96.36 → 93.64 | -2.72 | 0.972 | -3.7% | -4.0% | 95.85 → 93.14 | 279.65 → 264.29 | -15.36 | 0.945 |
| 4 | 45.19 → 44.12 | -1.06 | 0.976 | -2.3% | -2.8% | 44.78 → 43.74 | 200.64 → 200.20 | -0.44 | 0.998 |
| 5 | 114.64 → 104.22 | -10.41 | 0.909 | -12.0% | -2.1% | 114.18 → 103.81 | 295.05 → 278.18 | -16.87 | 0.943 |
| 6 | 36.66 → 35.15 | -1.51 | 0.959 | -10.0% | -1.8% | 36.25 → 34.78 | 191.34 → 177.94 | -13.40 | 0.930 |
| 7 | 94.40 → 86.90 | -7.50 | 0.921 | -8.9% | -6.6% | 93.91 → 86.30 | 281.50 → 268.89 | -12.61 | 0.955 |
| 8 | 99.32 → 91.99 | -7.33 | 0.926 | -8.7% | -7.8% | 98.85 → 91.56 | 285.62 → 274.20 | -11.42 | 0.960 |
| 9 | 223.12 → 213.79 | -9.33 | 0.958 | -5.8% | -1.7% | 222.37 → 213.10 | 394.01 → 364.70 | -29.31 | 0.926 |
| 10 | 211.55 → 195.64 | -15.92 | 0.925 | -3.5% | -11.0% | 210.99 → 195.14 | 411.20 → 375.59 | -35.61 | 0.913 |
| 11 | 42.46 → 39.21 | -3.24 | 0.924 | +6.1% | -22.1% | 39.05 → 36.00 | 219.19 → 207.29 | -11.90 | 0.946 |
| 12 | 63.90 → 63.64 | -0.26 | 0.996 | -3.4% | +6.0% | 63.49 → 63.24 | 232.61 → 224.63 | -7.97 | 0.966 |
| 13 | 88.25 → 82.68 | -5.57 | 0.937 | -9.7% | -6.1% | 87.79 → 82.21 | 210.57 → 197.45 | -13.12 | 0.938 |
| 14 | 87.77 → 80.87 | -6.90 | 0.921 | -9.2% | -7.8% | 87.32 → 80.47 | 256.18 → 238.03 | -18.15 | 0.929 |
| 15 | 50.85 → 51.69 | +0.84 | 1.016 | +3.4% | +0.2% | 50.40 → 51.23 | 224.00 → 222.59 | -1.41 | 0.994 |
| 16 | 75.26 → 82.41 | +7.14 | 1.095 | +36.9% | -3.5% | 73.13 → 80.16 | 235.67 → 251.54 | +15.87 | 1.067 |
| 17 | 167.25 → 162.62 | -4.63 | 0.972 | +0.3% | -8.6% | 166.78 → 162.19 | 342.29 → 327.43 | -14.87 | 0.957 |
| 18 | 191.51 → 148.53 | -42.97 | 0.776 | -23.1% | -23.0% | 190.62 → 148.04 | 367.43 → 331.77 | -35.66 | 0.903 |
| 19 | 85.27 → 83.50 | -1.77 | 0.979 | -3.5% | -1.5% | 84.84 → 83.06 | 261.49 → 246.29 | -15.20 | 0.942 |
| 20 | 107.46 → 104.56 | -2.90 | 0.973 | -7.6% | +1.5% | 107.05 → 104.11 | 298.11 → 284.12 | -13.99 | 0.953 |
| 21 | 252.12 → 241.13 | -10.99 | 0.956 | -1.5% | -3.6% | 251.67 → 240.56 | 420.44 → 415.48 | -4.96 | 0.988 |
| 22 | 44.16 → 44.29 | +0.13 | 1.003 | +8.1% | +0.3% | 43.70 → 43.82 | 213.76 → 202.97 | -10.79 | 0.950 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 175.18 → 168.77 | -6.41 | 0.963 | -3.3% | -3.0% | 174.46 → 168.14 | 342.29 → 332.55 | -9.74 | 0.972 |
| 2 | 64.68 → 65.70 | +1.02 | 1.016 | +1.2% | +1.6% | 64.14 → 65.15 | 237.14 → 242.07 | +4.92 | 1.021 |
| 3 | 93.21 → 99.50 | +6.28 | 1.067 | +4.5% | +7.0% | 91.96 → 99.00 | 265.55 → 272.50 | +6.95 | 1.026 |
| 4 | 97.16 → 100.64 | +3.48 | 1.036 | +3.6% | +3.6% | 96.80 → 100.29 | 256.18 → 258.43 | +2.24 | 1.009 |
| 5 | 106.37 → 105.07 | -1.30 | 0.988 | +1.6% | -1.4% | 105.95 → 104.64 | 278.88 → 280.16 | +1.28 | 1.005 |
| 6 | 35.32 → 35.40 | +0.08 | 1.002 | +3.8% | -3.2% | 34.94 → 34.95 | 179.70 → 181.97 | +2.27 | 1.013 |
| 7 | 86.74 → 87.09 | +0.35 | 1.004 | -0.0% | +0.4% | 86.29 → 86.67 | 262.96 → 263.88 | +0.92 | 1.004 |
| 8 | 95.02 → 89.66 | -5.36 | 0.944 | -3.8% | -4.1% | 94.61 → 89.25 | 275.45 → 271.43 | -4.02 | 0.985 |
| 9 | 307.60 → 313.30 | +5.70 | 1.019 | -0.2% | +2.2% | 306.93 → 312.66 | 483.38 → 481.17 | -2.21 | 0.995 |
| 10 | 213.21 → 211.29 | -1.92 | 0.991 | -51.3% | +0.3% | 212.69 → 210.78 | 396.66 → 381.44 | -15.22 | 0.962 |
| 11 | 44.15 → 40.36 | -3.79 | 0.914 | -34.7% | +0.9% | 41.02 → 37.21 | 243.03 → 200.83 | -42.20 | 0.826 |
| 12 | 67.29 → 60.73 | -6.56 | 0.903 | -10.1% | -2.3% | 66.88 → 60.40 | 226.74 → 212.67 | -14.07 | 0.938 |
| 13 | 203.15 → 199.83 | -3.32 | 0.984 | -6.4% | +3.0% | 202.72 → 199.40 | 356.32 → 340.85 | -15.47 | 0.957 |
| 14 | 85.67 → 80.17 | -5.50 | 0.936 | -55.0% | -0.7% | 85.26 → 79.77 | 252.64 → 237.79 | -14.84 | 0.941 |
| 15 | 50.62 → 49.50 | -1.12 | 0.978 | -7.5% | +1.2% | 50.17 → 49.07 | 215.99 → 211.17 | -4.83 | 0.978 |
| 16 | 72.10 → 71.43 | -0.67 | 0.991 | -1.0% | -1.3% | 70.15 → 69.68 | 229.81 → 223.17 | -6.65 | 0.971 |
| 17 | 158.93 → 155.66 | -3.27 | 0.979 | -2.4% | -1.4% | 158.50 → 155.24 | 318.88 → 314.06 | -4.82 | 0.985 |
| 18 | 204.62 → 163.87 | -40.75 | 0.801 | -22.4% | -17.1% | 204.00 → 163.41 | 374.55 → 336.05 | -38.50 | 0.897 |
| 19 | 84.24 → 83.21 | -1.03 | 0.988 | -3.5% | +0.3% | 83.85 → 82.82 | 249.32 → 245.41 | -3.90 | 0.984 |
| 20 | 163.92 → 159.04 | -4.89 | 0.970 | -5.2% | -0.4% | 163.57 → 158.66 | 352.75 → 345.97 | -6.79 | 0.981 |
| 21 | 298.72 → 294.30 | -4.42 | 0.985 | -4.2% | +1.2% | 298.30 → 293.92 | 468.58 → 457.07 | -11.51 | 0.975 |
| 22 | 45.18 → 41.78 | -3.40 | 0.925 | -10.2% | -2.4% | 44.76 → 41.38 | 205.93 → 199.67 | -6.27 | 0.970 |

### Parallel-spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 162.00 → 155.89 | -6.11 | 0.962 | -3.8% | -6.5% | 161.44 → 155.19 | 327.42 → 325.46 | -1.95 | 0.994 |
| 2 | 73.28 → 73.39 | +0.11 | 1.002 | +0.9% | -1.9% | 72.65 → 72.66 | 237.33 → 242.25 | +4.92 | 1.021 |
| 3 | 101.70 → 97.90 | -3.80 | 0.963 | -4.4% | -18.7% | 101.05 → 97.41 | 289.08 → 290.34 | +1.26 | 1.004 |
| 4 | 54.32 → 48.55 | -5.77 | 0.894 | -13.2% | -13.9% | 53.94 → 48.15 | 219.09 → 212.98 | -6.11 | 0.972 |
| 5 | 104.77 → 100.71 | -4.06 | 0.961 | -0.4% | -8.4% | 104.24 → 100.30 | 290.21 → 301.20 | +10.99 | 1.038 |
| 6 | 45.55 → 42.94 | -2.61 | 0.943 | -1.0% | -8.6% | 45.01 → 42.45 | 197.20 → 199.57 | +2.38 | 1.012 |
| 7 | 94.42 → 92.33 | -2.09 | 0.978 | -3.8% | -2.2% | 93.80 → 91.79 | 288.32 → 285.64 | -2.68 | 0.991 |
| 8 | 97.43 → 106.28 | +8.85 | 1.091 | -7.3% | +35.3% | 97.04 → 105.86 | 295.60 → 302.43 | +6.83 | 1.023 |
| 9 | 268.67 → 285.12 | +16.45 | 1.061 | +17.4% | +0.5% | 267.74 → 284.20 | 368.11 → 365.78 | -2.33 | 0.994 |
| 10 | 186.56 → 214.40 | +27.85 | 1.149 | +11.9% | +12.5% | 185.83 → 213.73 | 370.51 → 368.27 | -2.23 | 0.994 |
| 11 | 43.69 → 43.48 | -0.21 | 0.995 | +2.5% | -3.5% | 40.29 → 40.16 | 210.07 → 212.06 | +1.99 | 1.009 |
| 12 | 71.73 → 71.89 | +0.16 | 1.002 | -12.4% | +9.9% | 71.35 → 71.39 | 227.05 → 232.81 | +5.75 | 1.025 |
| 13 | 82.04 → 81.18 | -0.86 | 0.989 | +0.0% | -1.6% | 81.61 → 80.17 | 215.28 → 210.39 | -4.90 | 0.977 |
| 14 | 80.90 → 82.89 | +1.98 | 1.025 | +6.2% | +1.3% | 80.39 → 82.39 | 241.85 → 249.43 | +7.58 | 1.031 |
| 15 | 54.84 → 55.55 | +0.71 | 1.013 | +18.0% | -8.1% | 54.41 → 55.09 | 222.35 → 239.63 | +17.28 | 1.078 |
| 16 | 76.20 → 80.60 | +4.40 | 1.058 | +4.2% | +4.4% | 73.96 → 78.25 | 231.55 → 231.27 | -0.29 | 0.999 |
| 17 | 178.76 → 194.50 | +15.74 | 1.088 | +2.8% | +8.8% | 178.26 → 193.90 | 349.53 → 355.24 | +5.71 | 1.016 |
| 18 | 191.18 → 145.46 | -45.72 | 0.761 | -26.8% | -19.1% | 190.57 → 144.85 | 359.08 → 330.72 | -28.36 | 0.921 |
| 19 | 91.12 → 93.29 | +2.16 | 1.024 | -2.9% | +2.0% | 90.70 → 92.55 | 268.27 → 268.75 | +0.48 | 1.002 |
| 20 | 107.67 → 108.06 | +0.39 | 1.004 | -4.0% | +3.1% | 107.18 → 107.36 | 301.09 → 307.50 | +6.42 | 1.021 |
| 21 | 271.26 → 314.69 | +43.43 | 1.160 | +16.9% | +9.5% | 270.57 → 314.11 | 411.92 → 399.20 | -12.72 | 0.969 |
| 22 | 46.63 → 46.98 | +0.35 | 1.008 | +13.4% | -1.1% | 46.03 → 46.34 | 212.36 → 212.40 | +0.05 | 1.000 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 106.46 → 93.90 | -12.56 | 0.882 | +2.4% | -18.1% | 106.00 → 93.29 | 243.11 → 250.89 | +7.78 | 1.032 |
| 2 | 28.66 → 28.21 | -0.45 | 0.984 | +2.1% | -6.2% | 27.96 → 27.62 | 204.28 → 202.10 | -2.18 | 0.989 |
| 3 | 67.87 → 72.70 | +4.82 | 1.071 | +1.1% | +7.3% | 67.31 → 72.27 | 250.95 → 257.73 | +6.77 | 1.027 |
| 4 | 38.75 → 34.00 | -4.75 | 0.877 | -8.0% | -18.3% | 38.43 → 33.71 | 209.47 → 191.14 | -18.32 | 0.913 |
| 5 | 68.77 → 75.08 | +6.31 | 1.092 | -0.9% | +37.0% | 68.49 → 74.86 | 259.92 → 266.56 | +6.64 | 1.026 |
| 6 | 47.57 → 46.58 | -1.00 | 0.979 | +0.6% | -2.0% | 47.20 → 46.26 | 204.00 → 197.26 | -6.73 | 0.967 |
| 7 | 80.53 → 72.81 | -7.71 | 0.904 | -12.2% | -6.0% | 80.18 → 72.49 | 259.03 → 255.19 | -3.84 | 0.985 |
| 8 | 83.90 → 79.73 | -4.17 | 0.950 | -4.2% | -2.7% | 83.45 → 79.41 | 266.43 → 272.29 | +5.86 | 1.022 |
| 9 | 138.47 → 129.90 | -8.57 | 0.938 | -5.3% | -5.8% | 138.03 → 129.13 | 303.88 → 303.27 | -0.61 | 0.998 |
| 10 | 115.80 → 125.95 | +10.15 | 1.088 | +1.8% | +13.3% | 115.28 → 125.60 | 307.28 → 299.07 | -8.21 | 0.973 |
| 11 | 36.00 → 34.01 | -1.98 | 0.945 | -2.1% | -6.8% | 33.08 → 30.02 | 208.66 → 213.24 | +4.59 | 1.022 |
| 12 | 69.03 → 77.52 | +8.50 | 1.123 | +6.8% | +12.1% | 68.68 → 76.76 | 242.94 → 257.21 | +14.27 | 1.059 |
| 13 | 78.43 → 79.53 | +1.09 | 1.014 | +11.6% | -8.9% | 78.04 → 79.13 | 205.97 → 212.48 | +6.51 | 1.032 |
| 14 | 49.73 → 49.14 | -0.59 | 0.988 | -9.9% | -0.8% | 49.37 → 48.77 | 218.63 → 212.99 | -5.64 | 0.974 |
| 15 | 47.22 → 47.88 | +0.66 | 1.014 | -0.8% | +1.5% | 46.85 → 47.55 | 225.83 → 224.54 | -1.29 | 0.994 |
| 16 | 37.06 → 34.69 | -2.37 | 0.936 | -5.5% | -8.8% | 35.43 → 33.26 | 204.82 → 199.59 | -5.23 | 0.974 |
| 17 | 127.35 → 127.15 | -0.20 | 0.998 | -12.5% | +4.0% | 126.99 → 126.89 | 312.06 → 305.24 | -6.83 | 0.978 |
| 18 | 78.46 → 79.74 | +1.29 | 1.016 | -1.7% | +2.5% | 78.08 → 79.29 | 264.39 → 263.31 | -1.09 | 0.996 |
| 19 | 94.46 → 92.37 | -2.09 | 0.978 | -1.4% | -3.2% | 94.17 → 92.05 | 267.65 → 263.72 | -3.92 | 0.985 |
| 20 | 85.16 → 77.90 | -7.26 | 0.915 | -13.2% | -5.8% | 84.83 → 77.57 | 259.94 → 266.63 | +6.69 | 1.026 |
| 21 | 165.22 → 174.14 | +8.93 | 1.054 | +7.3% | -1.8% | 164.62 → 173.72 | 318.97 → 328.73 | +9.76 | 1.031 |
| 22 | 41.23 → 40.22 | -1.01 | 0.975 | +1.0% | -7.4% | 40.99 → 39.91 | 206.44 → 212.11 | +5.67 | 1.027 |

### Repeated comparisons

The repeat used CPU 18 for one worker and CPUs 18, 20, 4 and 6 for four. Each invocation measured four cold and four warm actions per query at SF 0.1. Every mode ran B1, A1, A2, B2, reversing the orders used for the first set.

We repeated Q1, Q9, Q13, Q18 and Q21 in every mode, adding Q15 and Q19 on four workers. A query also joined the repeat if both pairs were slower and the pooled increase reached 3 ms or 4%, or if the pooled increase reached 12 ms or 15% regardless of order. Selection used unrounded medians.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 1 | 171.44 → 173.35 | +1.1% | -3.8% | +3.2% | 339.41 → 332.79 | 4.7% |
| spill | 9 | 209.54 → 210.19 | +0.3% | +0.8% | -2.4% | 362.21 → 361.95 | 4.7% |
| spill | 13 | 80.97 → 80.96 | -0.0% | -0.0% | -0.2% | 195.87 → 193.56 | 4.7% |
| spill | 18 | 185.90 → 149.90 | -19.4% | -21.3% | -17.7% | 354.95 → 321.99 | 4.7% |
| spill | 21 | 241.19 → 245.76 | +1.9% | +1.7% | +0.1% | 401.20 → 399.73 | 4.7% |
| bounded | 1 | 173.72 → 172.65 | -0.6% | -1.0% | -0.6% | 346.03 → 336.53 | 3.4% |
| bounded | 3 | 96.90 → 97.19 | +0.3% | +0.5% | -0.8% | 264.07 → 267.71 | 3.4% |
| bounded | 4 | 95.79 → 98.90 | +3.2% | +3.5% | +2.8% | 254.44 → 258.21 | 3.4% |
| bounded | 9 | 307.87 → 307.36 | -0.2% | -0.2% | +0.1% | 480.45 → 484.37 | 3.4% |
| bounded | 13 | 197.86 → 200.21 | +1.2% | +2.0% | +0.5% | 340.65 → 338.01 | 3.4% |
| bounded | 18 | 199.93 → 164.95 | -17.5% | -16.1% | -18.4% | 375.55 → 336.68 | 3.4% |
| bounded | 21 | 293.25 → 295.27 | +0.7% | +0.6% | +1.1% | 460.56 → 457.43 | 3.4% |
| parallel-spill | 1 | 150.95 → 151.34 | +0.3% | +1.3% | +3.6% | 315.88 → 314.00 | 45.8% |
| parallel-spill | 9 | 253.08 → 238.84 | -5.6% | -7.3% | -5.5% | 356.27 → 362.64 | 45.8% |
| parallel-spill | 10 | 179.79 → 192.67 | +7.2% | +4.5% | +2.5% | 370.78 → 382.75 | 45.8% |
| parallel-spill | 13 | 79.82 → 74.98 | -6.1% | -1.9% | -4.1% | 213.69 → 203.38 | 45.8% |
| parallel-spill | 15 | 51.18 → 52.72 | +3.0% | -2.5% | -0.2% | 232.42 → 236.24 | 45.8% |
| parallel-spill | 16 | 75.54 → 76.05 | +0.7% | -2.8% | +1.0% | 242.60 → 244.95 | 45.8% |
| parallel-spill | 17 | 195.36 → 167.64 | -14.2% | -29.1% | +2.2% | 358.40 → 354.90 | 45.8% |
| parallel-spill | 18 | 189.96 → 151.13 | -20.4% | -16.4% | -22.6% | 359.24 → 332.89 | 45.8% |
| parallel-spill | 19 | 81.29 → 87.90 | +8.1% | +8.1% | +7.6% | 261.08 → 279.30 | 45.8% |
| parallel-spill | 21 | 266.11 → 271.64 | +2.1% | +0.1% | +2.6% | 404.79 → 429.87 | 45.8% |
| parallel | 1 | 88.89 → 100.33 | +12.9% | +10.0% | +15.3% | 252.02 → 252.16 | 63.7% |
| parallel | 3 | 62.08 → 70.69 | +13.9% | +6.6% | +13.8% | 246.52 → 257.53 | 63.7% |
| parallel | 9 | 130.26 → 139.64 | +7.2% | +17.4% | -4.2% | 290.80 → 308.61 | 63.7% |
| parallel | 10 | 100.79 → 103.80 | +3.0% | +5.1% | -6.5% | 287.05 → 299.80 | 63.7% |
| parallel | 12 | 65.49 → 70.49 | +7.6% | +8.0% | +7.4% | 242.61 → 247.38 | 63.7% |
| parallel | 13 | 68.05 → 74.18 | +9.0% | +16.0% | +2.2% | 198.58 → 206.56 | 63.7% |
| parallel | 15 | 42.23 → 40.91 | -3.1% | -3.8% | -6.6% | 224.16 → 221.96 | 63.7% |
| parallel | 18 | 75.08 → 78.32 | +4.3% | +1.3% | +4.9% | 258.01 → 261.38 | 63.7% |
| parallel | 19 | 82.37 → 87.77 | +6.6% | +19.7% | -8.6% | 267.24 → 254.89 | 63.7% |
| parallel | 21 | 153.95 → 162.37 | +5.5% | +8.1% | +2.8% | 312.67 → 318.70 | 63.7% |

Q18 improved again with spill enabled, by 19.4% on one worker, 17.5% with the smaller limits and 20.4% on four workers. Q13 was essentially flat on one worker with the default limits and 1.2% slower with tighter limits. Q4 also took 3.2% longer at the tighter limits.

On four workers with spill, Q9 reversed direction (−5.6%) and Q21 was still slower (+2.1%). Q10 and Q19 were slower in both pairs. The ten-query warm total fell 3.8%. Without spill the ten selected queries took 6.8% longer, with Q1 up 12.9% and Q3 up 13.9%. Both totals cover selected subsets. Sibling activity reached 45.8% with spill and 63.7% without it. The next comparison checks Q9, Q18 and Q21 together on fresh cores.

### Four-worker and scale checks

We ran A1, B1, B2, A2 on CPUs 17, 29, 28 and 23 at SF 0.1 with six cold and six warm actions per invocation. We also repeated the SF 0.25 comparison on CPU 17 with four actions of each kind, reversing the order from the first larger comparison.

| Comparison | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Four with spill | 0.1 | 9 | 276.71 → 279.02 | +0.8% | +2.3% | -5.4% | 371.57 → 382.23 | 20.3% |
| Four with spill | 0.1 | 18 | 204.19 → 153.03 | -25.1% | -29.2% | -24.0% | 374.00 → 347.95 | 20.3% |
| Four with spill | 0.1 | 21 | 273.36 → 269.47 | -1.4% | -0.7% | -7.5% | 422.24 → 412.87 | 20.3% |
| Four without spill | 0.1 | 9 | 137.37 → 123.45 | -10.1% | -1.2% | -15.0% | 310.38 → 303.65 | 17.5% |
| Four without spill | 0.1 | 18 | 76.83 → 76.96 | +0.2% | -1.4% | +1.8% | 264.33 → 266.49 | 17.5% |
| Four without spill | 0.1 | 21 | 158.25 → 161.24 | +1.9% | +5.9% | +3.4% | 318.74 → 331.23 | 17.5% |
| Scale repeat | 0.25 | 13 | 974.35 → 985.26 | +1.1% | +3.0% | -12.9% | 1,149.71 → 1,158.13 | 3.9% |
| Scale repeat | 0.25 | 18 | 481.02 → 465.52 | -3.2% | +8.9% | -23.6% | 664.61 → 680.74 | 3.9% |

With spill enabled Q18 was 25.1% faster, with both pairs improving. With spill disabled the change was +0.2% and the pairs disagreed. Q9 was 0.8% slower with spill and 10.1% faster without it. Q21 was 1.4% faster with spill but still 1.9% slower without it. The first four-worker increases on Q9 and Q21 varied substantially across placements. This study supports a Q18 improvement with spill enabled. It does not establish a general four-worker speedup.

The larger Q13 median was again higher (+1.1%), and larger Q18 improved only 3.2% warm while taking 16.13 ms longer cold. The two orders disagreed for each query. Q18 allocated the same 57.34 MB less as in the first larger comparison. The allocation reduction was consistent at this scale, while the magnitude of the latency gain remains uncertain.

## Verification

The [native tests](../../tests/QEngine.Tests/PartialAggregationTests.cs) exercise null keys, signed extrema, wide decimal accumulation and groups ending just before, at and just after the partial row limit. The [Python tests](../../tests/aggregates/test_ordered_partials.py) exercise Int32 and Int64, multiple decimal scales, null sums, page reuse and late disorder. Both suites check resource cleanup.

Both installed Release wheels passed DuckDB answer checks in both execution orders. Comparisons checked the inputs, answers and release of tracked state. The Release build passed all 2,973 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,095 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. On CPython 3.10.20 with PyArrow 18.0.0 a minimal install passed A → B → A and rejected a check for the wrong host after rollback.

All data tests used generated data or local fixtures, loopback-only isolation and a resource supervisor with floors of 16 GiB available RAM and 20 GiB free disk. The table gives sampled extremes for the benchmark processes.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Default | 562.1 | 84.3 | 436.9 |
| Bounded | 562.7 | 83.5 | 436.3 |
| Larger | 641.0 | 99.0 | 430.4 |
| spill | 629.0 | 81.8 | 435.3 |
| bounded | 591.6 | 82.7 | 435.0 |
| parallel-spill | 595.2 | 100.3 | 434.8 |
| parallel | 621.7 | 98.1 | 434.4 |
| Repeat spill | 562.6 | 98.3 | 430.6 |
| Repeat bounded | 562.8 | 96.4 | 430.7 |
| Repeat parallel-spill | 565.4 | 95.8 | 430.8 |
| Repeat parallel | 566.1 | 97.8 | 430.6 |
| Four with spill | 565.6 | 92.1 | 430.0 |
| Four without spill | 564.0 | 92.3 | 429.8 |
| Scale repeat | 639.3 | 85.5 | 425.9 |

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. Both development wheels carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `56341e3110fbf3028644697412d96ab9f5df150c` | `ab72951e3f150687f46402c56b27b1a8441d6e2ddc9c178af98dd9b7be634e48` |
| B | `dd292e3c38941721a07b1f309a3c1c02c015c287` | `53e1470e822df3a887e56fd24f5d9b2814d0b1e7df9cf692ce503412928ba9f8` |

Set `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(25 22 19 30)

supervise_partial_pages() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

compare_partial_pages() {
  local name=$1 order=$2 affinity=$3 width=$4 queries=$5 scale=$6 runs=$7 id py pair
  shift 7
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_partial_pages "$name-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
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

compare_partial_pages focused 'a1 b1 b2 a2' 27 1 1,9,13,18,21 0.1 4
compare_partial_pages tighter 'b1 a1 a2 b2' 27 1 1,9,13,18,21 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
for mode in spill bounded parallel-spill parallel; do
  supervise_partial_pages "matrix-$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
compare_partial_pages repeat-spill 'b1 a1 a2 b2' 18 1 1,9,13,18,21 0.1 4
compare_partial_pages repeat-bounded 'b1 a1 a2 b2' 18 1 1,3,4,9,13,18,21 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
compare_partial_pages repeat-four 'b1 a1 a2 b2' 18,20,4,6 4 1,9,10,13,15,16,17,18,19,21 0.1 4
compare_partial_pages repeat-control 'b1 a1 a2 b2' 18,20,4,6 4 1,3,9,10,12,13,15,18,19,21 0.1 4 --no-spill
compare_partial_pages larger 'b1 a1 a2 b2' 18 1 13,18 0.25 3
compare_partial_pages four-check 'a1 b1 b2 a2' 17,29,28,23 4 9,18,21 0.1 6
compare_partial_pages no-spill-check 'a1 b1 b2 a2' 17,29,28,23 4 9,18,21 0.1 6 --no-spill
compare_partial_pages scale-check 'a1 b1 b2 a2' 17 1 13,18 0.25 4
```
