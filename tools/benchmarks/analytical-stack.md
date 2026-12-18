# Direct comparison with the 0.98 engine

**At scale factor (SF) 0.1 the total warm time for 22 queries fell 42.7% with one worker and 46.0% with four workers at the default spill limits.** The one-worker reduction was 17.1% with tighter limits. Four workers with spill disabled changed little overall (−0.3%) and some individual queries slowed down.

This study compares two installed .NET Release wheels on the same AMD Ryzen Threadripper 3970X using [generated TPC-H-derived queries](tpch.md). These local measurements use fixed parameters and custom SQL rewrites. They do not give an official TPC-H score or qualify a production workload. A is the [0.98 engine](decimal-pair-spill.md). B includes the changes through [larger date partition replay](date-partition-replay.md). We measured the complete change in one experiment. Individual studies in the [benchmark index](README.md#inner-joins-and-analytical-queries) separate the effects of sorting, grouping, join planning and spill handling.

## All 22 queries at SF 0.1

The `spill` and `parallel-spill` modes allow disk spill with a 256 MiB state limit and a 1,000,000-row cap on one and four workers respectively. The `bounded` mode allows spill on one worker with 64 MiB and 32,768 rows. The `parallel` control uses four workers at the default limits with spill disabled. All spill-enabled runs use a 1 GiB disk limit.

Each time in milliseconds sums 22 per-query medians. A smaller number means less elapsed time. These sums describe repeated independent queries, each with its own session. They do not predict elapsed time for a concurrent workload.

| Mode | Warm A → B | Warm order 1 | Warm order 2 | Cold A → B | Slower in both warm orders |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 3,838.07 → 2,198.08 (-42.7%) | -42.6% | -43.1% | 7,357.07 → 5,690.47 (-22.7%) | none |
| bounded | 3,193.47 → 2,646.74 (-17.1%) | -17.3% | -17.5% | 6,851.05 → 6,243.27 (-8.9%) | 12, 15, 17 |
| parallel-spill | 4,246.69 → 2,293.88 (-46.0%) | -44.8% | -47.3% | 7,821.33 → 5,986.79 (-23.5%) | 15, 19 |
| parallel | 1,694.23 → 1,688.96 (-0.3%) | -1.3% | -0.4% | 5,494.97 → 5,440.86 (-1.0%) | 2, 3, 5, 17, 19 |

With one worker and default limits, warm Q4 fell 93.1% and Q9 fell 64.5%. Together those queries accounted for 59.7% of the 1,639.99 ms net reduction. Q13 fell 71.5% and Q22 fell 76.2%. No query was slower in both warm orders.

With one worker and tighter limits, Q2 fell 9.5% and Q16 fell 37.8% warm. The largest time savings were in Q22, Q1, Q9 and Q4. Warm Q12 rose 3.4%, Q15 rose 1.9% and Q17 rose 1.0%. Cold Q12 rose 12.16 ms. Cold Q2 also rose 2.60 ms despite the warm improvement.

With four workers and spill enabled, Q4 and Q9 accounted for 60.0% of the warm reduction. Q15 was 15.7% slower and Q19 was 1.0% slower. Q10 was 15.5% faster warm but 11.67 ms slower cold. Even after the improvements, B took 4.4% longer with four workers than with one at default limits on this input.

With spill disabled, warm Q17 rose 12.4%, Q3 rose 11.0%, Q2 rose 6.7% and Q19 rose 5.7%. Q15 fell 4.6%. Cold Q20 rose 15.15 ms, with opposite signs in the two orders. The warm total changed by only about 5 ms. Do not generalize the gains with spill enabled to this configuration.

### Memory and spill

The totals for allocations, garbage collection (GC) pauses and spill writes sum the per-query medians from separate execution profiles. The peak columns give the maximum observed over all profiles of one build in MiB. Tracked state measures operator reservations. Worker peak includes the managed runtime, libraries and other process memory.

| Mode | Allocated MB | GC pause ms | Peak tracked MiB | Peak worker MiB | Written MB | Peak spill MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 835.1 → 497.3 | 681.6 → 197.5 | 101.8 → 68.9 | 302.2 → 180.3 | 3.2 → 0.0 | 3.1 → 0.0 |
| bounded | 672.6 → 554.1 | 313.7 → 264.5 | 19.0 → 19.0 | 179.5 → 185.2 | 35.5 → 33.7 | 7.3 → 7.3 |
| parallel-spill | 836.1 → 498.4 | 751.8 → 273.4 | 101.8 → 68.9 | 361.8 → 247.7 | 3.2 → 0.0 | 3.1 → 0.0 |
| parallel | 345.9 → 345.5 | 210.9 → 209.3 | 84.4 → 84.4 | 228.6 → 229.3 | 0.0 → 0.0 | 0.0 → 0.0 |

With one worker at default limits, Q9 set the tracked peak for both builds. The largest observed worker footprint fell from 302.2 MiB in A on Q9 to 180.3 MiB in B on Q10. With tighter limits, Q10 set both peaks. Its tracked peak stayed at 19.0 MiB while its worker peak increased by 5.7 MiB.

At default limits A only spilled on Q4, writing 16 runs with either worker count. B completed all 22 queries in memory in both modes. With tighter limits B avoided Q22's 16 runs, reducing the count from 152 to 136. Q21 still wrote 52 runs and Q9 wrote 32. With four workers and spill disabled, Q21 set the tracked peak for both builds. The worker peak increased by 0.7 MiB on Q9.

## Larger generated inputs

The larger runs used one worker and the default spill limits. Tracked peaks are the medians of two profiles per build in MiB. DuckDB times use the B invocations.

| SF | Q | Warm A → B | Order 1 | Order 2 | Cold A → B | Peak tracked MiB | DuckDB ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.25 | 9 | 1,313.73 → 455.91 (-65.3%) | -64.8% | -65.5% | 1,491.38 → 613.75 | 55.81 → 83.51 | 111.82 |
| 0.25 | 13 | 999.92 → 235.23 (-76.5%) | -76.2% | -76.6% | 1,110.66 → 349.32 | 52.20 → 27.88 | 70.63 |
| 0.25 | 20 | 533.50 → 228.67 (-57.1%) | -56.8% | -56.9% | 714.73 → 437.18 | 64.77 → 41.76 | 49.09 |
| 0.25 | 21 | 592.42 → 597.14 (+0.8%) | +0.9% | +0.7% | 766.81 → 766.70 | 83.95 → 83.96 | 102.34 |
| 0.5 | 9 | 3,687.44 → 1,283.21 (-65.2%) | -67.3% | -63.3% | 3,268.59 → 1,404.12 | 55.81 → 14.49 | 212.56 |
| 0.5 | 13 | 2,371.59 → 588.50 (-75.2%) | -71.8% | -76.9% | 1,977.62 → 702.39 | 52.20 → 51.71 | 153.95 |

The same two profiles per build give the following medians. Allocation counts cumulative bytes, including memory later reclaimed. Worker peak covers the process. Peak spill measures space held at one time, while writes include data written and removed during execution.

| SF | Q | Worker peak MiB | Allocated MB | GC pause ms | Written MB | Peak spill MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.25 | 9 | 224.13 → 189.87 | 252.35 → 74.78 | 165.88 → 10.02 | 26.31 → 0.00 | 18.79 → 0.00 |
| 0.25 | 13 | 207.80 → 143.53 | 193.29 → 39.50 | 271.30 → 35.54 | 6.29 → 0.00 | 6.29 → 0.00 |
| 0.25 | 20 | 232.59 → 173.99 | 149.09 → 97.68 | 97.07 → 11.55 | 0.00 → 0.00 | 0.00 → 0.00 |
| 0.25 | 21 | 249.56 → 257.19 | 265.90 → 265.94 | 89.19 → 106.31 | 0.00 → 0.00 | 0.00 → 0.00 |
| 0.5 | 9 | 208.07 → 157.02 | 646.18 → 249.92 | 534.97 → 38.21 | 52.90 → 52.93 | 38.21 → 38.21 |
| 0.5 | 13 | 167.40 → 171.97 | 335.21 → 77.26 | 520.43 → 98.75 | 12.60 → 0.00 | 12.60 → 0.00 |

At SF 0.25, Q9 avoided 32 runs and Q13 avoided 16. Q9 used 27.70 MiB more tracked state to keep the builds resident, while its worker peak fell by 34.26 MiB. Q20 took 57.1% less time warm and reduced peak tracked state from 64.77 to 41.76 MiB. Q21 was 0.8% slower warm, with both orders slower. It wrote no runs in either build. Its worker peak rose from 249.56 to 257.19 MiB.

At SF 0.5, both builds wrote 32 runs for Q9. B indexed 1,150,000 build rows during replay compared with 400,000 in A. Tracked state fell from 55.81 to 14.49 MiB and warm time fell 65.2%, even as the runs wrote about 30 kB more data. For Q13, B avoided all 16 runs and cut warm time by 75.2%. Its worker peak increased from 167.40 to 171.97 MiB.

## Repeating selected queries on other cores

The [sort study](bounded-sort-comparisons.md) motivated a second look at Q2, Q15 and Q16. We included Q19 because its [no-spill times varied across builds](buffered-inner-joins.md). These SF 0.1 repeats used a new set of physical cores, reversing the first and second orders for each mode. The one-worker tests used CPU 18. The four-worker tests used CPUs 18, 31, 19 and 28. The totals above exclude these repeats.

We repeated Q2, Q15 and Q16 under tighter limits and all four controls in both parallel modes. For each mode we also selected up to four other queries with the largest warm increases in milliseconds. A query qualified if both orders were slower and its pooled increase reached 3 ms or 4%, or if the pooled increase reached 12 ms or 15% regardless of order. We then included up to two other queries per mode with the largest cold increases if both orders were slower and the pooled increase reached 10 ms. Selection used unrounded medians.

| Mode | Q | Warm A → B | Order 1 | Order 2 | Cold A → B |
| --- | ---: | --- | ---: | ---: | ---: |
| bounded | 2 | 72.00 → 65.46 (-9.1%) | -9.8% | -9.8% | 243.09 → 238.05 |
| bounded | 12 | 60.65 → 59.82 (-1.4%) | +0.3% | +0.6% | 213.92 → 211.23 |
| bounded | 15 | 50.04 → 49.42 (-1.2%) | -1.6% | -0.9% | 211.68 → 214.58 |
| bounded | 16 | 116.89 → 73.47 (-37.1%) | -37.0% | -37.2% | 268.20 → 226.17 |
| parallel-spill | 2 | 75.20 → 68.25 (-9.2%) | -13.4% | -8.9% | 240.38 → 236.70 |
| parallel-spill | 15 | 47.47 → 41.14 (-13.3%) | -14.0% | -10.5% | 226.63 → 213.87 |
| parallel-spill | 16 | 132.84 → 71.91 (-45.9%) | -40.5% | -50.3% | 279.14 → 224.20 |
| parallel-spill | 19 | 70.66 → 74.46 (+5.4%) | +6.5% | +2.5% | 234.10 → 237.09 |
| parallel | 2 | 28.07 → 27.24 (-2.9%) | -0.9% | -6.7% | 187.25 → 188.77 |
| parallel | 3 | 58.13 → 55.65 (-4.3%) | +7.9% | -4.6% | 244.50 → 244.59 |
| parallel | 15 | 40.69 → 37.60 (-7.6%) | +3.3% | -9.5% | 209.23 → 204.97 |
| parallel | 16 | 41.32 → 34.07 (-17.5%) | -1.3% | -8.0% | 187.43 → 192.21 |
| parallel | 17 | 114.71 → 116.85 (+1.9%) | +5.2% | -6.6% | 279.60 → 288.93 |
| parallel | 19 | 73.38 → 73.21 (-0.2%) | +1.0% | -1.5% | 238.00 → 238.07 |

Under tighter limits, warm Q2 fell 9.1% and Q16 fell 37.1% in the repeat. Q15 changed direction, falling 1.2%. The cold Q12 increase did not repeat. Warm Q12 illustrates why the table includes each order. Its pooled time fell 1.4% even though each order's median rose slightly. A median of six samples can move differently from the two medians of three samples.

With four workers and spill enabled, Q15 went from 15.7% slower in the full set to 13.3% faster on the new cores. Q19 was slower in both orders in both sets, up 1.0% in the full set and 5.4% here. Q2 and Q16 improved in both orders again.

With spill disabled, the Q17 slowdown narrowed from 12.4% to 1.9%, with opposite signs in the two repeat orders. Q2 and Q3 were faster overall in this repeat, while Q19 changed by −0.2%. These repeats change both core placement and the query mix, so they cannot isolate the reason for the differences.

### Four-worker controls for Q15 and Q19

Because the Q15 and Q19 results have varied in earlier comparisons, we also ran just these two queries on a third set of physical cores, CPUs 17, 8, 4 and 22. Each invocation used eight cold and eight warm actions per query at SF 0.1. We ran A1, B1, B2, A2 and repeated that order with A in both positions. The same-wheel comparison gives an example of timing variation on this machine. It does not establish an error bound.

| Mode | Comparison | Q | Warm ms | Order 1 | Order 2 | Cold ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| parallel-spill | A vs B | 15 | 53.97 → 51.92 (-3.8%) | -9.9% | +1.5% | 226.32 → 223.44 |
| parallel-spill | A vs B | 19 | 92.13 → 91.98 (-0.2%) | +0.0% | -1.5% | 258.11 → 262.50 |
| parallel-spill | A vs A | 15 | 52.07 → 53.06 (+1.9%) | +1.9% | -3.0% | 224.63 → 227.65 |
| parallel-spill | A vs A | 19 | 93.68 → 91.61 (-2.2%) | -3.8% | -0.7% | 263.78 → 259.16 |
| parallel | A vs B | 15 | 49.44 → 49.01 (-0.9%) | +1.1% | -2.6% | 222.37 → 221.68 |
| parallel | A vs B | 19 | 91.64 → 90.46 (-1.3%) | -3.3% | -2.1% | 262.37 → 257.58 |
| parallel | A vs A | 15 | 49.14 → 50.70 (+3.2%) | -0.3% | +5.9% | 224.00 → 223.11 |
| parallel | A vs A | 19 | 90.01 → 88.83 (-1.3%) | +2.9% | -1.3% | 260.85 → 259.89 |

With spill enabled, the third comparison put Q15 at −3.8% and Q19 at −0.2%. Comparing A with itself gave +1.9% and −2.2%, respectively. With spill disabled, the changes were −0.9% and −1.3% against +3.2% and −1.3% in the same-wheel control. The control reached 23.2% sibling activity in the latter configuration.

The slower Q19 timings with spill enabled in the two earlier comparisons did not persist here. Neither Q15 nor Q19 showed a consistent slowdown across all three sets. The full-set regressions still warrant investigation before making a four-worker performance claim for these queries.

### Q17 and Q21 in isolation

Q17 had the largest warm increase in the four-worker no-spill comparison. Q21 was the only query that slowed down in both warm orders at SF 0.25. We ran each one by itself on another set of cores, with the original limits. Q17 used four workers and CPUs 26, 12, 5 and 30 at SF 0.1. Q21 used one worker on CPU 26 at SF 0.25 with spill enabled.

Each invocation measured eight cold and eight warm actions. We ran B1, A1, A2, B2 and then used A in both positions. Worker peak is the median of the two separate profiles in each position.

| Q | Comparison | Warm ms | Order 1 | Order 2 | Cold ms | Worker peak MiB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 17 | A vs B | 135.51 → 141.92 (+4.7%) | +4.0% | +5.1% | 298.38 → 305.31 | 184.19 → 176.49 |
| 17 | A vs A | 133.70 → 139.15 (+4.1%) | +2.0% | +5.1% | 298.32 → 292.81 | 180.22 → 175.89 |
| 21 | A vs B | 596.36 → 601.26 (+0.8%) | +0.8% | +0.7% | 761.82 → 770.62 | 252.81 → 250.58 |
| 21 | A vs A | 593.64 → 593.87 (+0.0%) | -0.2% | +0.0% | 766.92 → 758.99 | 254.51 → 254.15 |

Q17 was 4.7% slower in isolation, with both orders slower. The same wheel in both positions showed a 4.1% increase, also in both orders. The two profiles per position put median scan pipeline time at 73.10 → 79.30 ms across builds and 78.54 → 86.42 ms in the same-wheel control. These results leave a regression possible but do not isolate the effect of the engine changes.

Q21 was 0.8% slower in both the original larger run and the pooled isolated comparison. It was slower in each order of both sets. The same-wheel result was within 0.1% of zero. The isolated worker peak fell by 2.23 MiB, reversing the increase in the original comparison. A [further check on another core](#q21-across-intermediate-builds) changed direction, so the roughly 5 ms warm increase remains unresolved.

## How to read the comparisons

Every invocation used local generated Parquet data and [the same queries and answer checks](tpch.md#timing-and-evidence). The main comparisons ran both builds twice in opposite orders. Unless indicated otherwise, each invocation measured three independent cold and warm pairs per query. Cold includes the first execution with a fresh session and any lazy worker startup. Warm repeats that query on the same session. Times include consuming Python results. The main columns pool both orders, giving six samples per query and build in the main comparisons and 16 in the additional controls for Q15, Q19, Q17 and Q21. Each order column uses only the samples from that order. Percentages use unrounded medians.

In the main comparisons, A ran first for the default spill modes and SF 0.25. B ran first for the bounded mode, the no-spill control and SF 0.5. The second order reversed each pair. The main one-worker runs used logical CPU 15 and the four-worker runs used 15, 2, 9 and 20 on separate physical cores. See the [mode limits](README.md#inner-joins-and-analytical-queries) and [sibling sampling method](bounded-sort-comparisons.md#reproduce-the-comparisons). Timing can still vary with other work on the machine.

### DuckDB reference

These sums of warm medians use only B's invocations. DuckDB ran first in process with a 512 MB memory limit. QEngine used Spark SQL through a separate .NET process, with a limit on tracked state. Query formulations, memory accounting and process boundaries differ. The ratios describe this Python workload.

| Mode | QEngine B ms | DuckDB ms | B / DuckDB |
| --- | ---: | ---: | ---: |
| spill | 2,198.08 | 580.14 | 3.79× |
| bounded | 2,646.74 | 587.31 | 4.51× |
| parallel-spill | 2,293.88 | 382.04 | 6.00× |
| parallel | 1,688.96 | 388.59 | 4.35× |

At default limits on one worker, Q9, Q10 and Q1 each took over 150 ms longer than the reference. Under tighter limits, Q9 and Q21 were each about 245 ms behind. On these queries the time through the first Arrow batch accounted for almost all of the warm elapsed time. The last step of converting the Arrow table to Python objects took less than 1 ms per query.

With four workers, Q17 was among the three largest gaps both with and without spill. Its most expensive operator was the scan pipeline. The largest four-worker gap was Q9 with spill enabled and Q21 with spill disabled.

### Where the most time remains

These are the three largest warm gaps in milliseconds between B and DuckDB in each mode. First pull measures elapsed time through the first Arrow batch or end of stream. Conversion measures the time to turn the final Arrow table into a Python list of dictionaries. Each timing column uses its own median.

The last three columns come from the two separate B profiles. In each profile we sum [exclusive time](../../src/QEngine/Execution/OperatorProfiler.cs) by operator name. This measures wall time on the driving thread and excludes nested calls. We list the operator with the highest median sum, its time and the worker's GC pause time. Operator time and pauses can overlap. Since profiling runs separately, an operator can take longer than the warm query median. These columns help choose what to investigate next and cannot explain the entire gap between engines.

| Mode | Q | Gap ms | Warm B ms | First pull ms | Conversion ms | Operator | Operator ms | GC pause ms |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| spill | 9 | +162.14 | 208.91 | 208.22 | 0.35 | `joinChain` | 127.74 | 20.76 |
| spill | 10 | +159.80 | 193.56 | 193.10 | 0.16 | `joinChain` | 82.36 | 21.14 |
| spill | 1 | +154.96 | 184.89 | 183.99 | 0.12 | `aggregateArguments` | 57.78 | 4.38 |
| bounded | 9 | +245.41 | 293.49 | 292.84 | 0.34 | `joinChain` | 209.88 | 25.39 |
| bounded | 21 | +244.95 | 295.55 | 295.15 | 0.07 | `joinChain` | 138.16 | 28.25 |
| bounded | 10 | +184.50 | 218.56 | 218.01 | 0.16 | `joinChain` | 75.10 | 29.59 |
| parallel-spill | 9 | +193.88 | 220.49 | 219.75 | 0.36 | `joinChain` | 319.26 | 24.41 |
| parallel-spill | 17 | +181.08 | 198.60 | 198.03 | 0.06 | `scanPipeline` | 180.98 | 24.98 |
| parallel-spill | 10 | +151.35 | 177.28 | 176.49 | 0.17 | `joinChain` | 79.20 | 28.02 |
| parallel | 21 | +128.88 | 158.82 | 158.36 | 0.08 | `distinctCount` | 73.42 | 32.30 |
| parallel | 17 | +122.85 | 140.90 | 140.64 | 0.06 | `scanPipeline` | 68.96 | 10.87 |
| parallel | 9 | +102.60 | 134.46 | 133.68 | 0.37 | `joinChain` | 70.25 | 20.51 |

## Per-query times at SF 0.1

### spill

| Q | Warm A → B | Change | Order 1 | Order 2 | Cold A → B | DuckDB ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 262.84 → 184.89 | -29.7% | -29.5% | -30.5% | 420.84 → 329.92 | 29.93 |
| 2 | 75.71 → 67.95 | -10.3% | -7.8% | -11.0% | 236.93 → 230.55 | 16.33 |
| 3 | 90.88 → 89.10 | -2.0% | -2.8% | -1.1% | 265.62 → 264.53 | 27.59 |
| 4 | 643.78 → 44.21 | -93.1% | -93.1% | -93.2% | 811.75 → 193.50 | 18.43 |
| 5 | 108.84 → 107.41 | -1.3% | +1.5% | -4.7% | 277.16 → 273.92 | 32.38 |
| 6 | 35.15 → 35.06 | -0.3% | +0.5% | -2.6% | 181.14 → 175.78 | 16.06 |
| 7 | 88.45 → 86.82 | -1.9% | +2.0% | -5.6% | 269.85 → 257.95 | 32.22 |
| 8 | 89.45 → 90.45 | +1.1% | +2.3% | -5.7% | 270.31 → 265.27 | 35.81 |
| 9 | 587.67 → 208.91 | -64.5% | -64.8% | -64.4% | 778.95 → 358.73 | 46.76 |
| 10 | 192.50 → 193.56 | +0.6% | +1.9% | -0.3% | 365.69 → 368.13 | 33.76 |
| 11 | 39.80 → 39.16 | -1.6% | -2.0% | -0.6% | 201.76 → 200.72 | 15.87 |
| 12 | 60.93 → 60.29 | -1.1% | -3.4% | +1.7% | 215.05 → 212.30 | 22.29 |
| 13 | 280.62 → 80.06 | -71.5% | -71.4% | -71.7% | 364.71 → 193.91 | 29.34 |
| 14 | 80.48 → 80.49 | +0.0% | +1.2% | -0.7% | 227.09 → 230.68 | 19.98 |
| 15 | 51.07 → 50.58 | -1.0% | -1.2% | -0.7% | 209.38 → 211.11 | 17.58 |
| 16 | 117.78 → 72.58 | -38.4% | -37.2% | -39.1% | 270.26 → 223.79 | 11.68 |
| 17 | 157.69 → 159.00 | +0.8% | +0.7% | -0.1% | 312.67 → 313.49 | 30.31 |
| 18 | 184.06 → 150.74 | -18.1% | -19.9% | -17.3% | 351.60 → 318.97 | 30.48 |
| 19 | 82.69 → 83.34 | +0.8% | -0.4% | +1.7% | 244.65 → 246.31 | 26.24 |
| 20 | 193.15 → 101.91 | -47.2% | -46.7% | -49.2% | 365.53 → 276.84 | 23.99 |
| 21 | 228.26 → 167.24 | -26.7% | -27.2% | -25.1% | 392.90 → 342.78 | 50.51 |
| 22 | 186.25 → 44.34 | -76.2% | -76.7% | -75.9% | 323.23 → 201.29 | 12.60 |

### bounded

| Q | Warm A → B | Change | Order 1 | Order 2 | Cold A → B | DuckDB ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 258.93 → 184.84 | -28.6% | -26.9% | -31.0% | 415.11 → 333.04 | 30.07 |
| 2 | 73.04 → 66.07 | -9.5% | -9.8% | -10.0% | 243.36 → 245.96 | 17.17 |
| 3 | 95.34 → 90.06 | -5.5% | -5.6% | -4.4% | 270.62 → 266.64 | 28.04 |
| 4 | 164.29 → 97.93 | -40.4% | -40.0% | -40.8% | 323.99 → 255.61 | 18.09 |
| 5 | 105.66 → 105.76 | +0.1% | +1.5% | -1.3% | 277.55 → 275.81 | 33.11 |
| 6 | 35.15 → 34.60 | -1.6% | -0.9% | -2.2% | 177.55 → 172.41 | 16.42 |
| 7 | 87.68 → 85.94 | -2.0% | -2.4% | -1.6% | 260.42 → 260.35 | 32.87 |
| 8 | 92.15 → 89.96 | -2.4% | -6.7% | -2.6% | 278.80 → 267.81 | 35.61 |
| 9 | 364.96 → 293.49 | -19.6% | -19.2% | -18.6% | 545.72 → 474.02 | 48.08 |
| 10 | 230.44 → 218.56 | -5.2% | -7.5% | -7.0% | 403.78 → 386.20 | 34.06 |
| 11 | 41.44 → 40.58 | -2.1% | -1.3% | -2.3% | 200.59 → 203.15 | 16.26 |
| 12 | 60.66 → 62.72 | +3.4% | +8.1% | +0.0% | 214.15 → 226.31 | 22.81 |
| 13 | 247.41 → 202.29 | -18.2% | -19.0% | -16.3% | 387.39 → 345.62 | 30.42 |
| 14 | 82.81 → 80.77 | -2.5% | -2.9% | +0.4% | 233.39 → 234.20 | 21.90 |
| 15 | 50.01 → 50.95 | +1.9% | +2.3% | +1.9% | 214.97 → 212.58 | 17.36 |
| 16 | 117.91 → 73.33 | -37.8% | -38.0% | -37.6% | 273.73 → 228.81 | 11.35 |
| 17 | 157.22 → 158.76 | +1.0% | +1.0% | +0.9% | 314.65 → 318.18 | 30.90 |
| 18 | 198.89 → 168.64 | -15.2% | -14.5% | -15.9% | 374.16 → 339.46 | 30.62 |
| 19 | 85.04 → 82.67 | -2.8% | -4.4% | -2.4% | 251.41 → 242.01 | 26.20 |
| 20 | 177.45 → 119.84 | -32.5% | -31.7% | -33.3% | 367.37 → 297.02 | 23.28 |
| 21 | 326.76 → 295.55 | -9.6% | -11.7% | -10.9% | 505.54 → 457.41 | 50.60 |
| 22 | 140.21 → 43.44 | -69.0% | -69.3% | -68.9% | 316.80 → 200.67 | 12.09 |

### parallel-spill

| Q | Warm A → B | Change | Order 1 | Order 2 | Cold A → B | DuckDB ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 244.27 → 155.82 | -36.2% | -33.5% | -45.0% | 437.82 → 302.12 | 13.57 |
| 2 | 75.93 → 71.21 | -6.2% | -7.7% | -2.0% | 237.78 → 231.57 | 14.68 |
| 3 | 99.51 → 87.61 | -12.0% | -13.8% | +6.1% | 282.95 → 280.97 | 20.37 |
| 4 | 712.41 → 49.60 | -93.0% | -92.6% | -94.0% | 966.71 → 203.93 | 10.37 |
| 5 | 105.92 → 96.88 | -8.5% | -11.3% | -11.8% | 298.34 → 282.59 | 24.32 |
| 6 | 46.72 → 48.31 | +3.4% | +4.0% | -2.6% | 199.26 → 189.93 | 7.35 |
| 7 | 94.62 → 88.80 | -6.1% | -3.9% | -2.5% | 276.14 → 272.00 | 19.22 |
| 8 | 99.06 → 99.60 | +0.5% | +0.4% | -1.9% | 294.14 → 279.55 | 22.32 |
| 9 | 729.37 → 220.49 | -69.8% | -66.7% | -72.1% | 741.66 → 369.86 | 26.61 |
| 10 | 209.70 → 177.28 | -15.5% | -20.8% | +1.7% | 386.56 → 398.22 | 25.93 |
| 11 | 41.71 → 41.15 | -1.3% | -2.3% | -3.5% | 210.02 → 207.51 | 13.96 |
| 12 | 70.04 → 69.53 | -0.7% | -1.3% | -0.2% | 228.71 → 231.50 | 11.23 |
| 13 | 286.29 → 80.80 | -71.8% | -72.5% | -72.7% | 384.53 → 212.98 | 18.92 |
| 14 | 85.55 → 82.86 | -3.1% | +1.1% | -14.4% | 257.17 → 244.42 | 13.29 |
| 15 | 53.24 → 61.59 | +15.7% | +11.4% | +20.3% | 241.71 → 244.09 | 12.29 |
| 16 | 120.77 → 75.13 | -37.8% | -37.5% | -38.1% | 272.18 → 227.18 | 11.82 |
| 17 | 193.46 → 198.60 | +2.7% | +15.5% | -2.7% | 348.82 → 355.48 | 17.52 |
| 18 | 207.08 → 148.82 | -28.1% | -29.1% | -25.8% | 359.33 → 336.13 | 21.37 |
| 19 | 95.16 → 96.14 | +1.0% | +0.9% | +2.1% | 264.69 → 259.56 | 14.48 |
| 20 | 216.74 → 115.52 | -46.7% | -43.0% | -49.3% | 389.91 → 298.96 | 16.22 |
| 21 | 271.01 → 183.10 | -32.4% | -36.4% | -25.3% | 402.17 → 351.21 | 34.47 |
| 22 | 188.14 → 45.03 | -76.1% | -75.5% | -76.3% | 340.71 → 207.03 | 11.75 |

### parallel

| Q | Warm A → B | Change | Order 1 | Order 2 | Cold A → B | DuckDB ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 101.89 → 94.26 | -7.5% | -11.3% | -5.8% | 263.15 → 256.60 | 14.74 |
| 2 | 28.19 → 30.09 | +6.7% | +11.6% | +2.8% | 197.93 → 196.43 | 14.01 |
| 3 | 72.57 → 80.54 | +11.0% | +6.7% | +16.7% | 248.72 → 256.91 | 20.02 |
| 4 | 37.54 → 40.74 | +8.5% | +22.0% | -11.2% | 200.29 → 198.53 | 10.95 |
| 5 | 74.68 → 75.43 | +1.0% | +0.9% | +1.1% | 258.91 → 264.23 | 27.43 |
| 6 | 46.23 → 48.15 | +4.2% | +7.7% | -1.2% | 198.86 → 208.69 | 7.60 |
| 7 | 78.87 → 72.45 | -8.1% | -11.6% | +5.3% | 266.51 → 251.39 | 19.77 |
| 8 | 76.41 → 82.16 | +7.5% | -3.7% | +14.6% | 277.83 → 273.33 | 24.56 |
| 9 | 138.85 → 134.46 | -3.2% | -1.5% | -8.8% | 324.59 → 301.87 | 31.87 |
| 10 | 116.68 → 120.93 | +3.6% | -1.6% | -3.9% | 303.03 → 293.61 | 24.58 |
| 11 | 35.75 → 36.12 | +1.1% | +2.9% | -3.0% | 214.40 → 209.15 | 13.24 |
| 12 | 73.25 → 69.74 | -4.8% | -8.3% | +2.8% | 242.71 → 240.74 | 13.72 |
| 13 | 75.64 → 77.41 | +2.3% | -2.8% | +4.9% | 203.98 → 201.32 | 18.81 |
| 14 | 48.05 → 47.64 | -0.8% | +5.5% | -7.4% | 206.43 → 210.35 | 12.11 |
| 15 | 51.17 → 48.82 | -4.6% | -8.5% | -3.3% | 227.67 → 227.74 | 10.63 |
| 16 | 36.85 → 35.04 | -4.9% | -4.4% | -5.0% | 213.48 → 201.40 | 11.08 |
| 17 | 125.37 → 140.90 | +12.4% | +9.4% | +10.3% | 304.10 → 296.75 | 18.05 |
| 18 | 82.11 → 79.43 | -3.3% | -3.7% | -2.8% | 267.15 → 262.00 | 22.57 |
| 19 | 87.69 → 92.69 | +5.7% | +7.1% | +3.8% | 257.37 → 257.58 | 15.20 |
| 20 | 89.46 → 82.48 | -7.8% | -4.1% | -5.2% | 278.66 → 293.81 | 16.15 |
| 21 | 175.88 → 158.82 | -9.7% | -8.5% | -7.7% | 333.27 → 327.56 | 29.94 |
| 22 | 41.11 → 40.64 | -1.1% | -0.7% | -2.7% | 205.93 → 210.88 | 11.58 |

## Verification and resource limits

We checked each installed host against its wheel before running the comparison. Each invocation checked the ordered columns and rows against DuckDB. For selected averages and ratios, the benchmark rounds DuckDB's floating-point result to six places before comparing decimals. The [normalization code](tpch.py) also ignores trailing decimal zeros. Between invocations we checked the generated input hashes, answers, mode settings and release of tracked memory and spill state. The [benchmark and comparison scripts](tpch.md) were unchanged between the two measured engine commits.

Build B passed 2,994 .NET tests, including 916 Iceberg tests, and 2,177 Python tests against the installed wheel. Ruff and mypy passed. The installed-wheel checks passed 42 cases on classic Spark 3.5.8 with Java 17, with nine deprecation warnings, and 46 cases on classic Spark 4.3.0 with Java 21. The minimum install check on Python 3.10.20 and PyArrow 18.0.0 upgraded from the immediately preceding build and rolled back successfully. It also rejected an incorrect host after rollback.

Across the 68 main benchmark invocations the two engines each ran 3,360 timed actions, including the same-wheel controls. Every invocation ran under a local supervisor that required at least 16 GiB of available RAM and 20 GiB of free disk. All data runs used loopback-only network isolation. The table reports sampled extremes across all four invocations per mode.

| Mode | Largest process tree MiB | Least available RAM GiB | Least free disk GiB | Busiest sibling |
| --- | ---: | ---: | ---: | ---: |
| spill | 569.0 | 103.1 | 415.0 | 2.0% |
| bounded | 569.8 | 103.7 | 414.9 | 3.7% |
| parallel-spill | 588.8 | 103.8 | 414.8 | 23.3% |
| parallel | 571.8 | 103.6 | 414.8 | 26.3% |
| SF 0.25 | 649.3 | 103.9 | 414.8 | 4.6% |
| SF 0.5 | 850.2 | 102.3 | 414.6 | 4.1% |
| repeat-bounded | 569.1 | 104.0 | 414.8 | 7.8% |
| repeat-parallel-spill | 574.2 | 104.2 | 414.8 | 13.7% |
| repeat-parallel | 574.0 | 104.2 | 414.8 | 3.1% |
| compare-parallel-spill | 574.0 | 103.4 | 414.8 | 7.2% |
| baseline-parallel-spill | 574.0 | 103.6 | 414.8 | 4.2% |
| compare-parallel | 573.8 | 104.3 | 414.8 | 4.7% |
| baseline-parallel | 574.2 | 104.4 | 414.8 | 23.2% |
| compare-q17 | 573.7 | 103.7 | 414.7 | 19.9% |
| baseline-q17 | 573.3 | 104.2 | 414.7 | 14.4% |
| compare-q21 | 647.0 | 103.8 | 414.0 | 2.7% |
| baseline-q21 | 648.7 | 104.3 | 414.0 | 2.4% |

## Reproduce

Use the [wheel build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. Both development wheels report version 0.88.0. Archive hashes identify the measured builds and may change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| A | `1c5f3787e3c7a292ef344f8620cfae5fe39adc61` | `3846566720d968ad2288ebd2926a2f9f5a03c9b79220e4c710182260fc02508a` |
| B | `3a1ab0082642521227876462909e78390b58130b` | `00eb62d0a54a280826ddbb7f9892b5f582523b9abbcd008bdfbaa4d6e873b225` |

Set `A` and `B` to the corresponding absolute Python executable paths, keeping virtual environment symlinks intact. Set `wheel_a` and `wheel_b` to the corresponding wheel archive paths and `DOTNET_ROOT` to the installed runtime directory. Leave `QENGINE_CLI` unset. The first two checks match each installed host to its archive and print the archive hash. Run from the B checkout. Adapt the CPU numbers to the host. The main comparison, the repeats, the four-worker controls and the isolated checks each used a separate group of four physical cores. We used one logical CPU per core and the first CPU in a group for single-worker runs. Keep raw reports private.

```bash
set -eu
SAMPLES=3
out=$(mktemp -d)
one=15
four=15,2,9,20
all=$(seq -s, 1 22)

check_archive() {
  python3 scripts/ci/watch_resources.py --report "$out/host-$1.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$2" -I -c '
from importlib.metadata import version
from pathlib import Path
import hashlib, runpy, sys

assert sys.version_info[:3] == (3, 12, 3)
assert version("duckdb") == version("duckdb-extension-tpch") == "2.0.0"
assert version("pyarrow") == "26.0.1"
archive = Path(sys.argv[1])
verify = runpy.run_path("scripts/check_minimal_install.py")["check_native_binary"]
verify(archive)
with archive.open("rb") as stream:
    print(hashlib.file_digest(stream, "sha256").hexdigest())
' "$3"
}

check_archive a "$A" "$wheel_a"
check_archive b "$B" "$wheel_b"

compare_builds() {
  local mode=$1 order=$2 affinity=$3 workers=$4 scale=$5 queries=$6 id py pair
  shift 6
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    python3 scripts/ci/watch_resources.py --report "$out/guard-$mode-$id.json" \
      --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
      --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
      env DOTNET_ROOT="$DOTNET_ROOT" DOTNET_PROCESSOR_COUNT="$workers" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
      taskset -c "$affinity" "$py" -I tools/benchmarks/tpch.py --scale-factor "$scale" \
      --queries "$queries" --runs "$SAMPLES" --phase-timings --duckdb-threads "$workers" \
      --execution-parallelism "$workers" --parquet-parallelism "$workers" "$@" \
      --output "$out/$mode-$id.json" > "$out/$mode-$id.log"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$mode-$1.json" "$out/$mode-$2.json" \
      --output "$out/$mode-$1-$2.json"
  done
}

compare_builds spill 'a1 b1 b2 a2' "$one" 1 0.1 "$all"
compare_builds bounded 'b1 a1 a2 b2' "$one" 1 0.1 "$all" --max-memory-bytes 67108864 --max-state-rows 32768
compare_builds parallel-spill 'a1 b1 b2 a2' "$four" 4 0.1 "$all"
compare_builds parallel 'b1 a1 a2 b2' "$four" 4 0.1 "$all" --no-spill
compare_builds larger 'a1 b1 b2 a2' "$one" 1 0.25 9,13,20,21
compare_builds stress 'b1 a1 a2 b2' "$one" 1 0.5 9,13
compare_builds repeat-bounded 'a1 b1 b2 a2' 18 1 0.1 2,12,15,16 --max-memory-bytes 67108864 --max-state-rows 32768
compare_builds repeat-parallel-spill 'b1 a1 a2 b2' 18,31,19,28 4 0.1 2,15,16,19
compare_builds repeat-parallel 'a1 b1 b2 a2' 18,31,19,28 4 0.1 2,3,15,16,17,19 --no-spill
SAMPLES=8 compare_builds compare-parallel-spill 'a1 b1 b2 a2' 17,8,4,22 4 0.1 15,19
B=$A SAMPLES=8 compare_builds baseline-parallel-spill 'a1 b1 b2 a2' 17,8,4,22 4 0.1 15,19
SAMPLES=8 compare_builds compare-parallel 'a1 b1 b2 a2' 17,8,4,22 4 0.1 15,19 --no-spill
B=$A SAMPLES=8 compare_builds baseline-parallel 'a1 b1 b2 a2' 17,8,4,22 4 0.1 15,19 --no-spill
SAMPLES=8 compare_builds compare-q17 'b1 a1 a2 b2' 26,12,5,30 4 0.1 17 --no-spill
B=$A SAMPLES=8 compare_builds baseline-q17 'b1 a1 a2 b2' 26,12,5,30 4 0.1 17 --no-spill
SAMPLES=8 compare_builds compare-q21 'b1 a1 a2 b2' 26 1 0.25 21
B=$A SAMPLES=8 compare_builds baseline-q21 'b1 a1 a2 b2' 26 1 0.25 21
```

## Q21 across intermediate builds

The SF 0.25 increase on Q21 prompted a separate comparison on logical CPU 1. We included two intermediate builds because the [compact join study](compact-existence-joins.md) had measured a Q21 slowdown when charging output against the memory budget. The numbers in the first column identify the pull requests. Builds 11 and 25 are A and B above. Builds 15 and 16 are A and B in the compact join study. Each row compares the two indicated installed wheels in both orders, with eight cold and eight warm actions per invocation. Times are in milliseconds. Sibling activity is the maximum across the four invocations.

| Builds | Warm | Change | Order 1 | Order 2 | Cold | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 15 → 16 | 602.17 → 622.10 | +3.3% | +7.1% | +1.8% | 773.38 → 799.61 | 2.0% |
| 11 → 15 | 595.60 → 597.58 | +0.3% | +0.7% | +1.0% | 771.26 → 768.78 | 1.9% |
| 16 → 25 | 608.77 → 596.79 | -2.0% | -2.1% | -2.0% | 772.64 → 765.20 | 2.3% |
| 11 → 25 | 593.95 → 591.19 | -0.5% | -0.4% | -0.4% | 754.78 → 764.76 | 1.3% |
| 15 → 15 | 599.02 → 595.96 | -0.5% | -0.5% | -0.0% | 764.15 → 761.55 | 2.7% |

The direct comparison changed direction on this core. The 0.5% reduction matched the rounded change for build 15 against itself. Build 16 was 3.3% slower than 15 here, but this one comparison cannot attribute that difference to a specific code change. The separate comparisons use different samples, so their percentages do not combine into the end-to-end result. Repeat the intermediate comparison on other cores before changing the implementation. Preserve the output reservation and its failure behavior.

All 20 additional invocations matched DuckDB and used the same generated input. Both engines ran another 320 timed actions each. Every QEngine profile retained 405,662 compact keys, wrote no spill runs and released all tracked memory and spill state. With the same isolation and resource limits, the sampled minima were 101.4 GiB of available RAM and 413.9 GiB of free disk.

Use the functions and variables from the preceding commands. Set `stage15` and `stage16` to the intermediate Python executables and `wheel15` and `wheel16` to their archives. Substitute a separate available core for CPU 1.

```bash
check_archive stage15 "$stage15" "$wheel15"
check_archive stage16 "$stage16" "$wheel16"
A="$stage15" B="$stage16" SAMPLES=8 compare_builds segment-q21-15-16 'a1 b1 b2 a2' 1 1 0.25 21
A="$A" B="$stage15" SAMPLES=8 compare_builds segment-q21-11-15 'a1 b1 b2 a2' 1 1 0.25 21
A="$stage16" B="$B" SAMPLES=8 compare_builds segment-q21-16-25 'a1 b1 b2 a2' 1 1 0.25 21
A="$A" B="$B" SAMPLES=8 compare_builds segment-q21-11-25 'a1 b1 b2 a2' 1 1 0.25 21
A="$stage15" B="$stage15" SAMPLES=8 compare_builds segment-q21-15-15 'a1 b1 b2 a2' 1 1 0.25 21
```
