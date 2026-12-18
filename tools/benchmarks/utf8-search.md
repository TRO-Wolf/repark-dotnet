# 0.93 literal search and load comparisons

**Keep the C# UTF-8 matcher for eligible filters.** The focused comparison cut warm Q13 time by 22.7% and Q20 by 8.5%. Allocation fell on both queries. The larger comparison exposed substantial timing variation and some regressions. Treat these as measurements on generated data under the recorded conditions. They do not establish a general engine speedup.

## What drove the change

The [0.92 rechecks](operator-profiles.md#starting-with-the-candidate) showed warm slowdowns on Q8, Q13 and Q20. We repeated those three probes on a less busy logical CPU. Q8 and Q13 changed direction. Q20 still ran 1.7% slower. Q8 spent the bulk of its worker time scanning line items and has no eligible search predicate. We kept it as a control.

Q13 tests order comments against `NOT LIKE '%special%requests%'`. Q20 selects part names with `LIKE 'forest%'`. Our hypothesis was that searching the Arrow buffers directly would eliminate managed string allocations and reduce warm latency on those queries. We required identical answers, lower worker allocation and a lower warm median in **both** focused pairs for Q13 and Q20. The [engine description](../../docs/architecture.md#filtered-scans) covers eligible filters and the cases that keep the scalar path.

## Focused comparisons

Each invocation used five independent cold/warm pairs. Each row pools ten samples per wheel. Times are milliseconds. Allocation is decimal MB for a separate .NET worker profile, including all its managed threads. GC pause is the worker's cumulative pause time in that profile. Two profile values per wheel contribute to each median.

- **Pre** compares the 0.91 and 0.92 development wheels, in A1, B1, B2, A2 order.
- **Post** compares 0.92 to 0.93, in B1, A1, A2, B2 order. A always denotes the earlier wheel.

| Stage | Q | Warm A | Warm B | Change | Cold A → B | Allocated MB A → B | GC pause ms A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| pre | 8 | 74.71 | 73.31 | -1.9% | 248.38 → 246.15 | 7.54 → 7.54 | 10.58 → 9.58 |
| pre | 13 | 108.75 | 107.33 | -1.3% | 251.76 → 242.38 | 37.62 → 37.65 | 27.68 → 32.25 |
| pre | 20 | 77.08 | 78.41 | +1.7% | 246.25 → 253.74 | 25.17 → 25.17 | 2.82 → 3.39 |
| post | 8 | 73.21 | 74.25 | +1.4% | 251.23 → 246.02 | 7.54 → 7.54 | 9.88 → 10.39 |
| post | 13 | 107.34 | 83.00 | -22.7% | 244.79 → 192.66 | 37.67 → 19.34 | 28.14 → 16.18 |
| post | 20 | 76.54 | 70.02 | -8.5% | 248.68 → 246.89 | 25.16 → 23.36 | 3.67 → 7.49 |

The new kernel handled an additional 150,000 order comments on Q13 and 20,000 part names on Q20. In the first post pair the order scan's driving-thread allocation fell from 20.81 to 2.46 MB. The part scan fell from 1.83 to 0.024 MB. Operator allocation covers a narrower scope than whole-worker allocation. On Q20, the separate GC pause measurement increased despite lower allocation.

## All 22 queries

The [runner](run_tpch_matrix.py) compares A (0.92) and B (0.93) in A1, B1, B2, A2 order for each condition. Each invocation regenerates the same SF 0.1 Parquet files. The [comparison checks](compare-tpch.md) reject differences in inputs, settings, SQL or result identity. Each engine also checks results against its DuckDB reference. The lineitem table has 600,572 rows in 19 groups, file SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`.

| Mode | Clients | Logical CPUs per client | Execution, Parquet and DuckDB threads per client | Tracked memory per query | State row cap | Spill |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Serial | 1 | 1 | 1 | 256 MiB | 1,000,000 | Off |
| Bounded | 1 | 1 | 1 | 64 MiB | 32,768 | 1 GiB cap |
| Parallel | 1 | 4 | 4 | 256 MiB | 1,000,000 | Off |
| Concurrent | 2 | 1 | 1 | 256 MiB | 1,000,000 | Off |
| Repeat | 1 | 1 | 1 | 256 MiB | 1,000,000 | Off |

The first four modes use two cold/warm pairs per query per client per invocation. The repeat uses three on a different CPU. That yields four samples per wheel per query for serial, bounded and parallel, eight for concurrent and six for repeat. Each client uses a separate Python interpreter, dataset and spill location. Their lifetimes overlap. They do not synchronize individual queries or share a worker. CPU affinity restricts the test processes but does not reserve cores. The host also served other workloads.

The [phase timings](tpch.md#separating-startup-scanning-and-materialization) separate session setup, worker startup, first Arrow pull and complete result conversion. Cold starts a new worker and warm reuses it. Both include conversion to Python rows. File caches can remain warm. The sums below add the 22 pooled per-query medians in milliseconds. The last column lists cases slower in both pairs, even for small changes.

| Mode | Warm A → B | Change | Cold A → B | Change | Warm regressions in both pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| serial | 1,837.02 → 2,023.58 | +10.2% | 5,781.87 → 6,695.06 | +15.8% | 1, 2, 4, 5, 8, 11, 19 |
| bounded | 7,241.88 → 7,147.26 | -1.3% | 11,036.10 → 11,712.21 | +6.1% | 1, 4, 5, 22 |
| parallel | 1,600.11 → 1,681.86 | +5.1% | 5,821.70 → 5,625.75 | -3.4% | 14, 15, 17 |
| concurrent | 1,597.43 → 1,543.24 | -3.4% | 5,118.47 → 5,041.02 | -1.5% | 2, 7, 8, 12, 17 |
| repeat | 1,575.62 → 1,502.53 | -4.6% | 5,104.99 → 5,014.65 | -1.8% | 4, 8, 14, 15, 22 |

The first serial set had large outliers. B1 took 173 and 737 ms on warm Q11 while the separate profile measured 36 ms. Q11's pooled warm regression was 137 ms. On four cores, warm Q12 added 70 ms. Neither query ran the new search kernel. Both serial sets are included because the measurement conditions varied. No sample was discarded.

The two concurrent clients overlapped for 27.8–28.3 seconds per invocation. Both execution orders reduced warm Q13 by more than 24% and Q20 by more than 9%. Warm Q8 rose in both orders. Parallel and bounded results were less consistent. The largest bounded warm increase was Q21, up 49 ms.

In the repeat, the sum of warm medians fell 4.6%. The largest warm regression was 1.20 ms on Q8 (+1.6%). Q8 also rose 1.7% under concurrent load. Q13 fell 22.3% and Q20 fell 11.9% on the repeat. Each improved in both orders. The repeat provided stronger evidence for the individual search predicates than for overall throughput. The initial single-core and parallel regressions remain in the tables. Recheck Q8, Q11 and Q12 under controlled machine load before drawing a broader conclusion.

### Focus queries by condition

The changed predicate counters were confined to Q9, Q13, Q16 and Q20. Q8 remains a control. Managed allocation and GC pause are pooled medians of the separate profiles in each condition.

| Mode | Q | Warm A → B | Change | Managed MB A → B | GC pause ms A → B |
| --- | ---: | ---: | ---: | ---: | ---: |
| serial | 8 | 83.32 → 149.15 | +79.0% | 7.54 → 7.54 | 10.78 → 10.08 |
| serial | 13 | 181.75 → 96.10 | -47.1% | 37.65 → 19.34 | 26.20 → 16.28 |
| serial | 20 | 91.62 → 75.68 | -17.4% | 25.17 → 23.37 | 5.16 → 5.92 |
| bounded | 8 | 104.19 → 89.68 | -13.9% | 9.59 → 9.59 | 11.71 → 10.91 |
| bounded | 13 | 277.56 → 261.17 | -5.9% | 82.65 → 64.34 | 37.73 → 37.92 |
| bounded | 20 | 508.37 → 504.57 | -0.7% | 132.50 → 130.65 | 75.64 → 80.95 |
| parallel | 8 | 68.60 → 64.00 | -6.7% | 7.60 → 7.63 | 10.62 → 11.54 |
| parallel | 13 | 96.96 → 76.15 | -21.5% | 37.72 → 19.38 | 24.26 → 18.34 |
| parallel | 20 | 83.69 → 71.33 | -14.8% | 25.31 → 23.47 | 7.71 → 5.46 |
| concurrent | 8 | 73.64 → 74.86 | +1.7% | 7.54 → 7.54 | 10.44 → 11.38 |
| concurrent | 13 | 116.60 → 86.99 | -25.4% | 37.65 → 19.34 | 37.93 → 17.55 |
| concurrent | 20 | 82.25 → 72.68 | -11.6% | 25.17 → 23.36 | 2.96 → 6.29 |
| repeat | 8 | 73.33 → 74.53 | +1.6% | 7.54 → 7.54 | 10.23 → 11.16 |
| repeat | 13 | 103.31 → 80.28 | -22.3% | 37.65 → 19.34 | 34.43 → 15.23 |
| repeat | 20 | 77.55 → 68.33 | -11.9% | 25.17 → 23.36 | 5.78 → 8.15 |

### Resources

Worker allocation and pause columns sum 22 per-query medians from separate profiles, as does cumulative temporary write volume. Peak state, live spill and worker working set use maxima. A worker working set is sampled over its process lifetime. Tracked state excludes some transport, codec and Arrow allocations. Write volume counts temporary file bytes and does not measure physical disk I/O.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak state MiB A → B | Spill writes MB A → B | Peak live spill MB A → B | Worker peak MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| serial | 366.2 → 342.9 | 168.8 → 161.0 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 159.7 → 141.3 |
| bounded | 1,701.6 → 1,678.1 | 741.6 → 765.8 | 19.0 → 19.0 | 118.2 → 118.2 | 23.7 → 23.7 | 149.8 → 141.7 |
| parallel | 368.9 → 345.4 | 212.1 → 212.8 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 222.9 → 223.6 |
| concurrent | 366.2 → 342.8 | 179.2 → 160.8 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 166.3 → 163.9 |
| repeat | 366.2 → 342.8 | 173.1 → 162.2 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 164.1 → 167.5 |

The bounded profile spilled on Q4, Q9, Q13, Q17, Q18, Q20, Q21 and Q22. Q17 alone wrote about 61.3 MB. In B1 the scan pipeline grouping decimal quantities by part key allocated about 534 MB on its driving thread and produced 20,000 rows. Neither join build spilled. [Adaptive aggregation](../../src/QEngine/Operators/Aggregates/AdaptiveAggregate.cs) admits at most 2,048 resident groups under this state cap before considering the byte budget. The remaining groups take an ordered path. The next experiment should test whether using more of the available budget for resident groups can reduce this spill while preserving space for the ordered path and upstream work. Keep the original quotas and compare skew, overflow, nulls, cancellation and failure cleanup.

The [supervisor](../../scripts/ci/watch_resources.py) sampled the entire experiment tree, including Python, generation, DuckDB and all concurrent clients. Each run had a 16 GiB RAM floor and a 20 GiB disk floor. Values here cover A and B together. Sampling can miss short peaks.

| Mode | Peak tree RSS MiB | Minimum effective available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| serial | 641.3 | 84.6 | 459.9 |
| bounded | 586.5 | 83.7 | 458.3 |
| parallel | 604.4 | 82.8 | 457.9 |
| concurrent | 1166.1 | 101.7 | 463.8 |
| repeat | 624.0 | 101.0 | 463.9 |

## Per-query results

All timings are milliseconds. B/A above one indicates a slowdown. Pair columns show the percentage change in warm medians with the two execution orders. First pull is warm time through the first Arrow batch or end of stream. Complete times include first pull, remaining Arrow batches and Python conversion. Differences use unrounded values.

### Serial results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 106.16 → 108.07 | +1.91 | 1.018 | +53.5% | +0.5% | 105.69 → 107.60 | 283.28 → 374.65 | +91.37 | 1.323 |
| 2 | 26.28 → 36.34 | +10.06 | 1.383 | +10.2% | +231.5% | 25.86 → 35.87 | 210.47 → 235.30 | +24.84 | 1.118 |
| 3 | 64.08 → 70.01 | +5.93 | 1.093 | +9.4% | -57.5% | 63.73 → 69.69 | 254.51 → 278.91 | +24.40 | 1.096 |
| 4 | 32.25 → 34.81 | +2.57 | 1.080 | +14.4% | +236.7% | 31.96 → 34.52 | 195.62 → 229.65 | +34.03 | 1.174 |
| 5 | 64.89 → 78.78 | +13.89 | 1.214 | +19.0% | +0.5% | 64.64 → 78.46 | 277.06 → 273.21 | -3.86 | 0.986 |
| 6 | 40.89 → 58.71 | +17.82 | 1.436 | +180.5% | -83.6% | 40.65 → 58.41 | 200.39 → 183.37 | -17.02 | 0.915 |
| 7 | 67.20 → 70.11 | +2.91 | 1.043 | +80.0% | -12.8% | 66.91 → 69.81 | 266.13 → 257.31 | -8.82 | 0.967 |
| 8 | 83.32 → 149.15 | +65.83 | 1.790 | +90.1% | +89.2% | 83.05 → 148.84 | 258.80 → 269.22 | +10.42 | 1.040 |
| 9 | 178.91 → 162.75 | -16.16 | 0.910 | +5.3% | -66.4% | 178.35 → 160.51 | 352.87 → 595.58 | +242.71 | 1.688 |
| 10 | 163.75 → 148.15 | -15.59 | 0.905 | +45.4% | -37.1% | 163.39 → 147.79 | 296.72 → 543.80 | +247.09 | 1.833 |
| 11 | 34.14 → 170.95 | +136.82 | 5.008 | +1341.8% | +44.6% | 30.82 → 167.81 | 206.76 → 238.51 | +31.75 | 1.154 |
| 12 | 69.90 → 73.93 | +4.03 | 1.058 | +13.5% | -3.0% | 69.64 → 73.66 | 240.89 → 311.98 | +71.09 | 1.295 |
| 13 | 181.75 → 96.10 | -85.65 | 0.529 | +146.1% | -49.5% | 181.43 → 95.81 | 315.04 → 209.30 | -105.73 | 0.664 |
| 14 | 64.54 → 57.43 | -7.11 | 0.890 | -11.0% | +80.1% | 64.26 → 57.17 | 233.53 → 216.89 | -16.64 | 0.929 |
| 15 | 38.93 → 39.64 | +0.71 | 1.018 | -24.3% | +738.0% | 38.66 → 39.34 | 222.90 → 316.82 | +93.92 | 1.421 |
| 16 | 44.99 → 42.58 | -2.41 | 0.946 | -16.2% | +0.0% | 43.53 → 41.16 | 216.95 → 202.28 | -14.68 | 0.932 |
| 17 | 98.35 → 103.29 | +4.93 | 1.050 | -2.4% | +7.1% | 98.09 → 103.01 | 282.76 → 278.98 | -3.78 | 0.987 |
| 18 | 95.08 → 92.09 | -2.99 | 0.969 | -58.8% | -14.8% | 94.35 → 91.73 | 266.59 → 385.38 | +118.79 | 1.446 |
| 19 | 95.41 → 147.31 | +51.91 | 1.544 | +49.7% | +69.9% | 95.13 → 147.05 | 300.76 → 270.03 | -30.73 | 0.898 |
| 20 | 91.62 → 75.68 | -15.94 | 0.826 | -0.5% | -32.3% | 91.32 → 75.40 | 332.35 → 333.16 | +0.81 | 1.002 |
| 21 | 151.73 → 142.58 | -9.15 | 0.940 | -3.2% | -9.0% | 151.41 → 142.22 | 349.31 → 349.94 | +0.62 | 1.002 |
| 22 | 42.87 → 65.12 | +22.24 | 1.519 | -56.4% | +28.2% | 42.56 → 64.82 | 218.17 → 340.78 | +122.61 | 1.562 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 267.32 → 281.30 | +13.98 | 1.052 | +8.7% | +4.2% | 266.75 → 280.72 | 452.71 → 514.72 | +62.00 | 1.137 |
| 2 | 68.26 → 69.02 | +0.75 | 1.011 | +17.4% | -9.2% | 67.65 → 68.37 | 257.15 → 277.13 | +19.98 | 1.078 |
| 3 | 94.14 → 94.57 | +0.43 | 1.005 | +7.0% | -11.8% | 93.70 → 93.77 | 281.83 → 327.50 | +45.67 | 1.162 |
| 4 | 162.97 → 168.42 | +5.45 | 1.033 | +4.8% | +3.7% | 162.60 → 168.03 | 330.34 → 437.42 | +107.08 | 1.324 |
| 5 | 107.43 → 106.01 | -1.42 | 0.987 | +1.4% | +1.8% | 107.01 → 105.54 | 300.79 → 309.35 | +8.56 | 1.028 |
| 6 | 37.86 → 44.50 | +6.64 | 1.175 | +29.8% | -33.5% | 37.54 → 44.11 | 189.63 → 230.40 | +40.77 | 1.215 |
| 7 | 88.73 → 100.53 | +11.80 | 1.133 | +178.4% | -32.8% | 88.31 → 100.08 | 313.08 → 294.31 | -18.77 | 0.940 |
| 8 | 104.19 → 89.68 | -14.52 | 0.861 | -0.4% | -19.8% | 103.79 → 89.23 | 311.87 → 387.36 | +75.49 | 1.242 |
| 9 | 966.88 → 944.01 | -22.87 | 0.976 | +0.8% | -17.9% | 966.20 → 943.34 | 1,167.91 → 1,161.79 | -6.12 | 0.995 |
| 10 | 327.15 → 272.65 | -54.49 | 0.833 | -40.7% | +8.8% | 326.63 → 272.08 | 444.13 → 708.47 | +264.34 | 1.595 |
| 11 | 55.50 → 52.67 | -2.83 | 0.949 | -26.2% | +7.8% | 52.08 → 49.22 | 208.63 → 281.43 | +72.81 | 1.349 |
| 12 | 73.85 → 77.44 | +3.59 | 1.049 | -3.6% | +33.7% | 73.39 → 77.04 | 222.67 → 257.51 | +34.84 | 1.156 |
| 13 | 277.56 → 261.17 | -16.39 | 0.941 | -18.9% | -0.9% | 277.18 → 260.76 | 419.81 → 420.71 | +0.90 | 1.002 |
| 14 | 86.80 → 88.46 | +1.66 | 1.019 | -1.1% | +6.6% | 86.38 → 88.03 | 241.86 → 251.63 | +9.78 | 1.040 |
| 15 | 67.12 → 52.66 | -14.46 | 0.785 | -20.2% | -21.5% | 66.68 → 52.22 | 227.72 → 233.94 | +6.22 | 1.027 |
| 16 | 154.78 → 122.48 | -32.30 | 0.791 | -28.1% | -20.9% | 152.73 → 120.42 | 297.69 → 310.22 | +12.53 | 1.042 |
| 17 | 2,318.93 → 2,260.20 | -58.73 | 0.975 | -9.0% | +20.4% | 2,318.16 → 2,259.74 | 2,329.30 → 2,379.30 | +50.00 | 1.021 |
| 18 | 627.82 → 621.80 | -6.02 | 0.990 | +37.8% | -9.1% | 627.28 → 621.32 | 870.14 → 852.51 | -17.64 | 0.980 |
| 19 | 95.91 → 106.53 | +10.62 | 1.111 | +9.3% | -8.3% | 95.51 → 106.11 | 278.43 → 270.46 | -7.97 | 0.971 |
| 20 | 508.37 → 504.57 | -3.80 | 0.993 | -0.8% | +3.1% | 507.97 → 504.16 | 714.83 → 695.99 | -18.83 | 0.974 |
| 21 | 590.49 → 639.57 | +49.08 | 1.083 | -1.4% | +16.3% | 590.06 → 639.11 | 806.59 → 774.41 | -32.18 | 0.960 |
| 22 | 159.80 → 189.01 | +29.22 | 1.183 | +237.6% | +7.4% | 159.42 → 188.56 | 368.99 → 335.65 | -33.34 | 0.910 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 76.42 → 80.36 | +3.94 | 1.052 | -5.9% | +10.0% | 76.14 → 80.04 | 296.28 → 235.66 | -60.62 | 0.795 |
| 2 | 41.09 → 29.54 | -11.55 | 0.719 | -27.5% | -10.6% | 40.59 → 29.04 | 336.88 → 202.66 | -134.21 | 0.602 |
| 3 | 63.29 → 59.33 | -3.96 | 0.937 | -10.0% | -5.4% | 62.91 → 59.09 | 361.26 → 261.44 | -99.81 | 0.724 |
| 4 | 36.31 → 30.35 | -5.96 | 0.836 | -69.2% | -11.7% | 36.12 → 30.16 | 345.27 → 197.28 | -148.00 | 0.571 |
| 5 | 80.40 → 59.90 | -20.50 | 0.745 | -38.5% | -10.9% | 80.15 → 59.62 | 273.87 → 244.84 | -29.03 | 0.894 |
| 6 | 41.05 → 36.49 | -4.56 | 0.889 | -61.9% | +12.9% | 40.88 → 36.30 | 195.23 → 210.36 | +15.13 | 1.077 |
| 7 | 75.33 → 57.20 | -18.13 | 0.759 | -70.0% | -0.9% | 75.08 → 56.96 | 277.45 → 267.98 | -9.47 | 0.966 |
| 8 | 68.60 → 64.00 | -4.60 | 0.933 | -22.3% | +6.5% | 68.36 → 63.76 | 264.17 → 259.88 | -4.29 | 0.984 |
| 9 | 149.84 → 160.45 | +10.61 | 1.071 | -23.1% | +70.8% | 149.31 → 159.82 | 295.10 → 294.91 | -0.19 | 0.999 |
| 10 | 104.02 → 108.33 | +4.31 | 1.041 | -24.2% | +42.3% | 103.64 → 107.99 | 290.06 → 269.18 | -20.88 | 0.928 |
| 11 | 31.59 → 33.91 | +2.32 | 1.073 | -2.8% | +26.1% | 28.47 → 30.79 | 206.64 → 210.93 | +4.29 | 1.021 |
| 12 | 57.22 → 127.51 | +70.29 | 2.228 | -1.5% | +397.6% | 57.06 → 127.29 | 223.66 → 368.86 | +145.19 | 1.649 |
| 13 | 96.96 → 76.15 | -20.81 | 0.785 | -37.7% | +36.6% | 96.72 → 75.87 | 244.43 → 241.35 | -3.08 | 0.987 |
| 14 | 50.53 → 73.64 | +23.11 | 1.457 | +11.9% | +54.6% | 50.31 → 73.32 | 209.29 → 211.15 | +1.86 | 1.009 |
| 15 | 39.69 → 59.70 | +20.00 | 1.504 | +8.1% | +164.3% | 39.49 → 59.51 | 224.99 → 239.86 | +14.88 | 1.066 |
| 16 | 47.48 → 34.91 | -12.57 | 0.735 | -20.9% | -25.9% | 46.18 → 33.01 | 206.94 → 198.52 | -8.42 | 0.959 |
| 17 | 113.66 → 160.56 | +46.90 | 1.413 | +8.3% | +66.8% | 113.39 → 160.37 | 277.69 → 403.01 | +125.32 | 1.451 |
| 18 | 84.03 → 87.22 | +3.19 | 1.038 | -8.2% | +25.1% | 83.74 → 86.87 | 258.74 → 267.56 | +8.82 | 1.034 |
| 19 | 69.69 → 76.11 | +6.41 | 1.092 | -6.3% | +32.5% | 69.50 → 75.95 | 244.52 → 241.85 | -2.67 | 0.989 |
| 20 | 83.69 → 71.33 | -12.36 | 0.852 | -18.2% | +6.4% | 82.40 → 71.12 | 261.22 → 265.65 | +4.43 | 1.017 |
| 21 | 149.95 → 155.08 | +5.12 | 1.034 | +2.5% | -1.2% | 149.75 → 154.78 | 311.81 → 322.26 | +10.45 | 1.034 |
| 22 | 39.26 → 39.79 | +0.53 | 1.013 | +5.0% | -0.7% | 38.98 → 39.49 | 216.22 → 210.57 | -5.65 | 0.974 |

### Concurrent results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 101.28 → 101.09 | -0.19 | 0.998 | -0.2% | -0.5% | 100.92 → 100.64 | 247.16 → 246.89 | -0.28 | 0.999 |
| 2 | 25.18 → 25.70 | +0.52 | 1.021 | +0.7% | +2.7% | 24.75 → 25.24 | 186.46 → 187.83 | +1.36 | 1.007 |
| 3 | 63.08 → 63.65 | +0.57 | 1.009 | -0.1% | +1.1% | 62.78 → 63.32 | 235.17 → 236.43 | +1.25 | 1.005 |
| 4 | 29.44 → 28.97 | -0.47 | 0.984 | -1.6% | -1.0% | 29.25 → 28.70 | 175.97 → 179.69 | +3.72 | 1.021 |
| 5 | 65.76 → 65.00 | -0.76 | 0.988 | +0.2% | -0.4% | 65.49 → 64.74 | 228.11 → 234.49 | +6.37 | 1.028 |
| 6 | 35.11 → 34.62 | -0.49 | 0.986 | -1.8% | -0.5% | 34.88 → 34.43 | 175.41 → 172.79 | -2.62 | 0.985 |
| 7 | 60.50 → 64.65 | +4.15 | 1.069 | +0.4% | +12.0% | 60.25 → 64.35 | 228.74 → 243.97 | +15.23 | 1.067 |
| 8 | 73.64 → 74.86 | +1.22 | 1.017 | +2.8% | +1.0% | 73.39 → 74.59 | 244.47 → 247.64 | +3.17 | 1.013 |
| 9 | 155.40 → 143.51 | -11.89 | 0.923 | -8.5% | -5.6% | 154.29 → 142.97 | 303.59 → 294.43 | -9.16 | 0.970 |
| 10 | 118.89 → 120.72 | +1.83 | 1.015 | +2.1% | -0.7% | 118.51 → 120.36 | 284.36 → 288.09 | +3.72 | 1.013 |
| 11 | 31.20 → 31.08 | -0.12 | 0.996 | -0.4% | -0.4% | 28.15 → 28.00 | 197.40 → 197.16 | -0.24 | 0.999 |
| 12 | 66.86 → 69.10 | +2.24 | 1.033 | +4.2% | +2.7% | 66.36 → 68.85 | 227.20 → 224.89 | -2.31 | 0.990 |
| 13 | 116.60 → 86.99 | -29.61 | 0.746 | -25.2% | -24.1% | 116.31 → 86.79 | 255.82 → 193.31 | -62.52 | 0.756 |
| 14 | 47.19 → 47.67 | +0.48 | 1.010 | +1.5% | -0.3% | 46.96 → 47.44 | 200.46 → 201.27 | +0.81 | 1.004 |
| 15 | 40.06 → 39.45 | -0.61 | 0.985 | +0.5% | -5.2% | 39.78 → 39.21 | 211.32 → 206.00 | -5.32 | 0.975 |
| 16 | 45.77 → 33.58 | -12.19 | 0.734 | -26.6% | -27.0% | 44.26 → 32.19 | 205.30 → 189.97 | -15.33 | 0.925 |
| 17 | 97.59 → 97.86 | +0.27 | 1.003 | +0.6% | +0.1% | 97.32 → 97.63 | 257.24 → 258.39 | +1.15 | 1.004 |
| 18 | 69.91 → 71.50 | +1.59 | 1.023 | +4.9% | -0.1% | 69.23 → 71.16 | 243.72 → 241.33 | -2.39 | 0.990 |
| 19 | 83.32 → 81.37 | -1.95 | 0.977 | -2.2% | -0.6% | 83.06 → 81.13 | 246.17 → 239.54 | -6.62 | 0.973 |
| 20 | 82.25 → 72.68 | -9.58 | 0.884 | -12.2% | -9.2% | 82.03 → 72.42 | 254.33 → 246.65 | -7.68 | 0.970 |
| 21 | 146.35 → 148.03 | +1.68 | 1.012 | +2.7% | -0.3% | 145.99 → 147.70 | 318.27 → 319.39 | +1.11 | 1.003 |
| 22 | 42.05 → 41.17 | -0.87 | 0.979 | -3.3% | -1.4% | 41.77 → 40.92 | 191.78 → 190.89 | -0.89 | 0.995 |

### Repeat results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 100.06 → 99.78 | -0.28 | 0.997 | -0.5% | -0.5% | 99.63 → 99.40 | 247.04 → 245.89 | -1.15 | 0.995 |
| 2 | 25.83 → 25.31 | -0.52 | 0.980 | -4.7% | +1.6% | 25.35 → 24.81 | 185.93 → 187.23 | +1.30 | 1.007 |
| 3 | 61.27 → 60.04 | -1.22 | 0.980 | -0.3% | -3.8% | 60.93 → 59.74 | 231.19 → 231.91 | +0.72 | 1.003 |
| 4 | 28.92 → 29.83 | +0.90 | 1.031 | +1.0% | +4.8% | 28.68 → 29.54 | 179.54 → 183.95 | +4.41 | 1.025 |
| 5 | 64.71 → 64.08 | -0.63 | 0.990 | -1.1% | -1.0% | 64.45 → 63.84 | 230.72 → 233.84 | +3.12 | 1.014 |
| 6 | 35.19 → 34.76 | -0.44 | 0.988 | -0.8% | -2.0% | 34.95 → 34.52 | 175.29 → 179.03 | +3.75 | 1.021 |
| 7 | 60.03 → 58.65 | -1.39 | 0.977 | -2.0% | -2.2% | 59.75 → 58.37 | 234.86 → 231.57 | -3.29 | 0.986 |
| 8 | 73.33 → 74.53 | +1.20 | 1.016 | +2.7% | +1.1% | 73.05 → 74.27 | 243.93 → 247.14 | +3.21 | 1.013 |
| 9 | 150.35 → 140.28 | -10.07 | 0.933 | -10.7% | -6.3% | 149.72 → 139.72 | 294.66 → 296.81 | +2.15 | 1.007 |
| 10 | 122.51 → 114.65 | -7.86 | 0.936 | -7.3% | -0.4% | 122.08 → 114.30 | 287.73 → 278.60 | -9.13 | 0.968 |
| 11 | 31.44 → 31.73 | +0.28 | 1.009 | +2.2% | -0.6% | 28.38 → 28.65 | 197.97 → 198.73 | +0.76 | 1.004 |
| 12 | 67.51 → 67.15 | -0.36 | 0.995 | +2.2% | -4.8% | 67.25 → 66.93 | 226.45 → 227.04 | +0.59 | 1.003 |
| 13 | 103.31 → 80.28 | -23.03 | 0.777 | -19.4% | -23.6% | 103.00 → 79.98 | 241.15 → 186.27 | -54.88 | 0.772 |
| 14 | 47.26 → 47.75 | +0.48 | 1.010 | +1.3% | +0.2% | 47.01 → 47.44 | 202.72 → 201.41 | -1.31 | 0.994 |
| 15 | 38.71 → 39.76 | +1.05 | 1.027 | +5.0% | +2.0% | 38.44 → 39.48 | 208.57 → 206.77 | -1.81 | 0.991 |
| 16 | 45.63 → 33.06 | -12.58 | 0.724 | -30.4% | -26.2% | 44.21 → 31.63 | 203.92 → 190.00 | -13.93 | 0.932 |
| 17 | 99.67 → 95.99 | -3.67 | 0.963 | -6.4% | +1.1% | 99.40 → 95.75 | 255.11 → 249.73 | -5.38 | 0.979 |
| 18 | 72.72 → 69.96 | -2.76 | 0.962 | -2.4% | +2.0% | 72.37 → 69.61 | 251.38 → 243.87 | -7.51 | 0.970 |
| 19 | 84.06 → 81.74 | -2.33 | 0.972 | -4.5% | -0.9% | 83.81 → 81.48 | 250.52 → 244.12 | -6.40 | 0.974 |
| 20 | 77.55 → 68.33 | -9.22 | 0.881 | -4.7% | -13.7% | 77.30 → 68.08 | 249.93 → 245.37 | -4.56 | 0.982 |
| 21 | 144.18 → 143.48 | -0.70 | 0.995 | -8.4% | -1.9% | 143.81 → 143.16 | 315.48 → 315.58 | +0.10 | 1.000 |
| 22 | 41.35 → 41.41 | +0.06 | 1.001 | +2.6% | +0.1% | 41.08 → 41.14 | 190.89 → 189.79 | -1.10 | 0.994 |

## Verification

The installed Release wheel passed 1,944 Python tests. Both native suites passed all 2,895 tests, including [mask equivalence on nullable slices](../../tests/QEngine.Tests/SqlStringPredicateTests.cs). The [parallel Parquet tests](../../tests/engine/test_sql_predicates.py) exercise batch predicates both enabled and disabled. Ruff and mypy passed. Classic Spark profiles passed 42 checks on 3.5.8 and 46 on 4.3.0. The [API audit](../../docs/query-api-audit.md#093-text-filters-and-wheel-recovery) covers the separate 12-query comparisons with both Spark versions and Rust Repark, and installation, quota recovery and rollback at the Python floor. All data tests used disposable inputs with loopback-only networking.

## Reproduce the comparisons

Use the [wheel builder](../../scripts/build_wheel.py) on Linux x86-64 with the pinned .NET 11 SDK. Build each revision in a separate clean directory. Install each wheel in an independent CPython 3.12.3 environment with PyArrow 26.0.1, DuckDB 2.0.0, duckdb-extension-tpch 2.0.0, pandas 3.1.1 and Polars 2.2.0. All three wheels carry development package version 0.88.0. The host was an AMD Ryzen Threadripper 3970X. The [previous study](operator-profiles.md#reproduce) records the first two wheel identities as well.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| 0.91 | `3b61e27d0258c6e3a418a7c6dc719b5cac11a72f` | `f88d50c38b91c477526e52d4c0971de8d444bebf7d3887d6864278c10234b55c` |
| 0.92 | `d03ddfa2826f686a6a33afcf76d1257e0fddc825` | `4e49212656206ca7e7ed4bc6ab5424cb61b72138c9d672c6db2c985b6ee4ab3f` |
| 0.93 | `204dbeafc3da63912353ffa941cf63f5394a5bb3` | `e423c40edc373bc6c0376c8e6d202c7902d92ba1402cecc33475aecbd58166ce` |

From this checkout, set `PRE`, `A` and `B` to the absolute Python executable paths for 0.91, 0.92 and 0.93. Use separate environments and keep virtualenv interpreter symlinks intact. Choose available logical CPUs on different physical cores. Set `OTHER` to the alternate CPU for the repeat. These experiments run locally with only loopback networking and a temporary home. The output directory holds local paths, host information and raw results. Keep it private.

```bash
set -eu
out=$(mktemp -d)
echo "$out"
cpus=(26 27 28 29)
OTHER=24
export DOTNET_PROCESSOR_COUNT=1
supervise_query_run() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh "$@"
}

for phase in pre post; do
  first=$PRE
  second=$A
  sequence=(a1 b1 b2 a2)
  if [[ $phase == post ]]; then
    first=$A
    second=$B
    sequence=(b1 a1 a2 b2)
  fi
  for run in "${sequence[@]}"; do
    py=$first
    if [[ $run == b* ]]; then py=$second; fi
    supervise_query_run "$phase-$run" env ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
      taskset -c "${cpus[0]}" "$py" -I tools/benchmarks/tpch.py \
      --queries 8,13,20 --runs 5 --scale-factor 0.1 --parquet-parallelism 1 \
      --execution-parallelism 1 --duckdb-threads 1 --no-spill --phase-timings \
      --output "$out/$phase-$run.json" >"$out/$phase-$run.log"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$phase-$1.json" "$out/$phase-$2.json" \
      --output "$out/$phase-$1-$2.json" >/dev/null
  done
done

for mode in serial bounded parallel concurrent; do
  supervise_query_run "$mode" python3 -m tools.benchmarks.run_tpch_matrix \
    --mode "$mode" --cpus "${cpus[@]}" --runs 2 --baseline "$A" \
    --candidate "$B" --output-dir "$out/$mode"
done
supervise_query_run repeat python3 -m tools.benchmarks.run_tpch_matrix \
  --mode serial --cpus "$OTHER" --runs 3 --baseline "$A" \
  --candidate "$B" --output-dir "$out/repeat"
```

Each mode creates a fresh directory. `plan.json` records requested controls, placements and interpreters. For example, `a1-0.json` is the first baseline report for client zero. `pair-1-0.json` contains the first comparison, including sample counts, variances, resource counters and output digests. `a1-timing.json` records the interval for the entire client invocation, including generation and verification. The runner checks every client and repeat against the first report and preserves failed logs for diagnosis.
