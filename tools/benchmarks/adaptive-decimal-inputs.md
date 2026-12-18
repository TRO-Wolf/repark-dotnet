# Reading decimal inputs once per batch for resident string groups

**Warm Q1 fell from 261.88 to 174.31 ms (−33.4%) under a 64 MiB state budget and a 32,768-row cap.** Both orders improved. The worker kept the same four groups, processed 591,856 rows and wrote no spill runs. Peak tracked state stayed at 23,088 bytes.

## Why Q1

The [integer partition study](integer-join-partitions.md) found a bounded Q1 slowdown. The [inner join study](buffered-inner-joins.md#third-set-of-cores) found large four-worker swings on Q1. The query joins no tables. Its filtered input produces four groups with two short string keys and several decimal sums and averages. Enabling spill changes the available aggregation strategies even when every group fits in memory.

The [adaptive reducer](../../docs/adaptive-aggregation.md#reading-decimal-inputs-for-resident-string-groups) now binds eligible Arrow inputs once per batch. It updates cached states in input order until the first miss, releasing the temporary reservation before normal admission resumes. The first batch, nullable arguments, frozen admission and unsupported metrics keep their usual handling. A null grouping key is a valid key.

## Focused comparisons

A is the [buffered inner join build](buffered-inner-joins.md). B adds the [input binding loop](../../src/QEngine/Operators/Aggregates/CompactStringGroupCache.cs). The earlier comparison substitutes the [0.99 build](bounded-sort-comparisons.md) for A, so it includes all changes since that point.

All measurements used generated Parquet data, installed Release wheels and both comparison orders. The bounded comparison on CPU 9 used A1, B1, B2, A2. The earlier comparison on the same core reversed those orders. Both ran at SF 0.1 with four cold and four warm samples per query in each invocation. The larger run used SF 0.25 with three of each on CPU 15 in B1, A1, A2, B2 order. The [mode guide](README.md#inner-joins-and-analytical-queries) describes the default and bounded limits. All three comparisons enabled spill.

Times in milliseconds include consuming the results in Python. Medians pool both invocations of each build. Pair columns show the warm change within each order. Sibling activity is the highest observed over the set. The [timing guide](tpch.md#timing-and-evidence) describes the separate profiling and answer checks.

| Comparison | SF | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Bounded | 0.1 | 1 | 261.88 → 174.31 | -33.4% | -32.8% | -33.8% | 420.58 → 338.26 | 0.7% |
| Bounded | 0.1 | 4 | 97.69 → 95.99 | -1.7% | -1.6% | -1.6% | 252.55 → 253.39 | 0.7% |
| Bounded | 0.1 | 9 | 316.79 → 305.19 | -3.7% | -3.3% | -4.2% | 483.68 → 475.52 | 0.7% |
| Bounded | 0.1 | 13 | 199.18 → 197.65 | -0.8% | -0.5% | -0.2% | 341.69 → 339.13 | 0.7% |
| Earlier bounded | 0.1 | 1 | 259.66 → 175.14 | -32.5% | -32.9% | -31.8% | 414.33 → 339.99 | 1.7% |
| Larger | 0.25 | 1 | 709.55 → 460.63 | -35.1% | -34.5% | -34.8% | 864.74 → 657.84 | 53.0% |

The immediate comparison saved 87.57 ms warm and 82.32 ms cold on Q1. Both orders improved against the earlier build too, with an overall warm reduction of 32.5%. This closes the earlier bounded Q1 gap on this workload. The other three queries did not use the new loop and provide a check on timing variation.

At SF 0.25 the warm median fell from 709.55 to 460.63 ms. The orders agreed within 0.3 percentage points. Sibling activity reached 53.0% in this comparison. The smaller bounded run with 0.7% maximum sibling activity provides stronger evidence for the size of the improvement.

## Q1 profiles

Row counts show the subset of resident rows processed from bound inputs. These rows are also included in cache hits. For differing counts the slash separates invocations 1 and 2. Cost columns show medians across two profiles per wheel. The scan and argument projection columns sum exclusive operator times in milliseconds. Allocations are cumulative across the worker. Its peak working set includes the runtime and libraries.

| Comparison | Resident rows | Bound rows | Cache hits | Scan ms | Argument ms | Allocated MB | Tracked peak bytes | Worker peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Bounded | 591,856 → 591,856 | 0 → 583,796 | 591,852 → 591,852 | 127.73 → 30.79 | 53.91 → 56.41 | 63.64 → 63.64 | 23,088 → 23,088 | 108.25 → 111.11 |
| Earlier bounded | 591,856 → 591,856 | 0 → 583,796 | 591,852 → 591,852 | 120.91 → 31.02 | 54.44 → 57.86 | 63.63 → 63.64 | 23,088 → 23,088 | 116.65 → 114.83 |
| Larger | 1,478,426 → 1,478,426 | 0 → 1,470,366 | 1,478,422 → 1,478,422 | 343.95 → 80.16 | 147.56 → 165.19 | 158.80 → 158.82 | 23,088 → 23,088 | 132.33 → 126.28 |
| spill | 591,856 → 591,856 | 0 → 583,796 | 591,852 → 591,852 | 128.55 → 30.34 | 54.20 → 61.97 | 63.64 → 63.64 | 23,088 → 23,088 | 108.63 → 117.41 |
| bounded | 591,856 → 591,856 | 0 → 583,796 | 591,852 → 591,852 | 127.41 → 30.48 | 54.03 → 55.64 | 63.64 → 63.64 | 23,088 → 23,088 | 112.62 → 111.81 |
| parallel-spill | 591,856 → 591,856 | 0 → 583,796 | 591,852 → 591,852 | 178.75 → 30.88 | 107.39 → 60.12 | 63.80 → 63.76 | 23,088 → 23,088 | 166.90 → 161.61 |
| parallel | 0 → 0 | 0 → 0 | 591,560 → 591,560 | 54.80 → 51.57 | 0.00 → 0.00 | 20.10 → 20.12 | 37,336 → 37,336 | 159.87 → 148.00 |
| Repeat spill | 591,856 → 591,856 | 0 → 583,796 | 591,852 → 591,852 | 130.68 → 35.31 | 54.53 → 67.57 | 63.64 → 63.64 | 23,088 → 23,088 | 112.72 → 119.15 |
| Repeat bounded | 591,856 → 591,856 | 0 → 583,796 | 591,852 → 591,852 | 128.05 → 32.39 | 54.31 → 61.85 | 63.65 → 63.64 | 23,088 → 23,088 | 114.97 → 115.48 |
| Repeat parallel-spill | 591,856 → 591,856 | 0 → 583,796 | 591,852 → 591,852 | 137.18 → 33.98 | 188.60 → 93.60 | 63.75 → 63.78 | 23,088 → 23,088 | 171.77 → 166.91 |
| Repeat parallel | 0 → 0 | 0 → 0 | 591,560 → 591,560 | 58.39 → 55.35 | 0.00 → 0.00 | 20.10 → 20.10 | 37,336 → 37,336 | 142.92 → 165.43 |
| Check spill | 591,856 → 591,856 | 0 → 583,796 | 591,852 → 591,852 | 129.64 → 31.56 | 55.12 → 58.57 | 63.63 → 63.64 | 23,088 → 23,088 | 114.94 → 117.32 |
| Check parallel | 0 → 0 | 0 → 0 | 591,560 → 591,560 | 54.08 → 60.62 | 0.00 → 0.00 | 20.10 → 20.13 | 37,336 → 37,336 | 161.49 → 159.73 |

The bound loop processed 583,796 of 591,856 Q1 rows at SF 0.1 in the one-worker focused run. The other 8,060 used ordinary grouping. The cache reported exactly 591,852 hits and four misses in each profile. The scan pipeline, which includes the work updating these groups, fell from 127.73 to 30.79 ms. Projecting aggregate arguments rose from 53.91 to 56.41 ms and remains a separate cost. Managed allocations stayed close to 63.64 MB on both builds.

At SF 0.25 the loop processed 1,470,366 of 1,478,426 rows. The scan pipeline fell from 343.95 to 80.16 ms, while projecting aggregate arguments rose from 147.56 to 165.19 ms. No Q1 profile used spill storage. Four-worker Q1 retained the same number of rows as the one-worker run when spill was enabled. With spill disabled, the separate filtered reducer had no resident rows in these counters.

### Reference time

These warm medians use the same B1 and B2 invocations for Q1. The DuckDB reference runs first, in process with a 512 MB limit. The worker uses Spark SQL, a separate .NET process and a retained-state limit. Both consume Python results. The queries, process boundaries and memory limits differ. This gives context for one workload.

| Comparison | QEngine B ms | DuckDB ms | B / DuckDB |
| --- | ---: | ---: | ---: |
| Bounded | 174.31 | 29.99 | 5.81× |
| Earlier bounded | 175.14 | 30.06 | 5.83× |
| Larger | 460.63 | 82.44 | 5.59× |
| spill | 168.95 | 30.10 | 5.61× |
| bounded | 170.67 | 30.06 | 5.68× |
| parallel-spill | 146.91 | 13.75 | 10.68× |
| parallel | 92.91 | 14.76 | 6.29× |
| Repeat spill | 182.61 | 30.81 | 5.93× |
| Repeat bounded | 184.62 | 30.85 | 5.99× |
| Repeat parallel-spill | 167.70 | 16.33 | 10.27× |
| Repeat parallel | 89.08 | 16.40 | 5.43× |
| Check spill | 176.94 | 30.48 | 5.80× |
| Check parallel | 110.10 | 12.98 | 8.48× |

## All 22 queries

Each mode ran A1, B1, B2, A2 with two cold and two warm samples per query per invocation. Each total sums per-query medians in milliseconds over four samples per wheel. All modes used SF 0.1. The one-worker modes used CPU 25 and the four-worker modes used CPUs 25, 26, 16 and 9. The [mode guide](README.md#inner-joins-and-analytical-queries) lists the configured limits. The parallel control disabled spill.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both warm pairs |
| --- | ---: | ---: | ---: | ---: | --- |
| spill | 2,395.81 → 2,286.21 | -4.6% | 5,937.54 → 5,803.54 | -2.3% | 18, 22 |
| bounded | 2,792.79 → 2,689.80 | -3.7% | 6,357.82 → 6,277.96 | -1.3% | 7, 12, 14, 17, 22 |
| parallel-spill | 2,555.99 → 2,263.42 | -11.4% | 6,106.52 → 5,852.60 | -4.2% | 8, 11, 13 |
| parallel | 1,564.55 → 1,759.74 | +12.5% | 5,293.09 → 5,548.01 | +4.8% | 3, 5, 9, 10, 13, 15, 17, 19, 22 |

Only Q1 and Q22 reported bound rows. Q1 saved 92.92 ms with one worker at the default limits and 94.62 ms with the lower limits. With four workers and spill enabled it saved 212.67 ms. Both orders improved in all three modes. Queries outside Q1 and Q22 contributed about 77 ms of the four-worker gain even though they did not use this loop.

In each of the three spill-enabled modes Q22 used the loop for 291 of 641 resident rows. Q22 was 2.0% slower with one worker at default limits. With the lower limits it took slightly longer in each order even though the pooled median fell by 0.09 ms. With four workers it was 5.7% faster. There is no consistent benefit for this smaller group of rows.

The no-spill control used the same [filtered reducer](q1-filtered-groups.md) in both builds. Its total rose by 195.19 ms. Q9, Q10, Q17 and Q19 accounted for about 152 ms of that increase. Allocation totals changed by less than a megabyte and the peak tracked charge stayed at 84.4 MiB. The repeat below covers every query in this mode.

The allocation, GC pause and spill write columns sum per-query medians. Peak columns show the maximum over the two sets of 22 profiles per wheel.

| Mode | Allocated MB A → B | GC pause ms A → B | Peak tracked MiB A → B | Written MB A → B | Peak spill MB A → B | Peak worker MiB A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 538.9 → 538.8 | 245.7 → 228.2 | 69.0 → 69.0 | 0.0 → 0.0 | 0.0 → 0.0 | 192.2 → 186.5 |
| bounded | 597.5 → 597.4 | 277.6 → 278.8 | 19.0 → 19.0 | 33.7 → 33.7 | 7.4 → 7.6 | 188.9 → 185.2 |
| parallel-spill | 539.6 → 539.8 | 300.9 → 293.7 | 69.0 → 69.0 | 0.0 → 0.0 | 0.0 → 0.0 | 243.7 → 243.4 |
| parallel | 345.7 → 345.5 | 217.7 → 219.4 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 235.9 → 220.8 |

### Spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 261.87 → 168.95 | -92.92 | 0.645 | -38.7% | -34.5% | 261.29 → 168.43 | 416.01 → 338.10 | -77.91 | 0.813 |
| 2 | 69.26 → 67.10 | -2.16 | 0.969 | -2.3% | -3.6% | 68.65 → 66.52 | 232.45 → 230.20 | -2.25 | 0.990 |
| 3 | 94.10 → 93.88 | -0.22 | 0.998 | +1.6% | -1.4% | 93.63 → 91.86 | 264.53 → 260.80 | -3.73 | 0.986 |
| 4 | 44.09 → 43.39 | -0.69 | 0.984 | -1.3% | -2.2% | 43.73 → 43.01 | 195.05 → 193.29 | -1.76 | 0.991 |
| 5 | 104.40 → 106.90 | +2.49 | 1.024 | +3.0% | -4.8% | 103.99 → 106.49 | 278.61 → 275.00 | -3.61 | 0.987 |
| 6 | 35.36 → 35.12 | -0.25 | 0.993 | -1.0% | -2.7% | 34.99 → 34.73 | 177.42 → 176.95 | -0.46 | 0.997 |
| 7 | 89.08 → 86.98 | -2.10 | 0.976 | -5.4% | +1.8% | 88.63 → 86.54 | 264.44 → 259.25 | -5.19 | 0.980 |
| 8 | 90.41 → 86.62 | -3.79 | 0.958 | -4.6% | +0.5% | 90.00 → 86.21 | 271.24 → 268.11 | -3.12 | 0.988 |
| 9 | 212.13 → 210.24 | -1.89 | 0.991 | -3.5% | +0.6% | 211.45 → 209.55 | 371.63 → 362.93 | -8.70 | 0.977 |
| 10 | 197.28 → 192.35 | -4.93 | 0.975 | -2.5% | -1.6% | 196.73 → 191.83 | 369.19 → 364.65 | -4.54 | 0.988 |
| 11 | 39.55 → 39.38 | -0.16 | 0.996 | -1.7% | +0.3% | 36.44 → 36.24 | 200.08 → 201.17 | +1.09 | 1.005 |
| 12 | 60.68 → 60.67 | -0.01 | 1.000 | -0.3% | +0.3% | 60.29 → 60.26 | 214.05 → 211.25 | -2.80 | 0.987 |
| 13 | 82.27 → 80.67 | -1.60 | 0.981 | -1.5% | -3.0% | 81.84 → 80.25 | 201.11 → 197.09 | -4.01 | 0.980 |
| 14 | 81.54 → 79.83 | -1.72 | 0.979 | -5.4% | +0.6% | 81.15 → 79.43 | 232.32 → 233.59 | +1.26 | 1.005 |
| 15 | 49.67 → 49.62 | -0.04 | 0.999 | -0.2% | -1.1% | 49.22 → 49.20 | 215.35 → 209.45 | -5.90 | 0.973 |
| 16 | 72.78 → 72.05 | -0.73 | 0.990 | -1.9% | -0.4% | 70.77 → 69.99 | 231.29 → 225.10 | -6.19 | 0.973 |
| 17 | 159.55 → 159.59 | +0.04 | 1.000 | -3.6% | +2.8% | 159.13 → 159.13 | 321.72 → 322.52 | +0.80 | 1.002 |
| 18 | 184.42 → 186.83 | +2.41 | 1.013 | +0.2% | +0.1% | 183.93 → 186.32 | 356.18 → 353.77 | -2.40 | 0.993 |
| 19 | 82.66 → 82.63 | -0.03 | 1.000 | -0.1% | -1.2% | 82.25 → 82.23 | 241.25 → 246.42 | +5.17 | 1.021 |
| 20 | 100.64 → 102.30 | +1.66 | 1.016 | +2.9% | -0.2% | 100.22 → 101.90 | 283.36 → 280.44 | -2.93 | 0.990 |
| 21 | 241.89 → 238.08 | -3.81 | 0.984 | -1.3% | -1.9% | 241.40 → 237.61 | 400.02 → 395.69 | -4.32 | 0.989 |
| 22 | 42.19 → 43.04 | +0.85 | 1.020 | +1.8% | +1.1% | 41.79 → 42.63 | 200.25 → 197.75 | -2.50 | 0.988 |

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 265.28 → 170.67 | -94.62 | 0.643 | -35.1% | -35.7% | 264.45 → 169.78 | 428.63 → 341.79 | -86.83 | 0.797 |
| 2 | 65.71 → 64.49 | -1.22 | 0.981 | -2.7% | -1.9% | 65.17 → 63.87 | 238.09 → 241.39 | +3.30 | 1.014 |
| 3 | 92.70 → 91.85 | -0.86 | 0.991 | +1.6% | -1.2% | 89.85 → 91.34 | 257.35 → 263.46 | +6.12 | 1.024 |
| 4 | 96.84 → 96.08 | -0.76 | 0.992 | -1.1% | -1.6% | 96.47 → 95.74 | 256.34 → 249.88 | -6.46 | 0.975 |
| 5 | 105.58 → 104.08 | -1.50 | 0.986 | -0.3% | -0.6% | 105.15 → 103.66 | 274.31 → 276.55 | +2.23 | 1.008 |
| 6 | 34.51 → 34.92 | +0.41 | 1.012 | -1.2% | +2.0% | 34.27 → 34.55 | 172.76 → 172.01 | -0.75 | 0.996 |
| 7 | 86.83 → 86.97 | +0.14 | 1.002 | +0.8% | +6.0% | 86.42 → 86.53 | 261.70 → 260.34 | -1.36 | 0.995 |
| 8 | 91.91 → 88.75 | -3.17 | 0.966 | -1.8% | -3.9% | 91.52 → 88.34 | 269.50 → 267.13 | -2.37 | 0.991 |
| 9 | 311.08 → 312.37 | +1.29 | 1.004 | -0.5% | +0.9% | 310.42 → 311.73 | 482.88 → 472.78 | -10.10 | 0.979 |
| 10 | 208.84 → 211.58 | +2.75 | 1.013 | -1.0% | +1.8% | 208.26 → 211.06 | 384.97 → 386.09 | +1.12 | 1.003 |
| 11 | 40.38 → 41.05 | +0.68 | 1.017 | -0.2% | +3.7% | 37.26 → 37.88 | 199.04 → 202.89 | +3.85 | 1.019 |
| 12 | 60.04 → 60.78 | +0.75 | 1.012 | +0.8% | +0.9% | 59.70 → 60.40 | 215.36 → 215.44 | +0.08 | 1.000 |
| 13 | 199.26 → 195.22 | -4.05 | 0.980 | -1.8% | -2.2% | 198.86 → 194.81 | 341.01 → 342.74 | +1.73 | 1.005 |
| 14 | 79.16 → 79.80 | +0.64 | 1.008 | +1.1% | +0.1% | 78.77 → 79.41 | 229.81 → 234.20 | +4.39 | 1.019 |
| 15 | 50.24 → 49.76 | -0.48 | 0.991 | -2.6% | +0.1% | 49.80 → 49.34 | 211.95 → 212.23 | +0.29 | 1.001 |
| 16 | 71.98 → 71.44 | -0.55 | 0.992 | +0.9% | -1.2% | 69.83 → 69.49 | 217.69 → 220.24 | +2.54 | 1.012 |
| 17 | 155.33 → 157.13 | +1.80 | 1.012 | +1.6% | +1.4% | 154.94 → 156.72 | 311.99 → 317.24 | +5.26 | 1.017 |
| 18 | 200.78 → 198.50 | -2.28 | 0.989 | -2.4% | -0.4% | 200.30 → 198.01 | 371.14 → 366.28 | -4.86 | 0.987 |
| 19 | 82.76 → 82.28 | -0.48 | 0.994 | -3.2% | +0.2% | 82.36 → 81.89 | 242.43 → 241.08 | -1.36 | 0.994 |
| 20 | 159.71 → 159.75 | +0.03 | 1.000 | +0.1% | -0.7% | 159.35 → 159.38 | 340.21 → 341.66 | +1.45 | 1.004 |
| 21 | 292.15 → 290.73 | -1.42 | 0.995 | -1.1% | +0.2% | 291.76 → 290.35 | 453.64 → 456.01 | +2.37 | 1.005 |
| 22 | 41.70 → 41.61 | -0.09 | 0.998 | +0.0% | +0.8% | 41.30 → 41.25 | 197.01 → 196.53 | -0.48 | 0.998 |

### Parallel-spill results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 359.57 → 146.91 | -212.67 | 0.409 | -63.1% | -59.1% | 359.02 → 146.33 | 480.04 → 299.31 | -180.73 | 0.624 |
| 2 | 69.79 → 68.74 | -1.05 | 0.985 | -1.0% | -1.5% | 69.17 → 68.02 | 232.92 → 230.46 | -2.45 | 0.989 |
| 3 | 91.60 → 90.08 | -1.53 | 0.983 | -11.0% | +4.0% | 91.13 → 89.68 | 269.73 → 273.31 | +3.58 | 1.013 |
| 4 | 45.59 → 46.62 | +1.03 | 1.023 | -8.0% | +6.2% | 45.19 → 46.27 | 197.26 → 208.90 | +11.64 | 1.059 |
| 5 | 100.30 → 89.20 | -11.09 | 0.889 | -16.1% | -9.1% | 99.93 → 88.82 | 279.34 → 272.02 | -7.31 | 0.974 |
| 6 | 45.57 → 38.98 | -6.58 | 0.855 | -19.3% | -11.1% | 45.19 → 38.58 | 194.55 → 182.78 | -11.77 | 0.940 |
| 7 | 86.90 → 85.03 | -1.87 | 0.979 | -2.2% | -2.1% | 86.52 → 84.59 | 267.38 → 270.41 | +3.03 | 1.011 |
| 8 | 90.80 → 90.59 | -0.22 | 0.998 | +4.3% | +0.6% | 90.31 → 90.21 | 278.84 → 273.42 | -5.42 | 0.981 |
| 9 | 215.46 → 204.01 | -11.44 | 0.947 | -5.4% | -20.2% | 214.72 → 203.06 | 346.54 → 347.64 | +1.10 | 1.003 |
| 10 | 177.73 → 189.93 | +12.20 | 1.069 | +13.9% | -10.9% | 177.17 → 189.44 | 370.46 → 362.47 | -7.99 | 0.978 |
| 11 | 38.49 → 41.99 | +3.49 | 1.091 | +5.2% | +19.2% | 35.38 → 37.66 | 211.29 → 214.78 | +3.49 | 1.017 |
| 12 | 56.94 → 67.40 | +10.46 | 1.184 | -9.2% | +29.4% | 56.54 → 66.96 | 227.11 → 212.48 | -14.63 | 0.936 |
| 13 | 80.89 → 82.78 | +1.89 | 1.023 | +1.0% | +2.0% | 80.55 → 82.31 | 210.37 → 206.03 | -4.34 | 0.979 |
| 14 | 78.36 → 76.64 | -1.72 | 0.978 | -6.8% | +3.7% | 78.05 → 76.24 | 244.01 → 230.53 | -13.49 | 0.945 |
| 15 | 50.99 → 47.14 | -3.85 | 0.925 | -10.6% | -12.9% | 50.58 → 46.62 | 220.97 → 220.43 | -0.54 | 0.998 |
| 16 | 73.83 → 73.38 | -0.45 | 0.994 | -10.0% | +0.6% | 71.64 → 70.79 | 242.24 → 231.00 | -11.24 | 0.954 |
| 17 | 166.31 → 165.62 | -0.69 | 0.996 | -3.7% | +3.4% | 165.93 → 165.19 | 327.97 → 323.90 | -4.07 | 0.988 |
| 18 | 204.18 → 190.31 | -13.86 | 0.932 | -11.5% | +1.0% | 203.51 → 189.43 | 355.90 → 351.78 | -4.12 | 0.988 |
| 19 | 84.73 → 79.21 | -5.52 | 0.935 | -15.8% | -2.9% | 84.38 → 78.77 | 261.10 → 254.88 | -6.22 | 0.976 |
| 20 | 104.02 → 101.05 | -2.97 | 0.971 | -1.4% | -9.2% | 103.64 → 100.72 | 283.65 → 281.76 | -1.89 | 0.993 |
| 21 | 289.00 → 245.41 | -43.59 | 0.849 | -6.2% | -23.6% | 288.49 → 244.90 | 381.51 → 391.42 | +9.91 | 1.026 |
| 22 | 44.94 → 42.40 | -2.54 | 0.943 | -6.7% | -5.3% | 44.45 → 41.95 | 223.33 → 212.90 | -10.43 | 0.953 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 86.50 → 92.91 | +6.41 | 1.074 | +6.9% | -2.2% | 86.16 → 92.43 | 237.11 → 269.47 | +32.36 | 1.136 |
| 2 | 26.65 → 27.45 | +0.80 | 1.030 | -0.6% | -7.0% | 26.15 → 26.97 | 205.15 → 187.34 | -17.81 | 0.913 |
| 3 | 63.90 → 67.72 | +3.82 | 1.060 | +5.6% | +21.2% | 63.63 → 67.34 | 251.15 → 251.99 | +0.84 | 1.003 |
| 4 | 38.24 → 34.86 | -3.38 | 0.912 | -11.5% | -5.0% | 37.94 → 34.62 | 200.43 → 197.11 | -3.31 | 0.983 |
| 5 | 62.93 → 67.05 | +4.11 | 1.065 | +9.1% | +29.0% | 62.69 → 66.78 | 244.71 → 255.64 | +10.93 | 1.045 |
| 6 | 38.10 → 38.50 | +0.39 | 1.010 | +18.5% | -21.6% | 37.86 → 38.27 | 209.15 → 208.99 | -0.16 | 0.999 |
| 7 | 63.87 → 61.44 | -2.43 | 0.962 | -5.8% | +54.8% | 63.51 → 61.09 | 252.50 → 262.60 | +10.10 | 1.040 |
| 8 | 75.80 → 77.39 | +1.59 | 1.021 | -4.5% | +25.1% | 75.54 → 77.14 | 256.61 → 256.66 | +0.05 | 1.000 |
| 9 | 142.13 → 187.35 | +45.22 | 1.318 | +22.4% | +40.9% | 141.47 → 186.79 | 297.98 → 314.69 | +16.71 | 1.056 |
| 10 | 102.18 → 147.41 | +45.24 | 1.443 | +23.2% | +92.2% | 101.86 → 147.01 | 284.98 → 292.41 | +7.43 | 1.026 |
| 11 | 32.57 → 31.17 | -1.40 | 0.957 | -1.2% | -2.5% | 29.53 → 28.20 | 203.11 → 212.79 | +9.68 | 1.048 |
| 12 | 69.60 → 80.07 | +10.47 | 1.150 | -3.4% | +107.1% | 69.30 → 79.66 | 232.17 → 237.56 | +5.38 | 1.023 |
| 13 | 75.23 → 84.90 | +9.67 | 1.129 | +14.4% | +17.7% | 74.96 → 84.51 | 199.52 → 211.58 | +12.06 | 1.060 |
| 14 | 48.67 → 50.93 | +2.27 | 1.047 | -10.9% | +4.1% | 48.38 → 50.63 | 201.94 → 217.63 | +15.70 | 1.078 |
| 15 | 44.41 → 51.79 | +7.38 | 1.166 | +13.7% | +25.6% | 44.23 → 51.59 | 212.76 → 232.88 | +20.13 | 1.095 |
| 16 | 42.89 → 34.21 | -8.68 | 0.798 | -30.7% | -2.4% | 41.31 → 32.58 | 216.40 → 201.30 | -15.10 | 0.930 |
| 17 | 124.31 → 156.39 | +32.08 | 1.258 | +24.4% | +59.6% | 124.02 → 156.00 | 302.01 → 308.08 | +6.07 | 1.020 |
| 18 | 72.95 → 86.53 | +13.58 | 1.186 | +40.7% | -3.0% | 72.21 → 86.17 | 256.87 → 285.85 | +28.98 | 1.113 |
| 19 | 74.54 → 104.38 | +29.84 | 1.400 | +83.7% | +15.6% | 74.19 → 104.14 | 252.74 → 322.59 | +69.84 | 1.276 |
| 20 | 81.50 → 80.72 | -0.78 | 0.990 | +227.6% | -1.7% | 81.26 → 80.47 | 244.42 → 288.81 | +44.39 | 1.182 |
| 21 | 158.61 → 156.83 | -1.78 | 0.989 | +1.0% | -10.2% | 158.32 → 156.41 | 324.87 → 324.83 | -0.05 | 1.000 |
| 22 | 38.99 → 39.75 | +0.76 | 1.020 | +4.8% | +0.8% | 38.63 → 39.39 | 206.49 → 207.21 | +0.72 | 1.003 |

### Repeated comparisons

The repeat used CPU 15 for one worker and CPUs 15, 10, 12 and 20 for four. Each invocation measured four cold and four warm actions per query at SF 0.1. Every mode ran B1, A1, A2, B2, reversing the orders used for the first set.

Because the no-spill matrix slowed by 12.5%, we repeated all 22 queries with spill disabled. In the other modes we followed Q1, Q9, Q13, Q20 and Q22, adding Q15, Q18, Q19 and Q21 on four workers. A query also joined the repeat if both pairs were slower and the pooled increase reached 3 ms or 4%, or if the pooled increase reached 12 ms or 15% regardless of order. Selection used unrounded medians.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 1 | 272.10 → 182.61 | -32.9% | -34.1% | -33.5% | 443.63 → 358.57 | 45.2% |
| spill | 9 | 212.85 → 224.24 | +5.3% | +1.6% | +9.0% | 379.12 → 404.44 | 45.2% |
| spill | 13 | 103.83 → 90.19 | -13.1% | -26.1% | +5.8% | 241.24 → 219.63 | 45.2% |
| spill | 20 | 124.90 → 107.62 | -13.8% | -27.5% | +1.3% | 339.28 → 297.56 | 45.2% |
| spill | 22 | 53.42 → 46.27 | -13.4% | -24.6% | -2.9% | 246.77 → 226.05 | 45.2% |
| bounded | 1 | 266.95 → 184.62 | -30.8% | -30.9% | -32.2% | 431.39 → 360.86 | 55.4% |
| bounded | 9 | 333.04 → 330.85 | -0.7% | -2.7% | -0.1% | 510.70 → 509.08 | 55.4% |
| bounded | 13 | 259.85 → 214.95 | -17.3% | -27.6% | -2.4% | 432.89 → 373.67 | 55.4% |
| bounded | 20 | 206.65 → 172.30 | -16.6% | -29.5% | +1.5% | 436.05 → 369.26 | 55.4% |
| bounded | 22 | 52.16 → 44.65 | -14.4% | -24.2% | -0.5% | 241.09 → 210.29 | 55.4% |
| parallel-spill | 1 | 433.18 → 167.70 | -61.3% | -62.8% | -58.6% | 494.34 → 371.48 | 80.4% |
| parallel-spill | 9 | 259.85 → 299.29 | +15.2% | +1.8% | -1.4% | 391.09 → 434.59 | 80.4% |
| parallel-spill | 10 | 199.14 → 216.49 | +8.7% | +8.4% | +2.5% | 395.08 → 413.25 | 80.4% |
| parallel-spill | 11 | 42.37 → 55.02 | +29.9% | +7.8% | +32.9% | 218.47 → 240.71 | 80.4% |
| parallel-spill | 12 | 67.32 → 74.98 | +11.4% | +12.5% | +6.8% | 235.17 → 258.45 | 80.4% |
| parallel-spill | 13 | 85.05 → 85.30 | +0.3% | +0.7% | +34.7% | 227.43 → 242.58 | 80.4% |
| parallel-spill | 15 | 57.20 → 60.96 | +6.6% | -7.1% | +5.9% | 271.61 → 254.68 | 80.4% |
| parallel-spill | 18 | 222.47 → 202.66 | -8.9% | +0.9% | -1.2% | 503.02 → 386.90 | 80.4% |
| parallel-spill | 19 | 96.38 → 92.55 | -4.0% | -9.1% | +64.5% | 324.64 → 281.41 | 80.4% |
| parallel-spill | 20 | 127.47 → 128.64 | +0.9% | -18.4% | +18.8% | 374.62 → 346.86 | 80.4% |
| parallel-spill | 21 | 344.61 → 280.42 | -18.6% | -11.5% | -2.6% | 550.66 → 447.71 | 80.4% |
| parallel-spill | 22 | 58.02 → 48.43 | -16.5% | -21.9% | -2.5% | 273.95 → 218.93 | 80.4% |
| parallel | 1 | 115.53 → 89.08 | -22.9% | -7.9% | -27.2% | 323.04 → 270.25 | 70.5% |
| parallel | 2 | 32.39 → 29.74 | -8.2% | +12.0% | -59.9% | 238.28 → 208.35 | 70.5% |
| parallel | 3 | 80.75 → 73.62 | -8.8% | -19.6% | -5.4% | 296.17 → 268.28 | 70.5% |
| parallel | 4 | 36.28 → 35.63 | -1.8% | -9.4% | +33.9% | 214.80 → 204.39 | 70.5% |
| parallel | 5 | 77.45 → 81.09 | +4.7% | -20.7% | +143.2% | 285.21 → 291.05 | 70.5% |
| parallel | 6 | 42.82 → 56.63 | +32.2% | -2.2% | +88.5% | 213.13 → 268.14 | 70.5% |
| parallel | 7 | 72.77 → 97.12 | +33.5% | +27.7% | +69.4% | 279.54 → 324.34 | 70.5% |
| parallel | 8 | 81.13 → 103.94 | +28.1% | +30.2% | +3.1% | 361.31 → 335.31 | 70.5% |
| parallel | 9 | 162.85 → 158.02 | -3.0% | +53.9% | -35.2% | 528.82 → 587.77 | 70.5% |
| parallel | 10 | 128.85 → 132.02 | +2.5% | +21.1% | -30.1% | 344.77 → 327.83 | 70.5% |
| parallel | 11 | 44.63 → 38.08 | -14.7% | +3.4% | -53.8% | 266.81 → 240.35 | 70.5% |
| parallel | 12 | 87.87 → 73.61 | -16.2% | -7.7% | -41.1% | 274.57 → 249.78 | 70.5% |
| parallel | 13 | 93.85 → 75.56 | -19.5% | -11.3% | -27.6% | 241.55 → 234.13 | 70.5% |
| parallel | 14 | 55.33 → 63.63 | +15.0% | -7.7% | +71.6% | 241.96 → 246.72 | 70.5% |
| parallel | 15 | 51.22 → 51.04 | -0.4% | -14.7% | +38.1% | 261.07 → 255.19 | 70.5% |
| parallel | 16 | 36.75 → 40.41 | +10.0% | -3.3% | +35.4% | 223.93 → 234.82 | 70.5% |
| parallel | 17 | 143.93 → 137.49 | -4.5% | -5.2% | -13.3% | 339.33 → 305.59 | 70.5% |
| parallel | 18 | 91.36 → 77.86 | -14.8% | -7.3% | -32.8% | 295.97 → 287.62 | 70.5% |
| parallel | 19 | 96.82 → 86.80 | -10.4% | -13.4% | -10.4% | 306.96 → 270.20 | 70.5% |
| parallel | 20 | 87.48 → 79.51 | -9.1% | -4.2% | -8.9% | 300.38 → 274.05 | 70.5% |
| parallel | 21 | 174.61 → 159.17 | -8.8% | -12.8% | -1.8% | 378.05 → 348.50 | 70.5% |
| parallel | 22 | 68.94 → 46.33 | -32.8% | -25.4% | -45.1% | 365.38 → 233.47 | 70.5% |

Q1 improved in both orders in all three spill-enabled repeats. Warm times fell by 32.9% on one worker with default limits, 30.8% with tight limits and 61.3% on four workers. Q22 also improved in all three repeats. Q9 was 5.3% slower in the default one-worker repeat. On four workers with spill enabled, Q10 through Q13 were slower in both pairs. Q15 went up by 6.6% overall with mixed directions.

The aggregate result reversed in the no-spill control. The sum of all 22 warm medians went from 1,863.64 to 1,786.38 ms (−4.1%). Cold totals went from 6,581.04 to 6,266.11 ms (−4.8%). Q7 and Q8 took longer in both pairs. Of the original four largest increases, Q9 and Q10 were mixed while Q17 and Q19 improved in both orders.

The busiest sibling reached 80.4% activity during the four-worker spill repeat and 70.5% in the no-spill repeat. Some large changes, including the no-spill Q1 improvement, occurred on paths that never used the new loop. These comparisons cannot establish a general parallel gain or rule out regressions on other queries.

### Checking sensitivity to other activity

The busiest sibling exceeded 40% activity in both one-worker repeats. We took an 18-second sample to choose a third set of physical cores and repeated Q1, Q9 and Q22 at default limits on CPU 19. We also rechecked Q1 and the four queries that contributed most to the original no-spill increase on CPUs 19, 18, 29 and 24. Both checks used SF 0.1 and four samples of each action per invocation. The one-worker order was A1, B1, B2, A2. The four-worker order was B1, A1, A2, B2.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| spill | 1 | 275.20 → 176.94 | -35.7% | -36.5% | -34.5% | 440.08 → 341.99 | 8.5% |
| spill | 9 | 225.51 → 211.45 | -6.2% | -6.7% | -5.9% | 384.01 → 365.86 | 8.5% |
| spill | 22 | 42.09 → 43.21 | +2.6% | +2.5% | +2.1% | 203.72 → 203.05 | 8.5% |
| parallel | 1 | 97.17 → 110.10 | +13.3% | +23.9% | -0.3% | 240.14 → 256.62 | 22.1% |
| parallel | 9 | 133.51 → 129.89 | -2.7% | -0.2% | -10.2% | 307.18 → 299.66 | 22.1% |
| parallel | 10 | 110.46 → 107.68 | -2.5% | -12.3% | +6.6% | 301.27 → 284.77 | 22.1% |
| parallel | 17 | 134.17 → 126.31 | -5.9% | -5.3% | -5.3% | 313.91 → 296.31 | 22.1% |
| parallel | 19 | 87.93 → 75.66 | -14.0% | -10.2% | -16.2% | 264.99 → 258.54 | 22.1% |

On the third core Q1 took 35.7% less time, with the directions agreeing. Q9 improved by 6.2% after slowing down in the preceding one-worker repeat. Q22 took 2.6% longer, repeating the small slowdown at default limits in the initial matrix. In these last Q22 profiles the scan pipeline went from 17.49 to 19.01 ms and aggregate time from 0.12 to 0.10 ms. The end-to-end increase remains open.

Without spill Q9, Q17 and Q19 improved in both pairs. Q10 had mixed directions. The 13.3% no-spill increase on Q1 also split by order. Sibling activity reached 22.1%. The repeatable Q1 benefit in these measurements applies to the adaptive reducer with spill enabled.

## Verification

The [native tests](../../tests/QEngine.Tests/CompactStringGroupingTests.cs) cover sliced Arrow buffers, wide sums that return to the output range, final overflow, mixed metrics and tight budgets. The [installed Python tests](../../tests/aggregates/test_adaptive_aggregate.py) exercise cache collisions, long keys, nullable arguments, null keys, forced spill and opt-outs.

Both installed Release wheels passed DuckDB answer checks in both execution orders. Comparisons checked the inputs, answers and release of tracked state. The Release build passed all 2,970 .NET tests, including 916 Iceberg tests. The installed wheel passed 2,091 Python tests. Ruff and mypy passed. Classic Spark 3.5.8 on Java 17 passed 42 cases with nine deprecation warnings. Classic Spark 4.3.0 on Java 21 passed 46 cases. On CPython 3.10.20 with PyArrow 18.0.0 a minimal install passed A → B → A and rejected a check for the wrong host after rollback.

All data tests used generated data or local fixtures, loopback-only isolation and a resource supervisor with floors of 16 GiB available RAM and 20 GiB free disk. The table gives sampled extremes for the benchmark processes.

| Workload | Largest sampled process tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Bounded | 563.0 | 103.0 | 441.9 |
| Earlier bounded | 562.6 | 102.8 | 441.9 |
| Larger | 732.5 | 87.4 | 439.1 |
| spill | 586.9 | 102.5 | 441.9 |
| bounded | 601.1 | 102.7 | 441.9 |
| parallel-spill | 591.3 | 101.1 | 441.4 |
| parallel | 596.5 | 98.3 | 441.5 |
| Repeat spill | 560.5 | 99.1 | 441.2 |
| Repeat bounded | 560.5 | 99.5 | 441.0 |
| Repeat parallel-spill | 566.4 | 96.4 | 440.7 |
| Repeat parallel | 566.3 | 87.7 | 439.8 |
| Check spill | 562.6 | 87.4 | 438.8 |
| Check parallel | 566.0 | 87.0 | 438.6 |

## Reproduce

Use the [build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0 and PyArrow 26.0.1. All three development wheels carry version 0.88.0. The archive hashes identify these builds and can change on rebuild.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| Earlier A | `371afdb2828e7f81ef8edbaba1eab8cdec1df984` | `06ed6be20d050dd9dde71adca19920c8c5adca2d7cf8b62a57eee585bced581c` |
| A | `d351eefc11617de6d53822be175c76201c70a095` | `264d15f682fbfc2c32e571724909a7f78e5b19c1a34cf74994e55c0dfad66639` |
| B | `56341e3110fbf3028644697412d96ab9f5df150c` | `ab72951e3f150687f46402c56b27b1a8441d6e2ddc9c178af98dd9b7be634e48` |

Set `EARLIER`, `A` and `B` to the absolute paths of the respective Python executables. Keep interpreter symlinks intact. Set `DOTNET_ROOT` to the installed runtime. Run from the candidate checkout, using available logical CPUs on different physical cores. The [sibling sampling notes](bounded-sort-comparisons.md#reproduce-the-comparisons) describe the CPU check. Keep raw reports private.

```bash
set -eu
out=$(mktemp -d)
cpus=(25 26 16 9)

supervise_decimal_inputs() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="$DOTNET_ROOT" "$@"
}

compare_decimal_inputs() {
  local name=$1 order=$2 affinity=$3 width=$4 queries=$5 scale=$6 runs=$7 id py pair
  shift 7
  for id in $order; do
    py=$A
    if [[ $id == b* ]]; then py=$B; fi
    supervise_decimal_inputs "$name-$id" env DOTNET_PROCESSOR_COUNT="$width" ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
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

compare_decimal_inputs focused 'a1 b1 b2 a2' 9 1 1,4,9,13 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
A="$EARLIER" compare_decimal_inputs earlier 'b1 a1 a2 b2' 9 1 1 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
for mode in spill bounded parallel-spill parallel; do
  supervise_decimal_inputs "matrix-$mode" python3 -m tools.benchmarks.run_tpch_matrix --mode "$mode" \
    --cpus "${cpus[@]}" --runs 2 --baseline "$A" --candidate "$B" --output-dir "$out/$mode"
done
compare_decimal_inputs repeat-spill 'b1 a1 a2 b2' 15 1 1,9,13,20,22 0.1 4
compare_decimal_inputs repeat-bounded 'b1 a1 a2 b2' 15 1 1,9,13,20,22 0.1 4 --max-memory-bytes 67108864 --max-state-rows 32768
compare_decimal_inputs repeat-four 'b1 a1 a2 b2' 15,10,12,20 4 1,9,10,11,12,13,15,18,19,20,21,22 0.1 4
compare_decimal_inputs repeat-control 'b1 a1 a2 b2' 15,10,12,20 4 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22 0.1 4 --no-spill
compare_decimal_inputs larger 'b1 a1 a2 b2' 15 1 1 0.25 3
compare_decimal_inputs confirm-default 'a1 b1 b2 a2' 19 1 1,9,22 0.1 4
compare_decimal_inputs confirm-control 'b1 a1 a2 b2' 19,18,29,24 4 1,9,10,17,19 0.1 4 --no-spill
```
