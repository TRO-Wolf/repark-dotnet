# Grouped joins and worker memory

This follows the [spill replay and reader study](spill-replay-and-reader-width.md). We set out to recover serial Q13, lower parallel Q20 CPU, explain the memory retained by Q21 workers and reduce Q6 first-action latency. The engine changes are confined to two join shapes. No global allocator, worker startup, spill or reader defaults changed.

**Keep the resident join changes.** On the alternate serial core Q13 fell from 49.41 to 28.81 ms. Q20 parallel CPU fell from 66.29 to 53.45 ms and tracked state from 26.64 to 17.24 MiB. Both improved again at SF 0.25. The Q21 system allocator reduced peak residency at the cost of higher fresh-worker p95. Q6 cold results split. We found no reliable suite-wide speedup.

A is the previous Release wheel and F contains both join changes. Arrows show baseline to candidate. A/A uses separate installs of the same artifact. Unless marked otherwise, scale is 0.1. Each warm time is the mean of four session medians. Each pair of percentages compares the two run orders separately. Negative means lower. CPU, allocation, GC and exclusive operator times are medians from separate profiles. Allocation covers managed bytes across the .NET worker. Tracked state and worker peaks use maxima across profiles. Neither measures the whole process tree.

## Serial Q13

The original left join produced 153,318 rows to compute 15,000 customer counts. The [new operator](../../src/RePark/Operators/Aggregates/LeftJoinCount.cs) counts non-null payloads by right key, then adds the matching count once per left occurrence. The first appearance of a left key determines its group position. Missing, null and unmatched keys on the left still create groups with zero matches. The key index is charged as join state and released before the aggregate yields any output.

The binder checks the ordinary join schema and aggregate arguments first. This optimization needs a direct left join on one Int32 or Int64 key, one extra integer field on the right and exactly one COUNT of that field grouped by the left key. The profile replaces the materialized join and inner aggregate with `leftJoinCount`. Counts of all rows, computed arguments, other groups and spill-enabled joins retain their usual path. Use `fuse_multi_aggregate=False` for a comparison. [Focused tests](../../tests/RePark.Tests/LeftJoinCountTests.cs) cover both key widths, both payload positions, skew, duplicates, nulls, empty sides, limits, early close and cancellation.

| Build and scale | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| A/A serial | 44.42 → 43.02 | -2.6% / -3.7% | 46.58 → 44.94 | -4.5% / -1.0% | 8.75 → 8.75 | 11.63 → 11.63 |
| A/F serial | 67.27 → 30.21 | -52.7% / -57.4% | 66.83 → 31.98 | -52.9% / -49.1% | 8.75 → 4.10 | 11.63 → 4.69 |
| A/F alternate core | 49.41 → 28.81 | -40.2% / -43.2% | 49.83 → 30.58 | -39.1% / -38.6% | 8.75 → 4.10 | 11.63 → 4.69 |
| A/F alternate Q4 control | 27.03 → 26.66 | +1.4% / -4.1% | 27.99 → 28.14 | +1.8% / -1.5% | 7.35 → 7.35 | 1.23 → 1.23 |
| A/F serial 0.25 | 189.57 → 79.20 | -57.0% / -59.5% | 179.20 → 80.56 | -66.3% / -55.4% | 22.11 → 9.61 | 28.89 → 11.73 |
| A/F bounded | 81.91 → 104.79 | +30.9% / +24.6% | 104.46 → 113.43 | +3.8% / +31.1% | 26.25 → 26.25 | 7.52 → 7.52 |
| A/F bounded alternate | 77.81 → 77.58 | -0.8% / +0.2% | 105.28 → 104.95 | +8.7% / +3.1% | 26.25 → 26.25 | 7.52 → 7.52 |

The first comparison was unusually noisy. Even Q4 improved by 26.0% and 15.5% on that core. The alternate core is the more conservative estimate. There the Q4 control changed by +1.4% and −4.1%, while Q13 cut allocation 53% and tracked state 60%. The bounded regression did not reproduce on the alternate CPUs. Neither bounded run used the new operator.

## Parallel Q20

The [planner](../../src/RePark/Execution/JoinSequence.cs) can now share a small resident key index across a fact scan and an already grouped build. It requires a filtered key-only dimension and a grouped join on two integer keys with a decimal payload. The dimension's footer bound must fit the row limit and its estimated build must fit one eighth of the state budget. Disabling `runtime_join_filters` or join reordering preserves the original strategy.

At SF 0.1 the dimension had 190 qualifying keys. Filtering the completed totals cut the second index from 54,539 rows (10,482,352 bytes) to 523 (106,576 bytes). The profile reports `filtered-group-keys` and 133,256 rejections over 134,539 checks across both inputs. All 54,539 totals still run. Even a dimension that returns no keys must expose arithmetic overflow in the aggregate. The [tests](../../tests/RePark.Tests/GroupedJoinFilterTests.cs) check that case with and without spill, duplicate matches, null sums, fallback, disposal and reuse.

| Build and scale | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| A/A parallel | 32.75 → 33.50 | -3.8% / +8.4% | 61.07 → 69.07 | -1.7% / +26.6% | 10.72 → 10.72 | 26.64 → 26.64 |
| A/F parallel | 41.50 → 30.83 | -24.9% / -26.5% | 66.29 → 53.45 | -20.4% / -12.5% | 10.72 → 5.66 | 26.64 → 17.24 |
| A/F parallel 0.25 | 107.68 → 83.09 | -27.4% / -17.8% | 168.96 → 149.30 | -11.9% / -22.3% | 25.24 → 14.88 | 66.42 → 42.15 |
| A/F parallel Q12 control | 33.77 → 31.70 | -9.2% / -2.9% | 68.54 → 71.89 | +4.1% / +5.9% | 0.97 → 0.97 | 23.56 → 23.56 |
| A/F bounded | 45.72 → 47.55 | +3.7% / +4.3% | 70.85 → 76.15 | +7.1% / +5.7% | 9.02 → 9.02 | 4.12 → 4.12 |
| A/F bounded alternate | 40.27 → 41.76 | +8.4% / -1.2% | 63.37 → 79.23 | +10.5% / +15.3% | 9.02 → 9.03 | 4.12 → 4.12 |

Exclusive join time in the first parallel comparison fell from 11.08 to 1.26 ms. Same-build CPU varied substantially. The reduction in indexed rows, 47% lower worker allocation, 35% lower tracked state and replication at the larger scale support the change. **Bounded Q20 CPU rose in both orders on both CPU sets.** Its plan already shared the index. Track that cost independently. Q12 CPU also rose in both orders, within the spread of the Q12 same-build CPU control (−6.3% / +17.2%).

## Q21 worker memory

Four workers per allocator ran the baseline with 60 warm calls each. A separate [memory diagnostic](tpch_worker_memory.py) recorded live bytes and Linux process mappings. Mean MiB immediately after each action follow. A process's resident memory includes native allocations, managed pages and code. A query's tracked state covers a smaller set of buffers.

| Arrow pool | First | Warm 20 | Warm 40 | Warm 60 | Last GC committed at 60 | Managed estimate at 60 |
| --- | --- | --- | --- | --- | --- | --- |
| mimalloc | 141.51 | 213.33 | 237.74 | 249.69 | 23.22 | 10.32 |
| system | 100.92 | 133.26 | 144.81 | 152.89 | 21.26 | 9.96 |

The worker's default Arrow pool reported zero outstanding bytes at call 60 on all eight workers. The separate profiles ended with zero live query, spill, queue, reader pool and sliced-parent counters. After a one-second idle period, two workers per allocator requested an explicit release and two made a read-only observation. One second later mean RSS had fallen 28.10 MiB and 8.50 MiB respectively in the release groups and risen 1.35 and 1.80 MiB in the controls. Those small samples cannot attribute the whole gap to idle Arrow pages. The engine never calls release between ordinary queries.

The next tables separate wheel changes from allocator selection. In each pair we averaged four within-worker medians, nearest-rank p95s and process high-water marks. Peak RSS is cumulative through the end of the window. The first two modes time queries without per-action runtime probes. Prestarted workers parse twice before the first query. A third worker samples GC and JIT separately. CPU uses process counters with 10 ms resolution. The full 60 calls include the middle window.

F pools compares mimalloc to system on the final wheel with the backend verified on every worker. A/A and A/F use the unmodified environment.

| Build and mode | Calls | Median ms | p95 ms | p95 by order | CPU ms | Worker peak MiB |
| --- | --- | --- | --- | --- | --- | --- |
| A/A fresh | 21–40 | 90.97 → 86.11 | 99.24 → 100.13 | +2.4% / -0.4% | 168.12 → 162.62 | 228.59 → 230.03 |
| A/A fresh | 1–60 | 90.83 → 87.92 | 102.92 → 104.65 | +0.9% / +2.4% | 162.62 → 158.88 | 244.92 → 247.66 |
| A/A prestarted | 21–40 | 88.94 → 86.46 | 104.32 → 98.00 | -0.9% / -11.3% | 168.75 → 162.50 | 229.77 → 231.09 |
| A/A prestarted | 1–60 | 88.66 → 86.35 | 102.50 → 96.84 | -3.2% / -7.8% | 161.42 → 157.04 | 242.07 → 243.54 |
| A/F fresh | 21–40 | 101.94 → 107.34 | 128.70 → 146.73 | +34.0% / -1.4% | 178.75 → 187.38 | 225.70 → 235.70 |
| A/F fresh | 1–60 | 99.29 → 104.94 | 136.04 → 153.75 | +4.5% / +20.8% | 173.88 → 178.71 | 236.25 → 247.39 |
| A/F prestarted | 21–40 | 108.31 → 102.96 | 166.27 → 136.34 | -3.3% / -25.7% | 185.50 → 181.50 | 227.95 → 231.66 |
| A/F prestarted | 1–60 | 100.50 → 97.41 | 145.62 → 134.41 | -6.8% / -8.3% | 173.46 → 170.75 | 238.11 → 241.48 |
| F pools fresh | 21–40 | 97.46 → 94.74 | 110.75 → 119.45 | +3.7% / +11.8% | 176.75 → 176.88 | 234.66 → 136.81 |
| F pools fresh | 1–60 | 99.17 → 96.68 | 123.49 → 140.82 | +13.2% / +14.7% | 171.50 → 169.67 | 246.92 → 145.83 |
| F pools prestarted | 21–40 | 107.56 → 104.17 | 148.67 → 135.01 | +0.7% / -15.8% | 183.38 → 186.25 | 229.22 → 142.57 |
| F pools prestarted | 1–60 | 104.98 → 102.10 | 151.12 → 140.05 | +5.5% / -15.9% | 176.88 → 174.00 | 236.41 → 147.25 |

| Sampler 21–40 | Allocated MiB | Gen 2 per call | GC pause ms | JIT ms | p95 ms | Worker peak MiB |
| --- | --- | --- | --- | --- | --- | --- |
| A/A | 10.32 → 10.32 | 0.60 → 0.60 | 1.91 → 1.93 | 24.80 → 26.18 | 98.34 → 97.77 | 234.96 → 239.16 |
| A/F | 10.32 → 10.32 | 0.60 → 0.60 | 2.33 → 2.26 | 32.37 → 35.09 | 151.38 → 136.31 | 236.27 → 225.19 |
| F pools | 10.33 → 10.33 | 0.60 → 0.60 | 2.43 → 2.30 | 34.14 → 30.56 | 140.88 → 147.35 | 242.51 → 145.89 |

Across all 60 warm calls, system saved 101 MiB of peak RSS in the fresh sessions, but p95 increased 13.2% and 14.7%. In an earlier baseline comparison using the environment alone, the peak fell from 223.30 to 146.86 MiB and p95 rose from 119.30 to 173.99 ms. The A/F comparison also varied by worker type under the same default. Keep the default and test system in a dedicated process only when memory pressure warrants the latency trade-off. The join changes do not target this plan.

## Q6 first action

A scratch CLI scheduled one pull at a time for fixed-width readers with up to one extra queue slot. It used a bounded stack for idle decimal builders. Reader wait fell from 5.63 to 3.79 ms, but cold time rose 2.0% and 3.5% and profile CPU rose 3.7% and 17.1%. The warm changes split at −11.8% and +3.4%. We discarded the experiment. This CLI test used three fresh sessions per leg, six warm calls, two profiles and the eight-leg order below on CPUs 0–7. CLI absolute times are separate from the installed wheels.

| Q6 worker | Cold ms | Cold by order | Schema ms | Schema to first pull ms | Python ms | First peak MiB | Warm ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A/A fresh | 163.51 → 156.78 | -2.6% / -5.5% | 106.50 → 106.98 | 55.94 → 48.61 | 0.12 → 0.13 | 127.04 → 124.10 | 21.70 → 20.76 |
| A/A prestarted | 132.64 → 127.61 | -12.8% / +5.8% | 67.84 → 70.41 | 63.69 → 56.38 | 0.06 → 0.06 | 123.85 → 124.63 | 25.17 → 18.90 |
| F pools fresh | 184.08 → 179.50 | +0.3% / -4.9% | 122.55 → 119.86 | 60.50 → 57.93 | 0.11 → 0.13 | 121.15 → 92.67 | 24.15 → 25.72 |
| F pools prestarted | 133.24 → 136.99 | -1.8% / +8.1% | 77.14 → 75.84 | 55.44 → 60.53 | 0.07 → 0.06 | 123.11 → 92.45 | 24.53 → 23.87 |

The system pool reduced first-action RSS in both worker types. Cold deltas changed sign with order. The fresh worker spent about two thirds of its first action getting the schema. Starting the worker before the timed query moves some of that cost into setup. Separate startup and schema work from decoding in the next experiment. The eight-lane A/F run on the standard backend went from 327.99 to 339.65 ms cold with opposite signs (−22.5% / +60.9%), even though the reader implementation was unchanged. Its warm figures also moved under load.

| Build and scale | Warm ms | By order | CPU ms | CPU by order | Allocated MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- |
| A/A eight | 20.36 → 18.66 | -3.8% / -12.6% | 47.21 → 44.18 | +2.6% / -16.5% | 0.24 → 0.24 | 0.60 → 0.60 |
| A/F eight | 33.94 → 22.56 | -41.0% / -23.1% | 46.24 → 42.25 | -9.7% / -12.9% | 0.24 → 0.24 | 0.60 → 0.60 |
| A/F Q4 control | 30.30 → 31.78 | -9.0% / +20.5% | 64.42 → 54.77 | -19.8% / -6.4% | 1.07 → 1.07 | 0.22 → 0.22 |
| A/F Q21 four | 100.31 → 85.10 | -22.0% / -6.8% | 144.77 → 139.36 | -4.9% / -2.8% | 10.11 → 10.10 | 2.69 → 2.69 |

### First pull and resources

The first pull includes schema delivery. Python conversion is part of the same action. MAD is the mean within-session median absolute deviation from warm time. The Gen 2 column counts collections per profiled action. Peak RSS includes the runtime and native allocations.

| A/F | Cold ms | First pull ms | Python ms | Warm MAD ms | Gen 2 | Pause ms | Worker peak MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q13 serial | 261.69 → 183.72 | 261.22 → 182.85 | 0.09 → 0.08 | 9.02 → 1.68 | 2.00 → 2.00 | 3.76 → 2.72 | 146.56 → 136.17 |
| Q20 parallel | 355.42 → 247.92 | 354.37 → 246.89 | 0.08 → 0.09 | 4.26 → 2.35 | 1.00 → 0.00 | 1.13 → 1.09 | 245.29 → 232.55 |
| Q6 eight | 327.99 → 339.65 | 326.47 → 338.44 | 0.10 → 0.10 | 7.63 → 2.84 | 0.00 → 0.00 | 0.00 → 0.00 | 184.20 → 192.24 |
| Q13 bounded | 286.01 → 245.92 | 285.00 → 244.92 | 0.11 → 0.09 | 8.69 → 13.82 | 3.50 → 3.00 | 10.48 → 10.52 | 240.68 → 238.00 |
| Q20 bounded | 322.13 → 321.28 | 321.22 → 320.52 | 0.06 → 0.05 | 4.22 → 6.96 | 0.00 → 0.50 | 2.02 → 2.33 | 213.12 → 216.50 |
| Q21 bounded | 305.20 → 319.27 | 304.26 → 318.50 | 0.10 → 0.10 | 11.47 → 5.40 | 1.00 → 1.00 | 2.63 → 2.63 | 222.25 → 227.64 |

## Full matrix

All sums use one per-query estimate for each of the 22 queries. The peak column takes the largest profiled worker value. All spill-free runs wrote zero spill bytes. The peak live spill in both bounded sweeps was 5,171,232 bytes on both wheels.

| Mode | Warm ms | By order | CPU ms | Cold ms | Allocated MiB | Worker peak MiB |
| --- | --- | --- | --- | --- | --- | --- |
| Serial A/A | 957.8 → 934.3 | -0.5% / -4.4% | 950.9 → 935.5 | 4333.8 → 4211.7 | 153.7 → 153.7 | 173.4 → 162.6 |
| Serial A/F | 1059.1 → 1076.2 | -4.0% / +7.0% | 1045.3 → 1017.1 | 4909.1 → 5165.2 | 153.7 → 144.1 | 163.6 → 169.4 |
| Serial Repeat | 1001.9 → 1017.8 | +3.1% / -0.1% | 988.3 → 977.7 | 4453.3 → 4556.4 | 153.7 → 144.1 | 183.7 → 159.5 |
| Parallel A/A | 769.8 → 753.6 | +1.6% / -5.6% | 1293.4 → 1282.9 | 4264.5 → 4183.6 | 143.0 → 142.9 | 229.4 → 239.8 |
| Parallel A/F | 1246.5 → 757.1 | -6.1% / -54.3% | 1479.8 → 1248.4 | 5953.6 → 4537.2 | 142.4 → 134.8 | 233.7 → 245.2 |
| Parallel Repeat | 755.0 → 721.4 | -4.1% / -4.8% | 1276.7 → 1218.4 | 4319.1 → 4258.5 | 142.9 → 133.3 | 231.4 → 235.5 |
| Bounded A/A | 1075.3 → 1104.4 | +9.4% / -3.4% | 1738.4 → 1788.7 | 4396.9 → 4320.6 | 141.2 → 142.1 | 227.9 → 237.2 |
| Bounded A/F | 1164.3 → 1224.4 | -9.5% / +21.9% | 1688.6 → 1791.0 | 5173.7 → 5210.9 | 141.9 → 142.8 | 228.3 → 231.4 |
| Bounded Repeat | 1111.5 → 1107.2 | -2.9% / +2.2% | 1758.9 → 1797.1 | 4743.5 → 4703.7 | 142.7 → 141.7 | 238.5 → 227.5 |

The first parallel comparison in reverse order had two A legs with 1,624 and 1,805 ms of warm work between F legs at 784 and 782 ms. The two forward A legs took 732 and 825 ms. We retained the outliers and ran a second sweep in every mode. The repeat warm sums changed +1.6% serial, -4.4% parallel and -0.4% bounded. The isolated join results carry more weight than the suite total.

We retested every query that slowed in both orders of the first sweep with nine warm calls per session. The first two columns give the two order changes from each complete sweep.

| Mode | First sweep | Second sweep | Nine warm calls ms | Nine calls by order | Repeat CPU by order |
| --- | --- | --- | --- | --- | --- |
| Serial Q5 | +6.2% / +0.3% | +6.3% / +0.7% | 46.07 → 51.00 | +4.8% / +17.4% | -17.6% / +49.0% |
| Serial Q6 | +4.0% / +13.8% | -3.4% / +5.1% | 29.59 → 29.16 | -1.1% / -1.9% | -6.1% / +3.2% |
| Serial Q7 | +6.4% / +11.6% | -10.1% / +4.4% | 48.15 → 55.93 | +21.6% / +10.3% | +10.4% / +13.3% |
| Serial Q9 | +3.3% / +36.8% | +2.8% / -0.4% | 83.93 → 77.88 | -15.3% / +2.3% | +2.9% / -7.8% |
| Serial Q10 | +0.5% / +19.3% | +3.4% / +7.8% | 75.09 → 68.27 | -18.7% / +2.5% | -16.8% / -2.7% |
| Serial Q11 | +6.9% / +9.6% | +2.6% / -0.9% | 36.48 → 29.42 | -39.6% / +13.3% | -23.2% / +13.6% |
| Serial Q22 | +0.5% / +24.2% | +5.9% / +9.7% | 38.97 → 38.50 | -17.4% / +18.9% | -20.0% / +12.5% |
| Parallel Q14 | +17.2% / +12.8% | -2.6% / +1.3% | 40.12 → 42.39 | +1.6% / +10.4% | +6.5% / +61.3% |
| Parallel Q15 | +0.5% / +8.9% | -4.8% / -27.5% | 15.79 → 16.29 | +5.9% / +0.1% | +7.2% / +4.3% |
| Bounded Q6 | +1.9% / +0.2% | -3.3% / +11.5% | 33.38 → 23.65 | -44.1% / +2.6% | -17.5% / +1.2% |
| Bounded Q8 | +13.0% / +34.2% | +3.9% / -7.6% | 42.69 → 43.57 | +5.1% / -1.5% | -11.7% / -5.3% |
| Bounded Q10 | +1.8% / +38.6% | -4.1% / +4.0% | 96.72 → 114.43 | +7.2% / +33.1% | -5.0% / -21.6% |
| Bounded Q11 | +8.9% / +14.3% | -19.0% / +22.8% | 39.04 → 40.41 | +6.4% / +0.7% | +32.4% / -8.2% |
| Bounded Q14 | +2.7% / +22.7% | -7.0% / +28.5% | 48.06 → 46.93 | +2.9% / -7.8% | -7.1% / -22.5% |
| Bounded Q15 | +2.8% / +2.2% | +20.2% / -9.7% | 17.32 → 19.14 | +15.3% / +6.0% | +6.7% / -13.9% |
| Bounded Q18 | +1.8% / +38.6% | +22.6% / +2.0% | 107.82 → 105.21 | +6.2% / -11.2% | -5.7% / -15.3% |
| Bounded Q22 | +6.2% / +6.8% | +21.7% / +5.3% | 40.84 → 41.19 | +5.2% / -3.7% | +3.2% / -21.4% |

The second sweep added losses in both orders on serial Q1, Q14, Q15, Q17, Q18 and Q19, parallel Q5, Q17 and Q18, and bounded Q4 and Q16. These were outside the first sweep’s repeat selection.

For losses that persisted in both orders of the nine-call comparison, we lengthened the run and added matched same-build controls.

| Workload | A/A by order | A/F ms | A/F by order | A/F CPU by order |
| --- | --- | --- | --- | --- |
| Serial Q5 | -0.4% / -2.9% | 37.81 → 38.64 | +1.3% / +3.1% | +3.7% / +1.2% |
| Serial Q7 | +1.9% / +0.1% | 43.32 → 44.98 | +1.3% / +6.5% | -1.3% / +3.5% |
| Parallel Q14 | -6.7% / +4.0% | 38.55 → 40.23 | +0.0% / +8.9% | +3.4% / -12.6% |
| Parallel Q15 | -7.1% / -3.5% | 14.30 → 15.07 | +13.5% / -2.1% | +0.5% / +6.7% |
| Bounded Q10 | +10.8% / +1.5% | 120.78 → 117.73 | -1.9% / -3.3% | -19.4% / +7.2% |
| Bounded Q11 | -15.4% / +22.7% | 44.46 → 43.21 | -7.0% / +1.6% | +14.6% / +39.1% |
| Bounded Q15 | +9.3% / +5.4% | 16.30 → 16.59 | +18.3% / -11.6% | +2.2% / -2.8% |

Serial Q5 slowed in every comparison, including both full sweeps. Recheck its join plan and CPU first. The longer serial Q7 test still showed a warm increase with mixed CPU signs. Parallel Q14 had one near-flat order. Parallel Q15 and the three bounded repeat cases no longer showed a consistent warm loss. None of these queries uses the grouped left count optimization.

## Verification

All 22 queries matched DuckDB in every completed sweep and the focused repeats. We checked input fingerprints, schemas, row counts, SQL and matching limits. All current profile charges returned to zero. The verified allocator comparisons checked 24 workers each for Q6 and Q21. A deliberate allocator mismatch failed before writing its report. One scratch command missing the phase timing option stopped during argument parsing and was corrected before measurement.

Release checks passed 4,545 .NET and 2,805 installed-wheel Python tests. [Ruff and mypy](../../scripts/check_python.sh) passed. The offline Iceberg tests passed four cross-build write/replay combinations, four merge reservation cases and three interruption phases on disposable catalogs.

Only synthetic data and loopback networking were used for tests. Build trees, generated inputs, spill and reports ran in tmpfs. At 250 ms sampling, the [supervisor](../../scripts/ci/watch_resources.py) observed at least 91.58 GiB of available RAM, 58.62 GiB free in tmpfs and 621.28 GiB free on the checkout volume. The largest sampled child tree was 4.03 GiB RSS. The stop thresholds were 60 GiB of available RAM and 32 GiB free on each volume. The host had other writers. Free space on the checkout volume is a host-wide measurement.

## Reproduce

Use the [RAM-backed Linux setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and [wheel build instructions](decimal-readers-and-first-actions.md#reproduce). Set A and F to installed Python executables, use separate installations of A for controls, and give each invocation its own output path. Use the benchmark tooling at `3319852`. The shared Threadripper 3970X ran .NET SDK 11.0.100, Python 3.12 and DuckDB 2.0.0. Inputs use one generation thread, deterministic dbgen defaults, Snappy and 32,768-row Parquet groups. SF 0.1 contains 600,572 line items and 150,000 orders. SF 0.25 contains 1,499,579 line items.

| Build | Revision | Wheel SHA-256 |
| --- | --- | --- |
| A | `b49db9a` | `798721dedcb04f6500c84429c6e45f14b801487ac79db5cd3c31bb1b1c5a4849` |
| F | `cbd591a` | `5155ba89fba98aeaa820da22124e6a8cb2aec45c06f000b450fce9c514cfee47` |

```bash
run_checked "$tag" python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline "$A" --candidate "$F" --cpus 12 13 14 15 \
  --mode parallel --queries 20,12 --scale-factor .1 --duckdb-threads 1 \
  --runs 1 --warm-repeats 22 --profile-repeats 6 --schema-timings \
  --output-dir "$scratch/$tag"
```

Each matrix runs X Y Y X. Swap the interpreters and reverse any explicit query list for Y X X Y. Use one or four lanes for `serial` or `parallel` with spill disabled, 256 MiB state and 1,000,000 rows. Bounded means `--mode parallel-spill --spill bounded` with the session limits below. Use 8,192 rows per batch. Q6 width tests additionally set `--execution-parallelism 8 --parquet-parallelism 8`. Four readers fit. Full sweeps omit the query list in both orders.

| Builds | Queries | Mode | CPUs | SF | Warm / profiles |
| --- | --- | --- | --- | --- | --- |
| A/A, A/F | 13,4 | Serial | 28 | 0.1 | 30 / 5 |
| A/F | 13 | Serial | 28 | 0.25 | 10 / 3 |
| A/F | 13,4 | Serial alternate | 29 | 0.1 | 24 / 4 |
| A/A, A/F | 20,12 | Parallel | 12–15 | 0.1 | 22 / 6 |
| A/F | 20 | Parallel | 12–15 | 0.25 | 10 / 3 |
| A/A, A/F | 6,4 | Bounded, eight requested | 0–7 then 8–11 and 28–31 | 0.1 | 20 / 5 |
| A/F | 13,20,21 | Bounded | 20–23 | 0.1 | 16 / 4 |
| A/F | 13,20 | Bounded alternate | 12–15 | 0.1 | 15 / 4 |
| A/A, A/F | All | Serial, parallel, bounded | 30, 12–15, 20–23 | 0.1 | 3 / 1 |
| A/F | All repeat | Serial, parallel, bounded | 6, 0–3, 20–23 | 0.1 | 3 / 1 |
| A/F, A/A | 5,7 | Serial | 30 | 0.1 | 16 / 3 |
| A/F, A/A | 14,15 | Parallel | 8–11 | 0.1 | 18 / 4 |
| A/F, A/A | 10,11,15 | Bounded | 24–27 | 0.1 | 14 / 3 |
| A/F | Losses in both orders, ascending | Serial, parallel, bounded | 31, 8–11, 24–27 | 0.1 | 9 / 2 |

Use [worker memory](tpch_worker_memory.py) once per backend with A on CPUs 16–19. For the alternating tests run [cold actions](tpch_cold_actions.py) in the same eight-leg sequence. The allocator comparison uses F throughout with `pool=mimalloc` for X and `pool=system` for Y. Select the backend in the environment **inside** the offline wrapper. The new flag verifies the same worker after timings, without asking for memory release. A mismatch aborts reporting. Environment selection can also affect the Python driver.

```bash
run_checked "$tag" taskset -c 16-19 env DOTNET_PROCESSOR_COUNT=4 \
  ARROW_DEFAULT_MEMORY_POOL="$pool" "$A" -m tools.benchmarks.tpch_worker_memory \
  --query 21 --scale-factor .1 --warm-repeats 60 --track-warm-memory \
  --memory-mappings --pre-release-idle-seconds 1 --idle-seconds 1 \
  --max-memory-bytes 67108864 --max-state-rows 32768 --output "$scratch/$tag.json"

run_checked "$other_tag" taskset -c 16-19 env DOTNET_PROCESSOR_COUNT=4 \
  ARROW_DEFAULT_MEMORY_POOL="$pool" "$F" -m tools.benchmarks.tpch_cold_actions \
  --expect-arrow-pool "$pool" --query 21 --scale-factor .1 --runs 1 --warm-repeats 60 \
  --execution-parallelism 4 --parquet-parallelism 4 --batch-size 8192 \
  --max-memory-bytes 67108864 --max-state-rows 32768 --max-spill-bytes 1073741824 \
  --worker-totals --worker-residency --worker-runtime-deltas --schema-timings \
  --output "$scratch/$other_tag.json"
```

For Q21 A/A and A/F use CPUs 24–27 without the pool override or assertion. For Q6 change the query to 6, both widths and processor count to eight, CPUs to 8–11 and 28–31, and warm calls to eight. The separate Q6 A/A control uses CPUs 0–7 and four warm calls. CPU affinity does not exclude other processes. Full suites, focused tests and builds overlapped on this shared host. Use the per-order changes and same-build comparisons to judge variability.
