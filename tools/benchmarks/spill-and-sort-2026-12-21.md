# Spill replay, grouping and bounded sorting, December 21, 2026

**Keep the three C# changes.** With 64 MiB and 32,768 state rows, warm Q13 took 43.3–45.8% less time, Q10 took 7.4–7.7% less and Q20 took 11.9–12.2% less in two comparisons. Each target improved in both execution orders. At the standard limits, Q13 stayed in memory and skipped the new replay path. Across 22 queries the warm total fell 1.9% with spill available and rose 0.3% with spill disabled. Leave execution defaults, resource limits and release claims unchanged.

## What changed

The [previous study](q1-q9-2026-12-21.md#all-22-queries) found two slower 22-query runs after the Q1 and Q9 fixes with spill enabled. First repeat those comparisons with unchanged-wheel controls. Then target the largest observed costs at SF 0.1 and require matching results, a paired time or allocation improvement and cleanup within the same limits. Keep Q5 and Q9 as regression checks for [earlier left join prototypes](isolated-left-replay.md).

* **Q13.** At 64 MiB and 32,768 rows, the initial profiles spent 153–158 ms in the join, compared with about 19 ms in the main reduction. [Left join replay](../../src/QEngine/Operators/Joins/LeftJoinReplay.cs) keeps integer payloads in the decoded Arrow batches and indexes row references. It applies only to a fitting partition of 512–65,536 build rows with one integer key and one integer payload. The index and pages must fit the existing one-third allowance before probing. A refusal releases the pages and falls back. Output gathers both sides so it can outlive the readers.
* **Q20.** Of 92,040 qualifying line items, 83,434 entered overflow under standard limits. The [adaptive aggregate](../../src/QEngine/Operators/Aggregates/AdaptiveAggregate.cs) now looks up nullable integer pairs for decimal sums without boxing each component. It charges the same retained bytes, freezes admission at the same boundary and keeps the ordered overflow reducer.
* **Q10.** Matching adjacent composite keys can share one lookup even after admission freezes. Every key must match. Keep the overflow page boundaries. With spill available the sort still copied 3,767 grouped rows to return 20. The [external sorter](../../src/QEngine/Operators/Sort/StatefulExternalSort.cs) now reduces a buffer after at least 128 rows and twice the requested count when the row cap allows it. The kth retained row bounds later candidates. Reject worse rows and later ties before copying their payloads. A flush clears the bound.

An exploratory wheel (`96ec03376e8a2b5ecb89fb64629c97fafccf2b0859228090139aff2656c2a93f`) also sent resident composite decimal output to a separate Arrow builder. Warm Q10 moved from 116.30 to 116.18 ms at standard limits and from 139.84 to 140.44 ms under pressure. The standard worker allocation saving was just 0.16 MiB. We dropped that extra builder and tested the cutoff in the final wheel. This experiment changed multiple paths, so it cannot isolate the builder's effect.

## Setup

Use the [baseline generator and host](baseline-2026-12-21.md#what-was-compared), synthetic Parquet SF 0.1 with 600,572 line items, one pinned logical CPU, one execution worker, one Parquet reader and one DuckDB thread. Every data test ran with only loopback available. The standard cap is 256 MiB and one million state rows. Tight means 64 MiB and 32,768 rows. Spill was allowed up to 1 GiB unless disabled explicitly. No full standard run wrote spill files.

| Linux x64 Release wheel `0.90.0` | Revision | SHA-256 |
| --- | --- | --- |
| P, before Q1 and Q9 fixes | `d6f0ecd` | `18e4c4b0bf3840e644aa2d760ab05db6fbea97ebc3610dd7f0ff219dabe7cc5f` |
| A, baseline | `b142f44`, same runtime as `50b4660` | `ddcb13702642186b7a36997620f91ff92deb9f5021d9648a6a2a80742ee89472` |
| T, final | `4853e00` | `26e388225a3b62847ff3586ff8a0a90cb35356d27d3ca8f25af7c75eb47458f0` |

One process per invocation, one new session per query and one first action followed by three warm actions per query for full runs or seven for focused comparisons. The second standard core and the selective no-spill repeat use nine warm actions. The two initial profiling checks use five. Compare the mean of two session medians per side. Each group of four includes both execution orders. Times are in milliseconds. Reported worker allocation, pause time and CPU come from a separate profile action. Gen 2 is the mean number of generation 2 collections per profile or summed across the suite. Operator self allocations cover only the driving thread. State, spill and RSS are maxima across invocations, in MiB. RSS samples cover the process tree during the QEngine phase at 100 ms intervals and can miss short peaks. Independent maxima need not coincide.

## Rechecking the previous result

The sibling column gives the maximum percentage of time the sibling logical CPU was busy across a side’s sessions. Totals sum per-query medians before averaging the two sessions.

The two unchanged-wheel comparisons used A for all four invocations. In the second, a shell default overrode the intended baseline. We count that group only as another A/A control. We then recorded each interpreter path and repeated P against A in both orders.

| Builds | CPU | Warm sessions | Change | Cold | DuckDB warm | CPU ms | GC pauses | Sibling busy % |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A / A | 11 | 1576.4, 1584.6 / 1577.3, 1582.5 | 0.0% | 5277.5 → 5265.1 | 578.4 → 573.6 | 1596.5 → 1575.7 | 132.8 → 130.1 | 1.7 → 1.1 |
| A / A | 15 | 1572.9, 1559.1 / 1574.0, 1567.5 | +0.3% | 5249.3 → 5208.1 | 572.7 → 578.4 | 1578.0 → 1580.8 | 135.0 → 131.9 | 0.7 → 0.4 |
| P / A | 5 | 1596.5, 1586.6 / 1574.0, 1573.7 | -1.1% | 5356.6 → 5235.6 | 593.2 → 575.3 | 1611.9 → 1584.5 | 133.0 → 133.7 | 5.1 → 1.1 |
| P / A | 0 | 1605.1, 1605.1 / 1571.2, 1581.4 | -1.8% | 5312.0 → 5249.2 | 574.2 → 573.3 | 1626.1 → 1583.2 | 132.1 → 130.8 | 2.9 → 1.0 |

The earlier 2.2–3.6% warm slowdown did not recur. Q1 improved by 8.2–8.4 ms, Q9 by 1.7–2.6 ms, Q18 moved by +0.1 and −5.0 ms and Q19 by −0.5 and +0.1 ms. Q20 reversed direction. The sibling hardware thread was busier during P on both cores and DuckDB also ran 3.0% faster alongside A on CPU 5. The shared host cannot establish a suite-wide release improvement or explain the earlier results conclusively.

## Focused comparisons

Values are A → T. First pull is time to the first batch. Arrow includes that pull and ends at complete Arrow materialization. Python measures the subsequent conversion to Python objects. Each phase has its own median. The two warm medians on the left and right are in execution order within each wheel.

| Limits | Query | Warm sessions | Change | Cold | First pull | Arrow | Python |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Tight | Q13 | 209.3, 202.4 / 111.4, 111.6 | -45.8% | 347.7 → 255.8 | 205.5 → 111.2 | 205.8 → 111.4 | 0.06 → 0.06 |
| Tight | Q10 | 142.0, 142.4 / 131.0, 131.5 | -7.7% | 321.5 → 319.6 | 141.7 → 130.7 | 142.1 → 131.1 | 0.15 → 0.16 |
| Tight | Q20 | 118.1, 117.7 / 103.6, 104.1 | -11.9% | 308.6 → 291.3 | 117.6 → 103.6 | 117.9 → 103.8 | 0.05 → 0.05 |
| Tight | Q9 | 179.4, 180.1 / 179.7, 177.7 | -0.6% | 353.4 → 349.3 | 179.2 → 178.1 | 179.4 → 178.3 | 0.35 → 0.34 |
| Repeat | Q13 | 199.3, 195.0 / 111.8, 112.0 | -43.3% | 348.4 → 266.0 | 196.7 → 111.6 | 197.1 → 111.8 | 0.06 → 0.06 |
| Repeat | Q10 | 141.2, 141.3 / 130.5, 131.1 | -7.4% | 326.1 → 313.9 | 140.8 → 130.3 | 141.1 → 130.6 | 0.16 → 0.16 |
| Repeat | Q20 | 119.5, 118.0 / 104.0, 104.6 | -12.2% | 313.1 → 288.2 | 118.4 → 103.9 | 118.7 → 104.2 | 0.05 → 0.05 |
| Repeat | Q9 | 178.7, 178.9 / 177.8, 180.3 | +0.2% | 341.7 → 350.0 | 178.2 → 178.5 | 178.4 → 178.7 | 0.34 → 0.35 |
| Standard | Q13 | 74.1, 73.9 / 73.6, 75.1 | +0.4% | 200.0 → 201.1 | 73.6 → 73.9 | 74.0 → 74.3 | 0.06 → 0.06 |
| Standard | Q10 | 116.6, 131.1 / 109.2, 109.0 | -11.9% | 309.9 → 285.2 | 123.3 → 108.6 | 123.7 → 108.9 | 0.17 → 0.16 |
| Standard | Q20 | 96.0, 98.2 / 79.1, 81.1 | -17.5% | 282.7 → 271.5 | 96.8 → 79.8 | 97.1 → 80.1 | 0.05 → 0.05 |
| Standard | Q9 | 125.7, 128.5 / 128.3, 123.4 | -1.0% | 299.7 → 302.5 | 126.5 → 125.1 | 126.7 → 125.5 | 0.35 → 0.35 |
| Standard | Q5 | 73.2, 77.0 / 73.4, 74.0 | -1.9% | 256.4 → 253.6 | 74.7 → 73.3 | 75.0 → 73.6 | 0.06 → 0.06 |
| Standard | Q17 | 101.3, 102.5 / 102.2, 101.7 | +0.1% | 268.8 → 269.1 | 101.6 → 101.6 | 101.8 → 101.9 | 0.06 → 0.06 |
| Second core | Q13 | 77.7, 74.8 / 74.4, 77.2 | -0.6% | 204.3 → 200.4 | 75.8 → 75.4 | 76.2 → 75.8 | 0.06 → 0.06 |
| Second core | Q10 | 120.7, 120.7 / 108.5, 110.6 | -9.3% | 300.2 → 289.1 | 120.1 → 109.0 | 120.5 → 109.4 | 0.16 → 0.15 |
| Second core | Q20 | 96.2, 97.0 / 82.4, 83.0 | -14.4% | 296.1 → 269.9 | 96.0 → 81.9 | 96.5 → 82.6 | 0.05 → 0.05 |
| Second core | Q9 | 132.4, 125.5 / 124.7, 125.8 | -2.9% | 294.7 → 296.3 | 128.2 → 124.6 | 128.6 → 124.9 | 0.34 → 0.35 |
| Second core | Q5 | 76.2, 73.6 / 73.8, 74.4 | -1.1% | 253.4 → 248.4 | 74.5 → 73.8 | 74.8 → 74.0 | 0.07 → 0.06 |
| Second core | Q17 | 102.5, 99.9 / 99.6, 100.9 | -1.0% | 272.0 → 264.0 | 100.8 → 99.8 | 101.1 → 100.1 | 0.06 → 0.06 |

| Limits | Query | CPU ms | Worker MiB | Pause ms | Gen 2 | State | Spill | Written | RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Tight | Q13 | 206.8 → 112.2 | 56.68 → 35.32 | 30.36 → 11.55 | 3.5 → 3.0 | 9.71 → 8.09 | 2.41 → 2.41 | 2.41 → 2.41 | 384 → 378 |
| Tight | Q10 | 141.8 → 133.3 | 32.41 → 29.11 | 16.54 → 16.50 | 6.0 → 6.5 | 10.18 → 10.18 | 0.00 → 0.00 | 0.00 → 0.00 | 418 → 422 |
| Tight | Q20 | 119.7 → 105.6 | 25.88 → 18.94 | 8.19 → 5.82 | 6.5 → 6.5 | 4.23 → 4.23 | 3.30 → 3.30 | 3.38 → 3.38 | 365 → 364 |
| Tight | Q9 | 180.1 → 179.7 | 38.28 → 38.23 | 14.08 → 13.27 | 15.5 → 15.0 | 3.61 → 3.61 | 7.28 → 7.32 | 10.12 → 10.12 | 382 → 384 |
| Repeat | Q13 | 206.7 → 112.7 | 56.68 → 35.32 | 31.15 → 11.57 | 3.5 → 3.0 | 9.71 → 8.09 | 2.41 → 2.41 | 2.41 → 2.41 | 382 → 375 |
| Repeat | Q10 | 142.9 → 131.6 | 32.41 → 29.09 | 16.80 → 14.82 | 6.0 → 5.5 | 10.18 → 10.18 | 0.00 → 0.00 | 0.00 → 0.00 | 415 → 419 |
| Repeat | Q20 | 120.4 → 105.9 | 25.88 → 19.00 | 9.28 → 5.75 | 7.5 → 6.0 | 4.23 → 4.23 | 3.30 → 3.30 | 3.38 → 3.38 | 365 → 365 |
| Repeat | Q9 | 178.8 → 178.7 | 38.23 → 38.32 | 13.35 → 13.31 | 15.0 → 15.0 | 3.58 → 3.57 | 6.92 → 7.29 | 10.12 → 10.12 | 385 → 370 |
| Standard | Q13 | 77.8 → 77.2 | 16.20 → 16.20 | 10.18 → 9.84 | 2.5 → 2.5 | 12.05 → 12.05 | 0.00 → 0.00 | 0.00 → 0.00 | 380 → 379 |
| Standard | Q10 | 116.4 → 111.3 | 23.44 → 21.43 | 15.35 → 15.93 | 8.0 → 8.0 | 8.70 → 8.70 | 0.00 → 0.00 | 0.00 → 0.00 | 407 → 411 |
| Standard | Q20 | 96.3 → 83.4 | 39.39 → 32.53 | 4.36 → 2.61 | 2.5 → 2.5 | 16.27 → 16.27 | 0.00 → 0.00 | 0.00 → 0.00 | 383 → 386 |
| Standard | Q9 | 128.4 → 127.6 | 28.18 → 28.20 | 3.75 → 4.98 | 4.0 → 4.5 | 33.42 → 33.42 | 0.00 → 0.00 | 0.00 → 0.00 | 415 → 416 |
| Standard | Q5 | 76.3 → 75.3 | 7.13 → 7.13 | 9.98 → 9.69 | 8.0 → 7.5 | 2.05 → 2.05 | 0.00 → 0.00 | 0.00 → 0.00 | 370 → 373 |
| Standard | Q17 | 111.0 → 106.0 | 12.46 → 12.45 | 6.70 → 6.64 | 5.5 → 6.5 | 7.34 → 7.34 | 0.00 → 0.00 | 0.00 → 0.00 | 380 → 381 |
| Second core | Q13 | 80.6 → 81.7 | 16.20 → 16.20 | 11.48 → 13.67 | 2.0 → 2.0 | 12.05 → 12.05 | 0.00 → 0.00 | 0.00 → 0.00 | 386 → 382 |
| Second core | Q10 | 120.8 → 111.2 | 23.44 → 21.43 | 16.45 → 15.38 | 8.0 → 8.0 | 8.70 → 8.70 | 0.00 → 0.00 | 0.00 → 0.00 | 418 → 406 |
| Second core | Q20 | 96.2 → 84.5 | 39.37 → 32.53 | 5.39 → 2.46 | 2.5 → 2.5 | 16.27 → 16.27 | 0.00 → 0.00 | 0.00 → 0.00 | 385 → 388 |
| Second core | Q9 | 128.7 → 125.9 | 28.17 → 28.18 | 4.72 → 4.53 | 5.0 → 5.0 | 33.42 → 33.42 | 0.00 → 0.00 | 0.00 → 0.00 | 417 → 415 |
| Second core | Q5 | 76.6 → 74.7 | 7.13 → 7.13 | 10.52 → 8.89 | 8.0 → 7.0 | 2.05 → 2.05 | 0.00 → 0.00 | 0.00 → 0.00 | 372 → 372 |
| Second core | Q17 | 104.2 → 101.4 | 12.45 → 12.45 | 7.10 → 5.54 | 5.5 → 5.5 | 7.34 → 7.34 | 0.00 → 0.00 | 0.00 → 0.00 | 376 → 380 |

Sibling CPU activity in invocation order provides a check for competing work on the same physical core.

| Limits | CPU | Sibling busy % |
| --- | --- | --- |
| Tight | 1 | 0.9, 11.6, 0.4, 0.9 |
| Repeat | 30 | 0.8, 1.3, 0.7, 1.2 |
| Standard | 3 | 0.3, 1.5, 1.2, 5.9 |
| Second core | 13 | 1.4, 3.5, 2.5, 9.6 |

The following profiles use the single largest operator self time and self allocation of the named type in each query. The Q20 pipeline contains the filtered decimal reduction. The last column shows a separate aggregate node where present.

| Limits | Query | Operator | Self ms | Self MiB | Aggregate ms |
| --- | --- | --- | --- | --- | --- |
| Tight | Q13 | join | 145.84 → 58.59 | 47.13 → 25.77 | 27.27 → 19.23 |
| Tight | Q10 | limit | 9.32 → 1.43 | 2.30 → 0.34 | 37.17 → 36.29 |
| Tight | Q20 | scanPipeline | 70.17 → 57.78 | 19.44 → 12.51 | — |
| Repeat | Q13 | join | 150.21 → 58.70 | 47.13 → 25.77 | 23.04 → 19.43 |
| Repeat | Q10 | limit | 11.67 → 1.49 | 2.30 → 0.34 | 37.30 → 39.16 |
| Repeat | Q20 | scanPipeline | 67.33 → 57.38 | 19.44 → 12.51 | — |
| Standard | Q13 | join | 35.41 → 34.59 | 11.53 → 11.53 | 5.37 → 5.19 |
| Standard | Q10 | limit | 8.01 → 1.26 | 2.30 → 0.29 | 17.96 → 16.28 |
| Standard | Q20 | scanPipeline | 58.49 → 42.08 | 32.75 → 25.91 | — |
| Second core | Q13 | join | 40.04 → 37.34 | 11.53 → 11.53 | 6.41 → 10.43 |
| Second core | Q10 | limit | 8.50 → 1.27 | 2.30 → 0.29 | 16.49 → 16.57 |
| Second core | Q20 | scanPipeline | 59.34 → 47.46 | 32.75 → 25.91 | — |

Both tight comparisons indexed 148,318 Q13 build rows on T. Every run on both wheels wrote exactly 2,524,832 bytes across 16 spill runs. Q13 worker allocation fell from 56.68 to 35.32 MiB and peak tracked state from 9.71 to 8.09 MiB. The join accounted for most of the gain, saving 87–92 ms. The separate aggregate saved 4–8 ms.

The Q10 cutoff removed about 2 MiB from the limit operator. Under pressure, worker allocation fell by about 3.3 MiB including the composite grouping change. Its first standard comparison included a 131.1 ms baseline with higher sibling activity. The second core showed a 9.3% Q10 improvement with both baseline medians at 120.7 ms. Q20 gained 14.4–17.5% on the two standard cores and saved about 6.9 MiB in worker allocation.

Q9 wrote about 10.12 MiB in both tight comparisons. Its peak spill increased from 7.28 to 7.32 MiB on CPU 1 and from 6.92 to 7.29 MiB on CPU 30. Keep watching this high-water mark. Neither the number of bytes retained by the engine nor worker allocation measures all native Arrow or process memory.

## Q17 scan work

In each of two initial standard profiles, Q17 read 39 Parquet row groups and 98 column chunks. Its join-chain filter examined all 600,572 line items and rejected zero. The two lineitem scans share `l_partkey` and `l_quantity`. Only the outer projection needs `l_extendedprice`. The [reuse plan](../../src/QEngine/Storage/Parquet/ParquetScanCache.cs) clears its shared schema when the projections differ. [Unfiltered reuse](../../src/QEngine/Storage/Parquet/ParquetScanReuse.cs) requires that schema, so both profiles reused zero decoded rows.

Leave Q17 unchanged for this study. A separate experiment should pin one file revision and reuse common physical columns only at verified row-group boundaries. Read the missing columns from the pinned file. Compare sliced batches and mismatched boundaries, eviction, refusal, projection order, nulls, cancellation and disposal with the current reader. Test filter selectivity on clustered inputs before changing any filter policy.

## All 22 queries

| Builds | CPU | Warm sessions | Change | Cold | DuckDB warm | CPU ms | GC pauses | Sibling busy % |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A / T, allowed | 26 | 1587.2, 1591.9 / 1555.5, 1564.6 | -1.9% | 5324.0 → 5290.3 | 585.7 → 579.7 | 1611.4 → 1570.3 | 131.3 → 127.0 | 2.4 → 1.9 |
| A / T, disabled | 30 | 1410.3, 1421.9 / 1415.1, 1424.3 | +0.3% | 5089.8 → 5052.6 | 576.4 → 570.2 | 1410.4 → 1437.7 | 158.1 → 166.8 | 1.1 → 1.1 |

| Spill | Allocated MiB | Gen 2 | Max state | Max spill | Max RSS |
| --- | --- | --- | --- | --- | --- |
| Allowed | 333.1 → 324.0 | 107.0 → 107.5 | 33.4 → 33.4 | 0.0 → 0.0 | 437.1 → 441.3 |
| Disabled | 291.9 → 291.9 | 100.5 → 101.0 | 59.6 → 59.6 | 0.0 → 0.0 | 425.3 → 441.6 |

Warm session medians by query, shown as A → T means. Each change is relative to A.

| Query | Spill allowed | Change | Spill disabled | Change |
| --- | --- | --- | --- | --- |
| Q1 | 82.8 → 82.0 | -1.0% | 83.2 → 80.9 | -2.8% |
| Q2 | 62.5 → 58.7 | -6.1% | 24.1 → 24.9 | +3.5% |
| Q3 | 58.5 → 56.5 | -3.4% | 53.6 → 52.8 | -1.6% |
| Q4 | 43.5 → 42.7 | -1.8% | 28.1 → 28.2 | +0.4% |
| Q5 | 75.0 → 74.4 | -0.9% | 59.9 → 59.2 | -1.2% |
| Q6 | 34.6 → 34.4 | -0.8% | 34.1 → 34.0 | -0.3% |
| Q7 | 62.2 → 61.9 | -0.4% | 56.6 → 56.1 | -0.9% |
| Q8 | 73.6 → 74.4 | +1.1% | 71.6 → 71.8 | +0.3% |
| Q9 | 124.6 → 127.6 | +2.4% | 147.1 → 148.5 | +0.9% |
| Q10 | 119.5 → 110.6 | -7.5% | 94.8 → 95.3 | +0.5% |
| Q11 | 38.0 → 37.1 | -2.5% | 32.0 → 31.8 | -0.8% |
| Q12 | 59.5 → 59.0 | -0.7% | 73.1 → 72.9 | -0.3% |
| Q13 | 74.7 → 73.8 | -1.2% | 79.3 → 79.5 | +0.2% |
| Q14 | 48.0 → 47.9 | -0.2% | 44.3 → 44.8 | +0.9% |
| Q15 | 33.1 → 32.3 | -2.4% | 27.7 → 27.7 | 0.0% |
| Q16 | 56.1 → 55.7 | -0.7% | 38.3 → 38.7 | +1.1% |
| Q17 | 101.7 → 102.0 | +0.3% | 90.0 → 91.3 | +1.4% |
| Q18 | 104.4 → 104.1 | -0.3% | 68.2 → 71.2 | +4.3% |
| Q19 | 78.8 → 79.1 | +0.3% | 78.1 → 77.1 | -1.2% |
| Q20 | 97.2 → 82.3 | -15.2% | 69.6 → 67.1 | -3.6% |
| Q21 | 119.8 → 121.2 | +1.1% | 126.1 → 129.5 | +2.7% |
| Q22 | 41.2 → 42.2 | +2.4% | 36.2 → 36.6 | +1.2% |

With spill allowed, Q10 saved 8.9 ms and Q20 saved 14.8 ms in the full comparison. Q9 took 3.0 ms longer (+2.4%). Q9 also moved 2.6% between groups on the same wheel on CPU 15. The full-suite Q9 profile recorded lower join self time on T even though elapsed time increased. The two tight comparisons moved in opposite directions. The focused standard comparisons were 1.0% and 2.9% faster on Q9. Treat the effect on Q9 as unresolved.

With spill disabled, worker allocation was essentially unchanged and profile GC pauses rose by 8.7 ms. Q18 and Q21 added 3.0 and 3.4 ms respectively. We repeated the two largest losses plus Q9, Q2 and Q17 with nine warm actions on another core and reversed the order.

| Query | Warm sessions | Change | Cold | CPU ms | Allocated MiB | GC pauses | RSS |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q18 | 66.7, 67.0 / 66.0, 64.8 | -2.2% | 245.3 → 242.3 | 67.3 → 72.7 | 28.01 → 28.01 | 4.4 → 4.1 | 406 → 426 |
| Q21 | 128.1, 123.1 / 127.6, 123.5 | 0.0% | 299.2 → 300.7 | 131.4 → 126.2 | 56.05 → 56.05 | 23.2 → 21.3 | 390 → 393 |
| Q9 | 141.5, 144.0 / 147.0, 143.0 | +1.6% | 309.9 → 311.4 | 142.2 → 137.2 | 34.58 → 34.58 | 15.7 → 19.4 | 445 → 427 |
| Q2 | 23.3, 22.1 / 23.3, 22.8 | +1.5% | 189.0 → 192.2 | 22.4 → 23.1 | 8.28 → 8.28 | 0.5 → 0.8 | 368 → 369 |
| Q17 | 89.2, 87.7 / 88.7, 89.9 | +0.9% | 251.5 → 256.4 | 90.9 → 90.9 | 7.87 → 7.87 | 6.4 → 6.3 | 370 → 371 |

On CPU 18, sibling activity was 0.1–0.4%. Q18 reversed direction and Q21 was flat. Q9 and Q17 were still slower on average but each split by order. Q9 profile CPU fell while GC pauses rose. Q2 was 1.5% slower on the repeat, less than 0.4 ms. Check these small no-spill differences by alternating actions on persistent workers. The shared code and runtime layout can affect unrelated queries even when a new operator is inactive.

## Verification

All 56 supervised reports matched the DuckDB reference under the harness's normalization rules, including 688 profiled query results. Each of the 24 full reports returned 5,684 rows. The [comparator](compare-tpch.md) checked inputs, controls and results within each series. Matching query IDs also had identical normalized column and row hashes across series. Every profile returned tracked state and spill to zero. The counts include the eight exploratory reports described above. The two exploratory series used the same focused query lists and limits as `limited` and `primary`, with A–experiment–experiment–A on CPU 30 and the reverse order on CPU 0 respectively.

The Release engine suite passed 2,556 tests. The installed-wheel selection initially failed one assertion expecting all left joins to report zero indexed build rows. The same test passed against A. On T it returned identical values and the expected schema, with all 8,192 build rows indexed. The [revised cases](../../tests/joins/test_join_replay.py) require 8,192 on the eligible integer case, zero for a disabled index or a date payload, and zero reused index rows on all three. The 12 replay cases passed. The full selection then passed all 745 installed-wheel Python cases in `tests/aggregates`, `tests/joins` and nine related engine test modules. Ruff lint, formatting and mypy passed via `scripts/check_python.sh`.

Coverage includes [fallback and lifetime](../../tests/QEngine.Tests/LeftJoinReplayTests.cs), [nullable pair admission](../../tests/QEngine.Tests/DecimalPairSpillTests.cs), [composite overflow](../../tests/QEngine.Tests/CompactStringGroupingTests.cs) and [stable top-k, wide winners and spills](../../tests/QEngine.Tests/SpillSortTests.cs). These checks exercise local generated inputs. Larger scales, multiworker throughput and production workloads remain unmeasured in this study.

## Reproduction

Use the [locked build and supervised run](baseline-2026-12-21.md#reproduction) and the [measure and series functions](q17-q9-2026-12-21.md#reproduction) with the three installed Python executables `P`, `A` and `T`. The two A/A lines use the same wheel in all slots. For the first line compare the outer two to the inner two and for the second compare the inner two to the outer two. Repeat on quiet physical cores. Use the recorded CPU numbers only on a matching topology.

```bash
series narrow 22 1 5 AA --queries 13,10,20,17,9 --max-memory-bytes 67108864 --max-state-rows 32768
series standard 24 1 5 AA --queries 13,10,20,17,9
series noise 11 1 3 AAAA
series order 15 1 3 AAAA
series reverse 5 1 3 PAAP
series repeat 0 1 3 APPA
series limited 1 1 7 TAAT --queries 13,10,20,9 --max-memory-bytes 67108864 --max-state-rows 32768
series primary 3 1 7 ATTA --queries 10,20,13,5,9,17
series full 26 1 3 TAAT
series resident 30 1 3 ATTA --no-spill
series confirm 30 1 7 ATTA --queries 13,10,20,9 --max-memory-bytes 67108864 --max-state-rows 32768
series quiet 13 1 9 TAAT --queries 10,20,13,5,9,17
series offcheck 18 1 9 TAAT --queries 18,21,9,2,17 --no-spill
```
