# 0.96 ordered partial aggregation

**Keep the order check on eligible partial groups.** With 64 MiB of tracked state and a 32,768-row limit, the warm Q18 median fell from 590 to 200 ms on one core and from 733 to 207 ms on four. The worker wrote one 3.66 MB run in place of eight runs totaling 9.47 MB. The new path still waits for the end of the input. It can produce more, smaller intermediate batches.

## Why Q18

The [0.95 bounded comparison](join-replay.md#bounded-results) identified Q18 as the largest remaining warm query. Q18 totals quantities by order, filters those totals and joins the qualifying orders back to the detailed lines and customers. In the generated data 2,048 order keys fit in the first adaptive table. The remaining 592,388 line items became 147,952 partial totals. The previous engine sorted and merged those totals even when they were already ordered.

We expected lower warm latency and worker allocation in both execution orders on Q18. Q17 is a control. It uses the [resident integer table](adaptive-group-capacity.md) and does not produce partials on this input. Both queries must match DuckDB and the previous wheel under the same limits.

The [C# reducer](../../docs/adaptive-aggregation.md#verified-order-for-partial-groups) verifies the entire sequence, including page boundaries and null placement. It keeps small ordered inputs in memory. If the row or byte allowance runs out, it writes an ordered prefix to one IPC file. A later decrease sends the whole offending page and all subsequent pages to the stable sorter. The final merge puts the earlier run first for equal keys. An unspilled prefix goes back through the ordinary sorter with the rest of the input.

When every key is strictly greater than its predecessor, each partial is already the entire group. The engine reuses the keys and counts and checks each decimal sum against its final precision and scale. If a large group spans several partials, equal keys keep the normal reduction step. The SQL and Python APIs are unchanged.

## Focused results

A is 0.95 and B is 0.96. Each worker count used A1, B1, B2, A2 order with logical CPUs, .NET processors, execution workers, Parquet readers and DuckDB threads set to the indicated width. Each invocation ran three cold/warm pairs per query. Each median pools six samples per wheel. The pair columns show warm changes within the two orders. All times are milliseconds.

First pull measures submitting the SQL through fetching the first Arrow batch on a warm worker. Cold uses a fresh worker. Total times include draining the stream and converting the results to Python rows. Setup, data generation, profiles and answer checks are outside the timers.

| Workers | Q | Warm A → B | Change | Pair 1 | Pair 2 | First pull A → B | Cold A → B |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 17 | 157.43 → 159.70 | +1.4% | +2.0% | +0.8% | 157.01 → 159.30 | 313.39 → 316.11 |
| 1 | 18 | 589.97 → 199.89 | -66.1% | -66.6% | -65.6% | 589.52 → 199.40 | 773.13 → 368.07 |
| 4 | 17 | 163.17 → 153.46 | -6.0% | -13.1% | -8.9% | 162.79 → 153.12 | 295.28 → 292.21 |
| 4 | 18 | 732.59 → 206.60 | -71.8% | -72.5% | -69.8% | 732.09 → 206.11 | 748.89 → 360.16 |

Q18 improved in every pair, with the smallest warm reduction at 65.6%. Q17 was 1.4% slower with one worker and 6.0% faster with four. One worker remained slightly faster than four on Q18.

### Work and resources

The profiles below ran separately after the timed actions. Each entry is the median of two profiles per wheel unless indicated. Ordered and final rows refer to the new counters. Zeros for A indicate the absence of the new path. The last three columns cover the scan pipeline with the most exclusive time in each profile. Exclusive allocation is measured on the driving thread.

| Workers | Q | Partial rows | Ordered rows | Final rows | Spill runs | Pipeline batches | Exclusive ms | Exclusive MB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 17 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 3.0 → 3.0 | 56.42 → 58.91 | 8.78 → 8.77 |
| 1 | 18 | 147,952 → 147,952 | 0 → 147,952 | 0 → 147,952 | 8 → 1 | 43.0 → 579.0 | 545.59 → 125.81 | 160.69 → 37.86 |
| 4 | 17 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 3.0 → 3.0 | 93.09 → 88.65 | 5.55 → 5.54 |
| 4 | 18 | 147,952 → 147,952 | 0 → 147,952 | 0 → 147,952 | 8 → 1 | 43.0 → 579.0 | 496.89 → 168.74 | 160.69 → 37.86 |

The busiest Q18 pipeline emitted 579 batches instead of 43. The additional batch boundaries did not outweigh the avoided sort and accumulation in this test. A downstream consumer with larger per-batch overhead could see a different result. The final two columns below are maxima across profiles. Tracked state covers reservations. The process high-water mark also includes the runtime and earlier activity in that worker.

| Workers | Q | Written bytes | Peak spill bytes | Peak state MiB | Worker high-water MiB |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 17 | 0 → 0 | 0 → 0 | 11.46 → 11.46 | 129.2 → 129.6 |
| 1 | 18 | 9,473,728 → 3,662,024 | 5,912,984 → 3,662,024 | 12.28 → 7.87 | 152.1 → 133.6 |
| 4 | 17 | 0 → 0 | 0 → 0 | 11.47 → 11.47 | 190.8 → 174.9 |
| 4 | 18 | 9,473,728 → 3,662,024 | 5,912,984 → 3,662,024 | 12.28 → 7.87 | 212.4 → 192.6 |

Managed allocation and collection activity include all .NET worker threads during the separate profile. Counts can be fractional because the table shows medians.

| Workers | Q | Allocated MB | GC pause ms | Gen 0 | Gen 1 | Gen 2 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 17 | 18.35 → 18.32 | 12.00 → 11.17 | 6.0 → 5.0 | 5.0 → 4.0 | 5.0 → 4.0 |
| 1 | 18 | 167.19 → 44.74 | 75.04 → 15.44 | 27.5 → 11.0 | 15.5 → 7.0 | 8.5 → 6.0 |
| 4 | 17 | 18.41 → 18.39 | 23.48 → 24.80 | 6.5 → 6.5 | 6.0 → 5.5 | 5.5 → 5.5 |
| 4 | 18 | 167.37 → 44.88 | 78.00 → 25.91 | 26.5 → 12.5 | 14.5 → 8.5 | 8.5 → 7.5 |

## All 22 queries

The [matrix runner](run_tpch_matrix.py) ran one client in A1, B1, B2, A2 order. Two cold/warm pairs per invocation gave four samples per wheel and query. Every answer was checked against DuckDB. The [comparison checks](compare-tpch.md) also verify SQL, settings, input identity and output digests across wheels. All samples are included.

- **Bounded** uses one core, one thread per engine, 64 MiB tracked state, 32,768 state rows and a 1 GiB spill limit. The focused comparisons use the same limits at both widths.
- **Parallel** uses four cores and four threads per engine, 256 MiB tracked state, one million state rows and spill disabled. This mode cannot use the new order check.

The totals sum per-query medians in milliseconds. The last column includes every warm slowdown seen in both orders.

| Mode | Warm A → B | Change | Cold A → B | Change | Warm regressions in both orders |
| --- | ---: | ---: | ---: | ---: | --- |
| bounded | 3,959.29 → 3,628.39 | -8.4% | 7,576.26 → 7,277.30 | -3.9% | 1, 2, 4, 5, 9, 10, 13, 14, 16, 17, 19 |
| parallel | 1,434.20 → 1,469.64 | +2.5% | 4,840.94 → 4,841.69 | +0.0% | 13, 14, 18, 21 |

The next table sums per-query profile medians for worker allocation, GC pauses and cumulative spill writes. Peak columns show the largest individual value across queries and invocations. All tracked memory and disk reservations returned to zero.

| Mode | Allocated MB | GC pause ms | Peak state MiB | Written MB | Peak live spill MB | Worker high-water MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| bounded | 971.8 → 849.4 | 410.1 → 355.2 | 19.0 → 19.0 | 53.5 → 47.7 | 7.7 → 7.6 | 188.1 → 177.0 |
| parallel | 344.7 → 345.4 | 202.5 → 211.1 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 223.8 → 216.2 |

Q18 accounts for the entire bounded improvement. It saved 391 ms against a net saving of 331 ms. The other 21 queries together took 60 ms longer (+1.8%). Q21 now has the largest bounded warm median at 522 ms, followed by Q20 at 406 ms and Q9 at 367 ms.

The four-core run with spill disabled took 35 ms longer warm. The cold total changed by less than a millisecond. None of these queries used the new path. The paired timings alone cannot explain that difference.

### Next target

In the two bounded Q21 profiles the two `distinctCount` operators together used 310 and 311 ms of exclusive time and allocated about 145 MB on the driving thread. All 980,381 input pairs went through the clustered pair sort and narrow spill path. The [integer pair sorter](../../src/QEngine/Operators/Distinct/IntegerPairSort.cs) can reduce resident pairs directly, but sends spilled pairs through a merge. Test whether consecutive runs can be read in sequence when their key ranges prove that safe. Check ties spanning runs, repeated values, nulls and a late decrease against the existing merge before drawing timing conclusions.

### Repeating the fallback case

Q13 also generated partial groups. In the bounded comparison its keys went out of order, triggering one fallback before spilling the prefix. It sent all 12,952 partials through sorting and had the largest bounded warm increase. We repeated Q13 and Q18 on another logical CPU, using B1, A1, A2, B2 order and five cold/warm pairs per invocation. Each repeat median pools ten samples per wheel. Limits were unchanged.

| Condition | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Allocated MB | Written bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| bounded | 13 | 222.67 → 237.03 | +6.5% | +6.1% | +6.6% | 357.41 → 368.98 | 64.34 → 64.34 | 2,524,832 → 2,524,832 |
| bounded | 18 | 591.64 → 200.36 | -66.1% | -65.8% | -66.6% | 770.12 → 373.20 | 167.19 → 44.74 | 9,473,728 → 3,662,024 |
| repeat | 13 | 227.51 → 237.23 | +4.3% | +6.1% | +5.3% | 361.07 → 376.06 | 64.34 → 64.34 | 2,524,832 → 2,524,832 |
| repeat | 18 | 592.24 → 201.50 | -66.0% | -65.6% | -66.1% | 783.27 → 373.81 | 167.21 → 44.74 | 9,473,728 → 3,662,024 |

Q18 retained a 66.0% warm reduction. Q13 again took longer in both orders (+4.3% pooled), with the same spill bytes and worker allocation to two decimal places. In the separate Q13 profiles, median exclusive time for the 15,000-row aggregate rose from 22.33 to 22.66 ms. Join time rose from 168.06 to 185.86 ms while the busiest scan pipeline fell from 38.05 to 26.80 ms. Those profiles suggest isolating the join and scan before attributing the slowdown to the order check.

### Repeating the four-core slowdowns

We repeated the four queries that took longer in both orders with spill disabled. We used the parallel settings on logical CPUs 28–31 with B1, A1, A2, B2 order and five cold/warm pairs per invocation. The repeat covers a subset, so its medians remain separate from the 22-query totals.

| Condition | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Allocated MB | Written bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| parallel | 13 | 60.68 → 85.33 | +40.6% | +0.8% | +44.5% | 191.78 → 192.75 | 19.39 → 19.39 | 0 → 0 |
| parallel | 14 | 51.52 → 75.42 | +46.4% | +44.9% | +26.6% | 204.17 → 199.27 | 6.83 → 6.83 | 0 → 0 |
| parallel | 18 | 71.79 → 83.41 | +16.2% | +14.9% | +5.3% | 242.35 → 237.77 | 30.31 → 30.88 | 0 → 0 |
| parallel | 21 | 158.23 → 166.02 | +4.9% | +9.5% | +1.8% | 294.19 → 296.59 | 70.98 → 71.02 | 0 → 0 |
| rerun | 13 | 69.68 → 75.60 | +8.5% | +26.7% | -4.9% | 204.09 → 196.82 | 19.36 → 19.37 | 0 → 0 |
| rerun | 14 | 66.85 → 76.65 | +14.7% | +16.0% | +2.8% | 222.76 → 210.25 | 6.83 → 6.83 | 0 → 0 |
| rerun | 18 | 69.87 → 84.08 | +20.3% | +36.1% | +11.8% | 255.38 → 258.08 | 30.59 → 30.32 | 0 → 0 |
| rerun | 21 | 162.29 → 151.44 | -6.7% | -1.8% | -12.8% | 306.10 → 309.34 | 70.98 → 70.97 | 0 → 0 |

Q14 (+14.7%) and Q18 (+20.3%) remained slower in both orders on the other cores. Q13 switched direction between orders and Q21 was faster in both. Q18's bounded improvement therefore does not extend to the four-core configuration without spill. Retain Q14 and Q18 as regression cases. Compare repeated runs of the same wheel and isolate the parallel scans and joins before changing scheduling defaults.

### Per-query observations

Times are in milliseconds. A ratio above one means the candidate took longer. Pair percentages compare warm medians within each execution order.

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 265.99 → 277.05 | +11.06 | 1.042 | +2.3% | +6.3% | 265.48 → 276.55 | 424.77 → 436.49 | +11.72 | 1.028 |
| 2 | 68.08 → 71.96 | +3.88 | 1.057 | +4.5% | +8.5% | 67.53 → 71.40 | 234.90 → 254.64 | +19.74 | 1.084 |
| 3 | 95.28 → 95.56 | +0.28 | 1.003 | -4.7% | +2.6% | 94.84 → 94.45 | 268.02 → 275.09 | +7.07 | 1.026 |
| 4 | 162.02 → 167.15 | +5.13 | 1.032 | +3.4% | +2.5% | 161.67 → 166.79 | 328.92 → 327.62 | -1.30 | 0.996 |
| 5 | 104.88 → 105.85 | +0.96 | 1.009 | +0.7% | +2.0% | 104.49 → 105.44 | 275.02 → 271.02 | -4.00 | 0.985 |
| 6 | 34.98 → 35.53 | +0.56 | 1.016 | +8.4% | -1.7% | 34.63 → 35.09 | 175.53 → 177.09 | +1.56 | 1.009 |
| 7 | 86.42 → 86.89 | +0.47 | 1.005 | +2.8% | -0.6% | 85.99 → 86.47 | 261.35 → 264.81 | +3.45 | 1.013 |
| 8 | 86.49 → 90.35 | +3.86 | 1.045 | +6.3% | -0.6% | 86.09 → 89.94 | 271.14 → 271.40 | +0.26 | 1.001 |
| 9 | 353.58 → 366.64 | +13.06 | 1.037 | +6.0% | +2.7% | 352.92 → 365.98 | 532.48 → 546.22 | +13.75 | 1.026 |
| 10 | 220.91 → 229.77 | +8.86 | 1.040 | +5.8% | +0.6% | 220.40 → 229.23 | 397.80 → 398.84 | +1.04 | 1.003 |
| 11 | 40.81 → 40.63 | -0.19 | 0.995 | +1.6% | -2.3% | 37.48 → 37.36 | 199.75 → 201.97 | +2.22 | 1.011 |
| 12 | 59.85 → 60.53 | +0.68 | 1.011 | +1.8% | -0.0% | 59.52 → 60.13 | 213.33 → 214.61 | +1.28 | 1.006 |
| 13 | 222.67 → 237.03 | +14.37 | 1.065 | +6.1% | +6.6% | 222.27 → 236.62 | 357.41 → 368.98 | +11.57 | 1.032 |
| 14 | 80.13 → 80.86 | +0.74 | 1.009 | +0.1% | +0.9% | 79.73 → 80.45 | 230.12 → 237.33 | +7.21 | 1.031 |
| 15 | 50.59 → 49.94 | -0.65 | 0.987 | -0.3% | -3.0% | 50.19 → 49.49 | 208.73 → 210.16 | +1.43 | 1.007 |
| 16 | 110.45 → 118.82 | +8.37 | 1.076 | +7.9% | +7.0% | 108.46 → 116.78 | 266.59 → 279.54 | +12.95 | 1.049 |
| 17 | 157.21 → 160.58 | +3.37 | 1.021 | +3.5% | +2.4% | 156.82 → 160.18 | 314.15 → 315.11 | +0.96 | 1.003 |
| 18 | 591.64 → 200.36 | -391.28 | 0.339 | -65.8% | -66.6% | 591.19 → 199.88 | 770.12 → 373.20 | -396.92 | 0.485 |
| 19 | 82.40 → 82.72 | +0.32 | 1.004 | +0.3% | +11.4% | 82.02 → 82.33 | 242.41 → 243.23 | +0.82 | 1.003 |
| 20 | 405.82 → 406.43 | +0.61 | 1.002 | +3.6% | -2.0% | 405.46 → 406.07 | 586.21 → 589.69 | +3.48 | 1.006 |
| 21 | 539.46 → 522.12 | -17.34 | 0.968 | -2.6% | -3.9% | 539.07 → 521.72 | 705.37 → 700.95 | -4.42 | 0.994 |
| 22 | 139.63 → 141.62 | +1.99 | 1.014 | -2.5% | +0.5% | 139.25 → 141.25 | 312.12 → 319.31 | +7.18 | 1.023 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 81.17 → 87.19 | +6.01 | 1.074 | -8.6% | +9.4% | 80.83 → 86.83 | 212.22 → 212.58 | +0.36 | 1.002 |
| 2 | 40.51 → 34.54 | -5.97 | 0.853 | +16.0% | -33.0% | 40.15 → 34.16 | 187.40 → 190.09 | +2.69 | 1.014 |
| 3 | 58.02 → 51.82 | -6.20 | 0.893 | -13.0% | -7.4% | 57.78 → 51.57 | 227.46 → 238.03 | +10.57 | 1.046 |
| 4 | 27.15 → 24.97 | -2.18 | 0.920 | -6.6% | -3.8% | 26.96 → 24.81 | 175.68 → 176.49 | +0.81 | 1.005 |
| 5 | 58.98 → 50.32 | -8.65 | 0.853 | -10.6% | +1.3% | 58.76 → 50.13 | 218.10 → 223.53 | +5.43 | 1.025 |
| 6 | 30.55 → 29.05 | -1.51 | 0.951 | -12.9% | -1.5% | 30.37 → 28.88 | 174.37 → 177.02 | +2.65 | 1.015 |
| 7 | 55.37 → 45.61 | -9.76 | 0.824 | -18.4% | -15.3% | 55.15 → 45.42 | 215.08 → 229.36 | +14.28 | 1.066 |
| 8 | 54.35 → 53.22 | -1.13 | 0.979 | +7.9% | -7.8% | 54.18 → 53.03 | 229.67 → 227.24 | -2.44 | 0.989 |
| 9 | 117.91 → 120.88 | +2.97 | 1.025 | +4.9% | -11.1% | 117.37 → 120.25 | 269.28 → 262.49 | -6.78 | 0.975 |
| 10 | 102.92 → 95.44 | -7.48 | 0.927 | -7.9% | -7.3% | 102.56 → 95.06 | 262.44 → 261.26 | -1.18 | 0.996 |
| 11 | 41.36 → 39.41 | -1.95 | 0.953 | -1.0% | -5.6% | 38.05 → 35.62 | 201.85 → 192.02 | -9.83 | 0.951 |
| 12 | 53.14 → 51.22 | -1.92 | 0.964 | +7.6% | -14.1% | 52.97 → 51.05 | 210.93 → 212.88 | +1.95 | 1.009 |
| 13 | 60.68 → 85.33 | +24.65 | 1.406 | +0.8% | +44.5% | 60.50 → 85.16 | 191.78 → 192.75 | +0.98 | 1.005 |
| 14 | 51.52 → 75.42 | +23.90 | 1.464 | +44.9% | +26.6% | 51.33 → 75.24 | 204.17 → 199.27 | -4.89 | 0.976 |
| 15 | 34.17 → 30.47 | -3.69 | 0.892 | +0.2% | -10.8% | 33.95 → 30.28 | 203.84 → 202.61 | -1.22 | 0.994 |
| 16 | 38.37 → 39.55 | +1.18 | 1.031 | +15.7% | -5.2% | 36.23 → 37.52 | 186.95 → 190.83 | +3.88 | 1.021 |
| 17 | 104.97 → 105.98 | +1.01 | 1.010 | +6.0% | -4.1% | 104.80 → 105.80 | 253.12 → 250.96 | -2.16 | 0.991 |
| 18 | 71.79 → 83.41 | +11.62 | 1.162 | +14.9% | +5.3% | 71.52 → 83.10 | 242.35 → 237.77 | -4.58 | 0.981 |
| 19 | 74.97 → 73.55 | -1.42 | 0.981 | -3.8% | +0.9% | 74.78 → 73.37 | 228.75 → 226.08 | -2.67 | 0.988 |
| 20 | 76.01 → 83.94 | +7.93 | 1.104 | +37.7% | -6.5% | 75.82 → 83.76 | 245.19 → 239.29 | -5.90 | 0.976 |
| 21 | 158.23 → 166.02 | +7.79 | 1.049 | +9.5% | +1.8% | 158.04 → 165.81 | 294.19 → 296.59 | +2.40 | 1.008 |
| 22 | 42.07 → 42.29 | +0.22 | 1.005 | -16.6% | +16.2% | 41.87 → 42.05 | 206.14 → 202.55 | -3.58 | 0.983 |

## Q8 and Q17 with spill disabled

The [previous repeat](join-replay.md#current-wheels-on-the-alternate-cores) measured a 9.9% warm increase on Q8. We revisited the same **0.94 → 0.95** comparison on four physical cores with three combinations of worker limits. The **0.95 → 0.96** comparison repeated two settings. Each row uses A1, B1, B2, A2 order with five cold/warm pairs per invocation, giving ten timed samples per wheel. CPU affinity, the .NET processor count and the DuckDB thread limit stayed at four. The two numbers in the second column are the execution and Parquet reader limits respectively.

Scan and join times are milliseconds of exclusive work from the separate profiles. For each profile we sum all operators whose names start with `scan` and separately sum the `joinChain` operators. Each displayed profile median uses just two observations. These times can help identify expensive stages, but subtracting them from a timed run cannot explain the remaining latency.

| Wheels | Execution / Parquet | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Scan ms | Join ms | Allocated MB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.94 → 0.95 | 4 / 4 | 8 | 60.25 → 60.54 | +0.5% | +4.0% | -2.9% | 246.63 → 240.22 | 27.74 → 21.60 | 17.42 → 22.31 | 7.60 → 7.63 |
| 0.94 → 0.95 | 4 / 4 | 17 | 102.90 → 110.00 | +6.9% | +9.2% | +4.8% | 271.48 → 271.88 | 64.51 → 65.14 | 37.94 → 37.69 | 8.85 → 9.15 |
| 0.94 → 0.95 | 4 / 1 | 8 | 96.51 → 105.19 | +9.0% | +0.7% | +15.6% | 251.02 → 251.18 | 48.29 → 50.78 | 13.59 → 14.53 | 7.54 → 7.54 |
| 0.94 → 0.95 | 4 / 1 | 17 | 126.11 → 142.40 | +12.9% | +5.9% | +21.0% | 282.71 → 280.41 | 107.36 → 90.51 | 43.94 → 43.73 | 8.76 → 9.05 |
| 0.94 → 0.95 | 1 / 4 | 8 | 58.65 → 53.09 | -9.5% | -10.9% | -9.9% | 227.94 → 226.18 | 25.65 → 18.28 | 19.04 → 17.02 | 7.63 → 7.60 |
| 0.94 → 0.95 | 1 / 4 | 17 | 89.83 → 102.09 | +13.6% | +16.4% | +14.6% | 247.82 → 243.07 | 51.18 → 42.22 | 41.47 → 32.63 | 8.41 → 8.38 |
| 0.95 → 0.96 | 4 / 4 | 8 | 59.40 → 56.18 | -5.4% | -2.7% | -11.5% | 236.98 → 231.56 | 23.31 → 21.85 | 17.42 → 19.21 | 7.60 → 7.60 |
| 0.95 → 0.96 | 4 / 4 | 17 | 103.41 → 104.04 | +0.6% | -11.0% | +8.9% | 260.21 → 271.01 | 58.03 → 57.92 | 34.92 → 37.98 | 8.85 → 8.87 |
| 0.95 → 0.96 | 1 / 4 | 8 | 55.56 → 63.47 | +14.2% | -3.5% | +19.4% | 234.16 → 239.69 | 21.43 → 22.65 | 18.48 → 18.49 | 7.63 → 7.60 |
| 0.95 → 0.96 | 1 / 4 | 17 | 89.82 → 108.51 | +20.8% | +5.1% | +32.7% | 248.10 → 257.14 | 51.74 → 59.69 | 40.88 → 38.71 | 8.41 → 8.41 |

For Q8, the earlier 9.9% increase did not repeat at 4 / 4. The two orders disagreed and the pooled change was +0.5%. Scan time fell by 6.14 ms while join time rose by 4.89 ms in the separate profiles. Limiting Parquet to one reader made both wheels slower. Limiting execution to one worker gave opposite results across the two wheel comparisons.

Q17 took longer in both orders at all three settings in the earlier comparison. With the current wheels, Q17 was close at 4 / 4 (+0.6%) and slower in both orders at 1 / 4 (+20.8%). The single-worker result deserves further investigation. The separate scan and join profiles do not isolate a cause for the timed differences. Keep the existing parallelism defaults.

## Resource supervision

Across 44 reports the driver verified 256 query results and timed 1,440 cold and warm actions. For each run, all input file digests matched the corresponding files in the full bounded comparison.

The [resource supervisor](../../scripts/ci/watch_resources.py) sampled all child processes including Python, the .NET host and DuckDB. Samples can miss brief peaks and summed process RSS can include the same shared page more than once. The table reports the highest sampled process tree RSS and minimum available RAM and disk for each condition.

| Condition | Peak sampled tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| Focus, one worker | 569.7 | 101.2 | 468.2 |
| Focus, four workers | 575.3 | 100.9 | 468.1 |
| bounded | 623.6 | 100.7 | 468.1 |
| parallel | 600.1 | 101.8 | 468.1 |
| 0.94 → 0.95, 4 / 4 | 574.2 | 101.3 | 468.2 |
| 0.94 → 0.95, 4 / 1 | 573.2 | 101.7 | 468.2 |
| 0.94 → 0.95, 1 / 4 | 575.8 | 101.3 | 468.2 |
| 0.95 → 0.96, 4 / 4 | 574.3 | 101.6 | 468.1 |
| 0.95 → 0.96, 1 / 4 | 573.8 | 101.7 | 468.1 |
| Repeat, one core | 569.6 | 101.8 | 468.0 |
| Repeat, four cores | 574.2 | 101.5 | 468.0 |

## Verification

The Release build passed 2,909 native tests. The installed wheel passed 1,991 Python tests. Ruff, formatting, mypy and both Spark profile type checks passed. The [native tests](../../tests/QEngine.Tests/PartialAggregationTests.cs) compare with partial aggregation disabled, check precision overflow, merge split decimal sums and exercise cancellation with a retained batch. The [Python tests](../../tests/aggregates/test_ordered_partials.py) cover nulls, integer limits, late disorder, a group split across pages, row and byte limits, spill cleanup and worker recovery.

Classic Spark checks passed on 3.5.8 with Java 17 (42) and 4.3.0 with Java 21 (46). The [installation rehearsal](../../docs/query-api-audit.md#upgrade-and-rollback-rehearsal) covered 0.95 → 0.96 → 0.95 on CPython 3.10.20 with PyArrow 18.0.0. The check rejected the rolled-back worker when given the newer wheel as expected. All data tests used local fixtures or generated inputs in loopback-only network namespaces. No production tables were accessed.

## Reproduce the comparisons

Follow the [wheel build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0, PyArrow 26.0.1, pandas 3.1.1 and Polars 2.2.0. Install each Release wheel in a separate virtual environment. These development wheels all carry package version 0.88.0. The hashes identify the archives used here. Rebuilding can change an archive hash.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| 0.94 | `c7f41eea958861cfb668acf2d83420258c7fc355` | `56ca668d4d16e3fdae317d15b961aae5423f0caa08e097765dbd00c110b1df08` |
| 0.95 | `1c7e62f1ac24f02e00fafd9722db8703616c17b9` | `ec45c2958dcc324615b6c7e00f2294d3eefe2075973f8361410614e693c0797b` |
| 0.96 | `fc381da2781c4b9bcdc0bf7629e1ea3c0467c065` | `7523fe373f5f4215763a3a469161bd41302e9bd5fc77f8e7325d0a48a23c116c` |

The [TPC-H-derived driver](tpch.md) regenerated the SF 0.1 inputs on every invocation. Lineitem had 600,572 rows in 19 row groups with SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`. Results cover one local client on an AMD Ryzen Threadripper 3970X. They do not establish performance on production data, larger scale factors or concurrent workloads.

Set `PRE`, `A` and `B` to absolute Python executable paths in the three environments above. Keep interpreter symlinks intact. Put the .NET runtime on PATH and export `DOTNET_ROOT` if it is installed outside the default search paths. Choose available logical CPUs on separate physical cores. Keep the raw reports private.

```bash
set -eu
out=$(mktemp -d)
echo "$out"
cpus=(24 25 26 27)
other=28,29,30,31
dotnet_root=$(dirname "$(readlink -f "$(command -v dotnet)")")
supervise_query_run() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="${DOTNET_ROOT:-$dotnet_root}" "$@"
}

run_queries() {
  local id=$1 py=$2 affinity=$3 width=$4
  shift 4
  export DOTNET_PROCESSOR_COUNT=$width
  supervise_query_run "$id" env ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
    taskset -c "$affinity" "$py" -I tools/benchmarks/tpch.py --scale-factor 0.1 \
    --phase-timings --duckdb-threads "$width" "$@" \
    --output "$out/$id.json" >"$out/$id.log"
}

compare_queries() {
  local name=$1 earlier=$2 later=$3
  shift 3
  local run py pair
  local order=(a1 b1 b2 a2)
  if [[ $name == repeat || $name == rerun ]]; then order=(b1 a1 a2 b2); fi
  for run in "${order[@]}"; do
    py=$earlier
    if [[ $run == b* ]]; then py=$later; fi
    run_queries "$name-$run" "$py" "$@"
  done
  for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$name-$1.json" "$out/$name-$2.json" \
      --output "$out/$name-$1-$2.json" >/dev/null
  done
}

limits=(--max-memory-bytes 67108864 --max-state-rows 32768 --queries 17,18 --runs 3)
for width in 1 4; do
  affinity=$(IFS=,; echo "${cpus[*]:0:width}")
  compare_queries "focus$width" "$A" "$B" "$affinity" "$width" \
    --execution-parallelism "$width" --parquet-parallelism "$width" "${limits[@]}"
done
for mode in bounded parallel; do
  supervise_query_run "$mode" python3 -m tools.benchmarks.run_tpch_matrix \
    --mode "$mode" --cpus "${cpus[@]}" --runs 2 --baseline "$A" \
    --candidate "$B" --output-dir "$out/$mode"
done
for widths in '4 4' '4 1' '1 4'; do
  set -- $widths
  compare_queries "control-$1-$2" "$PRE" "$A" "$other" 4 --queries 8,17 \
    --no-spill --runs 5 --execution-parallelism "$1" --parquet-parallelism "$2"
done
compare_queries current "$A" "$B" "$other" 4 --queries 8,17 --no-spill \
  --runs 5 --execution-parallelism 4 --parquet-parallelism 4
compare_queries confirm "$A" "$B" "$other" 4 --queries 8,17 --no-spill \
  --runs 5 --execution-parallelism 1 --parquet-parallelism 4
compare_queries repeat "$A" "$B" "${other%%,*}" 1 --queries 13,18 --runs 5 \
  --max-memory-bytes 67108864 --max-state-rows 32768 \
  --execution-parallelism 1 --parquet-parallelism 1
compare_queries rerun "$A" "$B" "$other" 4 --queries 13,14,18,21 --runs 5 \
  --no-spill --execution-parallelism 4 --parquet-parallelism 4
```
