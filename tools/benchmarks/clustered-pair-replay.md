# 0.97 clustered integer pair spills

**Q21 warm time fell from 545 to 329 ms on one core and from 573 to 460 ms on four** in the focused comparison with 64 MiB of tracked state and 32,768 state rows. One core remained faster on this workload. The [C# sorter](../../src/QEngine/Operators/Distinct/ClusteredPairSpill.cs) can now use a single sequential read for a verified range of pairs. Existing SQL and Python calls work unchanged.

## Why Q21

The [previous bounded run](partial-replay.md#next-target) spent about 311 ms in two distinct counts. Q21 needs counts of distinct suppliers per order, both across all items and among late items. The generated data already groups order keys together. The supplier IDs within a group may be unordered or repeated.

The older sorter could take advantage of ordered keys *within* a full buffer. It still wrote separate runs and merged them even when all the keys were in order across buffers. The new sorter leaves the last group in memory and writes the complete groups to a single stream. The next input row is compared with the retained group. It only skips the merge after checking each key through the end of the range. A late decrease, large trailing group, memory pressure or a change in column width can still send the entire prefix to the [ordinary merge](../../docs/adaptive-aggregation.md#reading-clustered-pairs-from-a-single-spill).

## Focused comparisons

A is the installed 0.96 wheel and B is 0.97. Scale factor (SF) 0.1 used A1, B1, B2, A2 with three cold/warm pairs per invocation. SF 0.25 used B1, A1, A2, B2 on a different core with two cold/warm pairs per invocation. Each median pools all six or four observations per wheel. The two percentage columns compare warm medians separately for each pair. Q18 is a control for the existing partial aggregation path.

All focused runs used 64 MiB of tracked memory, a 32,768-row limit and a 1 GiB spill allowance. CPU affinity, .NET processor count, execution workers, Parquet readers and DuckDB threads matched the indicated width. Times are milliseconds. Warm and cold include collection as Python rows. Cold starts a new worker. First pull measures submission through the first Arrow result on the warm worker. Input generation, profiling and answer verification are outside the timers.

| SF / cores | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | First pull A → B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.1 / 1 | 21 | 544.98 → 329.47 | -39.5% | -38.1% | -41.5% | 725.00 → 509.05 | 544.58 → 329.02 |
| 0.1 / 1 | 18 | 201.85 → 200.98 | -0.4% | +3.3% | -0.9% | 380.77 → 376.81 | 201.33 → 200.48 |
| 0.1 / 4 | 21 | 573.19 → 459.62 | -19.8% | -22.2% | -17.7% | 567.01 → 480.45 | 572.82 → 459.28 |
| 0.1 / 4 | 18 | 233.42 → 262.29 | +12.4% | +24.2% | -15.5% | 402.96 → 383.69 | 232.94 → 261.82 |
| 0.25 / 1 | 21 | 1,564.81 → 850.80 | -45.6% | -44.4% | -55.6% | 1,794.68 → 1,061.77 | 1,564.07 → 850.33 |

The two SF 0.1 pairs agree on Q21 at each width. Q18 changed by −0.4% on one core and +12.4% on four. The four-core pairs for Q18 disagree (+24.2% and −15.5%).

At SF 0.25, Q21 improved in both execution orders. Its warm median fell 45.6% with the same state and spill limits. The two counts processed 2,448,042 input pairs. All pairs used sequential replay, and the unique count matched the previous wheel.

### Q21 work and resource use

Each separate profile measures both distinct counts together. Replayed rows were read from a verified IPC stream. The baseline does not implement that path. Exclusive time and allocation sum the two operators on the driver thread. Each entry shows the median of the two profiles per wheel.

| SF / cores | Input pairs | Replayed | Unique pairs | Output batches | Exclusive ms | Exclusive MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.1 / 1 | 980,381 → 980,381 | 0 → 980,381 | 978,720 → 978,720 | 125 → 38 | 314.17 → 104.59 | 144.58 → 33.96 |
| 0.1 / 4 | 980,381 → 980,381 | 0 → 980,381 | 978,720 → 978,720 | 125 → 38 | 316.17 → 183.21 | 159.18 → 33.97 |
| 0.25 / 1 | 2,448,042 → 2,448,042 | 0 → 2,448,042 | 2,446,366 → 2,446,366 | 310 → 93 | 1,612.67 → 266.00 | 362.90 → 80.03 |

Across the whole query on one core at SF 0.1, worker allocation dropped by 51.1% and cumulative spill writes by 46.4%. The join still spills, so the query writes more than one run. The final three columns show maxima over the profiles. Tracked state covers reservations, while the process high-water mark includes the runtime and earlier activity.

| SF / cores | Allocated MB | Runs | Written bytes | Peak spill MiB | Peak state MiB | Worker high-water MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.1 / 1 | 217.75 → 106.45 | 82 → 52 | 19,716,872 → 10,565,720 | 6.79 → 3.59 | 6.78 → 6.78 | 136.1 → 133.1 |
| 0.1 / 4 | 232.59 → 106.63 | 82 → 52 | 19,718,408 → 10,565,720 | 6.79 → 3.59 | 6.78 → 6.78 | 174.9 → 169.1 |
| 0.25 / 1 | 535.34 → 245.87 | 133 → 56 | 52,766,840 → 26,630,752 | 11.29 → 6.62 | 9.92 → 9.92 | 127.9 → 124.1 |

GC pauses and collections include all .NET worker threads. Median counts can be fractional.

| SF / cores | GC pause ms | Gen 0 | Gen 1 | Gen 2 |
| --- | ---: | ---: | ---: | ---: |
| 0.1 / 1 | 41.88 → 31.44 | 35.0 → 16.5 | 32.0 → 13.5 | 30.0 → 12.5 |
| 0.1 / 4 | 57.65 → 36.45 | 37.0 → 16.0 | 36.0 → 14.0 | 34.0 → 13.0 |
| 0.25 / 1 | 163.53 → 104.35 | 91.0 → 40.5 | 83.5 → 33.0 | 76.5 → 25.5 |

## All 22 queries

We ran the [matrix](run_tpch_matrix.py) in A1, B1, B2, A2 order with one local client. Two cold/warm pairs per invocation give four observations per wheel and query. Every query at SF 0.1 ran against DuckDB. The [comparison tool](compare-tpch.md) also checked input identity, SQL, settings and answer digests across wheels.

- Bounded uses the one-core limits from the focused comparison.
- Parallel uses four cores and four workers, 256 MiB of tracked memory and one million state rows with spill disabled. This configuration cannot use the new spill reader.

Totals sum the 22 per-query medians in milliseconds. The last column lists all warm slowdowns observed in both orders.

| Mode | Warm A → B | Change | Cold A → B | Change | Slower in both orders |
| --- | ---: | ---: | ---: | ---: | --- |
| bounded | 4,029.18 → 3,848.40 | -4.5% | 7,983.30 → 7,994.44 | +0.1% | 4, 5, 6, 7, 8, 10, 11, 13 |
| parallel | 1,816.55 → 1,686.11 | -7.2% | 5,291.14 → 5,288.10 | -0.1% | 1, 2, 3, 8, 11, 13, 17, 18, 20 |

Allocation, GC pauses and cumulative writes sum per-query profile medians. Peak columns show the largest individual measurement across profiles. All tracked memory and disk reservations returned to zero.

| Mode | Allocated MB | GC pause ms | Peak state MiB | Written MB | Peak live spill MB | Worker high-water MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| bounded | 849.3 → 738.1 | 407.8 → 405.6 | 19.0 → 19.0 | 47.7 → 38.6 | 7.6 → 7.6 | 184.2 → 170.1 |
| parallel | 345.2 → 345.0 | 226.4 → 225.9 | 84.4 → 84.4 | 0.0 → 0.0 | 0.0 → 0.0 | 219.0 → 210.3 |

Q21 saved 204 ms in the bounded comparison, against a net saving of 181 ms. The other queries together took about 23 ms longer. Only Q21 used sequential pair replay. Its allocation fell by about 111 MB, accounting for nearly the entire reduction across the suite.

With spill disabled, the warm total fell 7.2% while cold time was nearly flat. Q9 and Q10 together saved 207 ms against a 130 ms net improvement. Q3 and Q17 together took 80 ms longer. None of these queries used sequential spill replay. The separate four-core repeat below checks whether these differences held up.

### Eight bounded slowdowns

We repeated all eight queries that took longer warm in both orders on the original bounded run. The repeat used logical CPU 28 and B1, A1, A2, B2 order with three pairs per invocation. The repeat medians remain separate from the original suite.

| Q | Original warm A → B | Change | Repeat warm A → B | Change | Pair 1 | Pair 2 | Repeat cold A → B |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 166.57 → 228.26 | +37.0% | 171.65 → 226.36 | +31.9% | +17.9% | +26.8% | 343.19 → 449.26 |
| 5 | 103.46 → 136.39 | +31.8% | 115.51 → 166.51 | +44.2% | +47.5% | +38.5% | 301.68 → 393.49 |
| 6 | 35.75 → 52.20 | +46.0% | 37.34 → 45.14 | +20.9% | +48.6% | -8.4% | 192.21 → 225.40 |
| 7 | 91.95 → 128.39 | +39.6% | 95.08 → 95.35 | +0.3% | -1.9% | +2.0% | 295.75 → 281.19 |
| 8 | 99.23 → 129.51 | +30.5% | 97.32 → 101.08 | +3.9% | +36.9% | -0.3% | 293.46 → 291.83 |
| 10 | 246.44 → 247.41 | +0.4% | 245.56 → 282.91 | +15.2% | +40.9% | -10.6% | 450.61 → 492.39 |
| 11 | 41.85 → 42.00 | +0.4% | 44.95 → 42.69 | -5.0% | -0.1% | -7.2% | 226.61 → 211.23 |
| 13 | 244.64 → 256.17 | +4.7% | 244.81 → 251.11 | +2.6% | +1.7% | +2.2% | 396.57 → 393.03 |

Q4, Q5 and Q13 were slower in both orders again. Q4 wrote 3,260,608 bytes per profile on both wheels. Q5 wrote none. In the repeat Q4 allocated about 39 MB and Q5 about 9.8 MB per worker profile on both wheels. The timings warrant investigation even though the amount written and allocated changed little. Q6, Q7, Q8 and Q10 switched direction between orders. Q11 ran faster in both. The additional comparison below measures sibling CPU activity for the three persistent slowdowns.

### Largest four-core changes

We repeated the two largest warm gains and the two largest warm losses in milliseconds. This repeat used four other cores (28–31), the parallel settings and B1, A1, A2, B2 order with five cold/warm pairs per invocation.

| Q | Original warm A → B | Change | Repeat warm A → B | Change | Pair 1 | Pair 2 | Repeat cold A → B |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 50.67 → 99.92 | +97.2% | 54.00 → 57.00 | +5.6% | -1.1% | +7.1% | 241.87 → 253.10 |
| 9 | 240.62 → 150.32 | -37.5% | 131.30 → 122.53 | -6.7% | -4.0% | -7.2% | 290.19 → 290.25 |
| 10 | 279.83 → 163.32 | -41.6% | 109.23 → 109.69 | +0.4% | -0.3% | +1.1% | 293.67 → 290.99 |
| 17 | 94.75 → 125.69 | +32.7% | 101.99 → 115.72 | +13.5% | +12.2% | +5.2% | 270.46 → 294.17 |

Q3's original 97% increase shrank to 5.6% and its two orders disagreed. The Q10 improvement also disappeared. Q9 remained faster in both pairs, with a smaller difference. Q17 remained slower in both orders (+13.5% pooled). Keep Q17 as a separate parallel regression case.

### Next target

Q20 now has the largest bounded warm median at 446 ms. Its busiest scan pipeline produced 54,539 groups and allocated 85.5 MB on the driving thread in both candidate profiles. The query groups shipped quantities by part and supplier. Both profiles report 2,048 resident groups and 87,688 overflow rows. The [resident two-key decimal reducer](../../src/QEngine/Operators/Aggregates/IntegerPairDecimalGroups.cs) currently handles memory-only queries. With spill enabled, this workload uses the [ordered aggregate](../../src/QEngine/Operators/Aggregates/StatefulOrderedAggregate.cs).

The next experiment should isolate this filtered two-key SUM. Compare the existing sort with bounded runs of typed integer pairs and exact decimal totals. Preserve signed key extremes, nulls in either key, all-null sums, cancellation, decimal precision and quota cleanup. Measure allocations and bytes written before checking end-to-end Q20. Keep Q9 and Q21 as controls for join and spill costs.

## Q14 and Q18 with spill disabled

The [0.96 study](partial-replay.md#repeating-the-four-core-slowdowns) observed slower warm runs of Q14 and Q18 on two sets of cores. This time we first used the **same 0.96 installation on both sides**. We then repeated 0.95 → 0.96 while changing one worker limit at a time. Each comparison used the same four cores and four .NET and DuckDB threads, in A1, B1, B2, A2 order with seven cold/warm pairs per invocation. The last comparison used 0.96 → 0.97 on four other cores in B1, A1, A2, B2 order with five pairs per invocation.

Worker limits are execution workers and Parquet readers respectively. Scan and join milliseconds sum the exclusive times for operators with those name prefixes in separate profiles. Each profile column shows the median of two observations per wheel. Profile times cannot be subtracted from a timed action to infer where its remaining time went.

| Wheels | Execution / Parquet | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Scan ms | Join ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.96 → 0.96 | 4 / 4 | 14 | 75.61 → 70.19 | -7.2% | -5.5% | -7.9% | 199.37 → 200.41 | 29.39 → 29.21 | 6.10 → 6.10 |
| 0.96 → 0.96 | 4 / 4 | 18 | 86.01 → 78.26 | -9.0% | -1.4% | -11.4% | 242.95 → 245.88 | 61.33 → 50.59 | 16.98 → 14.27 |
| 0.95 → 0.96 | 4 / 4 | 14 | 74.79 → 73.76 | -1.4% | -3.1% | +2.8% | 202.15 → 202.16 | 43.97 → 29.16 | 9.48 → 6.18 |
| 0.95 → 0.96 | 4 / 4 | 18 | 84.06 → 80.89 | -3.8% | +12.3% | -6.0% | 240.96 → 252.36 | 60.38 → 47.63 | 16.47 → 14.30 |
| 0.95 → 0.96 | 4 / 1 | 14 | 72.80 → 71.40 | -1.9% | +2.4% | -6.1% | 199.48 → 195.86 | 29.13 → 31.32 | 6.04 → 7.71 |
| 0.95 → 0.96 | 4 / 1 | 18 | 99.02 → 99.47 | +0.4% | +0.3% | +1.1% | 243.61 → 242.16 | 63.96 → 66.97 | 14.72 → 14.87 |
| 0.95 → 0.96 | 1 / 4 | 14 | 73.58 → 75.80 | +3.0% | +0.9% | +11.9% | 201.55 → 201.06 | 37.27 → 29.36 | 8.24 → 6.13 |
| 0.95 → 0.96 | 1 / 4 | 18 | 90.63 → 68.91 | -24.0% | -28.7% | -17.6% | 238.55 → 239.35 | 46.94 → 46.82 | 14.43 → 14.91 |
| 0.96 → 0.97 | 4 / 4 | 14 | 64.85 → 64.98 | +0.2% | +5.1% | +4.6% | 218.55 → 223.92 | 36.78 → 33.98 | 9.15 → 8.32 |
| 0.96 → 0.97 | 4 / 4 | 18 | 70.74 → 80.27 | +13.5% | +21.0% | -12.5% | 282.37 → 276.58 | 55.17 → 61.71 | 15.43 → 15.12 |
| 0.96 → 0.97 | 4 / 4 | 21 | 145.96 → 170.36 | +16.7% | +20.8% | +12.8% | 323.14 → 321.10 | 30.90 → 33.69 | 37.36 → 36.12 |

The same installation showed a 7.2% warm difference on Q14 and 9.0% on Q18. This demonstrates variation in this run. It does not define a universal noise threshold. At four execution workers and four readers, the 0.95 → 0.96 comparisons switched direction between orders for both queries. With one Parquet reader Q18 took about 99 ms on both wheels. With one execution worker and four readers, its warm median fell 24.0% while Q14 rose 3.0%. The separate profiles do not establish a cause for those changes.

For 0.96 → 0.97 at 4 / 4 on alternate cores, Q14's pooled warm median was nearly unchanged (+0.2%). Q18 took 13.5% longer, but the pairs had opposite signs. Q21 took 16.7% longer with both orders slower, compared with +0.6% pooled in the full parallel run. Keep Q18 and Q21 under observation in memory-only mode. These results provide no basis for changing the parallel defaults or claiming a general speedup without spill.

### Checking activity on sibling logical CPUs

The host is shared. After the eight bounded repeats we observed other CPU-intensive processes on logical CPUs 56 and 60, which share physical cores with CPUs 24 and 28. We did not record their activity during the earlier comparisons, so we cannot assign those timing changes to contention.

A three-second sample identified different cores with low activity at that moment. We repeated Q4, Q5 and Q13 on logical CPU 18 with the bounded settings. We also repeated Q14, Q18 and Q21 on 16, 18, 19 and 20 with the parallel settings. Both comparisons used A1, B1, B2, A2 with five cold/warm pairs per invocation. For each invocation we measured busy time on each sibling from the change in the first eight CPU counters in `/proc/stat`, excluding idle and I/O wait from busy time. The last two columns give the highest sibling percentage seen in either invocation for each wheel. These are averages over an invocation, not instantaneous peaks.

| Mode | Q | Warm A → B | Change | Pair 1 | Pair 2 | Cold A → B | Sibling A | Sibling B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| bounded | 4 | 196.74 → 170.00 | -13.6% | +33.9% | -27.3% | 375.50 → 342.35 | 47.2% | 79.0% |
| bounded | 5 | 111.53 → 110.91 | -0.6% | +4.4% | -28.3% | 292.92 → 281.85 | 47.2% | 79.0% |
| bounded | 13 | 238.70 → 269.92 | +13.1% | +1.2% | +3.2% | 382.68 → 449.55 | 47.2% | 79.0% |
| parallel | 14 | 58.80 → 51.51 | -12.4% | -22.9% | -2.3% | 214.42 → 209.95 | 73.8% | 53.9% |
| parallel | 18 | 68.25 → 74.97 | +9.9% | +1.3% | +5.4% | 260.05 → 256.54 | 73.8% | 53.9% |
| parallel | 21 | 158.04 → 159.17 | +0.7% | +0.2% | +1.3% | 312.82 → 325.36 | 73.8% | 53.9% |

Sibling activity reached 79.0% for one bounded invocation and 73.8% for one parallel invocation. The extra samples still cover a shared machine. Q4 and Q5 changed direction between orders. Q13 was slower in both orders again. The four-core check showed a Q14 improvement, a 9.9% increase for Q18 and a much smaller Q21 difference (+0.7%) than on cores 28–31. Q18 was slower in every pooled 0.96 → 0.97 comparison without spill, even though the new reader was inactive. Investigate Q13, Q17 and Q18 on a host with idle sibling threads before changing parallel settings. Keep the spill savings and the memory-only observations separate.

## Per-query timings

All times are milliseconds. A B/A ratio above one means 0.97 took longer. Pair percentages compare warm medians within each order.

### Bounded results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 272.48 → 271.25 | -1.23 | 0.995 | -9.8% | -0.0% | 271.97 → 270.71 | 439.52 → 440.61 | +1.10 | 1.002 |
| 2 | 100.19 → 76.25 | -23.95 | 0.761 | -13.9% | -16.1% | 99.56 → 75.66 | 299.33 → 243.99 | -55.34 | 0.815 |
| 3 | 115.20 → 98.27 | -16.93 | 0.853 | -26.9% | +6.0% | 114.63 → 97.84 | 291.66 → 277.33 | -14.33 | 0.951 |
| 4 | 166.57 → 228.26 | +61.69 | 1.370 | +16.1% | +42.4% | 166.21 → 227.76 | 336.12 → 440.65 | +104.52 | 1.311 |
| 5 | 103.46 → 136.39 | +32.92 | 1.318 | +0.6% | +62.0% | 103.04 → 135.93 | 281.98 → 353.55 | +71.58 | 1.254 |
| 6 | 35.75 → 52.20 | +16.45 | 1.460 | +19.5% | +48.5% | 35.35 → 51.76 | 185.53 → 225.63 | +40.11 | 1.216 |
| 7 | 91.95 → 128.39 | +36.44 | 1.396 | +20.8% | +39.6% | 91.47 → 127.83 | 279.91 → 375.58 | +95.68 | 1.342 |
| 8 | 99.23 → 129.51 | +30.27 | 1.305 | +41.6% | +15.9% | 98.83 → 128.97 | 292.48 → 384.52 | +92.04 | 1.315 |
| 9 | 433.97 → 372.51 | -61.46 | 0.858 | -23.5% | -2.3% | 433.32 → 371.82 | 596.73 → 561.04 | -35.69 | 0.940 |
| 10 | 246.44 → 247.41 | +0.97 | 1.004 | +0.7% | +0.6% | 245.92 → 246.87 | 429.12 → 416.73 | -12.38 | 0.971 |
| 11 | 41.85 → 42.00 | +0.15 | 1.004 | +1.1% | +8.0% | 38.64 → 38.72 | 210.15 → 205.42 | -4.73 | 0.978 |
| 12 | 73.13 → 61.01 | -12.12 | 0.834 | -19.1% | -6.0% | 72.75 → 60.61 | 259.73 → 224.52 | -35.21 | 0.864 |
| 13 | 244.64 → 256.17 | +11.53 | 1.047 | +24.0% | +5.6% | 244.20 → 255.73 | 386.02 → 436.01 | +49.99 | 1.130 |
| 14 | 84.70 → 101.81 | +17.11 | 1.202 | +42.1% | -0.7% | 84.28 → 101.35 | 241.52 → 286.39 | +44.87 | 1.186 |
| 15 | 53.80 → 51.55 | -2.25 | 0.958 | -9.5% | +18.8% | 53.29 → 51.09 | 231.70 → 226.83 | -4.87 | 0.979 |
| 16 | 122.64 → 114.60 | -8.04 | 0.934 | -5.0% | -17.4% | 120.63 → 112.54 | 276.64 → 271.18 | -5.46 | 0.980 |
| 17 | 187.18 → 164.75 | -22.43 | 0.880 | -18.3% | -9.7% | 186.76 → 164.31 | 357.87 → 327.55 | -30.32 | 0.915 |
| 18 | 294.95 → 295.61 | +0.66 | 1.002 | +0.5% | -0.5% | 294.35 → 295.04 | 497.73 → 526.67 | +28.94 | 1.058 |
| 19 | 84.72 → 84.50 | -0.21 | 0.997 | -0.9% | -1.5% | 84.31 → 84.09 | 272.56 → 254.97 | -17.58 | 0.935 |
| 20 | 456.12 → 446.10 | -10.02 | 0.978 | +4.8% | -18.1% | 455.74 → 445.72 | 744.53 → 634.62 | -109.90 | 0.852 |
| 21 | 551.23 → 347.25 | -203.97 | 0.630 | -26.6% | -43.8% | 550.82 → 346.82 | 728.85 → 552.15 | -176.71 | 0.758 |
| 22 | 168.97 → 142.61 | -26.36 | 0.844 | -3.9% | -25.4% | 168.50 → 142.21 | 343.62 → 328.47 | -15.15 | 0.956 |

### Parallel results

| Q | Warm A → B | Δ ms | B/A | Pair 1 | Pair 2 | First pull A → B | Cold A → B | Δ ms | B/A |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 76.86 → 90.11 | +13.25 | 1.172 | +6.6% | +17.8% | 76.50 → 89.76 | 238.79 → 258.74 | +19.94 | 1.084 |
| 2 | 30.05 → 34.65 | +4.60 | 1.153 | +2.6% | +15.3% | 29.63 → 34.27 | 199.95 → 208.54 | +8.59 | 1.043 |
| 3 | 50.67 → 99.92 | +49.26 | 1.972 | +71.5% | +142.1% | 50.38 → 99.63 | 250.20 → 262.61 | +12.41 | 1.050 |
| 4 | 26.63 → 27.06 | +0.43 | 1.016 | -13.3% | +6.2% | 26.46 → 26.89 | 191.95 → 188.24 | -3.71 | 0.981 |
| 5 | 64.36 → 67.02 | +2.66 | 1.041 | -1.9% | -5.2% | 64.15 → 66.82 | 247.18 → 238.52 | -8.66 | 0.965 |
| 6 | 39.27 → 34.42 | -4.85 | 0.877 | -25.2% | +18.5% | 39.09 → 34.25 | 197.94 → 181.98 | -15.95 | 0.919 |
| 7 | 51.96 → 52.40 | +0.44 | 1.008 | +13.5% | -8.3% | 51.72 → 52.18 | 239.61 → 240.47 | +0.85 | 1.004 |
| 8 | 70.82 → 76.91 | +6.09 | 1.086 | +23.3% | +0.2% | 70.63 → 76.73 | 248.08 → 257.14 | +9.06 | 1.037 |
| 9 | 240.62 → 150.32 | -90.30 | 0.625 | -58.6% | -44.6% | 239.94 → 149.56 | 289.08 → 298.23 | +9.15 | 1.032 |
| 10 | 279.83 → 163.32 | -116.51 | 0.584 | -43.5% | -9.1% | 279.49 → 162.93 | 285.04 → 281.71 | -3.33 | 0.988 |
| 11 | 36.77 → 41.01 | +4.25 | 1.115 | +10.3% | +2.8% | 32.92 → 36.45 | 216.70 → 209.25 | -7.45 | 0.966 |
| 12 | 65.26 → 56.42 | -8.84 | 0.865 | -12.7% | -15.9% | 65.06 → 56.23 | 230.69 → 236.26 | +5.57 | 1.024 |
| 13 | 72.89 → 89.42 | +16.53 | 1.227 | +40.8% | +1.4% | 72.68 → 89.22 | 213.76 → 218.14 | +4.38 | 1.020 |
| 14 | 64.15 → 52.41 | -11.74 | 0.817 | -19.9% | +0.1% | 63.95 → 52.22 | 214.58 → 212.09 | -2.49 | 0.988 |
| 15 | 43.25 → 35.84 | -7.41 | 0.829 | -27.4% | -10.2% | 43.06 → 35.64 | 225.47 → 211.61 | -13.86 | 0.939 |
| 16 | 46.94 → 39.51 | -7.42 | 0.842 | -14.5% | -9.0% | 45.01 → 37.68 | 211.80 → 200.60 | -11.20 | 0.947 |
| 17 | 94.75 → 125.69 | +30.94 | 1.327 | +30.2% | +21.4% | 94.58 → 125.49 | 288.64 → 279.94 | -8.71 | 0.970 |
| 18 | 81.96 → 90.13 | +8.17 | 1.100 | +10.9% | +11.2% | 81.61 → 89.86 | 263.59 → 257.70 | -5.89 | 0.978 |
| 19 | 86.64 → 75.39 | -11.25 | 0.870 | -22.2% | -10.2% | 86.45 → 75.19 | 248.75 → 253.86 | +5.12 | 1.021 |
| 20 | 77.03 → 80.31 | +3.28 | 1.043 | +4.0% | +6.3% | 76.85 → 80.10 | 264.05 → 279.47 | +15.42 | 1.058 |
| 21 | 158.32 → 159.21 | +0.89 | 1.006 | -3.4% | -0.2% | 158.10 → 158.95 | 306.17 → 305.62 | -0.55 | 0.998 |
| 22 | 57.52 → 44.63 | -12.88 | 0.776 | -38.3% | +2.6% | 57.29 → 44.42 | 219.12 → 207.38 | -11.74 | 0.946 |

## Resource supervision

The [resource supervisor](../../scripts/ci/watch_resources.py) covered the benchmark driver, .NET workers and DuckDB. Sampling can miss brief peaks. Summed RSS can include shared pages more than once. The first three rows are the focused tests by scale factor and core count.

Across the 56 benchmark reports we verified 312 query results and recorded 1,976 cold and warm actions. At each scale factor every input file digest matched that of the corresponding baseline file. The benchmark supervisor used floors of 16 GiB of available RAM and 20 GiB of free disk.

| Condition | Peak sampled tree MiB | Minimum available RAM GiB | Minimum free disk GiB |
| --- | ---: | ---: | ---: |
| 0.1 / 1 | 569.4 | 99.9 | 452.8 |
| 0.1 / 4 | 574.9 | 101.5 | 452.5 |
| 0.25 / 1 | 644.4 | 99.8 | 450.7 |
| Same wheel | 575.7 | 102.0 | 454.1 |
| 0.95 → 0.96, 4 / 4 | 575.0 | 102.2 | 454.1 |
| 0.95 → 0.96, 4 / 1 | 573.9 | 101.9 | 454.1 |
| 0.95 → 0.96, 1 / 4 | 574.8 | 101.8 | 454.1 |
| 0.96 → 0.97, 4 / 4 | 573.5 | 100.5 | 451.6 |
| Eight bounded repeats | 569.8 | 100.1 | 450.6 |
| Four parallel repeats | 574.9 | 98.6 | 450.5 |
| Bounded, core 18 | 569.8 | 98.2 | 450.4 |
| Parallel, cores 16, 18–20 | 573.7 | 98.2 | 449.8 |
| bounded | 589.8 | 100.2 | 451.9 |
| parallel | 602.2 | 100.7 | 451.7 |

## Verification

The Release solution passed 2,922 native tests. The [native replay cases](../../tests/QEngine.Tests/ClusteredPairSpillTests.cs) compare both integer widths and key positions against the general merge and independent expected counts. They also exercise a late input error, memory pressure, a group larger than the buffer, a width change after writing, early disposal and cancellation with a retained Arrow batch. The [Python tests](../../tests/aggregates/test_clustered_pair_spill.py) cover repeated tuples, nulls, long groups that cross pages, worker recovery after a disk quota error and the optimization switches.

The installed 0.97 wheel passed 2,001 Python tests. Ruff, formatting, mypy and both Spark profile type checks passed.

Classic Spark 3.5.8 with Java 17 passed 42 cases. Classic Spark 4.3.0 with Java 21 passed 46. The [upgrade and rollback rehearsal](../../docs/query-api-audit.md#upgrade-and-rollback-rehearsal) ran 0.96 → 0.97 → 0.96 on Python 3.10.20 and PyArrow 18.0.0. The check correctly rejected the rolled-back host when given the newer wheel. Data tests used generated inputs or local fixtures with loopback-only networking. No production tables were accessed.

## Reproduce the comparisons

Follow the [wheel build instructions](utf8-search.md#reproduce-the-comparisons) with Linux x86-64, .NET 11.0.0, CPython 3.12.3, DuckDB and duckdb-extension-tpch 2.0.0, PyArrow 26.0.1, pandas 3.1.1 and Polars 2.2.0. Install each Release wheel in a separate virtual environment. These development wheels all carry package version 0.88.0. The hashes identify the archives used here. Rebuilding can change an archive hash.

| Build | Engine source | Wheel SHA-256 |
| --- | --- | --- |
| 0.95 | `1c7e62f1ac24f02e00fafd9722db8703616c17b9` | `ec45c2958dcc324615b6c7e00f2294d3eefe2075973f8361410614e693c0797b` |
| 0.96 | `fc381da2781c4b9bcdc0bf7629e1ea3c0467c065` | `7523fe373f5f4215763a3a469161bd41302e9bd5fc77f8e7325d0a48a23c116c` |
| 0.97 | `645e7798d910d01d2de952ee47cf1fe63538bd95` | `b0b12c4c62b8601fc8f5fd6503b91222e46eb4f01d62f916538026afab8b2553` |

The [TPC-H-derived driver](tpch.md) regenerated inputs on every invocation. At SF 0.1 lineitem had 600,572 rows in 19 row groups with SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`.

At SF 0.25 lineitem had 1,499,579 rows in 46 row groups with SHA-256 `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda`.

Results cover one local client on an AMD Ryzen Threadripper 3970X. They do not establish performance on production data, larger scale factors or concurrent workloads.

Set `PRE`, `A` and `B` to absolute Python executable paths in the three environments above. Keep interpreter symlinks intact. Put the .NET runtime on PATH and export `DOTNET_ROOT` if it is installed outside the default search paths. Choose available logical CPUs on separate physical cores. Keep the raw reports private. The script records CPU counters for the two sibling checks. Use `/sys/devices/system/cpu/cpuN/topology/thread_siblings_list` to identify the other logical CPU on a core. For each such CPU, divide the change in busy ticks by the change in total ticks.

```bash
set -eu
out=$(mktemp -d)
echo "$out"
cpus=(24 25 26 27)
other=28,29,30,31
scale=0.1
dotnet_root=$(dirname "$(readlink -f "$(command -v dotnet)")")
supervise_query_run() {
  local name=$1
  shift
  python3 scripts/ci/watch_resources.py --report "$out/guard-$name.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env DOTNET_ROOT="${DOTNET_ROOT:-$dotnet_root}" "$@"
}

record_cpu_ticks() {
  # Per logical CPU, print total and busy ticks without double counting guest time.
  awk '/^cpu[0-9]+ / {total=$2+$3+$4+$5+$6+$7+$8+$9; print $1,total,total-$5-$6}' /proc/stat
}

run_queries() {
  local id=$1 py=$2 affinity=$3 width=$4
  shift 4
  export DOTNET_PROCESSOR_COUNT=$width
  if [[ $id == core-* || $id == other-* ]]; then record_cpu_ticks >"$out/$id.start"; fi
  supervise_query_run "$id" env ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
    taskset -c "$affinity" "$py" -I tools/benchmarks/tpch.py --scale-factor "${scale:-0.1}" \
    --phase-timings --duckdb-threads "$width" "$@" \
    --output "$out/$id.json" >"$out/$id.log"
  if [[ $id == core-* || $id == other-* ]]; then record_cpu_ticks >"$out/$id.end"; fi
}

compare_queries() {
  local name=$1 earlier=$2 later=$3
  shift 3
  local run py pair
  local order=(a1 b1 b2 a2)
  if [[ $name == new || $name == larger || $name == again || $name == extremes ]]; then order=(b1 a1 a2 b2); fi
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

controls=(24,25,26,27 4 --no-spill --queries 14,18 --runs 7)
compare_queries same "$A" "$A" "${controls[@]}" --execution-parallelism 4 --parquet-parallelism 4
for widths in '4 4' '4 1' '1 4'; do
  set -- $widths
  compare_queries "control-$1-$2" "$PRE" "$A" "${controls[@]}" \
    --execution-parallelism "$1" --parquet-parallelism "$2"
done

limits=(--max-memory-bytes 67108864 --max-state-rows 32768)
for width in 1 4; do
  affinity=$(IFS=,; echo "${cpus[*]:0:width}")
  compare_queries "focus$width" "$A" "$B" "$affinity" "$width" \
    --execution-parallelism "$width" --parquet-parallelism "$width" \
    "${limits[@]}" --queries 21,18 --runs 3
done
for mode in bounded parallel; do
  supervise_query_run "$mode" python3 -m tools.benchmarks.run_tpch_matrix \
    --mode "$mode" --cpus "${cpus[@]}" --runs 2 --baseline "$A" \
    --candidate "$B" --output-dir "$out/$mode"
done
compare_queries new "$A" "$B" "$other" 4 --queries 14,18,21 --no-spill \
  --runs 5 --execution-parallelism 4 --parquet-parallelism 4
scale=0.25 compare_queries larger "$A" "$B" "${other%%,*}" 1 --queries 21 \
  --runs 2 --execution-parallelism 1 --parquet-parallelism 1 "${limits[@]}"
compare_queries again "$A" "$B" "${other%%,*}" 1 --queries 4,5,6,7,8,10,11,13 \
  --runs 3 --execution-parallelism 1 --parquet-parallelism 1 "${limits[@]}"
compare_queries extremes "$A" "$B" "$other" 4 --queries 3,9,10,17 --runs 5 \
  --no-spill --execution-parallelism 4 --parquet-parallelism 4
compare_queries core "$A" "$B" 18 1 --queries 4,5,13 --runs 5 \
  --execution-parallelism 1 --parquet-parallelism 1 "${limits[@]}"
compare_queries other "$A" "$B" 16,18,19,20 4 --queries 14,18,21 --no-spill \
  --runs 5 --execution-parallelism 4 --parquet-parallelism 4
```
