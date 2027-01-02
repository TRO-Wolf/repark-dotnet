# Counting replay keys, staging text and routing decimal overflow

The [last study](dense-sums-and-streamed-frames.md) found higher Q21 CPU at profiles 49–72, slower Q17 at warm calls 49–72 and a Q9 reader change that helped individual reads but hurt the complete query. This follow-up measures the combined C# engine from an installed Python wheel on generated TPC-H inputs.

- **Q21** reused integer key counts. Warm calls 49–72 were 6.5% faster. CPU on the thread replaying counted keys fell 22.7% over the corresponding profile interval. Whole-worker CPU varied with run order and observation method.
- **Q17** skipped unnecessary parallel routing after repeated misses. Warm time fell 18.2% and 17.8% on the two spilling inputs with identical run counts and spill bytes. At SF 0.1 the last 24 warm calls improved 2.5% and first-action time rose 4.1%.
- **Q9** wrote larger probe pages directly from input batches. With 24 and 32 partitions, replay CPU fell 35.1% and 27.6%. Warm query time changed by −12.1% and +0.7%. Tracked state rose 1.1 MiB and peak worker RSS rose 9.6 and 34.5 MiB.

Keep the changes for the measured reductions in CPU, allocation and spill-path latency. The SF 0.1 sum of warm medians rose 1.0% bounded and 0.5% serial. The [longer repeats](#longer-repeats) identify remaining risks.

## Paired results

A is `507c696`. Z is `9d92536`. Each row compares A → Z at the indicated scale factor (SF). Fwd runs A Z Z A. Rev runs Z A A Z with explicit query lists reversed. Both columns show Z relative to A. The full sweeps stay in ascending order. Negative changes mean lower values.

Warm and MAD average the within-session median and median absolute deviation over four sessions per wheel. Cold averages the first SQL action in fresh query sessions, excluding setup. CPU and allocation average separate worker profiles after the timed calls. Times are ms and allocation is MiB per action. We use unrounded samples to compute changes.

| Build and SF | Query | Fwd | Rev | Warm | Change | MAD | Cold | CPU | Alloc |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Z 0.1 | Q21 | -0.9% | -6.6% | 128.14 → 123.44 | -3.7% | 17.90 → 16.71 | 331.6 → 321.7 | 190.6 → 186.4 | 20.68 → 18.77 |
| Z 0.1 | Q17 | -13.4% | -0.0% | 73.88 → 68.73 | -7.0% | 12.16 → 8.26 | 213.0 → 221.8 | 96.8 → 99.3 | 2.38 → 2.38 |
| Z 0.25 | Q17 | -15.7% | -20.7% | 466.74 → 381.74 | -18.2% | 70.95 → 29.42 | 498.0 → 453.8 | 1157.9 → 941.1 | 40.59 → 40.24 |
| Z 0.50 | Q17 | -10.5% | -24.3% | 1092.13 → 897.70 | -17.8% | 219.67 → 177.23 | 1051.5 → 879.1 | 1207.1 → 1158.8 | 86.09 → 85.40 |
| Z 0.50 | Q9 | -19.1% | -3.9% | 1028.56 → 904.55 | -12.1% | 103.82 → 154.43 | 1157.3 → 1167.7 | 1295.7 → 1215.2 | 111.88 → 69.96 |
| Z 0.55 | Q9 | +4.9% | -3.3% | 962.30 → 968.76 | +0.7% | 64.50 → 67.96 | 1153.1 → 1104.0 | 1348.9 → 1299.0 | 127.06 → 77.45 |

Both schema and first pull are cumulative from the start of the first query action. Python measures warm conversion. Join chain and scan pipeline are operator self times. JIT compilation, worker CPU and GC pauses can overlap with these elapsed times.

| Build and SF | Query | Schema | First pull | Python | Join chain | Scan pipeline | JIT | GC pause |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Z 0.1 | Q21 | 87.9 → 81.8 | 330.7 → 320.7 | 0.10 → 0.10 | 28.1 → 26.9 | 27.9 → 33.3 | 62.2 → 47.8 | 7.5 → 7.5 |
| Z 0.1 | Q17 | 111.9 → 117.3 | 211.5 → 220.5 | 0.07 → 0.08 | 8.9 → 17.0 | 31.8 → 23.9 | 0.0 → 0.4 | 9.3 → 9.7 |
| Z 0.25 | Q17 | 120.0 → 116.0 | 496.6 → 452.5 | 0.08 → 0.08 | 100.4 → 102.9 | 517.5 → 420.5 | 208.0 → 216.1 | 24.7 → 22.5 |
| Z 0.50 | Q17 | 112.7 → 115.6 | 1050.3 → 877.9 | 0.08 → 0.07 | 38.0 → 38.3 | 550.6 → 486.2 | 292.1 → 315.5 | 31.2 → 28.5 |
| Z 0.50 | Q9 | 127.1 → 129.4 | 1155.9 → 1166.4 | 0.47 → 0.45 | 482.3 → 444.6 | 193.8 → 140.1 | 336.4 → 253.7 | 101.3 → 55.2 |
| Z 0.55 | Q9 | 106.0 → 110.1 | 1151.9 → 1102.6 | 0.43 → 0.51 | 517.0 → 473.3 | 153.5 → 129.6 | 336.7 → 322.3 | 106.3 → 57.0 |

Maxima over profiles follow. State is tracked operator memory. RSS is the worker high-water mark. Both are in MiB. Spill is logical bytes in RAM. Parallel rows count the inputs actually routed through parallel aggregation.

| Build and SF | Query | State | RSS | Runs | Peak spill | Written | Overflow rows | Parallel rows |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Z 0.1 | Q21 | 3.07 → 3.07 | 264.8 → 246.5 | 52 → 52 | 3721504 → 3721504 | 10029544 → 10029544 | 0 → 0 | 0 → 0 |
| Z 0.1 | Q17 | 0.88 → 0.88 | 261.9 → 258.8 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| Z 0.25 | Q17 | 4.87 → 4.87 | 265.4 → 269.0 | 37 → 37 | 3700680 → 3700680 | 9879792 → 9879792 | 1373564 → 1373564 | 1499136 → 16384 |
| Z 0.50 | Q17 | 4.89 → 4.89 | 266.5 → 259.0 | 115 → 115 | 8170488 → 8170488 | 34026272 → 34026272 | 2873285 → 2873285 | 2999671 → 16384 |
| Z 0.50 | Q9 | 6.99 → 8.10 | 328.8 → 338.4 | 48 → 48 | 26175976 → 25770448 | 26175976 → 25770448 | 0 → 0 | 0 → 0 |
| Z 0.55 | Q9 | 7.52 → 8.63 | 340.8 → 375.4 | 64 → 64 | 28931224 → 28338016 | 28931224 → 28338016 | 0 → 0 | 0 → 0 |

## What changed

### Q21 counted partitions

The [inner join](../../src/RePark/Operators/Joins/JoinSpill.cs) previously created a dictionary for every partition with one integer key and no payload or uniqueness proof. In the SF 0.1 profile, eight such partitions carried 72,884 build rows. The separate compact path handled 162,314 rows in 16 partitions.

B (`303ef3f`) reuses one count dictionary within a sequential replay. The new partition must independently pass the original admission checks and the previous capacity must be between one and two slots per row. The operator charges the new partition, clears the table and counts from scratch. On a mismatch it releases the previous reservation. The [replay tests](../../tests/RePark.Tests/BufferedInnerJoinTests.cs) check multiplicity, skew that forces block replay, cancellation and outputs kept after the cursor is closed.

B allocated 1.88 MiB less per profile in the 72-call comparison and improved warm time in both orders. Its separate 96-profile run used 3.2% more CPU at 49–72. A smaller allocation alone does not settle the CPU question.

### Q17 worker age and spill

F adds the [per-method optimization hint](../../src/RePark/Operators/Aggregates/DenseDecimalGroups.cs) from `f11a5b2` to A. It applies to the inner loop of the direct decimal reducer. A single SF 0.1 action visits 600,572 rows. The change leaves the process tiering policy and the direct table admission rule intact. F improved the isolated warm median by 15.5%. Its first ten warm calls were 7.8% slower and profiles after 96 timed calls used more CPU.

D applies the [overflow routing change](../../src/RePark/Operators/Aggregates/ParallelAggregate.cs) from `6cb25a4` to A. When at least three quarters of a window miss, the next eligible non-null Decimal128 sum and count window updates the same shards in input order. This avoids building lists and scheduling workers primarily to discover misses. The ordinary route remains available for nulls and returns after a window with fewer misses when admission has not expanded. The [differential tests](../../tests/RePark.Tests/PartialAggregationTests.cs) cover late hits, a widened intermediate sum, cancellation of opposite signs, both key widths and both metric orders.

At SF 0.25 and 0.50 only 16,384 rows needed parallel routing on D. Both inputs still use four execution lanes and four Parquet readers. All 1,373,564 and 2,873,285 overflow rows reach ordered reduction. Neither the number nor total bytes of the runs changed. The saving comes before the spill reducer.

### Q9 probe pages

The SF 0.50 probe carries eight fixed-width columns and one UTF-8 column. Previously it combined up to 4,096 rows, then split the combined batch as many as 24 ways. At SF 0.55 it used 32 partitions.

- **C was dropped.** It staged short text across batches after packing, with up to 4 MiB for staging. It reduced allocation at both scales but raised peak tracked state by 2.93 and 3.53 MiB. At SF 0.50 warm time rose 10.1% across orders.
- **E staged directly.** For large date lookups it copied from each input into bounded per-partition pages instead of building the combined batch. At 24 and 32 partitions it reduced warm time by 9.8% and 15.0% and worker allocation by 41.66 and 49.61 MiB. Peak tracked state increased by about 1.1 MiB at both scales. At 24 partitions the worker profiles still used more CPU.
- **Z retains direct staging for the 24- and 32-partition date layouts.** The [packing code](../../src/RePark/Operators/Joins/JoinProbePacking.cs) checks all sliced offsets before staging a batch. At the first value over 32 UTF-8 bytes the driver flushes previous pages, releases their storage and returns the whole batch to ordinary packing. E had sent that first oversized batch straight to general partitioning before resuming packing. Z also tests a full buffer turnover, nulls, empty strings, 32-byte values and a late 33-byte value.

The [direct buffers](../../src/RePark/Operators/Joins/JoinPartitionBuffers.cs) have at most 2 MiB, one sixteenth of available memory and the state-row limit across all partitions. The original [packing limit](../../docs/join-planning.md#packing-small-probe-batches) applies when packing is needed. No reader or public setting changed. The probe packing counter for these two Q9 runs dropped from 160,635 and 176,081 rows to zero because direct staging bypassed concatenation.

## Individual trials

All trials use A as the control. B, D and F isolate one change each. C and E are temporary variants. Compare within each row because timing windows, placement and competing work differ.

| Build and SF | Query | Fwd | Rev | Warm | Change | MAD | Cold | CPU | Alloc |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| B 0.1 | Q21 | -13.4% | -1.8% | 149.20 → 136.65 | -8.4% | 20.68 → 22.82 | 426.2 → 362.5 | 187.0 → 172.8 | 20.63 → 18.75 |
| F 0.1 | Q17 | -14.4% | -16.6% | 71.43 → 60.35 | -15.5% | 17.19 → 5.50 | 204.5 → 202.7 | 101.3 → 119.1 | 2.38 → 2.38 |
| D 0.25 | Q17 | -36.5% | -24.7% | 588.48 → 400.65 | -31.9% | 61.72 → 18.08 | 595.1 → 457.9 | 1158.7 → 796.4 | 40.68 → 40.21 |
| D 0.50 | Q17 | -21.2% | -5.3% | 1169.34 → 1012.88 | -13.4% | 171.88 → 195.76 | 1083.8 → 836.1 | 1298.3 → 1231.4 | 86.24 → 85.38 |
| C 0.50 | Q9 | +12.0% | +8.6% | 1011.46 → 1113.82 | +10.1% | 60.78 → 91.96 | 1221.6 → 1234.7 | 1331.5 → 1505.5 | 111.99 → 89.34 |
| C 0.55 | Q9 | -1.8% | -24.1% | 1246.05 → 1070.64 | -14.1% | 107.62 → 92.40 | 1389.2 → 1582.4 | 1504.5 → 1420.6 | 127.12 → 98.63 |
| E 0.50 | Q9 | -6.5% | -13.2% | 944.07 → 851.56 | -9.8% | 105.88 → 111.97 | 1037.0 → 919.7 | 1135.5 → 1200.4 | 111.79 → 70.13 |
| E 0.55 | Q9 | -17.5% | -12.3% | 992.98 → 843.73 | -15.0% | 79.31 → 73.33 | 1141.9 → 992.4 | 1250.3 → 1176.4 | 127.18 → 77.57 |

| Build and SF | Query | State | RSS | Runs | Peak spill | Written | Overflow rows | Parallel rows |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| B 0.1 | Q21 | 3.07 → 3.07 | 248.9 → 250.2 | 52 → 52 | 3721504 → 3721504 | 10029544 → 10029544 | 0 → 0 | 0 → 0 |
| F 0.1 | Q17 | 0.88 → 0.88 | 264.8 → 262.5 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| D 0.25 | Q17 | 4.87 → 4.87 | 258.0 → 240.4 | 37 → 37 | 3700680 → 3700680 | 9879792 → 9879792 | 1373564 → 1373564 | 1499136 → 16384 |
| D 0.50 | Q17 | 4.89 → 4.89 | 262.5 → 255.2 | 115 → 115 | 8170488 → 8170488 | 34026272 → 34026272 | 2873285 → 2873285 | 2999671 → 16384 |
| C 0.50 | Q9 | 6.99 → 9.92 | 328.1 → 355.1 | 48 → 48 | 26175976 → 25722680 | 26175976 → 25722680 | 0 → 0 | 0 → 0 |
| C 0.55 | Q9 | 7.52 → 11.05 | 350.2 → 360.7 | 64 → 64 | 28931224 → 28255160 | 28931224 → 28255160 | 0 → 0 | 0 → 0 |
| E 0.50 | Q9 | 6.99 → 8.10 | 351.2 → 360.8 | 48 → 48 | 26175976 → 25770448 | 26175976 → 25770448 | 0 → 0 | 0 → 0 |
| E 0.55 | Q9 | 7.52 → 8.63 | 369.2 → 377.2 | 64 → 64 | 28931224 → 28338016 | 28931224 → 28338016 | 0 → 0 | 0 → 0 |

## Worker lifetime

These intervals count unprofiled warm calls after one first action. Each cell averages per-session medians in that interval.

| Build | Query | 1–10 | 11–32 | 33–48 | 49–72 | 73–96 |
|---|---|---:|---:|---:|---:|---:|
| F | Q17 | 48.65 → 52.43 (+7.8%) | 56.23 → 53.98 (-4.0%) | 91.36 → 66.30 (-27.4%) | 88.16 → 63.49 (-28.0%) | 62.11 → 61.09 (-1.6%) |
| Z | Q21 | 125.37 → 129.19 (+3.0%) | 151.06 → 144.89 (-4.1%) | 145.35 → 140.26 (-3.5%) | 118.82 → 111.14 (-6.5%) | 104.25 → 101.35 (-2.8%) |
| Z | Q17 | 52.84 → 53.58 (+1.4%) | 57.65 → 55.19 (-4.3%) | 78.06 → 71.90 (-7.9%) | 81.72 → 73.56 (-10.0%) | 73.13 → 71.30 (-2.5%) |

On Z, Q17 calls 49–72 improved 10.0% and 73–96 improved 2.5%. Across all 96 timed calls the warm median fell 7.0%, with essentially no change in the reverse order. The first action rose from 213.0 to 221.8 ms. Q21 improved from 118.82 to 111.14 ms over calls 49–72. Both queries had a slower first ten calls on average.

Across Q21 profiles 49–72, process CPU rose 17.6% in the first series and fell 2.5% when we reversed the order. Compiler time rose from 35.6 to 53.0 ms in the first and went from 43.8 to 43.3 ms in the reverse. The whole-worker CPU effect remains unresolved. Q17 worker CPU fell from 143.0 to 130.6 ms over the full series. At profiles 73–96 the join chain still rose from 21.1 to 33.5 ms as the scan fell from 49.1 to 27.2 ms.

The next runs used two workers per build per query. Each ran one cold and one warm action followed by 96 consecutive profiles. The intervals count profiles starting at one. They measure a different compilation and GC history from the timed calls. The CPU, compiler, GC and operator columns have different scopes and cannot be summed.

| Build | Query | Profiles | CPU | Join chain | Scan pipeline | JIT | GC pause | Reader wait | Decoder | Alloc |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| B | Q21 | 1–10 | 275.0 → 217.7 | 63.6 → 50.9 | 57.9 → 44.9 | 40.3 → 19.5 | 20.5 → 20.1 | 37.2 → 24.3 | 81.0 → 62.8 | 20.69 → 18.88 |
| B | Q21 | 11–32 | 283.9 → 263.7 | 67.5 → 63.5 | 48.3 → 42.3 | 59.8 → 48.1 | 17.8 → 14.7 | 22.9 → 18.4 | 60.9 → 54.9 | 20.65 → 18.76 |
| B | Q21 | 33–48 | 248.3 → 283.9 | 47.6 → 62.6 | 46.5 → 47.6 | 50.4 → 62.1 | 14.3 → 12.6 | 20.8 → 20.7 | 51.5 → 51.8 | 20.65 → 18.77 |
| B | Q21 | 49–72 | 253.3 → 261.3 | 44.4 → 49.8 | 42.8 → 42.3 | 58.0 → 58.1 | 9.5 → 9.7 | 19.3 → 18.7 | 45.7 → 45.3 | 20.65 → 18.78 |
| B | Q21 | 73–96 | 220.6 → 235.7 | 34.6 → 32.5 | 36.5 → 38.7 | 50.1 → 66.1 | 8.3 → 8.3 | 17.8 → 19.8 | 42.2 → 42.1 | 20.65 → 18.76 |
| B | Q21 | 1–96 | 253.6 → 254.7 | 49.8 → 50.9 | 44.7 → 42.5 | 53.3 → 54.5 | 13.1 → 12.1 | 21.8 → 19.8 | 53.0 → 49.6 | 20.65 → 18.78 |
| Z | Q21 | 1–10 | 208.2 → 213.9 | 43.3 → 50.6 | 41.6 → 41.2 | 24.6 → 19.6 | 18.9 → 20.5 | 21.6 → 21.8 | 58.1 → 60.7 | 20.75 → 18.82 |
| Z | Q21 | 11–32 | 261.9 → 257.0 | 65.8 → 60.9 | 41.2 → 40.2 | 48.9 → 45.5 | 16.6 → 21.0 | 16.7 → 17.6 | 55.1 → 66.8 | 20.62 → 18.70 |
| Z | Q21 | 33–48 | 255.8 → 258.2 | 58.1 → 56.5 | 42.1 → 48.4 | 56.0 → 47.9 | 13.8 → 15.9 | 18.6 → 22.4 | 46.8 → 52.9 | 20.63 → 18.79 |
| Z | Q21 | 49–72 | 205.9 → 242.1 | 36.6 → 42.9 | 33.4 → 42.2 | 35.6 → 53.0 | 11.4 → 8.7 | 16.2 → 20.4 | 48.2 → 43.7 | 20.64 → 18.76 |
| Z | Q21 | 73–96 | 222.9 → 239.4 | 30.5 → 35.1 | 40.3 → 51.7 | 64.7 → 63.8 | 8.1 → 8.9 | 22.4 → 28.4 | 39.4 → 42.3 | 20.64 → 18.76 |
| Z | Q21 | 1–96 | 231.5 → 244.6 | 46.0 → 48.1 | 39.2 → 45.0 | 48.2 → 49.6 | 13.0 → 14.0 | 18.8 → 22.2 | 48.4 → 52.0 | 20.65 → 18.76 |
| Z | Q17 | 1–10 | 99.8 → 101.5 | 18.6 → 15.8 | 28.0 → 29.7 | 0.2 → 0.2 | 11.9 → 11.7 | 20.4 → 22.5 | 53.4 → 54.9 | 2.39 → 2.40 |
| Z | Q17 | 11–32 | 121.2 → 124.3 | 24.4 → 24.7 | 28.1 → 27.0 | 18.9 → 21.2 | 12.1 → 12.3 | 19.8 → 19.2 | 52.1 → 53.7 | 2.39 → 2.39 |
| Z | Q17 | 33–48 | 149.5 → 122.4 | 32.5 → 28.8 | 31.3 → 22.8 | 30.9 → 18.9 | 12.7 → 11.3 | 16.9 → 15.9 | 55.4 → 51.6 | 2.39 → 2.39 |
| Z | Q17 | 49–72 | 163.0 → 140.0 | 34.2 → 36.1 | 44.4 → 24.8 | 23.7 → 23.5 | 14.6 → 12.7 | 14.7 → 17.0 | 59.9 → 54.6 | 2.39 → 2.39 |
| Z | Q17 | 73–96 | 156.8 → 144.5 | 21.1 → 33.5 | 49.1 → 27.2 | 36.7 → 30.6 | 13.6 → 12.6 | 19.9 → 19.6 | 56.0 → 54.0 | 2.39 → 2.39 |
| Z | Q17 | 1–96 | 143.0 → 130.6 | 26.8 → 29.5 | 38.0 → 26.1 | 24.6 → 21.5 | 13.2 → 12.3 | 18.1 → 18.5 | 55.7 → 53.8 | 2.39 → 2.39 |

The reverse-order Q21 series used Z A A Z on the same cores.

| Build | Query | Profiles | CPU | Join chain | Scan pipeline | JIT | GC pause | Reader wait | Decoder | Alloc |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Z | Q21 | 1–10 | 192.1 → 206.1 | 49.6 → 51.0 | 36.0 → 50.4 | 10.9 → 20.4 | 17.2 → 19.4 | 18.3 → 30.9 | 54.4 → 56.0 | 20.69 → 18.77 |
| Z | Q21 | 11–32 | 244.4 → 252.0 | 53.5 → 63.5 | 39.1 → 38.3 | 48.7 → 40.5 | 17.2 → 19.7 | 19.7 → 16.2 | 56.7 → 63.4 | 20.62 → 18.72 |
| Z | Q21 | 33–48 | 236.9 → 253.4 | 47.6 → 53.7 | 41.3 → 44.2 | 45.5 → 53.1 | 9.0 → 12.4 | 18.1 → 20.9 | 41.8 → 49.7 | 20.71 → 18.79 |
| Z | Q21 | 49–72 | 227.3 → 221.7 | 39.7 → 39.4 | 36.9 → 33.8 | 43.8 → 43.3 | 7.9 → 7.8 | 15.1 → 13.3 | 42.6 → 41.4 | 20.65 → 18.78 |
| Z | Q21 | 73–96 | 218.9 → 204.8 | 32.2 → 30.0 | 41.2 → 36.0 | 55.9 → 52.8 | 7.8 → 7.1 | 22.8 → 20.3 | 40.3 → 38.1 | 20.66 → 18.77 |
| Z | Q21 | 1–96 | 227.1 → 228.1 | 43.3 → 46.2 | 39.1 → 38.9 | 44.8 → 44.3 | 11.2 → 12.3 | 18.9 → 18.8 | 46.3 → 48.5 | 20.66 → 18.76 |

### CPU around timed Q21 calls

In a separate A Z Z A comparison each leg ran three new workers in the order shown. Each executed one first query and 96 warm queries. We averaged the process CPU deltas and elapsed times over each interval, excluding the first query. The CPU counter has 10 ms resolution. Elapsed time includes the first-pull observer, shown separately. The final mode also requests per-action runtime deltas. The kernel did not expose runnable wait. Its contribution is unknown.

| Mode | Calls | CPU | Change | Elapsed | Change | Observer | JIT | GC pause |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| fresh | 49–72 | 222.3 → 211.7 | -4.8% | 125.8 → 117.4 | -6.7% | 3.5 → 3.3 | — | — |
| fresh | 73–96 | 238.1 → 239.4 | +0.5% | 113.2 → 117.4 | +3.7% | 3.5 → 3.2 | — | — |
| fresh | 1–96 | 244.9 → 249.5 | +1.9% | 140.7 → 143.5 | +2.0% | 3.5 → 3.3 | — | — |
| prestarted | 49–72 | 221.9 → 203.1 | -8.5% | 125.4 → 111.6 | -11.0% | 3.2 → 3.4 | — | — |
| prestarted | 73–96 | 259.6 → 219.8 | -15.3% | 124.0 → 103.8 | -16.3% | 3.2 → 3.7 | — | — |
| prestarted | 1–96 | 244.3 → 224.2 | -8.2% | 138.2 → 126.1 | -8.7% | 3.3 → 3.5 | — | — |
| prestarted_runtime | 49–72 | 206.2 → 215.4 | +4.4% | 119.0 → 122.3 | +2.8% | 3.5 → 3.3 | 51.5 → 47.2 | 8.4 → 8.0 |
| prestarted_runtime | 73–96 | 231.5 → 248.5 | +7.4% | 118.3 → 123.1 | +4.1% | 3.1 → 3.4 | 82.5 → 81.0 | 8.5 → 8.3 |
| prestarted_runtime | 1–96 | 237.2 → 226.2 | -4.7% | 138.9 → 129.9 | -6.5% | 3.3 → 3.3 | 60.7 → 51.6 | 10.1 → 9.9 |

For calls 49–72 worker CPU fell 4.8% and 8.5% for fresh and prestarted workers and rose 4.4% with runtime deltas. Even the sign changes. Keep the compilation history and observer mode fixed in future comparisons and time the compact replay separately.

## Replay CPU

Separate diagnostic builds used the installed A Python client and two instrumented Release CLI builds. Timing started at admitted replay before index construction and ended after cursor disposal. It paused across every output yield. Linux `CLOCK_THREAD_CPUTIME_ID` and `GC.GetAllocatedBytesForCurrentThread()` isolate the driving thread. The measurements include opening, successful and EOF reads, selection, output and disposal. They exclude partition writing, downstream consumers, runnable delay and other threads. The frame counter increments once per successful `JoinRunBatches` read. Logging follows the timed interval.

| Query | SF | Index | Profiles | Partitions | Build rows | Frames | CPU | Change | Thread alloc MiB |
|---|---:|---|---|---:|---:|---:|---:|---:|---:|
| Q21 | 0.10 | counts | 1–96 | 8 | 72884 | 72 → 72 | 6.30 → 5.45 | -13.5% | 2.726 → 0.837 |
| Q21 | 0.10 | counts | 49–72 | 8 | 72884 | 72 → 72 | 3.51 → 2.72 | -22.7% | 2.719 → 0.830 |
| Q21 | 0.10 | unique | 1–96 | 16 | 162314 | 83 → 83 | 6.88 → 7.18 | +4.4% | 0.783 → 0.785 |
| Q21 | 0.10 | unique | 49–72 | 16 | 162314 | 83 → 83 | 4.85 → 5.21 | +7.4% | 0.767 → 0.767 |
| Q9 | 0.50 | payload | 1–4 | 24 | 750000 | 1296 → 566 | 96.51 → 62.59 | -35.1% | 23.001 → 20.409 |
| Q9 | 0.55 | payload | 1–4 | 32 | 825000 | 1792 → 724 | 99.46 → 72.01 | -27.6% | 26.716 → 22.271 |

Each Q21 profile replayed the same 24 join partitions. During profiles 49–72 counted replay used 0.79 ms less CPU, while the separate compact replay used 0.36 ms more. For Q9 the two input runs per partition had fewer pages. Frame counts fell 56.3% and 59.6%. The reduction in replay CPU is only one contribution to the end-to-end timings. Much of the worker allocation saving occurs outside this interval, which excludes packing and writing.

## All 22 queries

Each SF 0.1 sweep used two warm calls and one profile per session. The following sums are across queries. Bounded and serial use separate baselines.

| Mode | Quantity | A → Z | Change | Fwd | Rev |
|---|---|---:|---:|---:|---:|
| bounded | warm | 1405.02 → 1419.43 | +1.0% | +1.4% | +0.6% |
| bounded | cold | 5434.45 → 5409.08 | -0.5% | -0.1% | -0.9% |
| bounded | cpu | 1952.86 → 1956.82 | +0.2% | +0.4% | -0.0% |
| bounded | alloc | 175.60 → 173.61 | -1.1% | -1.1% | -1.2% |
| serial | warm | 1100.83 → 1106.17 | +0.5% | +2.4% | -1.4% |
| serial | cold | 4964.06 → 5000.73 | +0.7% | +2.0% | -0.5% |
| serial | cpu | 1102.09 → 1123.95 | +2.0% | +2.6% | +1.4% |
| serial | alloc | 189.17 → 190.00 | +0.4% | -0.1% | +1.0% |

| Query | Bounded warm | Change | Fwd | Rev | Serial warm | Change | Fwd | Rev |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q1 | 50.92 → 55.51 | +9.0% | +14.5% | +4.0% | 72.77 → 68.52 | -5.8% | +0.8% | -11.6% |
| Q2 | 66.53 → 66.23 | -0.4% | -1.0% | +0.2% | 22.40 → 23.11 | +3.1% | -4.2% | +10.5% |
| Q3 | 51.88 → 53.10 | +2.4% | +5.4% | -1.0% | 46.16 → 46.49 | +0.7% | +2.6% | -0.9% |
| Q4 | 30.99 → 29.37 | -5.2% | -12.7% | +3.3% | 30.04 → 29.04 | -3.3% | +3.0% | -9.1% |
| Q5 | 55.45 → 58.82 | +6.1% | +29.4% | -14.4% | 43.91 → 44.02 | +0.3% | -2.7% | +3.2% |
| Q6 | 36.11 → 41.93 | +16.1% | +16.4% | +15.9% | 31.62 → 34.38 | +8.7% | +11.7% | +5.8% |
| Q7 | 63.47 → 72.47 | +14.2% | +22.7% | +7.2% | 53.06 → 53.73 | +1.3% | +12.0% | -7.9% |
| Q8 | 53.65 → 63.96 | +19.2% | +26.5% | +12.7% | 68.12 → 64.68 | -5.1% | -2.9% | -7.4% |
| Q9 | 127.40 → 145.27 | +14.0% | +9.2% | +19.1% | 79.26 → 79.92 | +0.8% | -0.2% | +1.9% |
| Q10 | 96.56 → 89.73 | -7.1% | -10.5% | -4.0% | 70.05 → 73.09 | +4.3% | +7.2% | +1.6% |
| Q11 | 36.70 → 39.34 | +7.2% | +1.8% | +12.8% | 31.64 → 30.92 | -2.3% | -7.6% | +3.4% |
| Q12 | 45.86 → 42.05 | -8.3% | -10.7% | -5.9% | 50.70 → 51.12 | +0.8% | -0.0% | +1.7% |
| Q13 | 84.38 → 77.71 | -7.9% | -17.4% | +4.0% | 60.83 → 61.44 | +1.0% | -0.0% | +2.1% |
| Q14 | 56.45 → 52.38 | -7.2% | -3.5% | -11.1% | 41.29 → 42.25 | +2.3% | -3.0% | +8.0% |
| Q15 | 27.21 → 28.58 | +5.0% | +9.1% | +0.3% | 30.48 → 28.62 | -6.1% | +0.1% | -11.6% |
| Q16 | 63.09 → 58.41 | -7.4% | -3.9% | -10.8% | 15.76 → 17.21 | +9.2% | +12.9% | +5.6% |
| Q17 | 60.33 → 59.33 | -1.6% | +0.5% | -4.0% | 64.49 → 62.57 | -3.0% | -1.1% | -4.9% |
| Q18 | 105.48 → 103.32 | -2.0% | -8.2% | +5.8% | 51.99 → 55.47 | +6.7% | +7.4% | +6.0% |
| Q19 | 60.29 → 54.79 | -9.1% | -4.5% | -13.8% | 71.70 → 73.80 | +2.9% | +3.2% | +2.6% |
| Q20 | 62.33 → 58.14 | -6.7% | -0.3% | -13.0% | 52.87 → 54.48 | +3.0% | +8.9% | -3.0% |
| Q21 | 126.29 → 124.82 | -1.2% | +2.1% | -4.5% | 75.62 → 74.34 | -1.7% | +4.5% | -7.6% |
| Q22 | 43.67 → 44.16 | +1.1% | -6.6% | +10.0% | 36.08 → 36.98 | +2.5% | +6.5% | -1.4% |

### Longer repeats

The short sweeps showed slower bounded Q1, Q6–Q9, Q11 and Q15 in both orders. Serial Q6, Q10, Q16, Q18 and Q19 also slowed in both. We repeated them with 12 warm calls and two profiles, including Q5 and serial Q17 from previous checks. AA is an unchanged-wheel control on another CPU set. It illustrates noise without adjusting the results.

| Comparison | Query | Fwd | Rev | Warm | Change | MAD | Cold | CPU | Alloc |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Z isolated | Q9 | +4.0% | +0.3% | 150.18 → 153.37 | +2.1% | 16.76 → 19.42 | 267.7 → 285.5 | 186.0 → 186.3 | 26.65 → 26.65 |
| Z bounded | Q1 | -1.2% | +12.4% | 44.84 → 47.48 | +5.9% | 2.39 → 3.19 | 194.2 → 199.2 | 93.2 → 106.6 | 0.53 → 0.54 |
| Z bounded | Q5 | -12.0% | -2.2% | 48.79 → 45.27 | -7.2% | 5.77 → 4.86 | 213.2 → 211.2 | 95.1 → 94.4 | 6.76 → 6.71 |
| Z bounded | Q6 | -12.4% | +0.4% | 32.15 → 30.06 | -6.5% | 2.51 → 2.06 | 168.2 → 165.4 | 39.9 → 34.4 | 0.24 → 0.25 |
| Z bounded | Q7 | +9.3% | -11.7% | 58.84 → 57.81 | -1.7% | 5.88 → 4.12 | 229.5 → 224.0 | 75.1 → 77.0 | 4.93 → 4.93 |
| Z bounded | Q8 | -10.6% | -1.9% | 45.70 → 42.74 | -6.5% | 2.39 → 2.56 | 234.8 → 237.7 | 87.1 → 79.2 | 6.58 → 6.64 |
| Z bounded | Q9 | +13.8% | +16.8% | 141.99 → 163.62 | +15.2% | 15.39 → 18.45 | 272.5 → 290.6 | 239.0 → 218.5 | 26.75 → 26.66 |
| Z bounded | Q11 | +3.1% | -2.9% | 44.34 → 44.35 | +0.0% | 4.56 → 6.08 | 207.2 → 208.1 | 43.6 → 55.0 | 4.19 → 4.21 |
| Z bounded | Q15 | -5.7% | +1.2% | 21.76 → 21.28 | -2.2% | 1.22 → 1.21 | 181.7 → 178.2 | 41.9 → 42.7 | 3.29 → 3.28 |
| AA bounded | Q1 | +3.9% | -4.8% | 46.33 → 46.17 | -0.4% | 3.65 → 3.67 | 200.3 → 199.1 | 109.3 → 104.1 | 0.54 → 0.55 |
| AA bounded | Q5 | -8.4% | -16.6% | 53.62 → 46.94 | -12.5% | 6.66 → 6.87 | 227.8 → 215.6 | 103.6 → 127.0 | 6.71 → 6.77 |
| AA bounded | Q6 | -1.2% | +4.9% | 32.95 → 33.45 | +1.5% | 4.71 → 3.21 | 167.9 → 164.0 | 46.9 → 38.0 | 0.25 → 0.25 |
| AA bounded | Q7 | +8.3% | +7.8% | 56.46 → 61.02 | +8.1% | 3.39 → 5.56 | 234.3 → 225.2 | 68.4 → 79.1 | 4.90 → 4.90 |
| AA bounded | Q8 | -3.3% | +8.2% | 44.49 → 45.48 | +2.2% | 2.33 → 2.31 | 241.7 → 233.9 | 85.6 → 81.1 | 6.61 → 6.59 |
| AA bounded | Q9 | -4.1% | -8.1% | 163.87 → 153.86 | -6.1% | 10.80 → 19.17 | 299.5 → 279.9 | 290.4 → 246.8 | 26.80 → 26.76 |
| AA bounded | Q11 | +6.9% | -7.2% | 43.60 → 43.44 | -0.4% | 6.98 → 7.00 | 199.0 → 202.0 | 52.6 → 50.9 | 4.19 → 4.20 |
| AA bounded | Q15 | -9.2% | -2.5% | 22.70 → 21.34 | -6.0% | 1.14 → 1.38 | 180.9 → 183.0 | 42.2 → 40.1 | 3.28 → 3.28 |
| Z serial | Q6 | +3.8% | +2.0% | 27.71 → 28.51 | +2.9% | 0.64 → 0.96 | 165.9 → 173.4 | 30.5 → 30.6 | 0.24 → 0.24 |
| Z serial | Q10 | +4.0% | -2.6% | 64.87 → 65.36 | +0.8% | 2.69 → 2.05 | 254.7 → 268.4 | 66.6 → 67.6 | 12.89 → 12.89 |
| Z serial | Q16 | +0.8% | +3.1% | 13.27 → 13.53 | +2.0% | 0.79 → 0.58 | 179.3 → 186.8 | 13.3 → 13.3 | 2.89 → 2.89 |
| Z serial | Q17 | +1.3% | +0.3% | 60.19 → 60.66 | +0.8% | 3.15 → 2.16 | 239.1 → 245.0 | 60.6 → 63.8 | 18.78 → 18.77 |
| Z serial | Q18 | -2.3% | -0.6% | 47.15 → 46.46 | -1.4% | 2.92 → 2.07 | 224.3 → 232.1 | 48.6 → 50.2 | 22.95 → 22.97 |
| Z serial | Q19 | +15.2% | +1.8% | 68.04 → 73.89 | +8.6% | 1.15 → 3.61 | 227.5 → 239.3 | 72.4 → 75.0 | 2.52 → 2.53 |

Only Q9 remained slower in both bounded orders at 12 calls (+15.2%). The isolated row used 48 warm calls and four profiles per leg. The increase narrowed to 2.1% with nearly identical worker CPU. Both builds used ordinary packing for 32,160 rows across eight partitions with 16 runs and 5,172,368 bytes written. This layout cannot select direct text staging. Its higher first-action cost and RSS still warrant a quiet-host repeat. Serial Q19 (+8.6%), Q6 (+2.9%), Q16 (+2.0%) and Q17 (+0.8%) remained slower in both 12-call orders. The unchanged-wheel comparison itself moved bounded Q7 by +8.1%.

## Reproduction

Use the [RAM-backed procedure](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and [measure wrapper](short-scans-and-order-lookups.md#reproduction). The host was a shared Linux x64 Threadripper 3970X. We used SDK 11.0.100, .NET 11, Python 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and its matching packaged TPC-H extension. The dataset used the generator's default seeds, one thread, 32,768-row groups and Snappy. Physical CPU sets were pinned. Separate workloads, builds and tests sometimes ran concurrently, and the machine had other users of CPU and memory.

| Query set | SF | Line items | Parquet bytes |
|---|---:|---:|---:|
| All 22 | 0.1 | 600,572 | 32,074,382 |
| Q21 and Q17 | 0.1 | 600,572 | 26,543,582 |
| Q21 | 0.1 | 600,572 | 25,911,168 |
| Q17 | 0.1 | 600,572 | 20,896,440 |
| Q17 | 0.25 | 1,499,579 | 53,343,239 |
| Q17 | 0.50 | 2,999,671 | 109,219,816 |
| Q9 | 0.1 | 600,572 | 30,835,654 |
| Q9 | 0.50 | 2,999,671 | 159,732,133 |
| Q9 | 0.55 | 3,299,774 | 176,097,422 |

Restore the locked solution in each RAM-backed archive. Use `scripts/build_wheel.py --no-isolation` with build 1.6.1 and setuptools 84.2.1. The table identifies the local 0.100.0 wheel files used. B came from A with the engine patch at `303ef3f`. D and F came from A with just the corresponding engine patch. C and E were temporary experiments. Reproducing the main comparison requires only A and Z. AA is a second installation of A.

| Local build | Wheel SHA-256 |
|---|---|
| A | `a7503d86282d2356fd1a920c53106c4d867e0d0d077f3b30df3ef9503b7c135f` |
| B | `71598bafbdf7fd9bc4d8d9aeda466cb3d7dee9ed4f780801e3453bad717fdceb` |
| C | `cffdaaf402145da63ac6cc83377ae6ca53d3ac649c4ab5802304ea6ffaebaaa2` |
| D | `b5c05ada3cf6955e1efcf47a94c058807d964a028d3be27dfc3a91d3a1707c45` |
| E | `1fdeedf345ae158a433a62f68df1365cf578a20c421afc00f98bab1f949f5c67` |
| F | `a2eee1f89b759aa60f953ad5d38052713b8634921a17e4445fc096a523df87ba` |
| Z | `bd9e3ad684d7161f803659679582c487abe5620f48b0f600da218d39b6ad50c9` |

Set each uppercase variable to its installed interpreter. Repeat every paired command with swapped interpreters and distinct output names. Reverse explicit query lists for the second group. Bounded uses four cores, four execution lanes, four Parquet readers, 8,192-row batches, 64 MiB state, 32,768 state rows and 1 GiB spill. Serial uses one core, 256 MiB state, 1,000,000 rows and no spill. The driver set `DOTNET_PROCESSOR_COUNT=4` inside the offline wrapper and used default runtime tiering.

```bash
bounded=(--mode parallel-spill --spill bounded --schema-timings)
cpus=(12 13 14 15)
measure count "$A" "$B" .1 1 72 5 "${bounded[@]}" --queries 21
measure dense "$A" "$F" .1 1 96 4 "${bounded[@]}" --queries 17
measure focus "$A" "$Z" .1 1 96 5 "${bounded[@]}" --queries 21,17
measure twin "$A" "$AA" .1 1 12 2 "${bounded[@]}" --queries 1,5,6,7,8,9,11,15
cpus=(8 9 10 11)
for sf in 25 50
do
    measure "route$sf" "$A" "$D" ".$sf" 1 5 2 "${bounded[@]}" --queries 17
    measure "q17$sf" "$A" "$Z" ".$sf" 1 6 2 "${bounded[@]}" --queries 17
done
measure small "$A" "$Z" .1 1 48 4 "${bounded[@]}" --queries 9
measure check "$A" "$Z" .1 1 12 2 "${bounded[@]}" --queries 1,5,6,7,8,9,11,15
for sf in 50 55
do
    cpus=(20 21 22 23)
    if [[ "$sf" == 55 ]]
    then
        cpus=(16 17 18 19)
    fi
    measure "text$sf" "$A" "$C" ".$sf" 1 5 2 "${bounded[@]}" --queries 9
    measure "direct$sf" "$A" "$E" ".$sf" 1 6 2 "${bounded[@]}" --queries 9
    cpus=(20 21 22 23)
    measure "q9$sf" "$A" "$Z" ".$sf" 1 6 2 "${bounded[@]}" --queries 9
done
cpus=(0 1 2 3)
measure full "$A" "$Z" .1 1 2 1 "${bounded[@]}"
cpus=(4)
measure serial "$A" "$Z" .1 1 2 1 --mode serial --schema-timings
measure scheck "$A" "$Z" .1 1 12 2 --mode serial --schema-timings --queries 6,10,16,17,18,19
```

For the consecutive profiles, run A B B A with Q21 on cores 16–19 and A Z Z A with Q21 and Q17 on 0–3. Set `name`, `py`, `cores` and `query` for each run. The additional internal replay checks used A Z Z A on 16–19, first Q21 then Q9 at each scale per leg. For those only, use the timing boundaries [above](#replay-cpu) with the installed A interpreter and set `REPARK_CLI` inside isolation to the respective instrumented Release DLL. Use 96 profiles for Q21 at SF 0.1 and four for Q9 at each of SF 0.50 and 0.55. Raw traces are temporary.

```bash
run_checked "$name" taskset -c "$cores" "$py" -m tools.benchmarks.tpch \
    --queries "$query" --scale-factor .1 --runs 1 --warm-repeats 1 --profile-repeats 96 \
    --batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768 \
    --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4 \
    --output "$scratch/$name.json"
```

Repeat Q21 profiles with Z A A Z. For the action counters, use A Z Z A with this command per leg.

```bash
run_checked "$name" taskset -c 16-19 "$py" -m tools.benchmarks.tpch_cold_actions \
    --query 21 --scale-factor .1 --runs 1 --warm-repeats 96 \
    --batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768 \
    --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4 \
    --worker-totals --worker-residency --worker-runtime-deltas --thread-scheduler \
    --output "$scratch/$name.json"
```

## Verification and host load

The combined build passed `dotnet test RePark.slnx -c Release --no-restore` after a locked restore (4,382 tests), `uv pip check` and the native Iceberg installation smoke check. All 2,784 Python tests passed against the installed wheel.

Two early assertions compared physical file sizes with fusion disabled. That option changes the ordered spill encoding. We corrected the tests to check identical typed results and overflow counts and to exercise both spill paths. The 110 focused aggregate and join tests passed on rerun. The paired Q17 checks above compare actual file counts and bytes with the same encoding.

All 38 paired groups (152 legs, 648 first actions, 6,528 warm calls and 1,048 profiles) passed DuckDB comparison. The A versus Z subset covered 80 legs. We also checked the consecutive profiles, replay diagnostics and 12 Q21 worker sessions with action counters. Input hashes agreed at each scale. Profiles stayed within memory and spill limits and finished with zero tracked balances. Peak sampled child tree RSS was 880 MiB across paired groups and 3.59 GiB across the full verification workload.

All data tests used `scripts/iceberg/offline.sh` with loopback only, synthetic data and disposable local state. The supervisor sampled every 250 ms with floors of 60 GiB available RAM and 32 GiB free on both filesystems. Sources for builds, Python environments, datasets, spills and logs used a private tmpfs. Minimum available RAM was 85.78 GiB. Free space stayed above 148 GiB on the checkout filesystem and 56.96 GiB on tmpfs. The host swap-out counter increased by 613 pages (2.4 MiB) early in the work and then stayed flat. This host-wide counter cannot attribute writes to a particular process. No production tables were accessed.
