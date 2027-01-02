# Spill replay and Parquet reader width

This follows [bounded counts and replay](bounded-counts-and-replay.md). We tested four questions on generated Parquet. Can clustered spill reads reduce Q21 pauses during calls 21–40? Can Q6 keep working in parallel when its preferred queue is too large? Can Q17 spend less CPU constructing sorted runs without writing more bytes? Does the serial Q13 slowdown reproduce?

**The strongest results were Q6 with eight readers requested and Q17 with forced spill.** Q6 warm time fell 27.6% in that configuration. Q17 cut initial compaction CPU by 22.2% and wrote exactly the same number of bytes. Q21 had fewer full collections and lower middle-window p95 in the final plain sessions. Prestarted results varied in earlier sessions. Serial Q13 still needs follow-up. These local measurements do not establish a general speedup.

A is the starting wheel and F is the final build. O predates the previous study. B adds bucket packing and narrow pair replay. C adds decimal page reuse. F adds the reader change. See [build identities and commands](#reproduce).

## Q21 in one worker

The [clustered pair reader](../../src/RePark/Operators/Distinct/ClusteredPairSpill.cs) now asks Arrow to rent the IPC body when both physical columns are Int32. This includes Int64 inputs proved safe to narrow. Eight payload bytes per row, validity and padding fit the existing 1,024 + 32 × rows allowance after rounding. Wide frames continue to use the default allocator. A batch owns the rental until disposed, including while a reader is suspended inside the reducer. [Overlap and cancellation tests](../../tests/RePark.Tests/ClusteredPairSpillTests.cs) exercise both layouts.

A runtime event trace from a separate scratch process showed frequent generation 2 collections during Q21. We tested the allocator independently of changes to query limits. Each row below covers **warm actions 21–40**. We average four per-session medians or four nearest-rank p95 values per side. With 20 observations, p95 is the second slowest action. Delta columns compare the two execution orders separately. The runtime sampler ran on a separate prestarted worker.

| Builds and worker | Median ms | p95 ms | p95 by order | CPU ms per action |
| --- | --- | --- | --- | --- |
| A/A fresh | 91.74 → 93.81 | 103.91 → 106.10 | +6.0% / -1.8% | 173.12 → 174.38 |
| A/A prestarted | 93.88 → 94.81 | 105.30 → 107.41 | -3.2% / +7.4% | 175.00 → 176.50 |
| A/B fresh | 91.51 → 89.99 | 101.65 → 99.74 | -2.0% / -1.7% | 170.62 → 168.75 |
| A/B prestarted | 95.78 → 94.51 | 109.95 → 106.70 | -0.9% / -4.8% | 177.75 → 173.75 |
| A/F fresh | 101.28 → 93.50 | 113.67 → 104.40 | -12.0% / -3.9% | 179.50 → 168.62 |
| A/F prestarted | 97.60 → 101.04 | 108.23 → 110.13 | +2.2% / +1.3% | 174.38 → 176.62 |
| A/A plain fresh | 100.23 → 89.86 | 114.21 → 111.25 | -11.8% / +7.3% | 182.25 → 170.88 |
| A/A plain prestarted | 91.16 → 96.57 | 102.52 → 107.60 | -2.2% / +12.1% | 169.75 → 174.50 |
| A/C plain fresh | 105.08 → 101.65 | 153.91 → 137.68 | -29.9% / +25.7% | 187.00 → 184.62 |
| A/C plain prestarted | 106.32 → 107.53 | 153.53 → 159.97 | +7.0% / -0.5% | 185.50 → 187.25 |
| A/F plain fresh | 100.58 → 92.09 | 127.11 → 100.62 | -27.3% / -12.3% | 182.38 → 167.00 |
| A/F plain prestarted | 95.80 → 92.84 | 112.39 → 101.25 | -16.6% / -1.9% | 176.38 → 169.75 |

| Runtime sampler | Generation 2 per action | Pause ms | JIT ms | Managed MiB | p95 ms |
| --- | --- | --- | --- | --- | --- |
| A/A | 2.27 → 2.30 | 3.23 → 3.23 | 25.81 → 25.01 | 10.33 → 10.34 | 103.80 → 106.23 |
| A/B | 2.29 → 0.60 | 3.28 → 1.86 | 24.18 → 24.15 | 10.34 → 10.33 | 102.85 → 99.57 |
| A/F | 2.30 → 0.60 | 3.63 → 2.16 | 27.85 → 27.13 | 10.33 → 10.33 | 108.66 → 106.81 |

A/F cut mean pause time about 40% on the sampled worker with unchanged managed allocation. The separate plain comparison improved p95 in both orders for both startup modes. The prestarted comparison that ran alongside sampling went the other way. The full 60-call plain p95 fell from 124.76 to 104.15 ms fresh and from 114.28 to 107.21 ms prestarted. Mean session peak RSS rose from 236.12 to 250.11 MiB and from 233.22 to 251.14 MiB, respectively. Pooling can retain storage beyond the active query. No change to worker lifetime or query limits. Check the remaining JIT work and the timing of join replay in the slower prestarted sessions.

## Q6 reader scheduling

[Wide filtered scans](../../src/RePark/Storage/Parquet/ParquetScan.cs) still need at least two row groups per requested reader before considering extra slots. With a 64 MiB budget, one thirty-second leaves 2 MiB. Q6 projects three decimals and a date. The conservative estimate is 56 × 8,192 = 458,752 bytes per extra slot. Eight slots do not fit. Four do. Previously the short scan fell back to one reader. It now takes up to the requested width that fits. Each reader keeps at most one extra batch, with a 1 MiB cap and a check of actual buffer lengths. Fewer than two affordable readers still means serial execution.

First we varied only Parquet width on A with four execution lanes. Then we compared builds with both widths set to four or eight. Queue MiB is peak Arrow payload across readers, separate from tracked state. Decoder time sums across lanes. Driver wait measures blocking.

| Workload | Warm ms | By order | CPU ms | Decode ms | Wait ms | Queue MiB |
| --- | --- | --- | --- | --- | --- | --- |
| A/A Q6, four | 17.80 → 18.11 | +5.2% / -1.8% | 34.15 → 31.58 | 14.85 → 14.81 | 4.60 → 5.14 | 3.25 → 3.25 |
| A/F Q6, four | 19.15 → 20.23 | -4.8% / +17.4% | 32.50 → 31.32 | 14.25 → 13.29 | 4.64 → 5.00 | 3.25 → 3.25 |
| A/A Q6, eight | 31.20 → 30.95 | -4.0% / +2.4% | 30.69 → 31.91 | 16.39 → 16.77 | 0.00 → 0.00 | 0.00 → 0.00 |
| A/F Q6, eight | 29.00 → 21.01 | -30.3% / -24.7% | 30.25 → 33.02 | 16.82 → 13.73 | 0.00 → 4.49 | 0.00 → 3.25 |
| A/F Q4, eight | 27.40 → 27.11 | +0.1% / -2.2% | 53.65 → 52.07 | 25.01 → 25.12 | 6.67 → 7.60 | 1.00 → 1.00 |
| A/A Q6, eight alternate | 29.78 → 30.71 | +7.3% / -1.0% | 30.65 → 31.00 | 16.84 → 17.25 | 0.00 → 0.00 | 0.00 → 0.00 |
| A/F Q6, eight alternate | 30.49 → 18.54 | -40.2% / -38.0% | 30.51 → 46.58 | 16.02 → 21.14 | 0.00 → 1.70 | 0.00 → 3.25 |

Across eight same-build sessions per requested width, warm means were 28.76, 24.52, 18.41 and 20.75 ms for one through four readers. We kept the maximum the caller requested when it fits. In the eight-reader comparison Q6 went from one actual reader to four in every profile. It used 0.60 MiB of tracked state versus 0.03 MiB and 9.2% more profiled CPU. Q4 kept all eight readers. At four requested readers, Q6 retained its original schedule and elapsed time split by order. The first eight-reader comparison increased cold time from 167.34 to 193.54 ms. On CPUs 0–7 warm time fell again (30.49 → 18.54 ms), while cold time split by order and averaged 167.35 → 166.09 ms. Both eight-reader placements increased peak worker RSS by about 39–44 MiB. Q4 also varied, moving 31.39 → 33.64 ms on the alternate placement. Favor this schedule for repeated reads and keep first-action cost under review.

We discarded two scheduling experiments in scratch Release CLIs. Ending a fixed-width job without waiting for another queue slot split by order (−6.1% / +6.3%). Two readers with deeper queues raised warm time from 18.83 to 25.46 ms and wait from 4.62 to 9.65 ms. Neither change ships. [Queue tests](../../tests/RePark.Tests/FilteredParquetQueueTests.cs) check headroom boundaries, pruning, order, cancellation and held batches.

## Q17 run generation

A gap in the [range index](../../src/RePark/Operators/Aggregates/DecimalGroupRangeSort.cs) now writes to the next unused position without advancing it. The write index never exceeds the read index. A later hit overwrites the gap, and the permutation consumes only occupied positions. The same loop handles the rented and refill maps. [Tests](../../tests/RePark.Tests/DecimalSumCountSpillTests.cs) compare fully occupied and sparse maps to general aggregation.

The separate SF 0.5 diagnostic measured thread CPU in milliseconds. Only the packing loop changed. Packing and permutation are part of compaction. Rows overlap and cannot be added.

| Stage | CPU ms | By order |
| --- | --- | --- |
| Pack occupied buckets | 22.39 → 8.35 | -62.2% / -63.2% |
| Apply permutation | 12.92 → 13.25 | +0.1% / +5.1% |
| Full initial compaction | 68.61 → 53.37 | -21.5% / -22.9% |
| Initial writes including bounds | 45.64 → 41.95 | -11.0% / -5.1% |
| Intermediate consolidation | 69.80 → 75.37 | +1.8% / +14.8% |

[Decimal run cursors](../../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) also opt into pooled IPC reads. The widest page has five 8-byte fields plus validity. The rounded IPC body fits the existing 2,048 + 96 × rows reservation. Double-length pages use just nine bytes per row plus validity, with the row charge capped at 2,048 rows. Each cursor disposes its previous batch before loading the next.

| Q17 builds and scale | Warm ms | By order | Worker CPU ms | Gen 2 | Pause ms | Allocation MiB |
| --- | --- | --- | --- | --- | --- | --- |
| A/A 0.5 | 432.11 → 457.33 | +3.6% / +8.1% | 1312.17 → 1310.57 | 18.50 → 18.50 | 19.09 → 18.70 | 83.73 → 83.75 |
| A/B 0.25 | 203.04 → 189.52 | -4.8% / -8.5% | 386.68 → 395.56 | 8.00 → 8.00 | 7.82 → 8.15 | 39.52 → 39.52 |
| A/B 0.5 | 435.09 → 415.33 | -3.2% / -5.9% | 1377.85 → 1234.00 | 18.50 → 19.00 | 18.17 → 18.10 | 83.76 → 83.73 |
| B/C 0.5 | 402.38 → 407.71 | +2.1% / +0.6% | 1220.50 → 1183.86 | 18.50 → 11.00 | 17.78 → 14.36 | 83.72 → 83.65 |
| B/C 0.5 repeat | 467.27 → 556.77 | -2.5% / +37.2% | 1156.18 → 1125.45 | 18.00 → 11.00 | 17.61 → 14.94 | 83.71 → 83.74 |
| B/C 0.5 last | 439.17 → 436.46 | +1.9% / -3.1% | 1333.33 → 1166.24 | 17.00 → 11.00 | 19.44 → 14.72 | 83.75 → 83.63 |
| A/F 0.25 | 208.83 → 198.63 | -5.6% / -4.1% | 386.86 → 393.81 | 9.00 → 6.00 | 9.28 → 6.25 | 39.52 → 39.49 |
| A/F 0.5 | 490.57 → 440.16 | -6.8% / -13.6% | 1342.06 → 1238.39 | 19.00 → 11.00 | 20.36 → 14.78 | 83.73 → 83.62 |

B isolates the range change on Q17. C adds decimal page pooling. In the middle B/C comparison the last two session medians were 589.78 and 958.67 ms while unrelated builds were active. We retained both observations and repeated on the same cores. Pooling consistently reduced collections and pause time. Its incremental wall time varied. With all changes, warm time fell in both orders at both scales. Worker CPU fell in both orders at SF 0.5 and split at SF 0.25. Peak worker RSS rose by about 10 MiB at SF 0.5. All profiled spill totals and query memory peaks at the two scales agreed across builds.

| SF | Lineitem rows | Runs | Bytes written | Peak live spill bytes | Peak tracked bytes |
| --- | --- | --- | --- | --- | --- |
| 0.25 | 1,499,579 | 37 | 9,825,312 | 3,687,240 | 5,123,136 |
| 0.5 | 2,999,671 | 115 | 33,882,032 | 8,158,968 | 5,141,536 |

## Serial Q13

The [previous repeat](bounded-counts-and-replay.md#regression-checks) rose from 51.63 to 54.13 ms. We restored the exact previous wheels, included Q4 as a control and compared the pre-change revision directly to this build on a second core.

| Builds and core | Warm ms | By order | CPU ms | Scan ms | Join ms | Allocation MiB |
| --- | --- | --- | --- | --- | --- | --- |
| A/A 28 | 43.18 → 42.83 | -0.7% / -1.0% | 43.39 → 45.00 | 22.35 → 23.00 | 14.95 → 15.09 | 8.75 → 8.75 |
| O/A 28 | 42.44 → 42.71 | +0.2% / +1.0% | 42.67 → 44.21 | 22.15 → 22.32 | 14.71 → 15.04 | 8.75 → 8.75 |
| C/D 28 | 48.25 → 49.43 | +1.7% / +3.2% | 50.30 → 50.91 | 24.11 → 25.52 | 19.59 → 19.30 | 8.75 → 8.75 |
| A/F 28 | 50.89 → 51.33 | +1.5% / +0.3% | 52.79 → 56.98 | 24.54 → 26.54 | 20.86 → 24.88 | 8.75 → 8.75 |
| A/A 31 | 51.54 → 49.84 | -6.4% / -0.1% | 52.97 → 52.35 | 24.38 → 24.55 | 22.00 → 21.42 | 8.75 → 8.75 |
| O/F 31 | 49.26 → 50.52 | +1.7% / +3.4% | 54.28 → 51.33 | 24.61 → 24.03 | 22.09 → 19.86 | 8.75 → 8.75 |
| O/F 28 alone | 50.12 → 51.30 | +4.0% / +0.8% | 52.61 → 49.84 | 25.08 → 24.24 | 20.76 → 18.34 | 8.75 → 8.75 |
| A/A 28 alone | 48.07 → 47.41 | -4.4% / +1.9% | 48.45 → 50.52 | 24.26 → 24.28 | 18.49 → 19.78 | 8.75 → 8.75 |
| A/F 28 long | 43.65 → 43.55 | -0.2% / -0.3% | 44.72 → 44.59 | 22.59 → 22.81 | 15.79 → 16.08 | 8.75 → 8.75 |

In the full serial sweep, Q13 changed from 51.16 to 49.63 ms. In isolation against the immediate baseline the longer run was flat. However the final wheel averaged 2.4% slower than O with 32 warm calls on core 28, and 2.6% slower on core 31 with Q4. Both O/F comparisons lost time in both orders despite lower median CPU. The historical loss remains open. Separate the time waiting for CPU from comment decoding and duplicate join projection before making a new change.

Moving hash index construction out of the iterator increased profiled CPU in both orders in a scratch CLI. Caching up to 32 non-null primitive build columns on the stack looked promising in the CLI but raised warm time 1.7% / 3.2% in the installed wheel. We discarded both experiments. The shipped changes leave the serial Q13 join path alone.

## Whole matrix

| Mode | Warm sum ms | By order | A/A by order | CPU sum ms | Cold sum ms | Allocation sum MiB | Peak RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 1048.2 → 1011.0 | -7.5% / +0.7% | -1.0% / -11.0% | 1023.6 → 1012.0 | 4850.6 → 4533.6 | 153.7 → 153.7 | 159.1 → 171.4 |
| Parallel | 826.0 → 761.8 | -16.2% / +2.6% | -5.9% / -4.0% | 1285.8 → 1248.3 | 4703.8 → 4384.7 | 142.7 → 142.2 | 243.8 → 237.1 |
| Bounded | 1126.0 → 1074.9 | -6.6% / -2.3% | +1.1% / -9.0% | 1784.5 → 1674.1 | 4913.0 → 4639.3 | 141.9 → 142.1 | 226.9 → 237.2 |

We repeated every warm loss seen in both orders and included bounded Q21. Each repeat uses eight warm calls, two profiles and a matching A/A run.

| Mode | Query | Full warm ms | Repeat warm ms | Repeat by order | A/A repeat by order |
| --- | --- | --- | --- | --- | --- |
| Serial | Q7 | 45.93 → 46.96 | 46.38 → 46.81 | +2.3% / -0.5% | -0.7% / +0.4% |
| Serial | Q14 | 36.96 → 39.30 | 36.19 → 35.94 | -2.7% / +1.4% | +1.4% / -0.7% |
| Serial | Q18 | 47.61 → 49.15 | 45.30 → 44.50 | +2.3% / -5.6% | -4.8% / +9.9% |
| Serial | Q21 | 69.32 → 71.06 | 68.99 → 65.81 | -3.4% / -5.8% | -2.3% / +0.0% |
| Serial | Q22 | 36.01 → 37.71 | 38.53 → 34.33 | -4.2% / -16.7% | +2.6% / +2.2% |
| Parallel | Q6 | 21.27 → 22.86 | 19.79 → 19.50 | -0.5% / -2.4% | +40.1% / -6.1% |
| Parallel | Q12 | 29.77 → 31.96 | 29.99 → 32.97 | +5.5% / +14.7% | +41.6% / +5.2% |
| Parallel | Q15 | 16.22 → 17.28 | 14.62 → 15.22 | +3.1% / +5.2% | +20.6% / -1.9% |
| Parallel | Q19 | 37.15 → 39.53 | 36.14 → 37.94 | +4.7% / +5.3% | -1.9% / -3.0% |
| Parallel | Q20 | 34.52 → 36.34 | 34.03 → 38.27 | +16.6% / +8.6% | +2.4% / +7.4% |
| Bounded | Q6 | 19.76 → 21.63 | 20.86 → 18.91 | -5.1% / -13.7% | -1.0% / +2.8% |
| Bounded | Q8 | 39.49 → 41.06 | 42.52 → 39.97 | +1.2% / -12.4% | +2.1% / -1.2% |
| Bounded | Q13 | 62.76 → 65.77 | 78.15 → 80.92 | +8.8% / -1.4% | -3.8% / -0.7% |
| Bounded | Q17 | 46.95 → 48.91 | 50.28 → 43.22 | +2.2% / -27.1% | -2.1% / -3.8% |
| Bounded | Q21 | 90.21 → 80.73 | 85.61 → 82.15 | -3.2% / -4.9% | -0.7% / +1.6% |

The warm sum moved −3.6% serial, −7.8% parallel and −4.5% bounded. Same-build variation and split orders limit attribution. No serial or bounded loss held in both repeat orders. Four parallel queries slowed again. In a third comparison Q15 and Q19 split. Q12 rose from 29.27 to 33.89 ms and Q20 from 29.97 to 33.44 ms. Both still used four readers and neither spilled. Moving to CPUs 4–7 reversed Q12 (33.81 → 28.63 ms) and split Q20 (+9.3% / −6.1%). Same-build Q20 on those cores moved +9.2% / +6.4%. Q20 worker CPU rose in both orders on the new cores. Recheck join work separately from scheduling.

## Timings and resources

Cold includes startup. Schema, first pull and Python conversion are parts of that same action. First pull includes schema delivery. Warm MAD is the mean within-session median absolute deviation. The worker RSS column is the maximum reported process high-water mark. The query state column excludes Arrow queues, idle pool capacity, runtime and native allocations.

| A/F | Cold ms | Schema ms | First pull ms | Python ms | Warm MAD ms | Tracked MiB | Worker RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Q6 four | 174.01 → 197.01 | 117.65 → 129.47 | 173.10 → 195.78 | 0.10 → 0.12 | 1.32 → 1.80 | 0.60 → 0.60 | 191.23 → 183.31 |
| Q6 eight | 167.34 → 193.54 | 117.18 → 124.09 | 166.01 → 192.20 | 0.12 → 0.12 | 1.92 → 2.11 | 0.03 → 0.60 | 153.62 → 197.36 |
| Q6 eight alternate | 167.35 → 166.09 | 107.33 → 108.51 | 166.22 → 164.98 | 0.12 → 0.13 | 4.92 → 1.63 | 0.03 → 0.60 | 152.07 → 191.11 |
| Q13 serial | 158.63 → 158.60 | 78.53 → 79.64 | 157.59 → 157.99 | 0.09 → 0.08 | 2.08 → 2.40 | 11.63 → 11.63 | 154.94 → 149.93 |
| Q17 0.25 | 346.92 → 342.39 | 104.81 → 108.05 | 345.88 → 341.25 | 0.10 → 0.12 | 8.74 → 10.30 | 4.89 → 4.89 | 251.88 → 257.50 |
| Q17 0.5 | 573.41 → 543.61 | 108.01 → 110.18 | 572.39 → 542.67 | 0.12 → 0.12 | 43.18 → 30.68 | 4.90 → 4.90 | 250.68 → 260.78 |
| Q21 bounded | 261.78 → 265.38 | 81.91 → 82.06 | 260.92 → 264.57 | 0.11 → 0.10 | 6.51 → 4.41 | 2.69 → 2.69 | 194.28 → 202.60 |

The Release suite passed 4,532 .NET tests and 2,789 installed-wheel Python tests. All 22 queries matched DuckDB in each mode. The Q21 session checks verified 7,320 actions across 120 workers, with matching inputs, schema and rows and no remaining spill files. The offline Iceberg checks covered four [cross-build combinations](../../scripts/iceberg/qualify_write_replay.py), four [reservation cases](../../scripts/iceberg/qualify_merge_reservation.py) and three [interruption phases](../../scripts/iceberg/qualify_merge_recovery.py).

All data tests ran on loopback with synthetic inputs and disposable catalogs. The supervisor observed at least 94.25 GiB available RAM, 58.12 GiB free in tmpfs and 636.54 GiB free on the checkout volume. The largest sampled child tree was 4.02 GiB. Host-wide swap-out counters rose by about 128 MiB while other jobs were active. Those counters cannot attribute writes to a particular run. Build and test scratch stayed in tmpfs.

## Reproduce

Use the [Linux RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through the definition of `run_checked` and the [Release wheel build procedure](decimal-readers-and-first-actions.md#reproduce). Use a 60 GiB available-RAM floor, 32 GiB free on both volumes and 250 ms sampling. Isolate builds, bundle extraction, Parquet, reports and spill in tmpfs. This shared Threadripper 3970X ran .NET 11.0.100, Python 3.12, PyArrow 26.0.1, Polars 2.2.0 and DuckDB 2.0.0 with the matching TPC-H extension. Other local workloads, including compilers outside these runs, could use the pinned CPUs. No wall-clock thresholds in CI.

| Label | Revision | Wheel SHA-256 |
| --- | --- | --- |
| O | `81e3dd1` | `0cc0e7f1e5225ccad6c06e695cff9763e0e05315f3a78cbcc9e0a43edec164a9` |
| A | `bb075c1` | `40127307e8cdbf8d207ead62b389762bb8e3cdfa1ae8f3f49ee965637f46ae57` |
| B | `8861e0c` | `8ead9c35146c93511cd32b82ff78e64b8db3fbd7061d18effc076d7eeb258dc6` |
| C | `a748906` | `0b8594dc1a216b5134f7fdafcb5f91d0bb1fa8d5aa9244504ff9cb7df57534fd` |
| D | `scratch` | `573a57166ba35148fa295c0cdd06a2094a0ca5f6db05dec699a580ef9f371beb` |
| F | `7881e44` | `798721dedcb04f6500c84429c6e45f14b801487ac79db5cd3c31bb1b1c5a4849` |

D was a discarded development build on C with the Q13 gather cache. A/A used separate installs of the same artifact. Set A and F to the respective Python executables. Give every invocation a unique tag.

```bash
run_checked "$tag" python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline "$A" --candidate "$F" --cpus 8 9 10 11 16 17 18 19 \
  --mode parallel-spill --spill bounded --queries 6,4 --scale-factor .1 \
  --execution-parallelism 8 --parquet-parallelism 8 --duckdb-threads 1 \
  --runs 1 --warm-repeats 26 --profile-repeats 6 --schema-timings \
  --output-dir "$scratch/$tag"
```

Each matrix runs X Y Y X. Swap interpreters for Y X X Y and reverse explicit query lists. For full suites omit the list in both orders. Match generated inputs, limits, SQL, schema and row counts across legs. Check every result against DuckDB and all current profile charges for zero. Report the mean of four session medians per build. Profile separately and use medians across all profile samples for CPU, GC, allocation and exclusive operator time. Allocation is process-wide for the worker. CPU includes background worker threads. Each query opens a session. Cold measurements start after table registration and include the first SQL action.

Use 8,192 rows per batch. Bounded runs use four execution lanes and four Parquet readers unless stated, 64 MiB of operator state, a 32,768-row limit and 1 GiB spill. For serial and parallel use `--mode serial` or `--mode parallel`, omit `--spill bounded` and use one or four lanes and readers, respectively. The spill-free state limits are 256 MiB and 1,000,000 rows. SF 0.1 has 600,572 lineitems, 150,000 orders and 15,000 customers.

| Builds | Queries | Mode | CPUs | SF | Warm / profile |
| --- | --- | --- | --- | --- | --- |
| A/A | 6,4 | Bounded with 1–4 readers | 16–19 | 0.1 | 32 / 6 |
| A/A, A/F | 6,4 | Bounded | 16–19 | 0.1 | 28 / 6 |
| A/A, A/F | 6,4 | Bounded, eight requested | 0–7 | 0.1 | 20 / 4 |
| A/F, A/A | 6,4 | Bounded, eight requested | 8–11 and 16–19 | 0.1 | 26 / 6 |
| A/A, A/B, A/F | 17 | Bounded | 20–23 | 0.5 | 5 / 3 |
| A/B, A/F | 17 | Bounded | 20–23 | 0.25 | 7 / 3, 6 / 3 |
| B/C | 17 | Bounded | 12–15 then 8–11 twice | 0.5 | 5 / 3 |
| A/A, O/A, C/D, A/F | 13,4 | Serial | 28 | 0.1 | 12 / 4, 12 / 4, 18 / 6, 16 / 5 |
| A/A, O/F | 13,4 | Serial | 31 | 0.1 | 20 / 5 |
| A/A, A/F | All | Serial, parallel, bounded | 30, 12–15, 20–23 | 0.1 | 3 / 1 |
| A/F, A/A | 7,14,18,21,22 | Serial | 30 | 0.1 | 8 / 2 |
| A/F, A/A | 6,12,15,19,20 | Parallel | 12–15 | 0.1 | 8 / 2 |
| A/F, A/A | 6,8,13,17,21 | Bounded | 16–19 | 0.1 | 8 / 2 |
| O/F, A/A, A/F | 13 | Serial | 28 | 0.1 | 32 / 7, 32 / 7, 64 / 8 |
| A/F | 12,15,19,20 | Parallel | 12–15 | 0.1 | 11 / 3 |
| A/F, A/A | 12,20 | Parallel | 4–7 | 0.1 | 18 / 4 |

For the width sweep run 3, 4, 2, 1 and then 1, 2, 4, 3 with the query list reversed. For Q21 use A B B A B A A B order for each pair, with a new output path each time. Include `--worker-runtime-deltas` for A/A, A/B and A/F. Omit it in separate A/A, A/C and A/F runs. CPU comes from 10 ms process counters. The sampler reads runtime counters around each action. Compare the plain fresh and prestarted workers separately from the sampler.

```bash
run_checked "$tag" taskset -c 24-27 env DOTNET_PROCESSOR_COUNT=4 \
  "$A" -m tools.benchmarks.tpch_cold_actions --query 21 --scale-factor .1 \
  --runs 1 --warm-repeats 60 --batch-size 8192 --max-memory-bytes 67108864 \
  --max-state-rows 32768 --max-spill-bytes 1073741824 \
  --execution-parallelism 4 --parquet-parallelism 4 --worker-totals \
  --worker-residency --schema-timings --worker-runtime-deltas \
  --output "$scratch/$tag.json"
```

For Q17 [isolate thread CPU](bounded-counts-and-replay.md#isolating-cpu) in separate scratch CLIs built from A and `4d429cc`. Use CPUs 12–15, SF 0.5, five warm and three profiled calls, with the same eight-leg order as Q21. Time the bucket loop and `ApplyOrder` independently inside `OrderRange`, and time the full bodies of `Compact`, `WriteRun` and `Consolidate` in [DecimalGroupRuns](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs). Accumulate on the driving thread and reset per enumeration. Use the mean of four within-leg warm medians. Exclude instrumentation from published wheels and whole-query timings.
