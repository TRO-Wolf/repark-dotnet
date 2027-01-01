# Q21 when neither side has a row estimate

Retain the second left buffer together with the shared-scan change for its spill savings. At SF 0.1, Q21 used 20 runs instead of 36. At SF 0.25 the join still spilled, worker allocation grew and prestarted first actions were slower. Neither scale established a consistent startup gain. Keep the current row and byte limits.

The [combined engine check](date-groups-and-count-joins.md) follows startup and 52 warm actions on the final version. This study isolates the join and scan changes.

## The second grouped join

The [first filtered count change](filtered-count-join.md) could buffer 8,590 left rows at SF 0.1. The next step also had a unique right key, but neither input had a usable row estimate. It built and replayed 33,709 right keys to probe 487 rows across spilled partitions. Test whether the existing bounded buffer can hold the actual left output. Require fewer runs and writes at SF 0.1, unchanged output, accurate memory accounting through fallback and a check of latency and allocation at both scales.

Allow this attempt only for a preceding join and a compact inner join to a unique integer key from a filtered distinct count. Keep the [prefix limits](../../src/RePark/Operators/Joins/JoinSpill.cs), including half the state rows, a quarter of available bytes and the absolute caps. Under these settings 8,295 rows fit. Drain the entire right input even for an empty left side, all-null keys or a complete set of matches. This keeps trailing errors and cancellation observable. [Overflow](../../src/RePark/Operators/Joins/LeftExistenceJoin.cs) keeps the buffered batches and open cursor charged until replay or disposal.

The first trial changed which consumer read the filtered lineitem scan first. On a replay the existing join filter could narrow the selected positions. While producing the shared mask, the same join received every row passing the predicate. That raised per-action allocation by over 4 MiB at SF 0.1 and 15 MiB at SF 0.25.

The [shared scan](../../src/RePark/Storage/Parquet/ParquetScanReuse.cs) can append all predicate matches to the mask, then apply the join filter to its private positions before gathering output. Translate the probe column back to the raw schema first. Never narrow positions while capturing reusable pages. Here the page policy declined capture after the first sample. Later consumers still saw the entire selection. Both scales kept the same output counts after each join.

## Diagnosing scan order

Use two profiles per installation after two warm actions. A is the previous engine, Prefix tries the second buffer alone and B adds the scan change. First scan counts rows emitted to the join. The mask column counts input rows covered by the shared predicate mask on reuse. Tested and rejected count chain filters across the query. Worker allocation is the median across profiles. Tracked and peak spill are high-water marks within each profile.

| SF | Build | Returned | First scan | Mask rows | Tested | Rejected | Tracked B | Runs | Written B | Peak spill B | Worker MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | A | 47 | 17,752 | 600,572 | 380,809 | 363,010 | 2,887,576 | 36 | 8,636,832 | 2,639,296 | 18.03 |
| 0.1 | Prefix | 47 | 379,809 | 600,572 | 1,000 | 953 | 2,821,848 | 20 | 8,338,304 | 2,366,232 | 22.39 |
| 0.1 | B | 47 | 52,153 | 600,572 | 344,748 | 328,609 | 2,821,848 | 20 | 8,338,304 | 2,366,232 | 17.13 |
| 0.25 | A | 100 | 42,471 | 1,499,579 | 950,963 | 908,381 | 5,893,544 | 56 | 25,806,688 | 7,415,592 | 55.89 |
| 0.25 | Prefix | 100 | 948,463 | 1,499,579 | 2,500 | 2,389 | 5,827,816 | 56 | 25,806,688 | 6,733,576 | 71.20 |
| 0.25 | B | 100 | 76,956 | 1,499,579 | 914,902 | 873,896 | 5,827,816 | 56 | 25,806,688 | 6,733,576 | 57.01 |

At SF 0.25, 19,780 left rows exceeded the limit of 16,384. The engine fell back to the 84,540-key right build. Written bytes stayed constant. Peak simultaneous spill fell by 682,016 bytes and peak tracked memory by 65,728 bytes. The first consumer still gathered 34,485 more rows than A and the short profiles showed 1.12 MiB more worker allocation.

## Complete actions at SF 0.1

Compare Release wheels on the [overnight host](overnight-reader-widths.md#inputs-and-method). Run both A B B A and B A A B with one reference thread. AA is a second installation of A. Warm times average four session medians per side, with the mean within-session median absolute deviation. Forward and reverse compare separately within each order. Cold averages first actions. Pull includes the schema. Decode sums across readers. Report milliseconds. Record five separate profiles after 32 warm actions per session. CPU and allocation cover the worker. Join self measurements cover the driving thread.

| Study | Groups | Replay keys | Probes | Tracked B | Runs | Written B | Peak spill B |
| --- | --- | --- | --- | --- | --- | --- | --- |
| h11msmallctrl | 287,574 / 287,574 | 33,709 / 33,709 | 487 / 487 | 2,887,576 / 2,887,576 | 36 / 36 | 8,636,832 / 8,636,832 | 2,639,296 / 2,639,296 |
| h11msmallpair | 287,574 / 287,574 | 33,709 / 0 | 487 / 0 | 2,887,576 / 2,821,848 | 36 / 20 | 8,636,832 / 8,338,304 | 2,639,296 / 2,366,232 |

| Study | Cold schema | Cold pull | Join self | Join alloc MiB | Worker alloc MiB | JIT |
| --- | --- | --- | --- | --- | --- | --- |
| h11msmallctrl | 76.68 / 82.51 | 344.32 / 370.57 | 43.00 / 29.73 | 6.68 / 6.68 | 18.02 / 18.02 | 0.00 / 0.00 |
| h11msmallpair | 86.52 / 88.48 | 385.16 / 322.73 | 39.09 / 32.32 | 6.68 / 5.14 | 18.02 / 17.02 | 0.00 / 0.00 |

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h11msmallctrl | 21 | 98.8 / 92.4 | 9.2 / 5.1 | -13.3% | +0.8% | 345.3 / 371.6 | 98.5 / 92.1 | 0.1 / 0.1 | 193.9 / 162.4 | 44.5 / 42.8 | 7.3 / 8.0 |
| h11msmallpair | 21 | 97.8 / 90.7 | 10.0 / 6.2 | -4.7% | -9.7% | 386.1 / 323.6 | 97.5 / 90.4 | 0.1 / 0.1 | 175.8 / 162.5 | 44.0 / 44.5 | 7.8 / 6.6 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h11msmallctrl | 21 | 18.0 / 18.0 | 17.7 / 17.7 | 5.0 / 5.2 | 2.0 / 2.0 | 170.2 / 166.1 | 2.8 / 2.8 | 0.8 / 0.8 | 36.0 / 36.0 | 2639296.0 / 2639296.0 | 625 |
| h11msmallpair | 21 | 18.0 / 17.0 | 17.7 / 16.7 | 5.6 / 5.5 | 2.0 / 2.0 | 170.3 / 168.1 | 2.8 / 2.7 | 0.8 / 0.8 | 36.0 / 20.0 | 2639296.0 / 2366232.0 | 625 |

B cut spill writes by 298,528 bytes and peak live spill by 273,064 bytes. Median worker allocation fell by 1.00 MiB. The join allocated 1.54 MiB less on the driver. Warm time improved in both orders but the 4.7% forward gain was smaller than 13.3% same-wheel movement. First action fell from 386.1 to 323.6 ms in this comparison.

## Worker sessions

At SF 0.25 the fresh first action fell from 565.6 to 549.7 ms, with opposite signs by order. The prestarted first action rose from 446.1 to 494.6 ms. Both of those prestarted losses were smaller than the 31.9% and 11.7% movements in the control. The control itself moved from 583.7 to 445.2 ms. Worker launch and first parse changed by less than half a millisecond on average.

Across calls 1–16, fresh elapsed time rose 4.8 ms and prestarted time fell 2.7 ms. Prestarted CPU rose 22.4 ms. Separate instrumented sessions also recorded an increase from 56.1 to 57.2 MiB allocated per warm action. The larger fallback remains a follow-up.

Use four sessions per side in each mode with the [worker driver](tpch-cold-actions.md). Fresh includes process launch. Prestarted runs two parses first. A third mode measures runtime deltas on prestarted workers. Each session used one process with the same PID through all actions and no leftover spill. Report means of session medians and within-session MAD, or mean and MAD across workers for first actions. F and R describe the two orders. RSS is sampled after each action.

| Study | Launch and parse | Repeat parse | Sessions per mode and side | Tree peak MiB |
| --- | --- | --- | --- | --- |
| Same | 39.8 / 39.7 | 1.3 / 1.2 | 4 | 748 |
| Change | 40.4 / 40.0 | 1.2 / 1.1 | 4 | 746 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 521.7 / 519.2 | 27.6 / 7.9 | -0.8% | -0.2% | 518.7 / 516.1 | 862.5 / 785.0 | -1.8% | -15.4% | 119.8 / 120.9 |
| Same | fresh | 1–16 | 331.0 / 336.3 | 24.0 / 23.5 | -2.6% | +6.1% | 326.5 / 332.0 | 560.0 / 548.8 | -4.3% | +0.5% | 164.2 / 163.1 |
| Same | prestarted | First | 583.7 / 445.2 | 16.0 / 28.9 | -31.9% | -11.7% | 579.0 / 440.7 | 852.5 / 612.5 | -33.3% | -21.9% | 121.1 / 120.5 |
| Same | prestarted | 1–16 | 327.7 / 329.3 | 25.9 / 30.7 | +6.4% | -5.0% | 323.1 / 324.8 | 562.5 / 551.2 | +3.7% | -7.3% | 166.9 / 167.0 |
| Change | fresh | First | 565.6 / 549.7 | 30.8 / 5.6 | -7.6% | +2.6% | 562.1 / 546.7 | 845.0 / 730.0 | -12.5% | -14.7% | 120.8 / 122.2 |
| Change | fresh | 1–16 | 306.6 / 311.4 | 14.2 / 24.5 | +8.8% | -5.4% | 302.1 / 306.9 | 530.0 / 525.0 | +1.9% | -3.7% | 169.6 / 164.7 |
| Change | prestarted | First | 446.1 / 494.6 | 11.3 / 9.8 | +16.1% | +5.3% | 441.6 / 490.0 | 672.5 / 695.0 | +2.9% | +3.9% | 120.7 / 121.7 |
| Change | prestarted | 1–16 | 333.5 / 330.8 | 31.0 / 26.2 | +1.0% | -2.6% | 328.8 / 326.5 | 553.8 / 576.2 | +7.5% | +0.9% | 166.6 / 164.9 |

| Study | Action | Instrumented elapsed | CPU | Worker alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 510.1 / 496.1 | 780.0 / 655.0 | 60.3 / 60.3 | 7.0 / 7.0 | 19.0 / 20.3 | 64.5 / 59.5 |
| Same | 1–16 | 322.1 / 326.8 | 540.0 / 548.8 | 56.1 / 56.1 | 6.9 / 7.0 | 21.8 / 21.6 | 77.2 / 73.3 |
| Change | First | 497.0 / 490.5 | 687.5 / 667.5 | 60.3 / 61.4 | 7.0 / 7.0 | 19.2 / 27.3 | 64.4 / 59.6 |
| Change | 1–16 | 328.2 / 323.6 | 555.0 / 548.8 | 56.1 / 57.2 | 6.8 / 7.0 | 21.2 / 19.0 | 90.3 / 84.5 |

## Equivalence and limits

The combined join and mask trial passed 419 focused cases. The scan tests include a projected key at a different raw ordinal, three consumers with different filters, full page retention and an 81,921-row sample that stops retaining pages. A later consumer must still return the last row rejected by the first index. The join tests check trailing errors, cancellation and the 2,048-row boundary with 4,096 state slots.

Extend the [generated join inputs](filtered-count-join.md#generated-inputs) with a second key table. Use source integers −4,100 through 4,099 plus the same offset. Supply 7, 7 and 11 per key, replacing those suppliers with two nulls when the source is divisible by four. Add null keys with suppliers 9 and 11. For late disorder append the offset with supplier 7. Write 1,024-row groups. Join the first result with the keys having more than one distinct pair in this table. Check IDs below 0, 512, 1,024, 1,025, 1,537, 2,048, 2,049 and 3,073. Both compact settings matched independent set intersections and exact schemas across all 96 combinations, with no tracked bytes, queued batches or spill left behind.

## Reproduction

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| A and AA | `56d91a8` | `350ce48512680bb9b9e1f07a8ff7cd806a7a5b91b1fad0458686184cbf825fbe` |
| Prefix | `Trial` | `9104799b3572a53d3bbaced0ab9aa8ea1ced115c9466ac308382b3f2265af1eb` |
| B | `Join and mask` | `345e6c0824c530f6d9c25c68fed9fac1deeb416457ac3e87031730ddb8c3a950` |
| SF 0.1 lineitem | 600,572 rows | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.1 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.1 orders | 150,000 rows | `cdef0144eddec6d6346298d993636700ae4f9c09db50b8ca8f8f945d92d9db3b` |
| SF 0.1 supplier | 1,000 rows | `d2b497272114e56e9d65848514d635e9687ac65fcf8f3c5a68f48ab1709afbe6` |
| SF 0.25 lineitem | 1,499,579 rows | `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda` |
| SF 0.25 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.25 orders | 375,000 rows | `ff3e4f0cc8dde35873c51b3b0d01de66a818979d59c931ed271bf843dc18f9e2` |
| SF 0.25 supplier | 2,500 rows | `20c4c589d098954c095575f225df172acd7955eadac567dba272f99e1af11a0d` |

Use the [RAM-backed setup and study function](overnight-reader-widths.md#reproduce) with generated tables, loopback isolation, 60 GiB of available RAM and 32 GiB free on each volume. Use four execution lanes and readers, 8,192-row batches, a 64 MiB tracked limit, 32,768 state rows and 1 GiB spill. Use the reference thread option from `9c3b7ad` or later.

```bash
cpus=(16 17 18 19)
study h11msmallctrl "$A" "$AA" .1 32 5 21 21 --duckdb-threads 1
study h11msmallpair "$A" "$B" .1 32 5 21 21 --duckdb-threads 1
```

For diagnostics use the corresponding single Query 21 invocation of `tools.benchmarks.tpch` with `--runs 1 --warm-repeats 2 --profile-repeats 2 --schema-timings --phase-timings` at each scale. The early A diagnostics ran on cores 24–27. Prefix and B used 16–19. Compare counts and allocation only across those samples. For worker sessions use the [action command](worker-cpu-at-scale.md#reproduction) with `--query 21 --scale-factor .25 --runs 1 --warm-repeats 16` on 16–19, with the same orders and controls.
