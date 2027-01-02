# Q9 decimal output and order replay

Keep the existing projection. Caching the source buffer for each resident decimal batch cut time spent gathering supply costs in the diagnostic runs. The improvement did not carry through consistently to worker CPU. At SF 0.1 the last 48 calls improved from 150.0 to 145.0 ms of CPU in fresh workers and worsened from 146.2 to 152.5 ms in prestarted workers. The trial code and counters stayed outside the shipped engine.

## Why measure a gather

The [driver trace](late-session-join-cpu.md#driver-cpu-by-stage) includes output inside each join. In the partsupp join the left columns are usually shared, but each matching supply cost comes from a row in the resident build. The [projection](../../src/RePark/Operators/Joins/JoinBuildProjection.cs) caches the most recent source column. Random matches can change the batch on nearly every row.

Test an array of 64 sliced decimal buffer views on the stack. Use it only for non-null Decimal128 input with two to 64 source batches, no unmatched rows and at least four output rows per source batch on average. Copy the 128-bit coefficients directly at the matching row indices and use the original type to reconstruct the output array. Keep the existing null, slice and unmatched handling on fallback. Require a repeatable time or CPU gain in complete actions alongside a measurable change in the gather. No reader, planner or spill limits change.

The trial passed 198 focused cases. Seven of them covered sliced Decimal128(38, 9) output, negative and wide coefficients, repeated keys, a missing outer match, late nulls, 64 and 65 source batches and the short batch fallback. Check both resident and bounded execution against independent expected rows. Every measured Q9 result matched the reference and all finished profiles released tracked bytes, queued batches and spill.

## Controls

Use the [same local host and generated data](overnight-reader-widths.md#inputs-and-method). A and AA use the same Release wheel. B adds the experimental gather. Driver A and Driver B add the same CPU counters to their corresponding engines. The engine in `11b7890` used for the trial matches `7778792`. All timings of complete actions use uninstrumented Release wheels. Each invocation used one DuckDB reference thread, four RePark execution lanes and readers, 8,192-row batches, 32,768 state rows, a 64 MiB memory limit and 1 GiB spill.

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| A and AA | `7778792` | `c570de8799d1fe1bab3d5ac1ae25e7102e72db26c9266550625ea87803b3f739` |
| B | `Trial` | `dd4fec361f48cf38e9e6446dbb249ecdc591607e87dbccf611eb6259b4772549` |
| Driver A | `A plus trace` | `edec3a338108c7aedac39d76d2ff4aab4e24fd49a7c718eb8bb8ee5f419e51ab` |
| Driver B | `B plus trace` | `b861e50bb3953f6da5b6296d6837f71a33e5039fe7494e417f2ca6f90859b42e` |
| SF 0.1 lineitem | 600,572 rows | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.1 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.1 orders | 150,000 rows | `cdef0144eddec6d6346298d993636700ae4f9c09db50b8ca8f8f945d92d9db3b` |
| SF 0.1 part | 20,000 rows | `c897b441a5bb73041cb1ac6618ea67f12c523891a8d6d989cc7b0bda1a01faae` |
| SF 0.1 partsupp | 80,000 rows | `7c818e4d70e200c5597d764610fe519760ac4c6c4d32844561ea6c018db5695b` |
| SF 0.1 supplier | 1,000 rows | `d2b497272114e56e9d65848514d635e9687ac65fcf8f3c5a68f48ab1709afbe6` |
| SF 0.5 lineitem | 2,999,671 rows | `886f1a2bb9cfcc6e312afa2c30cb96f63828970dedabfde8ae46e192a1f2fd62` |
| SF 0.5 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.5 orders | 750,000 rows | `64ebc4afdf93436641f26a4041ea9b5c8755baaf024f0e850a5ab27c71f51c1b` |
| SF 0.5 part | 100,000 rows | `0a9f9dd0da0fcf5305c093d83d8ae8356b49f42947dcefa98f6e1e14e67f4698` |
| SF 0.5 partsupp | 400,000 rows | `3583c0123b696852535133423ea4eff5222fcc68ed20684a28ed4944bdb9c04b` |
| SF 0.5 supplier | 5,000 rows | `2af63f450f188f5b55aa06a75339c059120040ccab43c39d672f31aef966f950` |

## Complete actions

Run both A B B A and B A A B, using AA in place of B for each control. Warm times average four session medians per side. MAD averages the median absolute deviation within each session. Cold averages the four first actions. Forward and reverse compare the two orders separately. Pull includes schema, and Python measures conversion. Times are milliseconds. Profile separately after 32 warm actions at SF 0.1 and 12 at SF 0.5 with five and four profiles respectively. CPU covers the entire worker. Decode sums across readers. Join self time and allocation cover the driving thread. Indexed and reused count build rows. Probed counts rows reaching Arrow join probes.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h9smallctrl | 9 | 120.8 / 117.4 | 15.9 / 12.6 | -8.9% | +3.2% | 236.9 / 238.1 | 120.1 / 116.7 | 0.5 / 0.5 | 193.4 / 190.0 | 81.1 / 73.3 | 7.3 / 8.5 |
| h9smallpair | 9 | 120.0 / 110.6 | 15.5 / 10.7 | -6.8% | -8.8% | 239.8 / 241.9 | 119.2 / 109.8 | 0.5 / 0.5 | 213.6 / 186.6 | 77.2 / 81.0 | 7.7 / 9.3 |
| h9midctrl | 9 | 472.9 / 458.9 | 36.9 / 48.9 | -10.5% | +5.1% | 570.8 / 568.4 | 472.3 / 458.3 | 0.5 / 0.5 | 700.7 / 754.6 | 263.3 / 258.2 | 34.5 / 35.2 |
| h9midpair | 9 | 494.8 / 477.5 | 54.1 / 61.1 | -11.4% | +4.7% | 546.7 / 530.7 | 494.1 / 476.8 | 0.5 / 0.5 | 784.6 / 716.6 | 257.4 / 259.1 | 38.9 / 35.4 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h9smallctrl | 9 | 12.6 / 12.6 | 12.3 / 12.3 | 18.1 / 16.6 | 8.0 / 8.0 | 286.8 / 314.3 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 621 |
| h9smallpair | 9 | 12.6 / 12.6 | 12.3 / 12.3 | 17.7 / 17.1 | 9.0 / 8.0 | 337.0 / 306.7 | 3.5 / 3.5 | 2.2 / 2.2 | 16.0 / 16.0 | 5171232.0 / 5171232.0 | 631 |
| h9midctrl | 9 | 55.6 / 55.7 | 53.9 / 53.9 | 33.1 / 34.2 | 32.5 / 34.5 | 365.2 / 368.1 | 7.6 / 7.6 | 2.2 / 2.2 | 48.0 / 48.0 | 25816000.0 / 25816000.0 | 878 |
| h9midpair | 9 | 55.7 / 55.7 | 53.9 / 53.9 | 33.8 / 34.5 | 35.0 / 33.5 | 355.5 / 350.0 | 7.6 / 7.6 | 2.2 / 2.2 | 48.0 / 48.0 | 25816000.0 / 25816000.0 | 875 |

| Study | Indexed | Reused | Probed | Resident | Text hits | Written B | Tracked B | Join self | Join MiB | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| h9smallctrl | 150,000 | 131,250 | 32,160 | 32,160 | 31,985 | 5,171,232 | 3,618,816 | 81.11 / 79.07 | 11.13 / 11.13 | 0.12 / 0.19 |
| h9smallpair | 150,000 | 131,250 | 32,160 | 32,160 | 31,985 | 5,171,232 | 3,618,816 | 86.73 / 74.17 | 11.13 / 11.13 | 0.21 / 0.00 |
| h9midctrl | 750,000 | 718,760 | 160,635 | 160,635 | 160,460 | 25,816,000 | 7,967,285 | 221.97 / 238.70 | 49.25 / 49.27 | 75.96 / 85.47 |
| h9midpair | 750,000 | 718,760 | 160,635 | 160,635 | 160,460 | 25,816,000 | 7,967,285 | 236.20 / 239.77 | 49.25 / 49.25 | 126.90 / 89.73 |

At SF 0.1 median warm actions averaged 120.0 / 110.6 ms. The changes were −6.8% and −8.8%, with controls at −8.9% and +3.2%. The gain in the first order was smaller than the control movement. Cold grew from 239.8 to 241.9 ms. Profile CPU fell from 213.6 to 186.6 ms and join self time from 86.73 to 74.17 ms. The same 150,000 orders entered the replay index and the same 32,160 probes reached it. Allocation and spill were effectively unchanged.

At SF 0.5 warm actions moved from 494.8 to 477.5 ms. The two orders changed by −11.4% and +4.7%, close to −10.5% and +5.1% with the same wheel. Cold declined from 546.7 to 530.7 ms. Profile CPU fell from 784.6 to 716.6 ms as JIT time dropped from 126.90 to 89.73 ms. Join self time rose by 3.57 ms. The [worker study](worker-cpu-at-scale.md) found large CPU swings during these early calls, so the short comparison cannot distinguish steady-state throughput.

## Repeated actions at SF 0.1

The 48 workers completed 4,656 verified actions. Fresh elapsed time improved beyond the control in both orders on calls 1–12 and 49–96. On the last 48 calls, fresh elapsed time fell from 84.2 to 79.1 ms, but CPU was unchanged in the forward order and fell 6.5% in reverse. Prestarted elapsed time rose from 78.8 to 81.1 ms. CPU rose 1.7% and 6.9% against control movement of +3.3% and −5.0%. Neither mode established a late CPU improvement.

Calls 25–48 got slower in both modes and both orders. Only the reverse fresh comparison exceeded its elapsed control. Separate runtime measurements reported higher compilation during that window, from 29.9 to 42.8 ms, alongside 12.8 MiB allocated per action on both sides. The control also saw increased compilation. First-action times varied considerably even with identical wheels.

Use four sessions per side per mode, one worker per session. Every worker ran the first action and 96 warm actions using the [action driver](tpch-cold-actions.md). A fresh action includes worker launch. A prestarted worker first parses two requests. The instrumented prestarted worker records separate runtime deltas. Each action must match the reference and the session must keep its PID, preserve the output schema and close all spill files. Timings average session medians with MAD within a session. For a first action, report the mean time and MAD across sessions. F and R describe the forward and reverse comparisons.

| Study | Launch with parse | Repeat parse | Tree peak MiB |
| --- | --- | --- | --- |
| Same | 40.2 / 40.1 | 1.2 / 1.2 | 608 |
| Change | 40.3 / 40.5 | 1.3 / 1.2 | 615 |

| Study | Mode | Action | Elapsed | MAD | F | R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Same | fresh | First | 330.5 / 322.9 | 20.2 / 28.2 | +16.2% | -19.4% | 327.5 / 319.6 | 502.5 / 490.0 | +23.9% | -24.8% | 135.3 / 135.6 |
| Same | fresh | 1–12 | 112.2 / 111.8 | 7.9 / 7.3 | -3.1% | +2.0% | 107.9 / 107.5 | 187.5 / 181.2 | -1.4% | -5.1% | 167.3 / 168.2 |
| Same | fresh | 13–24 | 124.7 / 130.9 | 8.7 / 9.5 | -1.6% | +10.8% | 120.1 / 126.3 | 213.8 / 226.2 | +1.2% | +9.9% | 200.2 / 200.1 |
| Same | fresh | 25–48 | 118.0 / 123.7 | 9.8 / 8.6 | +16.1% | -7.1% | 113.3 / 119.4 | 206.2 / 205.0 | +8.2% | -10.0% | 226.0 / 231.2 |
| Same | fresh | 49–96 | 79.6 / 81.4 | 9.1 / 10.8 | +4.7% | -0.2% | 76.1 / 77.2 | 150.0 / 153.8 | +8.3% | -3.3% | 247.5 / 252.8 |
| Same | prestarted | First | 296.2 / 351.6 | 13.2 / 13.2 | +9.6% | +29.2% | 291.8 / 347.6 | 375.0 / 425.0 | +12.0% | +14.7% | 133.9 / 135.6 |
| Same | prestarted | 1–12 | 123.2 / 103.2 | 9.7 / 8.9 | -14.1% | -18.1% | 118.7 / 98.9 | 203.8 / 180.0 | -4.0% | -18.2% | 175.5 / 168.1 |
| Same | prestarted | 13–24 | 133.4 / 132.8 | 9.6 / 13.7 | +13.7% | -12.4% | 128.8 / 128.2 | 230.0 / 221.2 | +4.7% | -11.2% | 201.3 / 195.5 |
| Same | prestarted | 25–48 | 111.2 / 130.7 | 7.5 / 10.1 | +13.5% | +22.1% | 107.0 / 125.5 | 193.8 / 215.0 | +4.8% | +18.1% | 231.1 / 229.8 |
| Same | prestarted | 49–96 | 79.9 / 80.5 | 7.4 / 8.9 | +3.9% | -2.3% | 76.1 / 76.9 | 150.0 / 148.8 | +3.3% | -5.0% | 249.9 / 250.7 |
| Change | fresh | First | 405.1 / 345.8 | 1.7 / 16.3 | -10.8% | -17.9% | 401.9 / 342.9 | 595.0 / 485.0 | -25.0% | -11.4% | 134.5 / 137.8 |
| Change | fresh | 1–12 | 125.7 / 116.5 | 12.5 / 10.3 | -5.5% | -9.2% | 121.1 / 112.0 | 198.8 / 187.5 | -1.2% | -10.4% | 173.0 / 174.7 |
| Change | fresh | 13–24 | 124.1 / 128.7 | 7.4 / 7.4 | +13.0% | -5.3% | 119.5 / 124.4 | 216.2 / 213.8 | +8.1% | -10.3% | 208.2 / 203.7 |
| Change | fresh | 25–48 | 108.5 / 117.1 | 9.9 / 9.7 | +2.7% | +12.9% | 104.1 / 112.6 | 183.8 / 193.8 | -1.4% | +12.3% | 237.7 / 228.1 |
| Change | fresh | 49–96 | 84.2 / 79.1 | 8.2 / 9.6 | -5.2% | -6.9% | 80.0 / 75.9 | 150.0 / 145.0 | +0.0% | -6.5% | 253.3 / 247.4 |
| Change | prestarted | First | 357.7 / 322.0 | 66.9 / 43.0 | -2.5% | -15.8% | 353.2 / 317.9 | 497.5 / 417.5 | -3.6% | -25.0% | 135.9 / 134.8 |
| Change | prestarted | 1–12 | 117.1 / 100.9 | 6.9 / 10.0 | -10.5% | -17.0% | 112.7 / 96.5 | 191.2 / 163.8 | -12.2% | -16.5% | 172.0 / 171.2 |
| Change | prestarted | 13–24 | 124.3 / 128.4 | 9.4 / 12.3 | +12.1% | -4.6% | 119.8 / 123.9 | 200.0 / 205.0 | +11.8% | -6.0% | 199.6 / 201.0 |
| Change | prestarted | 25–48 | 113.5 / 129.8 | 10.2 / 9.0 | +11.5% | +17.4% | 109.4 / 125.3 | 193.8 / 211.2 | +4.9% | +13.7% | 225.4 / 227.4 |
| Change | prestarted | 49–96 | 78.8 / 81.1 | 9.3 / 10.9 | +3.9% | +1.9% | 75.6 / 77.2 | 146.2 / 152.5 | +1.7% | +6.9% | 251.3 / 248.2 |

| Study | Action | Instrumented elapsed | CPU | Alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Same | First | 339.7 / 353.1 | 497.5 / 475.0 | 14.0 / 14.1 | 8.2 / 8.5 | 14.5 / 16.4 | 49.6 / 51.3 |
| Same | 1–12 | 121.4 / 104.9 | 197.5 / 172.5 | 12.9 / 12.9 | 9.9 / 9.2 | 15.3 / 13.8 | 27.4 / 20.5 |
| Same | 13–24 | 121.7 / 127.0 | 197.5 / 202.5 | 12.9 / 12.9 | 10.2 / 10.4 | 14.2 / 14.6 | 29.9 / 35.9 |
| Same | 25–48 | 117.0 / 131.0 | 198.8 / 223.8 | 12.8 / 12.8 | 9.9 / 10.5 | 13.7 / 14.9 | 36.2 / 50.9 |
| Same | 49–96 | 79.6 / 78.8 | 142.5 / 148.8 | 12.8 / 12.8 | 7.6 / 8.2 | 10.8 / 11.1 | 22.3 / 28.3 |
| Change | First | 314.7 / 267.8 | 402.5 / 352.5 | 14.1 / 14.1 | 8.5 / 6.2 | 15.6 / 14.8 | 46.8 / 48.6 |
| Change | 1–12 | 119.4 / 97.6 | 192.5 / 156.2 | 12.9 / 12.9 | 10.0 / 9.2 | 15.4 / 13.1 | 24.0 / 11.5 |
| Change | 13–24 | 141.0 / 115.4 | 237.5 / 200.0 | 12.9 / 12.8 | 11.0 / 10.0 | 16.0 / 14.5 | 49.7 / 34.7 |
| Change | 25–48 | 116.7 / 131.5 | 195.0 / 215.0 | 12.8 / 12.8 | 10.2 / 10.8 | 13.5 / 14.8 | 29.9 / 42.8 |
| Change | 49–96 | 78.3 / 81.8 | 140.0 / 150.0 | 12.8 / 12.8 | 8.5 / 8.6 | 11.4 / 11.4 | 21.8 / 27.4 |

## Output and replay on the driving thread

Add nested scopes around each build and probe, [column materialization](../../src/RePark/Operators/Joins/JoinProbe.cs) and [index replay](../../src/RePark/Operators/Joins/IndexedJoinReplay.cs). Within the partsupp join distinguish the gather of the right column from shared left columns. Within orders separate typed gathers on the left, Arrow IPC reads, index construction, full-block selection, probe and date output. Charge each interval only to the innermost scope. Read the current Linux thread CPU clock and managed allocation at each boundary. The number of right-column gathers includes fallbacks.

Use one separate diagnostic worker per side and scale. Calls are the median number of scope entries per warm action. Report exclusive CPU in milliseconds and median driver allocation per warm action in KiB. The short observation at SF 0.5 ends after call 24. The traces ran at different times, so they can locate work but cannot establish an end-to-end improvement.

| SF | Stage | Calls | First | 1–12 | 13–24 | 25–48 | 49–96 | KiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | Partsupp decimal | 74 | 1.40 / 0.72 | 1.48 / 0.79 | 1.57 / 1.20 | 3.63 / 1.40 | 3.52 / 0.58 | 522.16 / 522.16 |
| 0.1 | Partsupp shared | 444 | 0.30 / 0.31 | 0.33 / 0.32 | 0.35 / 0.34 | 0.34 / 0.35 | 0.28 / 0.28 | 69.38 / 69.38 |
| 0.1 | Orders decimals | 280 | 0.95 / 1.04 | 0.45 / 0.46 | 0.50 / 0.44 | 0.45 / 0.46 | 0.38 / 0.37 | 2060.69 / 2060.69 |
| 0.1 | Orders text | 70 | 0.48 / 0.49 | 0.56 / 0.54 | 1.39 / 1.37 | 1.25 / 1.35 | 0.39 / 0.39 | 364.12 / 364.12 |
| 0.1 | Build IPC | 72 | 1.60 / 1.62 | 0.80 / 0.81 | 1.08 / 1.02 | 1.07 / 1.04 | 0.69 / 0.87 | 51.00 / 51.00 |
| 0.1 | Index replay | 8 | 2.43 / 2.37 | 1.24 / 1.24 | 2.97 / 2.97 | 2.98 / 3.18 | 2.05 / 3.20 | 5.24 / 5.24 |
| 0.1 | Probe IPC | 78 | 2.86 / 2.99 | 2.71 / 2.68 | 3.91 / 3.06 | 4.02 / 3.91 | 2.51 / 2.97 | 418.41 / 418.41 |
| 0.1 | Complete blocks | 134 | 2.96 / 2.86 | 9.26 / 9.00 | 4.96 / 1.47 | 1.70 / 1.47 | 1.52 / 1.39 | 48.75 / 48.75 |
| 0.1 | Probe replay | 78 | 2.31 / 2.36 | 0.94 / 0.90 | 1.99 / 1.93 | 1.94 / 1.97 | 0.83 / 0.88 | 610.88 / 610.88 |
| 0.1 | Order date | 70 | 0.15 / 0.17 | 0.11 / 0.11 | 0.14 / 0.13 | 0.13 / 0.13 | 0.09 / 0.09 | 140.95 / 140.95 |
| 0.5 | Partsupp decimal | 367 | 19.53 / 10.57 | 28.03 / 16.68 | 16.53 / 8.55 | – | – | 2620.91 / 2610.06 |
| 0.5 | Partsupp shared | 2936 | 2.20 / 2.13 | 2.12 / 2.13 | 1.87 / 1.82 | – | – | 470.22 / 470.22 |
| 0.5 | Orders decimals | 1344 | 3.08 / 3.08 | 2.82 / 3.09 | 2.48 / 2.43 | – | – | 10281.56 / 10281.56 |
| 0.5 | Orders text | 336 | 2.20 / 2.25 | 6.08 / 5.88 | 1.91 / 1.86 | – | – | 1813.30 / 1813.30 |
| 0.5 | Build IPC | 336 | 4.24 / 4.01 | 4.24 / 4.10 | 2.84 / 2.82 | – | – | 221.22 / 221.22 |
| 0.5 | Index replay | 24 | 8.87 / 8.79 | 20.37 / 18.13 | 6.59 / 10.15 | – | – | 22.18 / 22.18 |
| 0.5 | Probe IPC | 360 | 11.86 / 11.27 | 15.17 / 15.11 | 9.93 / 10.07 | – | – | 1481.62 / 1481.62 |
| 0.5 | Complete blocks | 658 | 34.73 / 39.16 | 7.51 / 7.46 | 6.66 / 6.56 | – | – | 146.25 / 146.25 |
| 0.5 | Probe replay | 360 | 5.85 / 5.92 | 5.76 / 5.76 | 3.15 / 3.28 | – | – | 1136.99 / 1136.99 |
| 0.5 | Order date | 336 | 0.62 / 0.60 | 0.53 / 0.61 | 0.44 / 0.42 | – | – | 701.03 / 701.03 |

The cost of gathering the partsupp decimal fell in both diagnostics. At SF 0.1 the median dropped from 3.52 to 0.58 ms over calls 49–96, with the same 74 gathers and 522 KiB allocated. At SF 0.5 it moved from 28.03 to 16.68 ms on calls 1–12 and from 16.53 to 8.55 ms on calls 13–24. The number of gathers rose to 367 per action at this scale. The other left columns on that join were shared.

The order join still has separate costs. At SF 0.1 the late cost of replaying the build index rose from 2.05 to 3.20 ms. At SF 0.5 it rose from 6.59 to 10.15 ms in calls 13–24. The actual date gather took less than one millisecond in both traces. Instrumentation affects runtime scheduling and compilation. Check the index build and probe IPC separately before attributing a change in whole-worker CPU to the decimal gather.

## Reproduction

Use the [study function and RAM-backed setup](overnight-reader-widths.md#reproduce), with locked dependencies and a private executable tmpfs for generated tables, scratch, builds and spill. Use the offline wrapper and supervisor with at least 60 GiB available RAM and 32 GiB free on each volume. Use separate installations of A for the control. Keep the benchmark harness at `9c3b7ad` or later to set the reference thread count independently.

```bash
cpus=(16 17 18 19)
study h9smallctrl "$A" "$AA" .1 32 5 9 9 --duckdb-threads 1
study h9smallpair "$A" "$B" .1 32 5 9 9 --duckdb-threads 1
study h9midctrl "$A" "$AA" .5 12 4 9 9 --duckdb-threads 1
study h9midpair "$A" "$B" .5 12 4 9 9 --duckdb-threads 1
```

For the long sessions follow the [worker command](worker-cpu-at-scale.md#reproduction) with `--scale-factor .1`. Compare A / AA and A / B with the same 96 warm actions per session.

For the diagnostics use the [same trace method](late-session-join-cpu.md#reproduction) on four separate physical cores. Set warm actions to 96 at SF 0.1 and 24 at SF 0.5. Collect three additional profiles in each run. Extend the nested timers around each column built by `JoinProbe`, labeling the shared views, individual Arrow types on the left and the resident or single-column source on the right.

To reproduce B, add a helper in `GatherJoinFixedIds<T>` after the one-batch path and before the last-source cache. Limit the specialization to `Int128`. Apply the batch and row limits above and skip the helper when the match IDs contain −1. Fill an inline array of 64 `ReadOnlyMemory<byte>` views from buffer 1, slicing at `16 * Offset` for `16 * Length` bytes. Return to the existing path if any batch has a null. For each match ID, use its build entry to index the view by batch and its span of 128-bit coefficients by row. Store that coefficient in the existing output buffer. Check cancellation every 1,024 matches and publish with no validity bitmap. Leave the general path unchanged.
