# Filtering spill probes before copying columns

The [initial Q3 study](overnight-reader-widths.md#q3-regression-and-reader-count) identified two different execution paths. This change targets memory allocation at SF 0.25 where the first build spills. The SF 0.1 resident regression remains open.

## Execution change

Reuse the completed [spill Bloom filter](../../src/RePark/Operators/Joins/JoinRuntimeFilter.cs) while the scan still holds an array of matching positions. Discard definite misses before gathering Arrow columns. The existing planner must have offered a scan selection for a single integer key. Its selectivity limit applies to the full build row count, including duplicates. Require a spilled inner build with its filter enabled and available. No additional index is allocated. The new loop compacts matching positions in place and checks cancellation every 1,024 rows.

The [join](../../src/RePark/Operators/Joins/JoinSpill.cs) borrows the filter only during probe staging. Scan reuse can return an unfiltered prefix. Continue checking all survivors there and count only the early rejections at selection. Replay verifies complete keys and duplicate multiplicity. Resident joins, composite keys and joins that preserve unmatched probe rows retain the previous behavior. Decoder, scheduling, budget and spill format defaults are unchanged.

## Focused measurements

Use the [baseline environment, inputs and methods](overnight-reader-widths.md#inputs-and-method). A and AA are two installs of `cac82cf`. B is the Release build of `137effa`, wheel SHA-256 `df591ed4ec3156c03075b7ea4cbd0ee36e522aba881fff9f06d8d92328d50fab`. A second build produced an identical wheel. Compare A / B except for the unchanged-wheel pairs A / AA. Each pair alternates A B B A and B A A B. Reverse the query list in the second order. Use full reference results and identical files, row counts and schema. All profiles released tracked memory, queue and spill.

Run at SF 0.25 with four readers and four execution lanes. The first pairs (same3 and best3) used 11 warm calls and three separate profiles per session on Q3. The longer pairs (repeatbase3 and repeat3) used 24 warm calls and five profiles on Q3 and Q6. Times are ms. Warm and MAD are averages of within-session medians and median absolute deviations. Forward and reverse show changes in warm time, with positive slower. Pull is cumulative to first batch, Python is conversion, CPU covers the profiled process and decoder time sums across threads.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| same3 | 3 | 217.2 / 218.4 | 20.5 / 17.4 | -13.2% | +16.9% | 1540.2 / 1284.9 | 216.9 / 218.1 | 0.1 / 0.1 | 335.5 / 335.6 | 115.2 / 114.0 | 29.6 / 27.2 |
| best3 | 3 | 221.9 / 218.3 | 20.4 / 21.0 | -7.9% | +4.9% | 798.3 / 1237.3 | 221.4 / 218.0 | 0.1 / 0.1 | 325.7 / 287.3 | 113.0 / 106.9 | 41.4 / 36.1 |
| repeatbase3 | 3 | 208.8 / 206.2 | 19.3 / 27.7 | -5.7% | +4.2% | 486.5 / 473.4 | 208.4 / 205.8 | 0.1 / 0.1 | 255.3 / 249.9 | 108.2 / 100.1 | 21.5 / 23.5 |
| repeatbase3 | 6 | 41.8 / 42.4 | 3.6 / 4.0 | +7.0% | -3.9% | 230.9 / 357.4 | 41.5 / 42.1 | 0.1 / 0.1 | 86.2 / 86.5 | 53.0 / 53.0 | 18.4 / 15.2 |
| repeat3 | 3 | 222.2 / 188.5 | 20.0 / 16.9 | -14.1% | -16.1% | 402.0 / 481.4 | 221.8 / 188.1 | 0.1 / 0.1 | 260.3 / 233.9 | 94.0 / 93.9 | 30.0 / 32.0 |
| repeat3 | 6 | 45.4 / 46.1 | 4.9 / 7.4 | -2.5% | +6.0% | 267.3 / 237.2 | 45.1 / 45.9 | 0.1 / 0.1 | 91.6 / 84.0 | 57.1 / 55.5 | 20.9 / 18.1 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| same3 | 3 | 68.9 / 68.9 | 68.3 / 68.3 | 31.1 / 34.7 | 6.0 / 6.5 | 208.3 / 204.1 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 769 |
| best3 | 3 | 68.9 / 38.8 | 68.3 / 38.2 | 35.3 / 35.5 | 7.0 / 4.5 | 264.1 / 262.7 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 770 |
| repeatbase3 | 3 | 68.9 / 68.9 | 68.3 / 68.3 | 31.9 / 32.6 | 6.5 / 7.0 | 300.0 / 277.7 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 771 |
| repeatbase3 | 6 | 0.6 / 0.6 | 0.2 / 0.2 | 8.5 / 9.2 | 12.5 / 13.0 | 225.9 / 202.9 | 0.0 / 0.0 | 1.6 / 1.6 | 0.0 / 0.0 | 0.0 / 0.0 | 771 |
| repeat3 | 3 | 68.9 / 38.8 | 68.3 / 38.2 | 34.3 / 31.3 | 6.0 / 6.0 | 274.8 / 279.4 | 10.7 / 10.7 | 1.4 / 1.4 | 16.0 / 16.0 | 1344672.0 / 1344672.0 | 770 |
| repeat3 | 6 | 0.6 / 0.6 | 0.2 / 0.2 | 10.5 / 9.4 | 15.0 / 13.5 | 220.0 / 200.7 | 0.0 / 0.0 | 1.6 / 1.6 | 0.0 / 0.0 | 0.0 / 0.0 | 770 |

The first warm comparison split by order and the same-wheel changes were larger. In the longer comparison warm Q3 fell from 222.2 to 188.5 ms (15.2%). Both orders improved more than the corresponding control movement. Profile CPU fell from 260.3 to 233.9 ms. Q6 split by order. Q3 cold time rose in both comparisons. The longer run had one first action per leg with a range of 351–478 ms on A and 336–594 ms on B. Check the separate first-action runs below before drawing a startup conclusion.

The clearest result is a consistent reduction in allocation. Across all 32 Q3 profiles per build in the two candidate comparisons, the worker allocated 68.83–69.05 MiB on A and 38.74–38.98 MiB on B. In the repeat, median lineitem driver allocation fell from 31.25 to 0.77 MiB. Join allocation rose from 29.53 to 29.92 MiB as 10,858 survivors entered packing. Worker peak RSS rose 4.6 MiB. Use this as an allocation improvement with unchanged tracked and spill peaks.

Every profile examined 810,212 predicate survivors and counted 799,354 definite rejections. The lineitem scan now emitted 10,858 rows instead of 810,212. Exact replay still produced 7,816 joined rows, 2,931 groups and ten results. The 16 runs wrote 1,344,672 bytes on both builds. In the longer run median join self time moved from 77.2 to 76.0 ms and lineitem self time from 44.2 to 44.3 ms. These profiled times cannot by themselves explain the wall-time change.

## First actions and session age

The [worker driver](tpch_cold_actions.py) verifies the complete result and checks for leftover spill files. Each worker keeps the same process ID across calls. Use A B B A followed by B A A B. Time and CPU F and R indicate percent changes in each order. Report means of session medians in milliseconds with first action numbered 0. The process CPU resolution is 10 ms. RSS is sampled after the call. Separate prestarted workers collect runtime deltas. Their JIT and pause values can overlap the measured actions. OS runnable-wait data were unavailable. Each query used its own four physical cores on a shared host.

### Q3 at SF 0.25

Use three fresh and three prestarted sessions per invocation, 12 per build and mode.
Launch with first parse averaged 40.5 / 40.9 ms and repeat parse 1.2 / 1.2 ms. Peak sampled process tree reached 748 MiB.

| Mode | Call | Elapsed | Time F | Time R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| fresh | 0 | 415.2 / 366.6 | -18.5% | -4.9% | 414.0 / 365.5 | 515.0 / 443.3 | -17.8% | -10.3% | 163.9 / 169.8 |
| fresh | 1–2 | 217.6 / 190.0 | -26.1% | +1.8% | 216.9 / 189.2 | 320.8 / 283.3 | -28.3% | +7.6% | 183.6 / 192.6 |
| prestarted | 0 | 336.5 / 341.9 | -9.9% | +13.4% | 335.8 / 341.2 | 430.0 / 440.8 | -16.5% | +22.8% | 169.5 / 170.3 |
| prestarted | 1–2 | 196.3 / 204.1 | -2.5% | +10.4% | 195.5 / 203.4 | 304.6 / 295.4 | -8.6% | +2.8% | 187.0 / 188.5 |

This repeat favored B on fresh workers in both orders. Prestarted workers split by order and averaged 5.4 ms slower. The matrix and fresh-worker results disagree. Treat startup as unresolved.

### Q21 startup at SF 0.1

Use two sessions per invocation per mode, eight per build and mode.
Launch with first parse averaged 41.7 / 41.1 ms and repeat parse 1.3 / 1.3 ms. Peak sampled process tree reached 615 MiB.

| Mode | Call | Elapsed | Time F | Time R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| fresh | 0 | 308.8 / 305.3 | -3.8% | +1.7% | 305.0 / 301.7 | 406.2 / 366.2 | -14.9% | -3.5% | 129.6 / 139.7 |
| fresh | 1–8 | 118.2 / 118.4 | -4.3% | +4.8% | 114.2 / 114.6 | 196.2 / 185.6 | -12.0% | +2.0% | 159.7 / 166.2 |
| prestarted | 0 | 257.7 / 262.7 | +8.8% | -4.8% | 253.8 / 258.6 | 343.8 / 315.0 | +3.0% | -18.9% | 137.2 / 135.0 |
| prestarted | 1–8 | 119.9 / 113.7 | -10.6% | +1.0% | 115.6 / 109.8 | 188.8 / 182.5 | -7.0% | +0.7% | 168.6 / 169.3 |

| Instrumented call | Elapsed | CPU | Alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- |
| 0 | 279.1 / 261.9 | 355.0 / 330.0 | 22.0 / 22.0 | 9.8 / 10.1 | 16.6 / 16.5 | 64.0 / 65.1 |
| 1–8 | 112.8 / 114.7 | 180.6 / 181.2 | 19.0 / 19.1 | 10.0 / 10.0 | 14.1 / 14.1 | 5.7 / 7.1 |

Fresh first-action time shifted by −3.5 ms and prestarted time by +5.0 ms. Each split by order. The separate runtime sessions measured about 65 ms of first-action compilation and 16.5 ms of pauses on B. The first parse alone does not explain startup. Keep Q21 startup open and separate first-use compilation of the distinct-count and replay paths from worker launch.

### Q9 at SF 0.1

Use one session per invocation per mode, four per build and mode. Each window is inclusive.
Launch with first parse averaged 41.6 / 42.0 ms and repeat parse 1.3 / 1.9 ms. Peak sampled process tree reached 605 MiB.

| Mode | Call | Elapsed | Time F | Time R | First pull | CPU | CPU F | CPU R | RSS MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| fresh | 0 | 266.3 / 286.5 | +13.7% | +1.2% | 263.0 / 283.5 | 317.5 / 345.0 | +16.4% | +0.0% | 170.2 / 165.9 |
| fresh | 1–12 | 138.6 / 129.7 | -6.6% | -6.2% | 134.0 / 125.1 | 222.5 / 200.0 | -15.3% | -3.7% | 216.2 / 218.0 |
| fresh | 13–24 | 151.8 / 144.2 | -8.6% | -1.5% | 147.4 / 139.3 | 245.0 / 233.8 | -8.9% | +0.0% | 258.7 / 263.5 |
| fresh | 25–48 | 122.1 / 128.2 | +7.5% | +2.7% | 117.8 / 123.4 | 198.8 / 208.8 | +1.3% | +8.7% | 295.1 / 300.7 |
| fresh | 49–96 | 82.4 / 82.9 | +3.8% | -2.6% | 78.4 / 79.3 | 155.0 / 157.5 | +1.6% | +1.7% | 299.2 / 306.6 |
| prestarted | 0 | 240.5 / 230.1 | -6.6% | -1.8% | 236.6 / 225.5 | 277.5 / 267.5 | +1.8% | -8.9% | 168.9 / 169.3 |
| prestarted | 1–12 | 128.7 / 120.1 | -4.0% | -9.5% | 124.0 / 115.3 | 201.2 / 188.8 | -5.0% | -7.4% | 236.3 / 228.2 |
| prestarted | 13–24 | 138.6 / 146.7 | +12.5% | -0.5% | 134.1 / 142.1 | 217.5 / 232.5 | +11.6% | +2.3% | 261.7 / 268.5 |
| prestarted | 25–48 | 126.5 / 127.4 | +2.1% | -0.6% | 122.3 / 122.9 | 206.2 / 208.8 | +4.9% | -2.4% | 295.5 / 303.7 |
| prestarted | 49–96 | 82.3 / 81.4 | +0.6% | -2.8% | 78.8 / 77.4 | 155.0 / 153.8 | -1.6% | +0.0% | 300.9 / 315.7 |

| Instrumented call | Elapsed | CPU | Alloc MiB | Gen2 | Pause | JIT |
| --- | --- | --- | --- | --- | --- | --- |
| 0 | 218.6 / 221.2 | 260.0 / 265.0 | 16.9 / 16.9 | 6.8 / 6.0 | 14.4 / 14.2 | 45.3 / 47.1 |
| 1–12 | 135.9 / 115.2 | 207.5 / 181.2 | 15.7 / 15.7 | 9.4 / 8.8 | 15.2 / 13.8 | 30.0 / 22.0 |
| 13–24 | 142.6 / 143.6 | 226.2 / 227.5 | 15.7 / 15.7 | 10.8 / 10.6 | 15.9 / 16.1 | 41.3 / 38.5 |
| 25–48 | 132.5 / 147.0 | 222.5 / 233.8 | 15.7 / 15.7 | 10.5 / 10.8 | 14.8 / 15.4 | 46.6 / 51.3 |
| 49–96 | 84.0 / 82.5 | 151.2 / 156.2 | 15.7 / 15.7 | 8.6 / 8.0 | 11.9 / 11.7 | 28.5 / 34.9 |

Fresh-worker CPU on calls 49–96 rose from 155.0 to 157.5 ms, with both orders slightly higher. The shift is smaller than one per-action CPU counter tick. Prestarted workers moved from 155.0 to 153.8 ms. Late elapsed time split in both modes. Fresh first actions rose by 20.2 ms and fresh calls 25–48 used 10.0 ms more CPU. The late prestarted RSS average rose 14.8 MiB despite similar instrumented managed allocation. Preserve the early, middle and late windows when profiling replay and output. These results do not establish a Q9 improvement.

## Full suites

At SF 0.1 both 22-query suites used three warm calls and one profile per query per session. Serial used one lane and reader and disabled spill. Bounded used four lanes and readers with 64 MiB of tracked memory, 32,768 state rows and a 1 GiB spill limit. All 352 query results across 16 sessions passed. No query changed spill run counts, spill bytes, filter probe or rejection counts, or packed probe rows. Shared-host activity included concurrent tests and builds on separate CPU sets. Very short timings are noisy. The serial warm sum fell 8.8% and the bounded sum rose 5.2%. The short runs provide regression checks, with no overall performance claim.

| Mode | Warm sum ms | Cold sum ms | Profile CPU sum ms | Worker allocation sum MiB | Max worker RSS MiB | Max tracked MiB | Max queued MiB | Max spill MiB | Sampled tree MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 1144 / 1043 | 6545 / 5745 | 964 / 967 | 188.9 / 188.9 | 158.8 / 178.3 | 58.46 / 58.46 | 0 / 0 | 0 / 0 | 626 |
| Bounded | 1703 / 1791 | 6480 / 6601 | 2148 / 2355 | 162.5 / 162.1 | 203.3 / 228.1 | 8.45 / 8.45 | 3.25 / 3.25 | 4.93 / 4.93 | 612 |

### Serial

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 63.55 / 64.54 | 0.63 / 1.01 | +4.0% | -0.9% | 280.65 / 314.32 | 65.03 / 65.31 | 0.46 / 0.46 |
| 2 | 19.59 / 19.90 | 2.01 / 1.51 | -6.7% | +10.8% | 190.68 / 258.31 | 17.65 / 18.85 | 6.09 / 6.09 |
| 3 | 53.30 / 49.36 | 9.09 / 8.43 | -34.3% | +34.8% | 245.24 / 235.86 | 45.41 / 40.18 | 16.46 / 16.46 |
| 4 | 28.66 / 29.86 | 2.74 / 3.41 | +11.9% | -4.7% | 221.31 / 219.34 | 26.70 / 27.92 | 7.35 / 7.35 |
| 5 | 48.18 / 39.12 | 11.76 / 0.81 | +5.6% | -34.4% | 339.97 / 255.15 | 39.88 / 48.87 | 3.86 / 3.86 |
| 6 | 25.88 / 30.09 | 1.21 / 3.52 | +4.5% | +27.8% | 180.79 / 220.46 | 26.30 / 27.24 | 0.24 / 0.24 |
| 7 | 58.18 / 49.16 | 14.13 / 4.90 | -36.7% | +18.6% | 285.05 / 291.92 | 44.72 / 46.36 | 12.71 / 12.71 |
| 8 | 72.06 / 56.16 | 17.20 / 0.93 | -21.1% | -23.0% | 390.37 / 238.38 | 55.00 / 55.21 | 6.09 / 6.09 |
| 9 | 76.07 / 67.21 | 10.38 / 1.45 | -20.9% | +0.1% | 609.29 / 272.08 | 67.90 / 69.16 | 7.62 / 7.61 |
| 10 | 96.15 / 60.62 | 37.37 / 1.59 | -41.5% | -31.3% | 485.95 / 249.34 | 67.08 / 58.64 | 12.89 / 12.89 |
| 11 | 34.28 / 27.45 | 7.46 / 2.04 | -34.3% | +2.8% | 240.80 / 180.29 | 32.91 / 21.77 | 3.70 / 3.70 |
| 12 | 45.78 / 47.44 | 1.04 / 1.60 | -1.3% | +8.7% | 248.81 / 338.26 | 45.20 / 45.74 | 1.84 / 1.84 |
| 13 | 62.81 / 58.56 | 19.72 / 14.52 | -14.1% | +1.9% | 255.30 / 167.17 | 43.71 / 45.23 | 8.75 / 8.75 |
| 14 | 48.05 / 46.10 | 8.17 / 12.54 | -42.6% | +61.9% | 312.02 / 205.38 | 33.37 / 33.28 | 2.10 / 2.10 |
| 15 | 30.49 / 23.85 | 7.80 / 0.31 | -36.6% | +1.4% | 319.28 / 359.21 | 24.81 / 24.50 | 2.80 / 2.80 |
| 16 | 16.84 / 18.47 | 4.59 / 5.03 | -31.0% | +71.6% | 210.58 / 286.87 | 12.78 / 23.32 | 2.89 / 2.89 |
| 17 | 60.98 / 72.11 | 2.48 / 16.94 | -4.1% | +39.3% | 301.20 / 291.56 | 63.43 / 58.83 | 18.78 / 18.78 |
| 18 | 58.51 / 52.20 | 11.62 / 5.18 | -25.5% | +4.3% | 297.01 / 334.79 | 46.49 / 47.87 | 22.95 / 22.95 |
| 19 | 104.10 / 86.05 | 27.39 / 2.91 | -50.8% | +39.8% | 286.36 / 269.10 | 65.14 / 64.59 | 2.53 / 2.53 |
| 20 | 42.76 / 43.36 | 1.83 / 2.39 | -2.7% | +5.5% | 262.00 / 244.69 | 43.84 / 43.65 | 12.18 / 12.18 |
| 21 | 65.48 / 67.61 | 2.86 / 3.70 | -4.9% | +11.1% | 339.08 / 298.66 | 62.92 / 66.86 | 29.83 / 29.82 |
| 22 | 32.07 / 34.18 | 0.38 / 1.61 | +2.7% | +10.4% | 243.30 / 213.72 | 33.67 / 33.64 | 6.80 / 6.80 |

### Bounded

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 67.11 / 88.58 | 20.81 / 32.24 | -23.3% | +131.0% | 377.84 / 402.32 | 108.93 / 120.13 | 0.56 / 0.54 |
| 2 | 82.75 / 76.58 | 8.40 / 11.23 | -20.2% | +8.9% | 243.91 / 260.30 | 101.97 / 94.78 | 15.35 / 15.31 |
| 3 | 47.13 / 45.76 | 4.48 / 9.73 | -26.3% | +21.3% | 309.85 / 282.75 | 54.67 / 63.79 | 5.44 / 5.43 |
| 4 | 52.51 / 38.18 | 21.02 / 4.77 | -51.8% | +19.2% | 255.47 / 285.53 | 52.18 / 54.74 | 1.08 / 1.06 |
| 5 | 65.41 / 51.80 | 12.56 / 1.73 | -35.1% | -4.3% | 336.02 / 334.06 | 109.16 / 103.18 | 6.95 / 6.83 |
| 6 | 30.47 / 54.91 | 5.99 / 20.48 | +68.6% | +96.5% | 268.55 / 249.95 | 52.30 / 45.33 | 0.29 / 0.33 |
| 7 | 54.18 / 41.84 | 3.52 / 4.13 | -27.0% | -18.4% | 304.32 / 288.77 | 68.37 / 73.42 | 4.90 / 4.90 |
| 8 | 77.33 / 60.87 | 19.44 / 11.66 | -23.1% | -18.8% | 269.35 / 305.17 | 71.69 / 78.46 | 6.82 / 6.71 |
| 9 | 209.29 / 136.96 | 31.69 / 9.52 | -36.2% | -32.8% | 369.22 / 377.49 | 208.61 / 192.14 | 15.48 / 15.67 |
| 10 | 138.69 / 115.06 | 14.67 / 9.98 | -30.9% | +3.1% | 561.96 / 335.43 | 139.43 / 239.41 | 11.22 / 11.23 |
| 11 | 64.02 / 56.02 | 4.68 / 4.76 | -1.7% | -29.4% | 207.69 / 220.35 | 57.09 / 47.89 | 4.19 / 4.19 |
| 12 | 74.57 / 52.88 | 21.81 / 7.55 | -51.9% | +9.0% | 313.84 / 227.46 | 123.16 / 84.09 | 1.30 / 1.30 |
| 13 | 71.23 / 110.21 | 2.42 / 23.48 | +51.1% | +58.3% | 225.20 / 245.60 | 131.59 / 160.74 | 26.25 / 26.28 |
| 14 | 56.72 / 50.58 | 5.11 / 2.63 | +0.7% | -16.6% | 221.52 / 273.48 | 51.07 / 51.74 | 4.07 / 4.16 |
| 15 | 25.29 / 73.41 | 4.78 / 22.23 | +205.1% | +180.9% | 204.78 / 247.57 | 42.82 / 69.29 | 3.31 / 3.28 |
| 16 | 51.77 / 75.97 | 1.82 / 10.63 | +14.6% | +79.9% | 250.59 / 235.69 | 55.29 / 62.66 | 8.15 / 8.15 |
| 17 | 58.35 / 144.11 | 8.21 / 18.82 | +223.6% | +73.1% | 239.23 / 298.45 | 103.68 / 131.76 | 2.41 / 2.43 |
| 18 | 150.04 / 181.52 | 5.47 / 21.94 | +50.4% | +0.9% | 311.37 / 355.62 | 206.18 / 222.32 | 6.38 / 6.54 |
| 19 | 78.17 / 74.77 | 17.38 / 18.87 | -10.3% | +3.7% | 221.57 / 393.80 | 102.61 / 101.33 | 2.59 / 2.63 |
| 20 | 72.20 / 77.03 | 29.50 / 26.76 | -31.0% | +101.2% | 457.46 / 325.89 | 71.55 / 88.35 | 9.75 / 9.14 |
| 21 | 125.54 / 128.15 | 20.74 / 13.44 | -10.5% | +19.0% | 306.62 / 439.22 | 182.88 / 224.93 | 18.96 / 18.96 |
| 22 | 50.52 / 56.00 | 11.36 / 8.52 | +19.7% | +4.5% | 223.69 / 216.20 | 53.05 / 44.99 | 7.02 / 7.03 |

## Regression checks

Serial Q6 and Q22 rose in both orders. Bounded Q6, Q13, Q15, Q16, Q17, Q18 and Q22 also rose in both orders. None used the spill filter. Repeat those queries with controls, including resident Q3, Q7, Q8, Q9 and Q21 in bounded mode. Use 18 warm calls in serial and 12 in bounded, with three profiles. The F and R columns show percent changes by order. The remaining columns compare A / B in ms and MiB.

| Mode | Q | Control F | Control R | Change F | Change R | Warm | Cold | CPU | Alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 6 | -1.7% | -0.7% | -0.2% | +1.1% | 24.6 / 24.7 | 181.2 / 196.8 | 26.8 / 26.9 | 0.2 / 0.2 |
| Serial | 22 | -1.4% | +1.9% | +0.4% | +1.5% | 32.0 / 32.3 | 249.3 / 295.3 | 32.9 / 32.1 | 6.8 / 6.8 |
| Bounded | 3 | -2.6% | +5.4% | +0.9% | -21.6% | 34.0 / 30.1 | 340.3 / 218.3 | 63.7 / 60.1 | 5.4 / 5.4 |
| Bounded | 6 | +2.0% | -6.0% | -12.6% | +4.5% | 23.4 / 22.4 | 210.0 / 182.3 | 40.9 / 41.1 | 0.3 / 0.3 |
| Bounded | 7 | -12.9% | +12.5% | -19.3% | -0.8% | 41.2 / 36.8 | 267.5 / 222.0 | 68.8 / 69.8 | 4.9 / 4.9 |
| Bounded | 8 | -7.0% | +6.8% | -13.7% | +11.2% | 44.2 / 43.4 | 281.3 / 235.8 | 79.4 / 82.7 | 6.6 / 6.6 |
| Bounded | 9 | +13.6% | +0.5% | -0.4% | -15.5% | 141.8 / 130.5 | 316.5 / 254.9 | 225.1 / 205.1 | 15.5 / 15.5 |
| Bounded | 13 | +1.5% | -9.1% | -7.3% | +10.1% | 86.6 / 87.3 | 238.5 / 181.9 | 125.6 / 121.9 | 26.2 / 26.3 |
| Bounded | 15 | +8.6% | +3.5% | -22.4% | +4.6% | 20.7 / 18.6 | 213.9 / 163.1 | 39.8 / 36.5 | 3.3 / 3.3 |
| Bounded | 16 | -21.4% | -19.7% | -8.3% | +9.9% | 88.0 / 88.5 | 208.1 / 199.9 | 103.8 / 100.2 | 8.2 / 8.2 |
| Bounded | 17 | +28.0% | +8.9% | +0.3% | -23.7% | 51.4 / 44.9 | 288.4 / 183.2 | 107.1 / 113.6 | 2.4 / 2.4 |
| Bounded | 18 | +1.5% | +38.6% | +34.2% | +43.6% | 119.8 / 166.3 | 295.4 / 247.3 | 231.3 / 258.7 | 6.4 / 6.4 |
| Bounded | 21 | +9.4% | -4.6% | -15.2% | +1.5% | 118.4 / 109.7 | 314.7 / 272.8 | 208.1 / 191.6 | 18.7 / 18.7 |
| Bounded | 22 | +24.6% | +30.8% | -5.9% | -2.4% | 51.7 / 49.6 | 202.1 / 187.1 | 58.7 / 58.8 | 7.0 / 7.0 |

Serial Q6 split on repeat. Serial Q22 rose by 0.4% and 1.5%, within the magnitude of the controls. In bounded mode Q6, Q13, Q15, Q16 and Q17 split and Q22 reversed. Q18 remained slower by 34.2% and 43.6%. The other guard queries did not show a consistent slowdown.

### Q18 in isolation

Check Q18 on a separate set of four cores. Use 22 warm calls with four profiles, then 32 warm calls with four profiles. The unchanged-wheel controls use the same lengths.

| Pair | Q | Warm | MAD | Forward | Reverse | Cold | Pull | Python | CPU | Decode | Wait |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q18same | 18 | 134.8 / 167.2 | 21.4 / 34.7 | +65.0% | -10.1% | 267.7 / 243.7 | 134.4 / 166.8 | 0.1 / 0.1 | 212.0 / 250.4 | 54.1 / 55.2 | 4.6 / 5.3 |
| q18repeat | 18 | 128.4 / 151.5 | 26.1 / 32.9 | +3.5% | +43.9% | 240.5 / 262.0 | 128.1 / 151.2 | 0.1 / 0.1 | 188.7 / 168.6 | 53.9 / 56.2 | 5.8 / 5.6 |
| q18final | 18 | 131.3 / 126.2 | 28.6 / 31.8 | -2.9% | -5.0% | 246.1 / 240.0 | 130.9 / 125.8 | 0.1 / 0.1 | 163.1 / 146.7 | 55.6 / 53.3 | 4.6 / 6.1 |
| q18noise | 18 | 123.7 / 129.2 | 28.3 / 27.6 | -9.7% | +18.9% | 238.5 / 239.5 | 123.3 / 128.9 | 0.1 / 0.1 | 156.4 / 172.7 | 54.1 / 53.2 | 6.5 / 4.2 |

MiB except pause (ms), Gen2 collections, spill runs and peak spill bytes. Worker allocation includes other threads. Driver allocation sums exclusive operator counters. RSS and tracked peaks are maxima, tree RSS is sampled across the complete matrix command. Other counters are medians across separate profiles.

| Pair | Q | Worker alloc | Driver alloc | Pause | Gen2 | Worker peak | Tracked | Queue | Runs | Peak spill B | Tree peak |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q18same | 18 | 6.4 / 6.4 | 6.1 / 6.1 | 16.3 / 17.2 | 9.0 / 9.0 | 245.6 / 231.3 | 4.3 / 4.3 | 1.1 / 1.1 | 1.0 / 1.0 | 3566024.0 / 3566024.0 | 637 |
| q18repeat | 18 | 6.4 / 6.4 | 6.1 / 6.1 | 16.5 / 16.5 | 9.0 / 9.0 | 235.8 / 232.0 | 4.3 / 4.3 | 1.1 / 1.1 | 1.0 / 1.0 | 3566024.0 / 3566024.0 | 623 |
| q18final | 18 | 6.4 / 6.4 | 6.1 / 6.1 | 16.2 / 14.8 | 9.0 / 9.0 | 265.4 / 243.0 | 4.3 / 4.3 | 1.1 / 1.1 | 1.0 / 1.0 | 3566024.0 / 3566024.0 | 610 |
| q18noise | 18 | 6.4 / 6.4 | 6.1 / 6.1 | 16.1 / 16.4 | 9.0 / 9.0 | 259.0 / 246.9 | 4.3 / 4.3 | 1.1 / 1.1 | 1.0 / 1.0 | 3566024.0 / 3566024.0 | 623 |

The isolated 22-call comparison still rose 3.5% and 43.9%. The matching unchanged wheel moved +65.0% and −10.1%. The 32-call comparison went the other way in both orders. No Q18 profile used the changed join filter. The query retained one spill run and a 3,566,024-byte peak. Keep Q18 on the quiet-host follow-up list.

## Verification and reproduction

The [Parquet tests](../../tests/RePark.Tests/ParquetJoinFilterTests.cs) cover 32-bit and 64-bit selection, remapped columns, nulls, the last key added after overflow, duplicate expansion, cached scans and two different keys with the same hash. The [runtime filter suite](../../tests/RePark.Tests/RuntimeJoinFilterTests.cs) also checks preserving joins, disabled and refused filters, resource limits and cancellation.

Two locked Release builds produced identical wheels. All 3,070 engine, 1,343 Iceberg and 13 technical analysis tests passed. The installed wheel passed the native Iceberg smoke test and 2,784 Python tests. All data tests used generated or disposable fixtures, loopback isolation and RAM-backed temporary files. These checks do not measure physical disk performance.

The resource supervisor sampled every 250 ms. Across the checkpoint it observed at least 99.2 GiB effective RAM, 58.7 GiB free tmpfs and 83.5 GiB free on the checkout volume. No resource guard stopped a task. The host swap-out count was unchanged between the opening and closing checks. Release builds, environments, generated inputs, reports and spill were kept on tmpfs.

Start with the [RAM-backed setup, study function and limits array](overnight-reader-widths.md#reproduce). Use the same interpreter variables. Keep the results on tmpfs, with unique names for every command. Set B to the installed candidate.

```bash
cpus=(16 17 18 19)
study same3 "$A" "$AA" .25 11 3 3 3
study best3 "$A" "$B" .25 11 3 3 3
cpus=(24 25 26 27)
study repeat3 "$A" "$B" .25 24 5 3,6 6,3
study repeatbase3 "$A" "$AA" .25 24 5 3,6 6,3

sweep() {
    local label=$1 mode=$2 left=$3 right=$4 warm=$5 profiles=$6 q=$7 reverse=$8 suffix
    local -a options=(--mode serial) selection=()
    if [[ $mode == bounded ]]; then options=(--mode parallel-spill --spill bounded); fi
    for suffix in '' r; do
        if [[ $q != all ]]; then selection=(--queries "$q"); fi
        run_checked "$label$suffix" python3 -m tools.benchmarks.run_tpch_matrix \
            --baseline "$left" --candidate "$right" --cpus "${cpus[@]}" --scale-factor .1 \
            --runs 1 --warm-repeats "$warm" --profile-repeats "$profiles" --schema-timings \
            --output-dir "$scratch/$label$suffix" "${options[@]}" "${selection[@]}" "${@:9}"
        left=$4
        right=$3
        q=$reverse
    done
}
cpus=(28)
sweep serial3 serial "$A" "$B" 3 1 all all
sweep serbase serial "$A" "$AA" 18 3 6,22 22,6
sweep serguard serial "$A" "$B" 18 3 6,22 22,6
cpus=(20 21 22 23)
sweep bounded3 bounded "$A" "$B" 3 1 all all
q=3,6,7,8,9,13,15,16,17,18,21,22
reverse=22,21,18,17,16,15,13,9,8,7,6,3
sweep guard3 bounded "$A" "$B" 12 3 "$q" "$reverse"
sweep guardbase3 bounded "$A" "$AA" 12 3 "$q" "$reverse"
cpus=(24 25 26 27)
study q18same "$A" "$AA" .1 22 4 18 18
study q18repeat "$A" "$B" .1 22 4 18 18
study q18final "$A" "$B" .1 32 4 18 18
study q18noise "$A" "$AA" .1 32 4 18 18

worker() {
    local q=$1 sf=$2 cores=$3 runs=$4 warm=$5 leg=0 name py
    local -a counters=()
    if [[ $q != 3 ]]; then counters=(--worker-runtime-deltas --thread-scheduler); fi
    for py in "$A" "$B" "$B" "$A" "$B" "$A" "$A" "$B"; do
        leg=$((leg+1))
        name="worker$q-$leg"
        run_checked "$name" taskset -c "$cores" "$py" -m tools.benchmarks.tpch_cold_actions \
            --query "$q" --scale-factor "$sf" --runs "$runs" --warm-repeats "$warm" \
            "${limits[@]}" --parquet-parallelism 4 --worker-totals --worker-residency \
            "${counters[@]}" --output "$scratch/$name.json"
    done
}
worker 3 .25 24-27 3 2
worker 21 .1 12-15 2 8
worker 9 .1 8-11 1 96
```
