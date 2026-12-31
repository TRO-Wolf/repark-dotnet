# Compact merge and filtered scans

This study follows the [integer staging and resident filter comparison](integer-staging-and-resident-filter.md). A is the public branch at `2a06109`. F is the combined engine at `5587b9a`. Tests use generated TPC-H Parquet data on one shared Linux host. The objective was to reduce Q17 merge CPU, Q9 probe CPU and Q21 startup work and to isolate Q7 and Q8 reader variability. We required a repeatable reduction in the affected work, matching answers and bounded memory. Treat latency as workload-specific.

## Decisions

- **Q7.** Keep one extra slot per reader for eligible filtered inputs. At SF 0.1 the 24- and 42-call comparisons improved 31.9% and 27.2% at the cost of 7.8% and 14.0% more profile CPU. Peak queued payload rose from 512 to 3,328 KiB. Variation fell in the first study and rose in the second. At SF 0.25 scheduling was unchanged and warm time rose 2.6%.
- **Q8.** Keep the existing unfiltered scheduling. F improved 5.6% in the 24-call study, then changed by −0.1% both in the 42-call repeat and at SF 0.25. There is no sustained improvement to claim.
- **Q21.** Keep the single-pass short-group sort for its consistent local CPU saving. The fresh first action fell 1.6% but the prestarted first action rose 2.7%. The 48-call joint study slowed 4.5%. A separate 48-call run was 1.3% faster overall, with a 6.7% gain on calls 1–10 and a 1.1% slowdown on calls 25–48. Startup remains open.
- **Q9.** Keep binding Arrow buffers once. Probe CPU fell in every measured window. Calls 25–48 changed by −1.6% with mixed orders in the joint study and −7.5% with both orders improving in the 88-call run. The Z trial had a 9.2% slowdown in the same window. SF 0.5 improved 7.1%, with higher variation.
- **Q17.** Keep the range merge. Early and later merge CPU fell 64.5% and 41.8%. F improved warm time 10.6% at SF 0.25 and 6.2% at SF 0.5. Median profile CPU fell 22.7% and 3.3% respectively. The larger run split by order, with the second order up 0.6%. The spill totals stayed at 9,879,792 and 34,026,272 bytes respectively. The sampled peak tracked state was unchanged.

Across the 22-query sweep the sum of warm times fell 2.4% in bounded mode and 3.8% in serial mode. Bounded profile CPU rose 5.0%. Three calls per session provide a regression screen. See [all 22 results](#all-22-queries) and the longer checks before drawing conclusions about individual queries.

## Installed wheels

A → F numbers below are milliseconds except where labelled. Warm time is the mean of four within-session medians per build. MAD is the mean of within-session median absolute deviations. Cold is the mean of first actions. CPU and allocated MiB use the median across separate profiles. Negative changes mean less time. Each study ran both left, right, right, left and right, left, left, right with explicit query lists reversed for the second order. Full-suite query order stayed fixed. The order columns always show the right build relative to the left.

| Study | Query | Order 1 | Order 2 | Warm ms | Change | MAD ms | Cold ms | CPU ms | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| joins | Q7 | -28.4% | -35.5% | 60.95 → 41.52 | -31.9% | 4.06 → 3.03 | 224.8 → 224.7 | 72.0 → 77.6 | 4.87 → 4.90 |
| joins | Q8 | -6.2% | -4.9% | 45.35 → 42.83 | -5.6% | 3.22 → 2.28 | 255.1 → 230.7 | 86.0 → 75.9 | 6.58 → 6.59 |
| joinsbig | Q7 | +3.8% | +1.6% | 92.92 → 95.33 | +2.6% | 6.76 → 5.82 | 256.8 → 280.8 | 189.1 → 189.7 | 11.29 → 11.31 |
| joinsbig | Q8 | -5.1% | +5.3% | 96.87 → 96.77 | -0.1% | 7.52 → 4.53 | 280.5 → 284.5 | 171.2 → 175.9 | 11.51 → 11.53 |
| repeat | Q7 | -25.5% | -28.8% | 62.35 → 45.41 | -27.2% | 3.21 → 4.68 | 217.3 → 222.7 | 71.2 → 81.2 | 4.87 → 4.90 |
| repeat | Q8 | -1.5% | +1.5% | 44.85 → 44.80 | -0.1% | 2.95 → 3.56 | 228.1 → 235.1 | 81.1 → 80.8 | 6.58 → 6.58 |
| warm | Q9 | +4.0% | -7.1% | 141.27 → 138.98 | -1.6% | 20.15 → 17.28 | 273.5 → 272.1 | 173.4 → 169.3 | 15.46 → 15.47 |
| warm | Q21 | +1.4% | +7.8% | 122.98 → 128.45 | +4.5% | 6.02 → 10.26 | 295.2 → 293.7 | 187.7 → 182.2 | 18.75 → 18.75 |
| sustained | Q9 | -11.5% | -0.6% | 120.26 → 112.91 | -6.1% | 24.65 → 20.31 | 279.5 → 292.0 | 143.0 → 122.2 | 15.46 → 15.47 |
| big | Q9 | -7.0% | -7.1% | 726.95 → 675.33 | -7.1% | 37.12 → 73.03 | 782.0 → 748.4 | 1022.3 → 998.3 | 70.19 → 70.26 |
| large | Q17 | -12.1% | +0.6% | 803.50 → 753.52 | -6.2% | 157.41 → 105.20 | 802.4 → 626.0 | 1025.3 → 991.7 | 85.34 → 85.30 |
| mid | Q17 | -3.1% | -17.2% | 267.23 → 239.04 | -10.6% | 18.29 → 11.98 | 389.3 → 366.3 | 702.0 → 543.0 | 40.17 → 40.21 |
| single | Q7 | -3.1% | -1.9% | 48.72 → 47.49 | -2.5% | 1.01 → 0.98 | 247.1 → 239.0 | 51.1 → 50.4 | 12.71 → 12.70 |
| single | Q8 | -1.5% | +0.1% | 58.42 → 58.00 | -0.7% | 1.15 → 1.17 | 234.8 → 239.1 | 60.5 → 60.6 | 6.08 → 6.08 |
| single | Q9 | -5.1% | -4.9% | 73.85 → 70.13 | -5.0% | 1.97 → 1.03 | 258.6 → 266.4 | 72.3 → 72.4 | 7.61 → 7.61 |
| single | Q17 | -4.3% | +2.6% | 59.33 → 58.77 | -0.9% | 1.52 → 2.38 | 226.6 → 233.6 | 57.2 → 60.2 | 18.77 → 18.78 |
| single | Q21 | +10.5% | +2.2% | 65.13 → 69.27 | +6.4% | 2.14 → 3.93 | 278.4 → 294.8 | 66.8 → 69.2 | 29.82 → 29.83 |
| guard | Q1 | -10.8% | -7.5% | 47.08 → 42.70 | -9.3% | 3.77 → 2.36 | 190.6 → 195.9 | 100.0 → 86.8 | 0.53 → 0.54 |
| guard | Q2 | -5.2% | -5.6% | 69.13 → 65.38 | -5.4% | 9.04 → 8.54 | 232.8 → 223.9 | 95.2 → 73.1 | 15.29 → 15.29 |
| guard | Q11 | -5.1% | -3.3% | 46.34 → 44.44 | -4.1% | 8.17 → 4.91 | 196.3 → 189.6 | 50.6 → 43.3 | 4.19 → 4.19 |
| guard | Q13 | -2.4% | -10.4% | 90.31 → 84.16 | -6.8% | 8.10 → 9.39 | 194.5 → 196.2 | 128.1 → 115.8 | 26.25 → 26.25 |
| guard | Q15 | +6.7% | -5.0% | 21.54 → 21.73 | +0.9% | 1.55 → 1.36 | 177.6 → 178.2 | 40.4 → 44.6 | 3.28 → 3.27 |
| guard | Q16 | +16.3% | +38.6% | 71.46 → 90.76 | +27.0% | 9.02 → 18.30 | 220.8 → 214.6 | 100.4 → 124.8 | 8.15 → 8.15 |
| guard | Q17 | -13.1% | +14.0% | 50.39 → 50.14 | -0.5% | 3.79 → 2.91 | 204.5 → 197.7 | 97.3 → 93.4 | 2.39 → 2.39 |
| costs | Q6 | -21.1% | -26.1% | 29.43 → 22.49 | -23.6% | 4.04 → 1.38 | 158.3 → 159.7 | 29.2 → 38.9 | 0.24 → 0.28 |
| costs | Q10 | +21.0% | +11.6% | 109.44 → 127.02 | +16.1% | 12.76 → 15.10 | 240.5 → 239.4 | 163.3 → 167.0 | 11.23 → 11.23 |
| costs | Q13 | +24.3% | -12.2% | 84.49 → 87.72 | +3.8% | 7.88 → 7.97 | 188.9 → 184.6 | 119.3 → 123.0 | 26.25 → 26.25 |
| six | Q6 | +2.4% | -0.3% | 26.15 → 26.42 | +1.0% | 0.35 → 0.52 | 158.7 → 161.7 | 28.0 → 27.5 | 0.24 → 0.24 |
| sixteen | Q16 | -7.0% | -7.7% | 88.28 → 81.79 | -7.3% | 12.93 → 14.27 | 212.4 → 221.3 | 85.5 → 90.6 | 8.15 → 8.15 |
| single21 | Q21 | -3.3% | +1.4% | 64.69 → 64.08 | -0.9% | 1.82 → 1.84 | 257.8 → 257.6 | 66.2 → 65.4 | 29.83 → 29.83 |
| lifetime | Q21 | -5.4% | +2.9% | 122.03 → 120.40 | -1.3% | 5.79 → 8.26 | 278.5 → 278.5 | 180.0 → 197.3 | 18.75 → 18.74 |
| ten | Q10 | -13.6% | +11.8% | 112.49 → 111.35 | -1.0% | 27.24 → 15.34 | 234.3 → 247.3 | 189.8 → 215.3 | 11.23 → 11.23 |

### Intermediate and control runs

H tried an extra slot on both filtered and unfiltered scans. Z contains the merge, probe and pair-sort changes before the scan change. AA is a second installation of A. Same-wheel results illustrate noise and are never subtracted from timings.

| Study | Query | Order 1 | Order 2 | Warm ms | Change | MAD ms | Cold ms | CPU ms | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| slot | Q7 | -31.3% | -24.9% | 57.59 → 41.48 | -28.0% | 5.08 → 4.67 | 226.9 → 214.2 | 76.8 → 74.1 | 4.87 → 4.90 |
| slot | Q8 | -6.4% | +1.4% | 43.33 → 42.22 | -2.6% | 4.13 → 4.25 | 234.6 → 345.7 | 76.2 → 75.5 | 6.58 → 6.58 |
| unfiltered | Q8 | -18.6% | +16.4% | 49.90 → 49.11 | -1.6% | 6.36 → 6.44 | 286.6 → 391.3 | 81.8 → 79.0 | 6.58 → 6.57 |
| same | Q7 | -1.1% | -3.7% | 57.95 → 56.60 | -2.3% | 6.13 → 5.58 | 212.6 → 205.4 | 68.9 → 67.6 | 4.87 → 4.87 |
| same | Q8 | +0.8% | -2.9% | 38.96 → 38.54 | -1.1% | 2.05 → 2.62 | 221.1 → 220.5 | 71.8 → 74.1 | 6.58 → 6.58 |
| samelong | Q9 | +5.8% | -4.7% | 137.85 → 138.60 | +0.5% | 16.41 → 20.66 | 260.7 → 262.6 | 163.2 → 160.9 | 15.46 → 15.46 |
| samelong | Q21 | -1.6% | -0.6% | 120.35 → 119.04 | -1.1% | 6.81 → 7.14 | 276.8 → 284.3 | 189.6 → 186.2 | 18.75 → 18.73 |
| age | Q9 | +8.0% | -2.4% | 136.70 → 140.46 | +2.8% | 20.96 → 18.82 | 274.9 → 295.5 | 160.2 → 164.0 | 15.46 → 15.47 |
| age | Q21 | -6.0% | -3.1% | 128.16 → 122.37 | -4.5% | 11.07 → 8.00 | 397.5 → 291.4 | 191.7 → 193.0 | 18.75 → 18.75 |
| late | Q9 | +3.1% | -5.1% | 117.56 → 116.29 | -1.1% | 20.59 → 22.29 | 275.8 → 259.9 | 127.3 → 124.8 | 15.46 → 15.46 |
| spill | Q17 | -15.4% | -18.1% | 802.19 → 668.03 | -16.7% | 111.10 → 108.94 | 901.0 → 645.6 | 1016.2 → 1008.4 | 85.27 → 85.28 |
| small | Q17 | -22.2% | -28.3% | 294.53 → 219.79 | -25.4% | 20.32 → 9.70 | 402.7 → 355.7 | 629.9 → 516.3 | 40.21 → 40.21 |
| resident | Q17 | +1.4% | +3.9% | 51.04 → 52.37 | +2.6% | 3.58 → 4.08 | 196.3 → 191.6 | 96.4 → 94.2 | 2.38 → 2.38 |

## Reader trials

Q7's wide filtered input used the original serial scheduling shortcut. Q8's large unfiltered input already used parallel readers. In an initial SF 0.1 profile with 10 warm calls and six profiles, the Q8 driver waited 21.34 ms on reader channels. The first experiment overlapped decoding with consumption using one extra slot. The second tried two readers on those wide inputs. Both scratch trials allowed the parallel path above 262,144 file rows and tested wide scans with at least three projected columns. H subsequently used the actual projected width and budget checks with the broader filtered and unfiltered scope. Both used temporary instrumented CLI builds on CPUs 8–11, Q8 followed by Q7, one first call, 18 or 20 warm calls respectively, and five profiles. The diagnostic harness recorded file shapes outside the decode loop. Timings include that overhead.

| Trial | Query | Warm ms | Order 1 | Order 2 | CPU ms | Reader wait ms | Peak queue KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Extra slot | Q7 | 72.74 → 58.10 | -21.3% | -19.0% | 89.05 → 106.23 | 2.00 → 5.26 | 512 → 3328 |
| Extra slot | Q8 | 55.41 → 46.99 | -17.2% | -12.9% | 84.97 → 82.88 | 18.15 → 16.07 | 1792 → 3584 |
| Two readers | Q7 | 70.58 → 62.07 | -14.9% | -9.1% | 80.95 → 101.68 | 2.72 → 10.27 | 512 → 1664 |
| Two readers | Q8 | 42.90 → 64.21 | +48.2% | +51.3% | 83.82 → 114.29 | 15.97 → 28.41 | 1792 → 1792 |

The two-reader trial increased Q8 wait and CPU. Although the broad trial looked promising, the H wheel split by order on Q8 in both the joint comparison and the Q8-only repeat. It doubled peak queue occupancy from 1,792 to 3,584 KiB and the first action slowed. F therefore leaves unfiltered scheduling unchanged.

For an independent control on F, keep four execution lanes and compare four readers to one on CPUs 20–23. Eight legs each used 32 warm calls and five profiles with identical input hashes, output rows and schemas. A serial reader has no channel wait. Its decode time remains part of elapsed time.

| Readers | Warm ms | Order 1 | Order 2 | MAD ms | Cold ms | CPU ms | Reader wait ms | Decode ms | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 → 1 | 47.04 → 62.78 | +43.0% | +25.0% | 3.56 → 2.36 | 238.91 → 246.35 | 82.21 → 69.02 | 17.06 → 0.00 | 50.40 → 41.47 | 6.59 → 6.52 |

The [filtered scan policy](../../src/RePark/Storage/Parquet/ParquetScan.cs) applies only within the existing wide, short, local scan decision. At least two physical groups per requested reader are required. Each additional slot is capped at 1 MiB and together they must fit 1/32 of current headroom. The reader checks actual buffer sizes. If a batch exceeds its allowance it waits for consumption. Pruning can reduce the actual number of readers. Active decoder memory, the ordinary queue slot and batches retained by the consumer are separate. The existing serial path remains available for tight budgets. See [queue and decoder counters](../../docs/operations.md#attribute-parquet-memory-in-a-profile).

| Study | Query | Wait ms | Decoder ms | Scan ms | Join chain ms | Peak queued KiB | Batches |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| same | Q7 | 2.80 → 3.24 | 34.56 → 34.26 | 34.68 → 34.88 | 17.48 → 16.86 | 512 → 512 | 98 → 98 |
| same | Q8 | 13.30 → 12.64 | 46.96 → 46.59 | 21.79 → 20.75 | 7.31 → 7.79 | 1792 → 1792 | 102 → 102 |
| slot | Q7 | 2.57 → 9.20 | 34.60 → 39.25 | 37.09 → 18.13 | 17.14 → 18.86 | 512 → 3328 | 98 → 98 |
| slot | Q8 | 12.74 → 13.42 | 47.76 → 48.50 | 21.26 → 21.19 | 9.78 → 8.32 | 1792 → 3584 | 102 → 102 |
| unfiltered | Q8 | 15.53 → 15.62 | 51.90 → 50.12 | 25.43 → 23.78 | 10.59 → 10.07 | 1792 → 3584 | 102 → 102 |
| joins | Q7 | 3.00 → 7.10 | 34.95 → 41.60 | 35.98 → 16.16 | 18.68 → 17.65 | 512 → 3328 | 98 → 98 |
| joins | Q8 | 15.75 → 16.70 | 53.16 → 49.11 | 24.53 → 26.33 | 9.84 → 7.79 | 1792 → 1792 | 102 → 102 |
| joinsbig | Q7 | 20.48 → 16.76 | 92.80 → 92.18 | 41.38 → 39.24 | 54.31 → 55.53 | 1664 → 1664 | 238 → 238 |
| joinsbig | Q8 | 35.33 → 39.95 | 113.46 → 114.99 | 48.77 → 53.60 | 22.60 → 22.52 | 1792 → 1792 | 246 → 246 |
| repeat | Q7 | 3.41 → 6.18 | 32.26 → 39.59 | 36.48 → 15.39 | 17.76 → 21.83 | 512 → 3328 | 98 → 98 |
| repeat | Q8 | 16.00 → 15.39 | 48.69 → 48.02 | 25.29 → 24.46 | 10.36 → 10.57 | 1792 → 1792 | 102 → 102 |

Wait measures driver time blocked on channels. Decoder time sums the durations of parallel pulls, which can overlap. Scan and join chain are median sums of operator self time. Peak queue is the maximum profiled payload across all legs per build. Batches count decoded batches. At SF 0.25 the Q7 projection exceeds the short-scan bound. It already used parallel readers and peak queue size stayed at 1,664 KiB.

## Merge and staging CPU

The following measurements use temporary instrumented Release builds against the same baseline, changing only the indicated path in each experiment. Timings are driver thread CPU in milliseconds from Linux `clock_gettime(CLOCK_THREAD_CPUTIME_ID)`. Each order averages two session medians per build. Action 1 is the first query, action 2 is the warm call and the rest are profiles. These numbers cover smaller intervals than the installed-wheel profiles. They exclude helper threads and time suspended at output yields.

| Section | Actions | First order ms | Second order ms | Combined ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q17 merge | 1–2 | 302.31 → 112.53 | 323.18 → 109.70 | 312.74 → 111.12 | -64.5% |
| Q17 merge | 4–8 | 144.76 → 87.64 | 151.41 → 84.63 | 148.08 → 86.13 | -41.8% |
| Page reads | 1–2 | 29.96 → 35.26 | 28.84 → 32.33 | 29.40 → 33.79 | +14.9% |
| Page reads | 4–8 | 16.38 → 26.42 | 19.68 → 23.70 | 18.03 → 25.06 | +39.0% |
| Output pages | 1–2 | 37.80 → 36.70 | 36.94 → 37.86 | 37.37 → 37.28 | -0.2% |
| Output pages | 4–8 | 13.03 → 25.02 | 16.94 → 25.60 | 14.99 → 25.31 | +68.9% |
| Remaining merge | 1–2 | 234.55 → 40.57 | 257.39 → 39.52 | 245.97 → 40.05 | -83.7% |
| Remaining merge | 4–8 | 117.53 → 35.52 | 115.18 → 35.33 | 116.35 → 35.42 | -69.6% |
| Q9 wide probe | 1–4 | 24.97 → 14.87 | 22.31 → 14.10 | 23.64 → 14.48 | -38.7% |
| Q9 wide probe | 13–24 | 11.98 → 8.90 | 11.38 → 10.00 | 11.68 → 9.45 | -19.1% |
| Q9 wide probe | 25–48 | 8.67 → 7.33 | 8.47 → 8.26 | 8.57 → 7.80 | -9.0% |
| Q21 clustered sort | First | 10.66 → 8.88 | 9.93 → 9.39 | 10.29 → 9.13 | -11.3% |
| Q21 clustered sort | 2–12 | 9.66 → 8.70 | 9.25 → 8.35 | 9.45 → 8.53 | -9.8% |
| Sort and append | First | 31.78 → 29.66 | 31.08 → 30.67 | 31.43 → 30.16 | -4.0% |
| Sort and append | 2–12 | 19.50 → 18.53 | 18.78 → 17.98 | 19.14 → 18.25 | -4.6% |

### Q17 range merging

Each of the 15 merges per action used at most eight runs. The initial trace showed compact integer pages for the common case. The [merge loop](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) uses up to 1,024 empty slots in its charged output buffer as an index. Each [reader](../../src/RePark/Operators/Aggregates/DecimalGroupPages.cs) advances through the window, adding counts and exact sums. A zero count retains the group with a null sum. The sum of at most eight Int32 inputs fits easily in the low signed limb. The high limb is sign-extended when occupied slots are compacted in order.

The compact loop requires at least 512 staging rows and Int32 keys and amounts with UInt8 or Int32 counts. The physical schema stays fixed within a run and null keys sort first, so a null-free first key page excludes later null keys. For a window of at least 128 slots with less than a quarter occupied, ordinary head comparison resumes at the current cursor positions. The partial output page is preserved. Wide, null-key and two-key cases retain the existing merge.

The clock spans reader setup to final page production. Page reads cover the cursor load through the underlying batch read. Output page construction includes allocation, reservation and column filling. Remaining merge time subtracts those two intervals and includes comparisons, accumulation and iterator overhead. Later page read and construction costs rose even as total merge CPU fell. No extra tracked buffer or new spill format was needed.

### Q9 wide probe

The [partition writer](../../src/RePark/Operators/Joins/JoinPartitionBuffers.cs) binds fixed-width source memory at the Arrow offset once per batch. An all-null column requires no value buffer. An accepted short string uses one byte slice for retained-character accounting and copying. The timing surrounds `StageBatch` on the filtered probe, covering 32,160 input rows in 74 calls per query including synchronous flushes. It excludes the final drain. The extra per-column memory references replace integer offsets and can increase allocation slightly.

### Q21 clustered pair sort

The [clustered sorter](../../src/RePark/Operators/Distinct/IntegerPairRuns.cs) inserts the first seven values while detecting the group boundary and sorts the entire group if it grows longer. This keeps null ordering and duplicate multiplicity. The sort clock sums the 28 calls inside clustered spill generation per query. The wider clock includes choosing the physical schema, sorting and appending the completed prefix. The roughly 1 ms saving is small relative to the whole first action.

## Worker age

These windows count warm actions after the first. A different worker lifetime can change when compilation or garbage collection falls inside a window.

| Study | Query | Calls | Order 1 | Order 2 | Warm ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| age | Q9 | 1–10 | -8.3% | -9.3% | 154.87 → 141.21 | -8.8% |
| age | Q9 | 11–24 | -0.1% | +2.0% | 151.01 → 152.47 | +1.0% |
| age | Q9 | 25–48 | +10.6% | +7.6% | 117.27 → 128.07 | +9.2% |
| age | Q21 | 1–10 | +3.8% | -1.5% | 105.46 → 106.69 | +1.2% |
| age | Q21 | 11–24 | -8.5% | -1.8% | 125.93 → 119.32 | -5.2% |
| age | Q21 | 25–48 | -6.2% | -6.0% | 134.44 → 126.23 | -6.1% |
| late | Q9 | 1–10 | +11.0% | -2.7% | 130.88 → 135.89 | +3.8% |
| late | Q9 | 11–24 | +16.4% | +10.5% | 135.38 → 153.42 | +13.3% |
| late | Q9 | 25–48 | -7.7% | -1.1% | 134.61 → 128.41 | -4.6% |
| late | Q9 | 49–64 | +0.1% | -17.8% | 110.40 → 100.54 | -8.9% |
| late | Q9 | 65–88 | -0.3% | +2.8% | 86.25 → 87.31 | +1.2% |
| warm | Q9 | 1–10 | -6.1% | -2.6% | 136.79 → 130.87 | -4.3% |
| warm | Q9 | 11–24 | -2.0% | -8.0% | 155.33 → 147.31 | -5.2% |
| warm | Q9 | 25–48 | +1.1% | -4.7% | 139.66 → 137.44 | -1.6% |
| warm | Q21 | 1–10 | +2.8% | -8.3% | 116.75 → 113.48 | -2.8% |
| warm | Q21 | 11–24 | -1.0% | +0.9% | 123.18 → 123.09 | -0.1% |
| warm | Q21 | 25–48 | +0.8% | +13.8% | 123.57 → 131.90 | +6.7% |
| sustained | Q9 | 1–10 | +16.9% | -5.8% | 138.04 → 145.59 | +5.5% |
| sustained | Q9 | 11–24 | -14.7% | +7.5% | 158.45 → 150.92 | -4.8% |
| sustained | Q9 | 25–48 | -13.7% | -0.9% | 130.78 → 121.01 | -7.5% |
| sustained | Q9 | 49–64 | -8.6% | +4.8% | 105.27 → 103.09 | -2.1% |
| sustained | Q9 | 65–88 | +1.2% | +1.5% | 86.79 → 87.97 | +1.4% |
| lifetime | Q21 | 1–10 | -5.9% | -7.4% | 112.66 → 105.12 | -6.7% |
| lifetime | Q21 | 11–24 | -11.2% | +1.5% | 121.76 → 115.57 | -5.1% |
| lifetime | Q21 | 25–48 | -3.4% | +5.9% | 124.69 → 126.11 | +1.1% |
| samelong | Q9 | 1–10 | -7.6% | -3.9% | 135.32 → 127.44 | -5.8% |
| samelong | Q9 | 11–24 | +19.2% | +10.3% | 142.82 → 163.75 | +14.7% |
| samelong | Q9 | 25–48 | +8.6% | +1.4% | 124.56 → 130.96 | +5.1% |
| samelong | Q21 | 1–10 | +8.5% | +8.5% | 109.95 → 119.29 | +8.5% |
| samelong | Q21 | 11–24 | -0.7% | +4.8% | 117.76 → 120.20 | +2.1% |
| samelong | Q21 | 25–48 | -3.1% | -8.3% | 122.89 → 115.82 | -5.8% |

### Process counters

The separate cold-action harness alternates A and the target in both orders. For each mode and build, Q21 has twelve sessions with eight warm calls and Q9 has four sessions with 48 warm calls. Each entry averages per-session medians for the indicated window. Worker CPU uses 10 ms process ticks and RSS is sampled after the action. Runtime snapshots add overhead. Their compilation and GC counters overlap other work.

**Q21 with A → F**

| Query | Mode | Calls | Order 1 | Order 2 | Time ms | Change | First pull ms | CPU ms | RSS MiB | JIT ms | GC pause ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q21 | fresh | First | -1.1% | -2.1% | 309.92 → 304.89 | -1.6% | 306.53 → 301.79 | 347.50 → 352.50 | 138.1 → 141.8 | — | — |
| Q21 | fresh | 1–8 | -1.8% | -6.1% | 121.05 → 116.35 | -3.9% | 117.31 → 113.10 | 179.58 → 173.75 | 177.7 → 177.9 | — | — |
| Q21 | prestarted | First | +3.9% | +1.4% | 262.60 → 269.64 | +2.7% | 258.72 → 266.01 | 301.67 → 315.00 | 141.3 → 142.9 | — | — |
| Q21 | prestarted | 1–8 | -2.5% | +6.7% | 115.91 → 118.14 | +1.9% | 112.32 → 114.67 | 177.92 → 175.42 | 174.8 → 180.4 | — | — |
| Q21 | prestarted_runtime | First | +0.1% | +0.3% | 267.62 → 268.05 | +0.2% | 263.84 → 263.92 | 312.50 → 305.00 | 146.5 → 146.0 | 69.08 → 67.48 | 16.47 → 15.88 |
| Q21 | prestarted_runtime | 1–8 | +4.9% | +5.3% | 116.98 → 122.91 | +5.1% | 113.20 → 119.40 | 174.58 → 180.83 | 180.7 → 184.9 | 7.53 → 7.56 | 14.50 → 14.40 |

**Q21 with A → Z**

| Query | Mode | Calls | Order 1 | Order 2 | Time ms | Change | First pull ms | CPU ms | RSS MiB | JIT ms | GC pause ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q21 | fresh | First | -7.6% | -1.0% | 318.84 → 305.14 | -4.3% | 315.51 → 301.45 | 363.33 → 345.00 | 139.9 → 138.8 | — | — |
| Q21 | fresh | 1–8 | +4.7% | +0.8% | 116.34 → 119.49 | +2.7% | 112.68 → 115.50 | 178.33 → 180.42 | 181.7 → 173.6 | — | — |
| Q21 | prestarted | First | +0.4% | +5.2% | 255.24 → 262.29 | +2.8% | 251.78 → 258.25 | 295.83 → 305.83 | 140.4 → 140.8 | — | — |
| Q21 | prestarted | 1–8 | +2.0% | +2.2% | 117.93 → 120.41 | +2.1% | 114.51 → 116.80 | 176.25 → 187.50 | 178.3 → 178.9 | — | — |
| Q21 | prestarted_runtime | First | -1.7% | -3.3% | 260.99 → 254.51 | -2.5% | 256.97 → 250.55 | 302.50 → 301.67 | 147.3 → 144.6 | 67.26 → 63.33 | 15.23 → 15.71 |
| Q21 | prestarted_runtime | 1–8 | -3.2% | +4.2% | 118.31 → 118.74 | +0.4% | 115.01 → 115.17 | 173.75 → 184.58 | 186.1 → 184.0 | 6.90 → 10.44 | 13.59 → 13.90 |

**Q9 with A → Z**

| Query | Mode | Calls | Order 1 | Order 2 | Time ms | Change | First pull ms | CPU ms | RSS MiB | JIT ms | GC pause ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | fresh | First | -36.5% | -6.1% | 366.04 → 277.56 | -24.2% | 362.82 → 274.62 | 462.50 → 312.50 | 158.4 → 169.9 | — | — |
| Q9 | fresh | 1–10 | +3.5% | -27.8% | 147.91 → 128.09 | -13.4% | 143.78 → 124.04 | 202.50 → 182.50 | 214.1 → 220.4 | — | — |
| Q9 | fresh | 11–24 | -1.2% | -11.6% | 151.82 → 141.77 | -6.6% | 147.78 → 137.59 | 230.00 → 230.00 | 250.8 → 268.8 | — | — |
| Q9 | fresh | 25–48 | -1.8% | +32.7% | 118.99 → 136.59 | +14.8% | 114.90 → 131.93 | 198.75 → 215.00 | 273.2 → 296.8 | — | — |
| Q9 | prestarted | First | +7.7% | -2.8% | 229.95 → 235.07 | +2.2% | 225.65 → 231.59 | 265.00 → 275.00 | 169.8 → 169.7 | — | — |
| Q9 | prestarted | 1–10 | +1.7% | -2.2% | 135.19 → 134.71 | -0.4% | 130.73 → 130.18 | 200.00 → 195.00 | 228.2 → 231.8 | — | — |
| Q9 | prestarted | 11–24 | -8.7% | +6.6% | 163.78 → 161.62 | -1.3% | 159.10 → 157.40 | 255.00 → 258.75 | 264.7 → 263.5 | — | — |
| Q9 | prestarted | 25–48 | -4.3% | -17.1% | 141.24 → 126.01 | -10.8% | 136.67 → 121.75 | 218.75 → 206.25 | 284.0 → 295.7 | — | — |
| Q9 | prestarted_runtime | First | -0.4% | +3.0% | 221.82 → 224.68 | +1.3% | 217.94 → 220.95 | 272.50 → 262.50 | 173.3 → 173.3 | 44.41 → 45.55 | 14.47 → 14.39 |
| Q9 | prestarted_runtime | 1–10 | -15.4% | -1.9% | 137.63 → 125.28 | -9.0% | 133.49 → 121.07 | 203.75 → 185.00 | 231.0 → 226.5 | 23.13 → 18.45 | 15.07 → 14.45 |
| Q9 | prestarted_runtime | 11–24 | -2.1% | +1.5% | 140.82 → 140.35 | -0.3% | 136.63 → 136.07 | 225.00 → 212.50 | 265.7 → 263.4 | 43.24 → 31.89 | 15.69 → 15.85 |
| Q9 | prestarted_runtime | 25–48 | +5.9% | +2.8% | 135.15 → 141.00 | +4.3% | 131.29 → 136.48 | 210.00 → 225.00 | 292.7 → 289.6 | 39.79 → 49.72 | 15.26 → 15.45 |

The separate Q9 counter experiment showed +14.8% for fresh workers and −10.8% for prestarted workers in the same 25–48 interval. Instrumented prestarted sessions changed by +4.3%. This limits attribution of end-to-end effects to the copy loop or compilation alone.

## Phases and resources

Times are milliseconds. Schema, first pull and Arrow are cumulative from first submission. Python covers conversion after Arrow collection. Warm phases average within-session medians. Pause, Gen 2 collections and compilation are profile medians. Tree RSS is the largest sample across both orders of the entire study. Worker working set and tracked state are profile maxima. Spill columns show profile ranges.

| Study | Query | Cold schema | First pull | Arrow | Python | Warm pull | Warm Python | GC pause | Gen 2 | JIT |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| joins | Q7 | 118.87 → 120.00 | 223.73 → 223.47 | 224.67 → 224.55 | 0.14 → 0.14 | 60.59 → 41.21 | 0.10 → 0.09 | 9.63 → 8.04 | 8.00 → 4.00 | 0.00 → 0.00 |
| joins | Q8 | 123.13 → 124.31 | 254.26 → 229.60 | 255.01 → 230.61 | 0.11 → 0.12 | 45.06 → 42.51 | 0.08 → 0.07 | 7.42 → 7.97 | 4.00 → 5.00 | 0.00 → 0.00 |
| joinsbig | Q7 | 117.61 → 118.53 | 255.66 → 279.75 | 256.62 → 280.63 | 0.13 → 0.13 | 92.60 → 94.98 | 0.09 → 0.09 | 21.44 → 20.34 | 14.50 → 14.50 | 0.00 → 0.00 |
| joinsbig | Q8 | 119.69 → 126.36 | 279.30 → 283.28 | 280.36 → 284.43 | 0.11 → 0.11 | 96.58 → 96.47 | 0.07 → 0.07 | 18.12 → 17.47 | 10.50 → 10.00 | 0.00 → 0.00 |
| repeat | Q7 | 113.32 → 123.81 | 216.23 → 221.39 | 217.10 → 222.55 | 0.15 → 0.13 | 61.99 → 45.06 | 0.11 → 0.09 | 9.28 → 8.71 | 7.00 → 5.00 | 0.00 → 0.00 |
| repeat | Q8 | 119.02 → 119.62 | 226.99 → 233.88 | 228.00 → 234.94 | 0.10 → 0.11 | 44.54 → 44.52 | 0.08 → 0.07 | 8.85 → 8.06 | 4.00 → 4.00 | 0.00 → 0.00 |
| warm | Q9 | 89.90 → 92.18 | 272.30 → 270.98 | 273.03 → 271.67 | 0.43 → 0.42 | 140.62 → 138.23 | 0.52 → 0.51 | 14.95 → 14.03 | 7.00 → 8.50 | 0.00 → 0.00 |
| warm | Q21 | 77.15 → 79.73 | 294.28 → 292.76 | 295.09 → 293.61 | 0.11 → 0.10 | 122.70 → 128.13 | 0.09 → 0.09 | 8.83 → 9.57 | 9.00 → 9.50 | 0.00 → 0.00 |
| sustained | Q9 | 98.22 → 98.23 | 278.26 → 290.74 | 279.08 → 291.52 | 0.43 → 0.47 | 119.50 → 112.23 | 0.47 → 0.49 | 12.87 → 11.62 | 6.50 → 6.00 | 0.00 → 0.00 |
| big | Q9 | 97.82 → 95.79 | 780.78 → 747.29 | 781.56 → 748.01 | 0.39 → 0.37 | 726.11 → 674.64 | 0.46 → 0.43 | 44.87 → 42.60 | 42.00 → 39.00 | 137.55 → 156.22 |
| large | Q17 | 114.48 → 113.94 | 801.24 → 624.86 | 802.24 → 625.87 | 0.13 → 0.13 | 803.20 → 753.24 | 0.06 → 0.06 | 26.14 → 27.53 | 35.50 → 37.50 | 235.80 → 210.18 |
| mid | Q17 | 109.10 → 107.51 | 388.18 → 365.16 | 389.18 → 366.13 | 0.12 → 0.12 | 266.97 → 238.76 | 0.06 → 0.06 | 20.56 → 18.28 | 22.00 → 23.00 | 125.84 → 63.52 |
| age | Q9 | 89.41 → 101.14 | 273.67 → 294.41 | 274.48 → 295.03 | 0.45 → 0.47 | 136.00 → 139.81 | 0.47 → 0.49 | 14.36 → 14.85 | 6.00 → 8.00 | 0.00 → 0.00 |
| age | Q21 | 85.67 → 81.26 | 396.84 → 290.44 | 397.44 → 291.26 | 0.09 → 0.10 | 127.85 → 122.09 | 0.09 → 0.09 | 8.83 → 9.79 | 9.00 → 10.00 | 0.00 → 0.33 |
| late | Q9 | 89.58 → 89.22 | 274.75 → 258.89 | 275.35 → 259.47 | 0.48 → 0.39 | 116.86 → 115.58 | 0.48 → 0.46 | 12.06 → 12.80 | 6.00 → 5.50 | 0.00 → 0.00 |
| spill | Q17 | 107.67 → 113.83 | 900.07 → 644.57 | 900.85 → 645.48 | 0.11 → 0.14 | 801.90 → 667.74 | 0.06 → 0.06 | 24.62 → 28.23 | 33.00 → 37.00 | 272.27 → 281.74 |
| small | Q17 | 108.45 → 108.79 | 401.65 → 354.60 | 402.62 → 355.58 | 0.12 → 0.12 | 294.23 → 219.52 | 0.06 → 0.06 | 20.25 → 19.00 | 22.50 → 22.50 | 75.27 → 50.38 |
| resident | Q17 | 106.84 → 105.82 | 195.02 → 190.28 | 196.20 → 191.46 | 0.13 → 0.12 | 50.75 → 52.08 | 0.06 → 0.06 | 9.37 → 9.33 | 8.00 → 8.00 | 0.00 → 0.00 |

| Study | Query | Tree MiB | Worker MiB | State MiB | Spill runs | Peak spill bytes | Bytes written |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| joins | Q7 | 628.2 | 200.2 → 242.1 | 2.18 → 2.18 | 0 → 0 | 0 → 0 | 0 → 0 |
| joins | Q8 | 628.2 | 255.3 → 250.7 | 3.34 → 3.34 | 0 → 0 | 0 → 0 | 0 → 0 |
| joinsbig | Q7 | 767.4 | 276.4 → 277.8 | 5.12 → 5.12 | 0 → 0 | 0 → 0 | 0 → 0 |
| joinsbig | Q8 | 767.4 | 304.6 → 302.9 | 6.33 → 6.33 | 0 → 0 | 0 → 0 | 0 → 0 |
| repeat | Q7 | 634.3 | 233.1 → 269.9 | 2.18 → 2.18 | 0 → 0 | 0 → 0 | 0 → 0 |
| repeat | Q8 | 634.3 | 272.2 → 266.1 | 3.34 → 3.34 | 0 → 0 | 0 → 0 | 0 → 0 |
| warm | Q9 | 621.8 | 297.6 → 315.9 | 3.45 → 3.45 | 16 → 16 | 5171232 → 5171232 | 5171232 → 5171232 |
| warm | Q21 | 621.8 | 247.6 → 239.4 | 3.07 → 3.07 | 52 → 52 | 3721504 → 3721504 | 10029544 → 10029544 |
| sustained | Q9 | 623.0 | 336.1 → 335.8 | 3.45 → 3.45 | 16 → 16 | 5171232 → 5171232 | 5171232 → 5171232 |
| big | Q9 | 872.2 | 341.9 → 344.4 | 7.60 → 7.60 | 48 → 48 | 25816000 → 25816000 | 25816000 → 25816000 |
| large | Q17 | 875.4 | 266.6 → 266.8 | 4.90 → 4.90 | 115 → 115 | 8170488 → 8170488 | 34026272 → 34026272 |
| mid | Q17 | 767.3 | 258.2 → 263.4 | 4.89 → 4.89 | 37 → 37 | 3700680 → 3700680 | 9879792 → 9879792 |
| age | Q9 | 623.2 | 303.6 → 313.1 | 3.45 → 3.45 | 16 → 16 | 5171232 → 5171232 | 5171232 → 5171232 |
| age | Q21 | 623.2 | 233.5 → 236.4 | 3.07 → 3.07 | 52 → 52 | 3721504 → 3721504 | 10029544 → 10029544 |
| late | Q9 | 625.9 | 331.6 → 357.4 | 3.45 → 3.45 | 16 → 16 | 5171232 → 5171232 | 5171232 → 5171232 |
| spill | Q17 | 878.5 | 255.0 → 269.2 | 4.90 → 4.90 | 115 → 115 | 8170488 → 8170488 | 34026272 → 34026272 |
| small | Q17 | 769.3 | 243.0 → 253.9 | 4.89 → 4.89 | 37 → 37 | 3700680 → 3700680 | 9879792 → 9879792 |
| resident | Q17 | 619.7 | 212.6 → 226.7 | 0.88 → 0.88 | 0 → 0 | 0 → 0 | 0 → 0 |

## All 22 queries

Entries show warm milliseconds and relative changes, followed by sums of per-query values. The three warm calls and single profile per leg use SF 0.1.

| Query | Bounded ms | Change | Order 1 | Order 2 | Serial ms | Change | Order 1 | Order 2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 46.65 → 48.67 | +4.3% | +2.7% | +6.2% | 68.94 → 68.71 | -0.3% | +2.5% | -3.0% |
| Q2 | 55.29 → 61.56 | +11.3% | +7.6% | +15.5% | 19.35 → 20.55 | +6.2% | +13.5% | -1.1% |
| Q3 | 45.13 → 32.90 | -27.1% | -24.6% | -29.8% | 44.11 → 44.81 | +1.6% | +5.1% | -1.9% |
| Q4 | 23.73 → 23.65 | -0.4% | +3.7% | -4.4% | 27.57 → 27.33 | -0.9% | -2.4% | +0.7% |
| Q5 | 45.57 → 42.04 | -7.8% | +0.3% | -15.2% | 47.35 → 40.92 | -13.6% | -1.0% | -23.7% |
| Q6 | 33.67 → 23.65 | -29.7% | -37.7% | -19.3% | 27.92 → 28.64 | +2.6% | +0.5% | +4.7% |
| Q7 | 62.82 → 40.49 | -35.5% | -34.5% | -36.5% | 52.61 → 49.86 | -5.2% | -14.3% | +5.2% |
| Q8 | 59.29 → 43.28 | -27.0% | +4.7% | -43.7% | 61.26 → 58.58 | -4.4% | -9.3% | +1.0% |
| Q9 | 118.18 → 123.72 | +4.7% | +16.2% | -5.7% | 79.84 → 74.79 | -6.3% | -11.6% | -0.3% |
| Q10 | 76.31 → 78.18 | +2.5% | +9.0% | -4.2% | 69.72 → 77.89 | +11.7% | -7.1% | +31.5% |
| Q11 | 38.02 → 40.31 | +6.0% | +1.7% | +10.4% | 30.74 → 28.40 | -7.6% | -12.5% | -2.4% |
| Q12 | 38.39 → 34.62 | -9.8% | -13.1% | -5.9% | 49.97 → 49.70 | -0.5% | -5.6% | +4.9% |
| Q13 | 67.29 → 83.48 | +24.1% | +19.9% | +28.1% | 57.01 → 50.65 | -11.2% | -21.0% | +0.7% |
| Q14 | 50.17 → 41.82 | -16.6% | -15.4% | -17.9% | 40.31 → 38.10 | -5.5% | -14.6% | +4.7% |
| Q15 | 20.98 → 23.29 | +11.0% | +6.0% | +16.6% | 26.77 → 26.12 | -2.4% | -4.8% | -0.0% |
| Q16 | 52.39 → 57.35 | +9.5% | +18.4% | +0.5% | 15.30 → 14.03 | -8.3% | -11.5% | -5.0% |
| Q17 | 49.85 → 49.34 | -1.0% | +0.7% | -2.7% | 61.28 → 57.41 | -6.3% | -7.2% | -5.4% |
| Q18 | 133.19 → 131.27 | -1.4% | -2.8% | +0.1% | 49.41 → 50.61 | +2.4% | +5.9% | -0.7% |
| Q19 | 53.72 → 59.50 | +10.8% | -2.4% | +24.5% | 72.03 → 68.52 | -4.9% | -11.1% | +2.0% |
| Q20 | 50.30 → 45.62 | -9.3% | -5.8% | -12.7% | 56.56 → 48.03 | -15.1% | -24.5% | -3.2% |
| Q21 | 106.57 → 113.05 | +6.1% | +10.0% | +2.3% | 71.84 → 70.33 | -2.1% | -6.5% | +2.9% |
| Q22 | 37.98 → 36.78 | -3.2% | -3.4% | -2.9% | 39.48 → 35.26 | -10.7% | -16.5% | -3.8% |
| Warm sum | 1265.5 → 1234.6 | -2.4% | -0.0% | -4.8% | 1069.4 → 1029.2 | -3.8% | -8.2% | +0.9% |
| Cold sum | 4935.5 → 4781.7 | -3.1% | -5.3% | -0.9% | 4862.9 → 4717.4 | -3.0% | -6.1% | +0.2% |
| CPU sum | 1758.0 → 1846.3 | +5.0% | +5.5% | +8.1% | 1052.2 → 1018.1 | -3.2% | -8.7% | +7.8% |
| Allocation MiB | 161.8 → 162.2 | +0.3% | +0.4% | +0.0% | 188.9 → 188.9 | +0.0% | -0.1% | +0.1% |

Bounded Q1, Q2, Q11 and Q13 rose in both short orders, then improved in both 13-call orders. Q15 split on repeat. Q16 rose 27.0% in that follow-up but fell 7.3% when isolated for 28 calls. Its profile had no clustered pair spill. Serial Q6 split on repeat. Serial Q21 rose 6.4% at 14 calls, then fell 0.9% with mixed orders at 28 calls. Its resident distinct counts never used the changed spill sort.

In bounded mode the filtered scan change also reached Q6. At 16 calls the warm time fell 23.6% and median CPU rose from 29.2 to 38.9 ms. Q13 split by order in that comparison. Q10 rose 16.1% across two slower orders. In isolation Q10 split by order at 18 calls and was 1.0% faster overall, while median profile CPU rose from 189.8 to 215.3 ms. Keep that CPU increase under review.

## Configuration

| Wheel | Content | SHA-256 |
| --- | ---: | ---: |
| A | Baseline `2a06109` and AA | `6ed5d0b01c651026de985652408f84bf36cf1844ef6f3e00a91e822f0df634f7` |
| H | Broad read-ahead trial | `3b42f9de6d7dd8515e54865ded0846f8abbe68f521c00929db9259158ddd76e5` |
| Z | Merge, staging and sort at `1ffb87c` | `ab0bcd3527c64475485ef2512273ae7dd16ca8346aeaf8eaa25fcd99ce4f3c14` |
| F | Final engine `5587b9a` | `638fa0643d7c4a5be6d2b80e5e091401e15187a2e36ed6abd7221667e9868606` |

| Study | Pair | Mode | CPUs | SF | Queries | Warm | Profiles | Line items | Parquet bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| slot | A → H | bounded | 8,9,10,11 | 0.1 | 8,7 | 24 | 4 | 600,572 | 27,782,310 |
| unfiltered | A → H | bounded | 8,9,10,11 | 0.1 | 8 | 36 | 4 | 600,572 | 27,782,310 |
| same | A → AA | bounded | 8,9,10,11 | 0.1 | 8,7 | 24 | 4 | 600,572 | 27,782,310 |
| samelong | A → AA | bounded | 16,17,18,19 | 0.1 | 9,21 | 48 | 3 | 600,572 | 30,835,654 |
| age | A → Z | bounded | 16,17,18,19 | 0.1 | 9,21 | 48 | 4 | 600,572 | 30,835,654 |
| late | A → Z | bounded | 16,17,18,19 | 0.1 | 9 | 88 | 4 | 600,572 | 30,835,654 |
| spill | A → Z | bounded | 20,21,22,23 | 0.5 | 17 | 8 | 3 | 2,999,671 | 109,219,816 |
| small | A → Z | bounded | 20,21,22,23 | 0.25 | 17 | 7 | 3 | 1,499,579 | 53,343,239 |
| resident | A → Z | bounded | 20,21,22,23 | 0.1 | 17 | 20 | 3 | 600,572 | 20,896,440 |
| joins | A → F | bounded | 8,9,10,11 | 0.1 | 8,7 | 24 | 4 | 600,572 | 27,782,310 |
| joinsbig | A → F | bounded | 8,9,10,11 | 0.25 | 7,8 | 16 | 4 | 1,499,579 | 70,653,134 |
| repeat | A → F | bounded | 8,9,10,11 | 0.1 | 7,8 | 42 | 5 | 600,572 | 27,782,310 |
| warm | A → F | bounded | 12,13,14,15 | 0.1 | 9,21 | 48 | 4 | 600,572 | 30,835,654 |
| sustained | A → F | bounded | 16,17,18,19 | 0.1 | 9 | 88 | 4 | 600,572 | 30,835,654 |
| big | A → F | bounded | 25,26,27,57 | 0.5 | 9 | 6 | 3 | 2,999,671 | 159,732,133 |
| large | A → F | bounded | 25,26,27,57 | 0.5 | 17 | 8 | 3 | 2,999,671 | 109,219,816 |
| mid | A → F | bounded | 25,26,27,57 | 0.25 | 17 | 7 | 3 | 1,499,579 | 53,343,239 |
| single | A → F | serial | 24 | 0.1 | 7,8,9,17,21 | 14 | 3 | 600,572 | 32,074,382 |
| guard | A → F | bounded | 20,21,22,23 | 0.1 | 1,2,11,13,15,16,17 | 13 | 3 | 600,572 | 32,074,382 |
| costs | A → F | bounded | 20,21,22,23 | 0.1 | 6,10,13 | 16 | 4 | 600,572 | 27,066,820 |
| six | A → F | serial | 24 | 0.1 | 6 | 24 | 4 | 600,572 | 20,264,026 |
| sixteen | A → F | bounded | 8,9,10,11 | 0.1 | 16 | 28 | 4 | — | 5,006,497 |
| single21 | A → F | serial | 18 | 0.1 | 21 | 28 | 4 | 600,572 | 25,911,168 |
| lifetime | A → F | bounded | 16,17,18,19 | 0.1 | 21 | 48 | 4 | 600,572 | 25,911,168 |
| ten | A → F | bounded | 20,21,22,23 | 0.1 | 10 | 18 | 3 | 600,572 | 27,066,820 |
| full | A → F | bounded | 12,13,14,15 | 0.1 | 1–22 | 3 | 1 | 600,572 | 32,074,382 |
| serial | A → F | serial | 24 | 0.1 | 1–22 | 3 | 1 | 600,572 | 32,074,382 |


The shared x86-64 Linux host used an AMD Ryzen Threadripper 3970X, .NET SDK 11.0.100 and Python 3.12.3. DuckDB 2.0.0 generated Parquet with the packaged TPC-H extension, default seeds, one generator thread, Snappy compression and 32,768-row groups. Every wheel reports 0.100.0. The bounded runs use four lanes and readers, 8,192 rows per batch, 64 MiB of query memory, 32,768 state rows and 1 GiB of spill. Serial uses one lane and reader, 256 MiB and one million state rows with spill disabled.

Separate runs overlapped and shared the machine with other workloads. The big, large and mid studies pin four logical CPUs on three physical cores because 25 and 57 are siblings. Compare within each pair. Avoid comparing their absolute times to runs using four physical cores. Some short cold measurements showed outliers. All orders are included.

## Reproduction

Use the [RAM-backed workflow](ram-backed-analytical-checks.md#reproduce-safely-on-linux) in private executable tmpfs with its `run_checked` wrapper. Set free-space floors of 60 GiB of RAM and 32 GiB on both filesystems at 250 ms intervals. Restore the locked solution with the pinned SDK and build each wheel with `python scripts/build_wheel.py --no-isolation`. Use offline caches, build 1.6.1 and setuptools 84.2.1. Install in separate environments and set interpreter variables for the builds above. AA is a second install of A. Skip slot and unfiltered unless reconstructing the discarded H trial. Use `DOTNET_PROCESSOR_COUNT=4` for benchmark workers.

```bash
study() {
    local name=$1 left=$2 right=$3 sf=$4 warm=$5 profiles=$6 mode=$7 query=$8 reverse=$9
    local -a options=(--mode serial) selection=()
    if [[ $mode == bounded ]]; then options=(--mode parallel-spill --spill bounded); fi
    for suffix in '' r; do
        if [[ $query != all ]]; then selection=(--queries "$query"); fi
        run_checked "$name$suffix" python3 -m tools.benchmarks.run_tpch_matrix \
            --baseline "$left" --candidate "$right" --cpus "${cpus[@]}" \
            --scale-factor "$sf" --runs 1 --warm-repeats "$warm" --profile-repeats "$profiles" \
            --schema-timings --output-dir "$scratch/$name$suffix" "${options[@]}" "${selection[@]}"
        left=$3
        right=$2
        query=$reverse
    done
}
cpus=(8 9 10 11); study slot "$A" "$H" 0.1 24 4 bounded 8,7 7,8
cpus=(8 9 10 11); study unfiltered "$A" "$H" 0.1 36 4 bounded 8 8
cpus=(8 9 10 11); study same "$A" "$AA" 0.1 24 4 bounded 8,7 7,8
cpus=(16 17 18 19); study samelong "$A" "$AA" 0.1 48 3 bounded 9,21 21,9
cpus=(16 17 18 19); study age "$A" "$Z" 0.1 48 4 bounded 9,21 21,9
cpus=(16 17 18 19); study late "$A" "$Z" 0.1 88 4 bounded 9 9
cpus=(20 21 22 23); study spill "$A" "$Z" 0.5 8 3 bounded 17 17
cpus=(20 21 22 23); study small "$A" "$Z" 0.25 7 3 bounded 17 17
cpus=(20 21 22 23); study resident "$A" "$Z" 0.1 20 3 bounded 17 17
cpus=(8 9 10 11); study joins "$A" "$F" 0.1 24 4 bounded 8,7 7,8
cpus=(8 9 10 11); study joinsbig "$A" "$F" 0.25 16 4 bounded 7,8 8,7
cpus=(8 9 10 11); study repeat "$A" "$F" 0.1 42 5 bounded 7,8 8,7
cpus=(12 13 14 15); study warm "$A" "$F" 0.1 48 4 bounded 9,21 21,9
cpus=(16 17 18 19); study sustained "$A" "$F" 0.1 88 4 bounded 9 9
cpus=(25 26 27 57); study big "$A" "$F" 0.5 6 3 bounded 9 9
cpus=(25 26 27 57); study large "$A" "$F" 0.5 8 3 bounded 17 17
cpus=(25 26 27 57); study mid "$A" "$F" 0.25 7 3 bounded 17 17
cpus=(24); study single "$A" "$F" 0.1 14 3 serial 7,8,9,17,21 21,17,9,8,7
cpus=(20 21 22 23); study guard "$A" "$F" 0.1 13 3 bounded 1,2,11,13,15,16,17 17,16,15,13,11,2,1
cpus=(20 21 22 23); study costs "$A" "$F" 0.1 16 4 bounded 6,10,13 13,10,6
cpus=(24); study six "$A" "$F" 0.1 24 4 serial 6 6
cpus=(8 9 10 11); study sixteen "$A" "$F" 0.1 28 4 bounded 16 16
cpus=(18); study single21 "$A" "$F" 0.1 28 4 serial 21 21
cpus=(16 17 18 19); study lifetime "$A" "$F" 0.1 48 4 bounded 21 21
cpus=(20 21 22 23); study ten "$A" "$F" 0.1 18 3 bounded 10 10
cpus=(12 13 14 15); study full "$A" "$F" 0.1 3 1 bounded all all
cpus=(24); study serial "$A" "$F" 0.1 3 1 serial all all
```

Repeat the process counters using the two indicated orders for each pair. The following also covers the separate Q8 reader comparison.

```bash
limits=(--batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768
        --max-spill-bytes 1073741824 --execution-parallelism 4)
actions() {
    local label=$1 target=$2 q=$3 runs=$4 warm=$5 leg=0 name py
    for py in "$A" "$target" "$target" "$A" "$target" "$A" "$A" "$target"; do
        leg=$((leg+1))
        name="$label-$leg"
        run_checked "$name" taskset -c 28-31 "$py" -m tools.benchmarks.tpch_cold_actions \
            --query "$q" --scale-factor .1 --runs "$runs" --warm-repeats "$warm" "${limits[@]}" \
            --parquet-parallelism 4 --worker-totals --worker-residency --worker-runtime-deltas \
            --thread-scheduler --output "$scratch/$name.json"
    done
}
actions sort "$Z" 21 3 8
actions probe "$Z" 9 1 48
actions combined "$F" 21 3 8
leg=0
for readers in 4 1 1 4 1 4 4 1; do
    leg=$((leg+1))
    run_checked "read-$leg" taskset -c 20-23 "$F" -m tools.benchmarks.tpch \
        --scale-factor .1 --queries 8 --runs 1 --warm-repeats 32 --profile-repeats 5 \
        --phase-timings --schema-timings "${limits[@]}" --parquet-parallelism "$readers" \
        --output "$scratch/read-$leg.json"
done
```

For isolated diagnostics use A's Python interpreter with `REPARK_CLI` set inside isolation to a temporary framework-dependent Release DLL. Instrument the stated intervals in both trees, sum nanoseconds per action and log outside the interval. Run `python -m tools.benchmarks.tpch` with the bounded limits, one first action, one warm call, four readers and the same alternating orders. Use SF 0.5 with six profiles for Q17 on CPUs 20–23, SF 0.1 with 46 profiles for Q9 on CPUs 24–27, and SF 0.1 with ten profiles for Q21 on CPUs 28–31. The merge diagnostic preceded the final early exit for exhausted readers. The scan diagnostics use their separate schedules above. No timing hooks ship in the engine.

## Verification

All 216 matrix legs passed DuckDB verification across 712 first actions, 10,424 warm actions and 1,640 profiles. Input hashes, complete output rows and schemas matched across legs of each study. Profiles ended with zero retained memory, spill and queued payload. The separate reader checks also verified against DuckDB. All 168 process-counter sessions verified and left zero spill files. The Release solution passed 4,418 tests. The installed wheel passed the native Iceberg smoke check and all 2,784 Python tests.

```bash
dotnet restore RePark.slnx --locked-mode
dotnet test RePark.slnx -c Release --no-restore
python scripts/iceberg/check_install.py
DOTNET_PROCESSOR_COUNT=1 JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=1 \
    python -m pytest -q -n 3 --dist loadfile --max-worker-restart=0 tests
```

The tests used generated data under loopback isolation. Builds, environments, temporary data, tests and spill used RAM-backed scratch. Minimum available RAM was 96.8 GiB. Minimum free space was 57.6 GiB on tmpfs and 128.2 GiB on the checkout volume. The largest sampled RSS for a single supervised process tree was 3.41 GiB.
