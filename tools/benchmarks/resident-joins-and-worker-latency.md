# Q7 resident joins and Q21 worker latency

December 31, 2026. This follows the [worker lifetime and regression study](worker-pair-buffers-and-replay.md#all-22-queries). We tested two hypotheses. Q7 could spend less time constructing and copying build references. Q21 could avoid resizing unique-key tables during replay and reduce the cost of instrumenting loops that run hundreds of thousands of times.

**Q21 improved in both orders.** Calls 11–32 fell from 185.50 to 154.24 ms in the paired 48-call matrices. The join chain allocated 2.52 MiB less per profile on the driving thread. **Q7 used less memory.** The 48-call comparison improved from 69.79 to 65.82 ms, with substantial variation between workers. Q7 took longer on first use. The full bounded suite also slowed. Keep both on the [roadmap](../../docs/roadmap.md#current-priorities) before release.

## Engine changes

- [Buffered joins](../../src/RePark/Operators/Joins/StatefulJoin.cs) keep the integer ID already held by the build index. [Output](../../src/RePark/Operators/Joins/JoinProbe.cs) holds that ID alongside the probe position until it materializes the batch. A negative ID still means a left miss. The build lives through each gather. Selection capacity costs 12 bytes per row including space for a fallback ID copy, down from 32. [Sizing](../../src/RePark/Arrow/RetainedSize.cs) uses a constant charge only when every projected payload column is fixed width with no nulls in any retained batch.
- [Compact replay](../../src/RePark/Operators/Joins/CompactJoinReplay.cs) uses the admitted partition count after reserving both frames. [The set](../../src/RePark/Operators/Joins/CompactJoinKeySet.cs) sizes for at least `rows - 1` nonzero keys at 75% occupancy because zero lives separately. It checks the live one-third budget before allocation. A declined hint allows incremental growth. A nonzero hash key can reuse its lookup slot unless the table grows. Duplicates are checked even at the row limit. Typed Arrow spans respect slices and validity.
- [Pair spill](../../src/RePark/Operators/Distinct/IntegerPairSpill.cs) checks stored values directly while either column can still narrow. Null slots store zero and keep their validity bits. The [page writer](../../src/RePark/Operators/Distinct/IntegerPairSort.cs), [group completion](../../src/RePark/Operators/Distinct/DistinctCount.Integer.cs), compact insertion and join append request optimized code on the first compilation. This trades some first-use compilation for less instrumented work. Runtime, reader and memory defaults stay unchanged.

## Paired results

A is `fdf99f8`. D is `8d6c9d8`. Timings are milliseconds on a shared Threadripper 3970X. Forward ran A D D A and reverse ran D A A D. Each leg used the installed Release wheel, generated SF 0.1 Parquet including 600,572 line items, four execution lanes and readers, 8,192-row batches, 64 MiB, 32,768 state rows and a 1 GiB spill cap. We averaged per-leg medians for warm calls and per-leg measurements for cold calls. MAD is the mean within-leg median absolute deviation. The order of queries was Q7 then Q21. Each leg included four subsequent profiles per query, separate from timed calls.

| Query | Forward warm | Reverse warm | Both warm | MAD | Cold | Cold schema | First pull | Warm Python |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q7 | 68.33 → 67.59 | 71.25 → 64.04 | 69.79 → 65.82 | 6.87 → 7.06 | 251.15 → 289.10 | 116.73 → 119.39 | 249.99 → 287.86 | 0.11 → 0.10 |
| Q21 | 181.79 → 144.48 | 166.35 → 150.52 | 174.07 → 147.50 | 14.13 → 9.39 | 324.55 → 370.91 | 84.49 → 96.73 | 323.73 → 370.01 | 0.10 → 0.10 |

A single 526 ms candidate Q21 cold call had considerable influence. The other three were 304–333 ms. Q7 candidate cold calls ranged from 242 to 359 ms. [Separate first actions](#cold-controls) check that cost with more processes.

| Profile mean or peak | Q7 A → D | Q21 A → D |
| --- | ---: | ---: |
| Worker CPU | 75.26 → 74.24 | 243.82 → 212.87 |
| Join chain self time | 18.14 → 17.54 | 51.10 → 52.47 |
| Join chain self allocation, MiB | 3.040 → 3.029 | 16.953 → 14.432 |
| Filtered distinct count self time | — | 67.54 → 47.75 |
| Scan pipeline self time | 37.76 → 39.35 | 34.12 → 37.44 |
| Parquet reader wait | 3.99 → 3.52 | 11.57 → 12.65 |
| Worker JIT | 2.43 → 0.04 | 29.12 → 6.46 |
| Worker allocation, MiB | 4.89 → 4.88 | 27.08 → 24.55 |
| GC pause | 9.58 → 9.77 | 19.16 → 19.78 |
| Gen 0 / 1 / 2 collections | 7.31 / 7.31 / 7.31 → 7.12 / 7.12 / 7.12 | 11.00 / 10.25 / 10.25 → 10.06 / 10.06 / 10.06 |
| Peak worker RSS, MiB | 229.5 → 208.5 | 252.5 → 243.0 |
| Peak tracked state, bytes | 2,295,118 → 2,288,718 | 3,221,176 → 3,221,176 |
| Runs / written / peak spill, bytes | 0 / 0 / 0 | 52 / 10,029,544 / 3,721,504 |

Operator self metrics cover the driving thread. Worker counters cover the process. JIT activity can overlap execution. Comparing only the final profiles would miss the earlier latency spike. The two paired matrices peaked at 631 and 624 MiB sampled process-tree RSS. These counters do not isolate native Arrow allocation.

## Q7 resident joins

Q7 returned four rows. The same 13,112 buffered build rows, 33,802 batch probes and 320,019 rejections from 348,762 filter rows appeared on both sides. No Q7 spill occurred.

The [earlier repeat](worker-pair-buffers-and-replay.md#all-22-queries) was 6.8% slower at 32 calls. We first compared H (`1aa556d`, before duplicate links) with A at 26 calls. Forward rose 12.2%, reverse fell 5.8%. Two shorter single-order checks at 24 calls put H → I (`9259bad`, duplicate links and the unused pair pool) up 2.8% and I → A (indexed replay and contiguous gather) up 4.7%. A probe with just integer handles averaged 61.46 → 60.63 ms across both orders. These checks cannot assign the earlier regression to a single commit.

| Comparison | Calls | Forward | Reverse | Combined |
| --- | ---: | ---: | ---: | ---: |
| Two installations of A | 32 | 71.27 → 70.00 | — | −1.8% |
| H → D | 32 | 107.91 → 78.15 | 71.58 → 69.93 | −17.5% |
| A → D | 48 | 68.33 → 67.59 | 71.25 → 64.04 | −5.7% |
| A → D | 72 | 76.23 → 65.10 | 70.79 → 72.86 | −6.2% |

The two installations of A produced individual medians of 61.9–78.1 ms. H's first 32-call median was 124.6 ms, so the historical comparison overstates the likely gain. At 72 calls the reverse order was **2.9% slower**, and the last 24 calls averaged 72.1 ms on both sides. Across the 72-call comparisons, profile CPU fell 82.82 → 77.15 ms and join self time 19.33 → 15.61 ms. Reader wait was 3.46 → 3.58 ms. The old regression did not recur consistently. Keep the lower selection cost and recheck timing on quiet cores.

### Join without Parquet

We isolated the operator with two in-memory Arrow inputs in a fresh session per case. Match every probe, force a right build, collect count and sum, and check both against the generated values every time. The sessions ran 72 warm actions and four profiles each on CPUs 16–19. H is `1aa556d`. Order was H A D D A H then D A H H A D. The duplicate case doubles output rows. This synthetic check uses Q7's row counts with different selectivity and output.

| Keys | H warm | A warm | D warm | A → D CPU | A → D join self | A → D worker MiB | A → D cold |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Unique | 10.53 | 8.41 | 4.81 | 11.43 → 9.59 | 9.47 → 7.62 | 1.745 → 1.432 | 97.09 → 107.97 |
| Twice each | 12.32 | 13.50 | 11.20 | 9.15 → 13.62 | 7.02 → 11.93 | 2.053 → 1.741 | 115.18 → 113.45 |

The unique-key change held across all four A and D medians (A 7.00–9.10, D 4.16–5.74). Duplicates were noisy. A ranged from 9.95 to 22.18 and D from 7.81 to 12.97. The higher CPU on duplicate profiles warrants a follow-up. Peak tracked state rose by 240 bytes in both cases to 5,054,256 and 4,415,864 bytes. The largest sampled tree used 172 MiB. All results were resident.

## Q21 worker lifetime

Q21 returned 47 rows. Each focused profile built 162,314 compact replay keys and probed 8,833 rows. Of 980,381 pair rows, 917,427 went through narrow clustered spill and 62,954 went to direct reduction. In the paired matrices, calls 11–32 went from 189.49 to 153.76 ms forward and 181.51 to 154.71 ms in reverse. Calls 21–32 alone averaged 198.7 → 154.6 ms.

We also ran four independent legs in A D D A order. Each leg used one worker launched by the first query, a second primed by two parse requests and a third with a primed runtime observer. Each executed one initial action then 96 warm actions. We averaged the two per-worker medians for each interval. CPU and runtime columns are means from the observed workers only. CPU samples have 10 ms granularity. The 11–32 and 1–96 rows summarize overlapping intervals.

| Warm calls | Fresh | Prestarted | Observed | CPU | JIT | GC pause | Managed MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1–10 | 144.8 → 149.9 | 157.6 → 139.2 | 155.3 → 137.8 | 241.0 → 211.5 | 29.6 → 18.3 | 15.1 → 15.9 | 27.4 → 24.8 |
| 11–20 | 162.7 → 151.5 | 198.4 → 138.4 | 169.9 → 143.7 | 284.0 → 233.0 | 51.1 → 31.6 | 16.0 → 16.1 | 27.3 → 24.8 |
| 21–32 | 204.9 → 144.3 | 195.0 → 143.8 | 186.5 → 149.2 | 302.1 → 260.8 | 60.2 → 54.1 | 15.7 → 15.8 | 27.3 → 24.8 |
| 11–32 | 188.5 → 146.8 | 196.4 → 142.6 | 181.7 → 146.6 | 293.9 → 248.2 | 56.1 → 43.9 | 15.8 → 16.0 | 27.3 → 24.8 |
| 33–48 | 179.2 → 142.1 | 158.9 → 135.9 | 158.6 → 138.1 | 263.8 → 238.1 | 54.4 → 46.6 | 15.3 → 14.9 | 27.3 → 24.8 |
| 49–72 | 122.4 → 126.9 | 112.4 → 114.6 | 122.0 → 124.3 | 234.6 → 210.4 | 76.2 → 43.6 | 13.7 → 14.5 | 27.3 → 24.8 |
| 73–96 | 106.1 → 109.4 | 103.7 → 102.0 | 105.7 → 106.9 | 191.9 → 205.2 | 45.5 → 60.2 | 13.0 → 13.9 | 27.3 → 24.8 |
| 1–96 | 143.2 → 132.2 | 137.2 → 127.3 | 139.8 → 129.8 | 243.0 → 222.5 | 55.4 → 45.7 | 14.4 → 14.9 | 27.3 → 24.8 |

For calls 11–32, every candidate worker was faster than either baseline worker in its mode. Fresh workers improved 22%, parse-prestarted workers 27% and observed workers 19%. Across all 96 calls the improvements were 7–8%. The gain is concentrated in the middle. **Calls 49–72 slowed in all three modes.** At calls 73–96 fresh workers were 3.1% slower and observed workers used 13.3 ms more CPU, including a rise in JIT time. Parse-prestarted workers were slightly faster. Check whether the next compilation wave shifts later with these changes.

Peak sampled worker RSS was 271.2 → 245.0 MiB fresh, 264.6 → 259.8 MiB prestarted and 254.5 → 246.9 MiB observed. Peak sampled process-tree RSS across these runs was 602 MiB. Each observed warm action averaged 53.22 → 46.85 compiled methods, 10.67 → 10.86 gen 2 collections and 27.31 → 24.79 MiB allocated. Observation adds work, so compare within each mode.

### Why optimize these loops

An initial observed baseline worker took 206 ms at calls 21–32. A diagnostic control with `DOTNET_TieredPGO=0` took 111 ms. This single control motivated inspecting the JIT summary. It showed instrumented code for compact insertion, join append, pair width detection, page packing and group completion. No runtime switch is required by the changes.

In a separate continuous profile series, an intermediate build with IDs and sized replay cut allocation to 24.57 MiB at profiles 11–32 while elapsed time went from 160.69 to 165.89 ms. The complete build averaged 143.45 ms in that window. At profiles 49–64, filtered distinct count took 70.75 ms on A, 67.21 ms with sizing and 49.70 ms on D. These are diagnostic sequences, each from a single worker. The changes to individual methods were evaluated together.

## Cold controls

We ran A D D A then D A A D on CPUs 16–19. Each leg ran four fresh and four parse-prestarted workers per query, each with two warm calls. Values are medians over 16 workers per build and mode. The last column takes the median of per-worker two-call means.

| Query and startup | First action | First pull | First action CPU | Next two |
| --- | ---: | ---: | ---: | ---: |
| Q7 fresh | 249.5 → 287.4 | 248.6 → 286.8 | 230.0 → 270.0 | 59.7 → 59.9 |
| Q7 prestarted | 207.3 → 257.3 | 206.7 → 256.5 | 200.0 → 245.0 | 58.2 → 67.7 |
| Q21 fresh | 375.9 → 365.6 | 374.6 → 364.8 | 420.0 → 410.0 | 148.5 → 138.2 |
| Q21 prestarted | 307.6 → 315.7 | 307.0 → 315.0 | 350.0 → 365.0 | 140.8 → 133.3 |

**Q7 startup regressed in both orders.** The fresh-worker penalty was 54.3 ms forward and 23.7 ms in reverse. Q21 fresh startup moved in opposite directions (334.0 → 358.9 ms forward and 420.9 → 367.6 ms in reverse). A warm speedup does not establish a benefit for one-shot jobs.

A separate Q7 comparison on CPUs 24–27 used A B D C C D B A, three workers per mode in each leg, with runtime counter sessions added. Fresh medians were 272.9 ms on A, 295.4 on B, 304.7 on C and 296.9 on D. Observed first-action JIT time rose from 57.9 ms on A to 67.7 on B and 76.7 on D. The first slowdown appeared with IDs alone. Profile first-use compilation of the [fixed-width ID gather](../../src/RePark/Operators/Joins/JoinBuildProjection.cs) and output append independently before changing their compilation policy. These measurements do not identify a single cause.

## All 22 queries

Both suites ran in both orders with two warm calls and one subsequent profile per query per leg. Serial used CPU 13, one reader, 256 MiB, one million state rows and spill disabled. Sums add per-query timings. Cold timings include first-use work. Warm results use different session lengths from the focused tests.

| Query | Serial warm | Serial cold | Bounded warm | Bounded cold |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 74.6 → 72.6 (-2.7%) | 207.0 → 216.4 (+4.6%) | 55.7 → 72.6 (+30.5%) | 181.6 → 220.7 (+21.5%) |
| Q2 | 20.6 → 21.6 (+5.2%) | 229.0 → 221.7 (-3.2%) | 62.1 → 79.9 (+28.6%) | 235.6 → 282.2 (+19.8%) |
| Q3 | 43.3 → 52.9 (+22.3%) | 233.0 → 288.8 (+24.0%) | 48.9 → 50.9 (+4.0%) | 213.8 → 225.8 (+5.6%) |
| Q4 | 28.3 → 30.8 (+8.8%) | 201.6 → 203.6 (+1.0%) | 28.5 → 29.8 (+4.5%) | 204.8 → 211.1 (+3.1%) |
| Q5 | 44.9 → 42.6 (-5.1%) | 247.0 → 261.4 (+5.8%) | 54.6 → 61.4 (+12.4%) | 228.6 → 246.3 (+7.7%) |
| Q6 | 39.0 → 36.0 (-7.8%) | 179.3 → 171.6 (-4.2%) | 38.1 → 40.4 (+6.1%) | 178.0 → 183.7 (+3.2%) |
| Q7 | 51.1 → 51.2 (+0.2%) | 267.7 → 266.6 (-0.4%) | 67.7 → 59.0 (-12.8%) | 239.8 → 270.9 (+13.0%) |
| Q8 | 60.1 → 60.9 (+1.3%) | 274.5 → 262.2 (-4.5%) | 47.3 → 56.7 (+20.0%) | 248.3 → 298.5 (+20.3%) |
| Q9 | 78.7 → 85.4 (+8.6%) | 289.3 → 286.2 (-1.1%) | 122.5 → 140.3 (+14.6%) | 282.0 → 324.3 (+15.0%) |
| Q10 | 67.6 → 66.1 (-2.2%) | 283.0 → 287.0 (+1.4%) | 98.5 → 77.2 (-21.6%) | 251.8 → 284.0 (+12.8%) |
| Q11 | 29.7 → 31.4 (+5.8%) | 232.1 → 225.0 (-3.1%) | 40.5 → 50.1 (+23.8%) | 212.9 → 219.3 (+3.0%) |
| Q12 | 50.4 → 50.5 (+0.3%) | 239.0 → 222.8 (-6.8%) | 44.6 → 46.4 (+4.0%) | 219.0 → 224.9 (+2.7%) |
| Q13 | 62.5 → 54.1 (-13.4%) | 178.2 → 167.2 (-6.2%) | 70.2 → 68.9 (-1.8%) | 202.5 → 213.2 (+5.3%) |
| Q14 | 39.9 → 38.0 (-4.7%) | 216.1 → 198.4 (-8.2%) | 49.6 → 51.5 (+3.9%) | 193.5 → 206.5 (+6.7%) |
| Q15 | 25.8 → 25.9 (+0.5%) | 192.8 → 193.7 (+0.5%) | 25.2 → 22.5 (-10.7%) | 178.3 → 193.5 (+8.5%) |
| Q16 | 16.5 → 15.4 (-7.2%) | 201.3 → 196.6 (-2.4%) | 58.5 → 66.1 (+13.1%) | 211.0 → 219.7 (+4.1%) |
| Q17 | 61.7 → 61.6 (-0.1%) | 257.0 → 251.0 (-2.4%) | 80.8 → 77.3 (-4.4%) | 240.0 → 253.6 (+5.7%) |
| Q18 | 48.9 → 51.8 (+5.8%) | 258.4 → 257.8 (-0.2%) | 101.8 → 103.9 (+2.1%) | 250.4 → 256.4 (+2.4%) |
| Q19 | 73.8 → 77.2 (+4.6%) | 259.6 → 245.5 (-5.4%) | 58.2 → 49.5 (-14.9%) | 228.1 → 228.4 (+0.1%) |
| Q20 | 50.2 → 51.8 (+3.3%) | 224.3 → 233.4 (+4.0%) | 50.7 → 60.8 (+19.9%) | 245.5 → 240.5 (-2.0%) |
| Q21 | 74.2 → 72.4 (-2.4%) | 299.1 → 300.4 (+0.4%) | 137.7 → 132.4 (-3.8%) | 315.2 → 330.7 (+4.9%) |
| Q22 | 36.6 → 35.2 (-3.8%) | 215.9 → 204.2 (-5.5%) | 40.9 → 40.1 (-1.8%) | 204.4 → 198.9 (-2.7%) |
| Sum | 1078.3 → 1085.6 (+0.7%) | 5185.1 → 5161.3 (-0.5%) | 1382.6 → 1438.1 (+4.0%) | 4965.1 → 5332.9 (+7.4%) |

Serial warm sums moved −0.9% forward and +2.2% in reverse. Bounded warm sums rose **6.0% forward and 2.2% in reverse**. Both improved on bounded Q7 and Q21. Bounded Q1, Q2, Q5, Q6, Q8, Q9, Q11, Q18 and Q20 slowed in both short orders. No suite-wide speedup is established.

| Profile sums or maxima | Serial A → D | Bounded A → D |
| --- | ---: | ---: |
| Summed CPU, ms | 1,078.3 → 1,069.5 | 2,052.6 → 2,062.0 |
| Summed worker allocation, MiB | 189.04 → 188.95 | 195.10 → 191.94 |
| Peak tracked state, MiB | 58.46 → 58.46 | 8.47 → 8.45 |
| Peak worker RSS, MiB | 166.1 → 160.6 | 232.78 → 233.03 |
| Peak spill, MiB | 0 → 0 | 4.93 → 4.93 |
| Spill written, bytes | 0 → 0 | 22,162,480 → 22,162,480 |

Sampled process-tree RSS peaked at 642 MiB for serial and 626 MiB for bounded. Every query kept the same spill volume and peak. Eight bounded queries lowered tracked state. The remaining tracked peaks held steady.

### Follow-up checks

Nine warm calls and two profiles per leg retested eleven bounded queries. We reversed both build and query order on the second pass. The warm sum rose 1.1% forward and fell 10.1% in reverse.

| Query | Forward warm change | Reverse warm change | Combined warm, ms |
| --- | ---: | ---: | ---: |
| Q1 | +7.8% | −18.0% | 50.57 → 47.27 |
| Q2 | +5.7% | −26.6% | 78.23 → 68.57 |
| Q5 | +11.5% | +12.3% | 56.52 → 63.23 |
| Q6 | +8.7% | +36.2% | 32.95 → 40.35 |
| Q7 | −5.9% | −7.4% | 58.26 → 54.37 |
| Q8 | −14.5% | +6.4% | 45.22 → 42.85 |
| Q9 | +5.4% | −25.6% | 147.60 → 131.19 |
| Q11 | −21.8% | +1.7% | 47.32 → 42.80 |
| Q16 | +54.8% | −27.4% | 69.13 → 74.68 |
| Q20 | +2.0% | −2.2% | 62.07 → 61.83 |
| Q21 | −19.2% | −3.7% | 147.60 → 130.29 |

Q7 join self time fell 14.63 → 11.93 ms, and Q21 join self time fell 83.15 → 59.70 ms in these earlier profiles. **Q5 and Q6 were slower in both orders** and deserve isolated repeats. Q5 profile CPU moved 115.79 → 113.89 ms and join self time 55.31 → 53.31 ms. Q6 has no join or distinct count. Its decoder time moved 24.01 → 20.97 ms and its slowest candidate leg had a 56.65 ms median. Timing on a shared host alone cannot establish why these two slowed.

## Verification and reproduction

The Release suite passed 4,336 .NET tests. The installed-wheel suite passed 2,783 Python tests including 495 benchmark tests. New cases check [duplicate strings after disposal](../../tests/RePark.Tests/BatchJoinProbeTests.cs), [sliced dates and late nulls](../../tests/RePark.Tests/BufferedInnerJoinTests.cs) and [load boundaries, cancellation and memory refusal](../../tests/RePark.Tests/CompactJoinKeySetTests.cs).

All 22 queries matched DuckDB in both modes and both orders. We cross-checked input hashes, columns, rows and output schemas across 113 result files, including the focused and diagnostic sessions. Every checked profile ended with zero tracked state, spill and reader reservations. Worker runs left no spill files. All data was generated and ran under loopback isolation. No production tables or live credentials were used.

The [supervisor](../../scripts/ci/watch_resources.py) sampled every 250 ms with reserves of 52 GiB available RAM and 25 GiB free per filesystem. Available RAM stayed above 94 GiB, free tmpfs above 58 GiB and free workspace disk above 72 GiB. Peak sampled RSS for any one process tree was 3.45 GiB. Builds, installed wheels, inputs, outputs and spill used RAM-backed scratch. The host swap-out counter increased by 28.83 MiB through the last comparison. This is system-wide and cannot be attributed to these jobs. One setup attempt reused a scratch directory name and exited before timing. The retry used a new directory.

The installed packages were Linux x64 Release wheels built with .NET SDK 11.0.100, Python 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and the matching TPC-H extension. The two experimental builds were diagnostic snapshots. B applied integer handles alone. C added partition sizing, typed replay and single-probe insertion before the final fixed-width and method compilation changes.

| Label | Revision | Wheel SHA-256 |
| --- | --- | --- |
| H | `1aa556d` | `249a78a03d3911a825e789f61ab8ff6c7041929927ae2a3696894c855279414a` |
| I | `9259bad` | `6d3b156e65ad8c5fd3e122f37dead709a9bf976db579551a4537543229ba3abc` |
| A | `fdf99f8` | `1323b53dd03f7b1cae874461d965ae7922713b7909181a338fbecf4add667762` |
| B | Handles only | `a3435b0e96409d02fbef1ce0f6bb075683cc621dc59310cd2ef96db7f7298f46` |
| C | Handles and replay | `5f751e902b866cb81cdbfd7c09b5e0770a6ab65150068aa98e48351690c02414` |
| D | `8d6c9d8` | `5282e4afc090c8afd3da7d927460abbfd2037c3485969c3c15daf2d8e3856f8c` |

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and use the [measure function](short-scans-and-order-lookups.md#reproduction). Set H, I, A and D to absolute Python paths in their respective environments and AA to a second install of A. Use separate scratch directories. CPU numbers describe this host. The control and main tracks used disjoint CPU sets on a shared machine. The Python tests also ran on separate cores during part of the measurements.

```bash
bounded=(--mode parallel-spill --spill bounded --schema-timings)
cpus=(8 9 10 11)
measure historic "$H" "$A" .1 1 26 4 "${bounded[@]}" --queries 7
measure histrev "$A" "$H" .1 1 26 4 "${bounded[@]}" --queries 7
measure link "$H" "$I" .1 1 24 3 "${bounded[@]}" --queries 7
measure select "$I" "$A" .1 1 24 3 "${bounded[@]}" --queries 7
measure hot "$A" "$D" .1 1 48 4 "${bounded[@]}" --queries 7,21
measure hotr "$D" "$A" .1 1 48 4 "${bounded[@]}" --queries 7,21
measure full "$A" "$D" .1 1 2 1 "${bounded[@]}"
measure fullr "$D" "$A" .1 1 2 1 "${bounded[@]}"
measure controls "$A" "$D" .1 1 9 2 "${bounded[@]}" --queries 1,2,5,6,8,9,11,16,20,7,21
measure controlsr "$D" "$A" .1 1 9 2 "${bounded[@]}" --queries 21,7,20,16,11,9,8,6,5,2,1
cpus=(13)
measure serial "$D" "$A" .1 1 2 1 --mode serial --schema-timings
measure serialf "$A" "$D" .1 1 2 1 --mode serial --schema-timings
cpus=(16 17 18 19)
measure aa7 "$A" "$AA" .1 1 32 4 "${bounded[@]}" --queries 7
measure before7 "$H" "$D" .1 1 32 4 "${bounded[@]}" --queries 7
measure after7 "$D" "$H" .1 1 32 4 "${bounded[@]}" --queries 7
measure long7 "$A" "$D" .1 1 72 6 "${bounded[@]}" --queries 7
measure long7r "$D" "$A" .1 1 72 6 "${bounded[@]}" --queries 7
```

For the worker comparison, run this under the same loopback-only resource supervisor in A D D A order with a fresh output path each time.

```bash
limits=(--batch-size 8192 --execution-parallelism 4 --parquet-parallelism 4
        --max-memory-bytes 67108864 --max-state-rows 32768 --max-spill-bytes 1073741824)
taskset -c 8-11 "$PY" -m tools.benchmarks.tpch_cold_actions --query 21 --scale-factor .1 \
  --runs 1 --warm-repeats 96 "${limits[@]}" --worker-totals --worker-residency \
  --worker-runtime-deltas --output "$OUT"
```

For the cold checks use CPUs 16–19, `--runs 4 --warm-repeats 2`, omit `--worker-runtime-deltas` and run Q7 and Q21 separately. For the instrumented series, use the same limits with `python -m tools.benchmarks.tpch --queries 21,7 --scale-factor .1 --runs 1 --warm-repeats 1 --profile-repeats 96 --output "$OUT"`. A and C used 64 profiles each. The runtime control used 40 warm actions with the diagnostic environment variable set only for that child. To inspect method tiers set `DOTNET_JitDisasmSummary=1` and direct `DOTNET_JitStdOutFile` to scratch for a separate diagnostic run.

For the isolated join, use [the join probe pattern](join_probe.py) with the limits above, a temporary spill directory and `join_strategy="build_right"`. For `n` equal to 13,112 then 6,556, make both keys Int64 with `id[i] = (i % n) * 11`. The right side has 13,112 rows with Int64 `weight[i] = i + 1`. The left side has 33,802 keys. Check each aggregate against a direct sum of all matching weights including duplicates. Require 13,112 buffered rows, no spill and zero retained state after every profile.
