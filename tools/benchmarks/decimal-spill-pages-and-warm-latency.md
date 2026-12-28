# Warm Q1 and bounded decimal spill pages

**Keep the narrower Q1 arithmetic for warm latency and the shared spill buffer for allocation.** On generated SF 0.25 data warm Q1 fell 7.8% and 8.5% in opposite run orders. In long sessions the Q17 worker allocated 13.9% less and Q20 allocated 6.2% less. The elapsed time for those two queries varied with run order. The evidence supports no general startup, RSS or spill reduction.

## Builds and controls

| Build | Revision | Linux x64 Release wheel SHA-256 |
| --- | --- | --- |
| A, [previous ordering work](decimal-group-ordering.md) | `55a7c3c` | `d4e1f704dffad6a466a50409cc88da71fb611c95f581b2230efc652592406d2a` |
| B, alternate string hash, dropped | `f671d0d` | `9cfab1be2b9dff1962babf4fd189edb77e58fa41dd1997d074aa9fc2aae45f89` |
| C, compact spill buffer | `5c087b3` | `f8da0abb4ba858b09475a0f9a7954e1ce9d811661500fa57c7292212e165cab9` |
| D, alternate decimal bounds, superseded | `6ca3c82` | `0b6bd4a713e55e3b8864cf80234ff3c8e98ad8ef36fe746b3533f35e981721ac` |
| E, C plus narrow adjusted products | `3edc6b0` | `c9827944c1112c3eff90f028846daf239417841444c2a0ecba68b726eaed85ea` |

A reproduces the `2c81a02` wheel. All wheels report 0.100.0. The goals were to improve warm Q1 beyond repeat variation and reduce work per bounded decimal run. Require matching typed results, stable spill counts and no increase in peak live spill. See the [decision criteria](../../docs/roadmap.md#performance-decisions).

We ran on a shared Threadripper 3970X. Some builds and correctness tests ran on separate cores during measurements. We used 600,572 lineitem rows at SF 0.1 and 1,499,579 at SF 0.25. All queries used batches of 8,192. Serial uses one thread with spill disabled. Bounded uses four cores, four readers and four execution lanes with 32,768 state rows, 64 MiB tracked memory and 1 GiB live spill. Runtime and reader defaults stayed fixed.

Each four-leg comparison ran left, right, right, left. Tables show baseline → candidate regardless of which ran first. Paired changes compare first occurrences and second occurrences. Repeats compare the second leg of each build with its first. Matrix timings average two leg medians per build. Session time sums cold and warm calls and is divided by sessions per leg. The [driver](tpch.md) verifies all timed outputs against DuckDB. It runs the profiles separately after timing.

## Warm Q1

Of 600,572 rows, 591,856 passed the predicate. The compact string cache had 591,852 hits and four misses. Q1 evaluated 1,183,712 adjusted products, reusing the discounted amount 591,856 times. The worker allocated only 0.46 MiB per profile. C changes private spill pages, a path serial Q1 never takes.

1. **Drop B.** A smaller hash for two single-byte keys left the hit rate unchanged. Warm times changed by +2.9% and −0.6% across orders. Sixteen-call sessions took 7.3% and 1.4% longer.
2. **Replace D.** Combining signed precision checks and skipping the full precision check on a product of two signed 64-bit inputs gave +0.8% and +1.4% warm. Seventeen-call sessions took 0.6% and 1.9% longer.
3. **Keep E.** The [adjusted product](../../src/RePark/Expressions/ScalarExpression.AdjustedProduct.cs) checks the scaled constant once at bind time. A signed 32-bit constant and rate yield an adjustment of magnitude at most 2^32. Multiplying by a signed 64-bit amount gives at most 2^95, which fits 29 decimal digits. With at least 10 adjustment digits, 29 product digits and unchanged scale, a widening multiply is exact. The inline reducer and selected projection share this check. The original checked fallback still handles wider inputs and smaller declared precisions.

| First leg and comparison | SF | Sessions × calls | Cold ms | Warm ms | Paired warm changes | Warm repeats | Session change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| C, C → E | 0.1 | 2 × 16 | 189.3 → 193.2 | 70.41 → 67.75 | −2.3%, −5.2% | +3.2%, +0.2% | −3.2% |
| E, C → E | 0.1 | 2 × 16 | 188.7 → 190.6 | 69.38 → 67.77 | −1.5%, −3.1% | 0.0%, −1.6% | −1.8% |
| A, A → E | 0.25 | 2 × 15 | 308.9 → 303.9 | 184.00 → 169.64 | −6.9%, −8.7% | +0.7%, −1.4% | −7.3% |
| E, A → E | 0.25 | 2 × 15 | 305.8 → 284.7 | 182.16 → 166.70 | −7.8%, −9.2% | +1.2%, −0.3% | −8.5% |
| E, A → E | 0.1 | 1 × 37 | 199.0 → 197.0 | 74.88 → 68.04 | −8.8%, −9.5% | +0.2%, −0.5% | −7.8% |

At SF 0.1 the first C → E comparison was close to repeat variation. Exclusive `scanPipeline` time fell from 30.60 to 28.37 ms and from 30.82 to 28.53 ms in reverse. At SF 0.25 in the A-first run it fell from 87.26 to 72.38 ms. Source reads moved from 101.30 to 100.57 ms. Profile CPU fell from 189.76 to 174.27 ms. The first schema arrived later (81.67 → 87.66 ms), first pull moved from 308.57 to 303.16 ms, warm first pull from 183.71 to 169.34 ms and warm Python conversion stayed at 0.12 ms. Allocation held at 1.07 MiB per profile, GC pauses moved from 14.85 to 14.18 ms and the worker peak working set moved from 152.69 to 151.73 MiB. In reverse, pipeline time fell from 87.16 to 70.17 ms, source reads from 100.43 to 99.49 ms and CPU from 188.90 to 170.71 ms. These larger inputs produced 2,956,852 adjusted products, 1,478,426 reuses and four cache misses per profile. No spill occurred.

## Compact spill pages

On A every compact page allocated three arrays even though [the spill writer](../../src/RePark/Execution/SpillWorkspace.cs) writes and disposes each Arrow batch synchronously. C uses one pool rental split into three non-overlapping Int32 slices for private pages whose bounds permit compact keys and subtotals. It clears the logical payload before use and returns the buffer in `finally`. A full 2,048-row page requests 24,576 bytes, covered even after pool rounding by the existing 2,048 + 96 × rows reservation. Wider schemas and final results retain their own buffers. The [lifetime rules](../../docs/adaptive-aggregation.md) require revisiting this if a future writer queues pages.

### Separate stage probes

All 1,092,692 Q17 private rows in 560 pages and 207,966 Q20 rows in 103 pages used the compact layout in the probe. On the driving thread, building the Arrow batches went from 13,569,432 to 416,640 allocated bytes for Q17 and from 2,579,664 to 76,632 for Q20. These measurements exclude the buffer rental and clearing before `BatchViews.Build`. Use the worker measurements below for the entire allocation cost.

| A, warm median ms | Accumulate | Compact | Bounds | IPC write | Build private pages | Load pages | Merge loop | Build results |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q17 | 16.01 | 33.03 | 4.42 | 15.47 | 24.05 | 11.80 | 40.09 | 0.96 |
| Q20 | 7.43 | 8.52 | 1.18 | 3.50 | 4.69 | 2.69 | 38.62 | 2.74 |

Temporary Release CLIs ran `tpch.py` at SF 0.25 with the bounded settings, one cold call, nine warm calls and one profile. We took warm medians only. We used `Stopwatch.GetTimestamp` around input, compaction, `MeasureBounds`, run writes, `BatchViews.Build`, `RunCursor.Load` and merge enumeration. The merge clock excludes yielded time, loads and batch construction. Write time excludes nested merge and construction. `GC.GetAllocatedBytesForCurrentThread` covered each batch build. No probe runs in an installed wheel.

A second probe bound byte views once for compact null-free input pages. In C, trial, trial, C order, Q17 merge times went from 50.45 to 31.08 and from 35.11 to 26.54 ms. Q20 changed from 15.63 to 30.78 and from 15.65 to 13.24 ms. We dropped the trial. The stage timings were sensitive to compilation and scheduling. They do not predict whole-query performance.

### Worker sessions at SF 0.25

Each [worker diagnostic](tpch-cold-actions.md) leg averaged one fresh worker and one prestarted by parsing two statements. CPU is the sum of action CPU. Allocation, JIT and GC cover the entire worker lifetime through the observation after its final action. Peak RSS uses the worker process high-water mark. The worker kept its PID and start ticks over every session and each session left zero spill files.

| Query, first build | Calls | Fresh seconds | Prestarted seconds | Combined seconds | Paired changes | Repeats | CPU seconds |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q17, C | 24 | 11.68 → 11.62 | 11.90 → 11.38 | 11.79 → 11.50 | +0.4%, −5.2% | +4.5%, −1.3% | 19.99 → 19.46 |
| Q20, A | 40 | 8.93 → 10.22 | 8.73 → 9.65 | 8.83 → 9.93 | +12.9%, +12.0% | −10.7%, −11.4% | 12.73 → 13.83 |
| Q20, C | 40 | 8.56 → 7.83 | 8.99 → 8.55 | 8.78 → 8.19 | +1.1%, −14.1% | +5.6%, −10.3% | 12.48 → 11.82 |

| Query, first build | First ms | Warm ms | Allocated MiB | Peak RSS MiB | GC pause ms | JIT ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q17, C | 669 → 569 | 408 → 387 | 2,157 → 1,856 | 328 → 318 | 1,201 → 1,164 | 3,861 → 3,792 |
| Q20, A | 341 → 386 | 217 → 231 | 1,544 → 1,448 | 290 → 289 | 442 → 483 | 2,991 → 3,462 |
| Q20, C | 341 → 318 | 209 → 201 | 1,543 → 1,448 | 277 → 287 | 430 → 386 | 2,725 → 2,612 |

The 12.5% Q20 slowdown in A-first order was concentrated in the first 26 warm calls. Fresh-worker mean time over warm calls 1–13, 14–26 and 27–39 went from 208 to 279, 248 to 274 and 203 to 199 ms. In reverse, the same windows went from 199 to 181, 240 to 201 and 190 to 196 ms. The combined time fell 6.7% in reverse. Even two independent installations of E differed by 5.1% (8.32 → 7.90 s, pairs −7.1% and −2.9%). Worker allocation in that control differed by 0.02%. Time comparisons at this scale need an unchanged-build control.

### Where time went within a worker

A separate prestarted A worker requested [per-action observations](tpch-cold-actions.md#per-action-runtime-changes) with a primed observer. These are means in milliseconds for selected calls, counting the first action as 1. Compilation can overlap execution on other threads. The columns cannot be added or subtracted to isolate useful work.

| Query | Calls | Elapsed | Worker CPU | JIT | GC pause |
| --- | --- | ---: | ---: | ---: | ---: |
| Q17 | 1 | 612 | 810 | 31 | 56 |
| Q17 | 4–7 | 788 | 1,343 | 263 | 64 |
| Q17 | 12–14 | 379 | 690 | 203 | 55 |
| Q17 | 22–24 | 328 | 517 | 80 | 44 |
| Q20 | 1 | 399 | 420 | 59 | 24 |
| Q20 | 4–7 | 205 | 303 | 60 | 17 |
| Q20 | 20–22 | 216 | 320 | 56 | 10 |
| Q20 | 38–40 | 200 | 287 | 59 | 10 |

Q17 is especially sensitive to session length. The slow early calls coincided with higher compilation and CPU time. Keep short sessions as a separate regression check.

### Shorter bounded comparisons

These whole-query measurements at SF 0.25 include one session and three separate profiles per leg. The first four rows isolate C. The final two include both selected changes in E. Allocation is process-wide during a profile. Each cell in the paired column compares session times.

| Query, first build | Calls | Cold ms | Warm ms | Session change | Paired changes | Profile CPU ms | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q17, A | 10 | 601 → 678 | 635 → 658 | +2.2% | −3.7%, +8.2% | 681 → 765 | 89.51 → 76.93 |
| Q17, C | 12 | 637 → 914 | 605 → 662 | +9.6% | +0.4%, +19.0% | 664 → 697 | 89.67 → 76.93 |
| Q20, A | 10 | 367 → 318 | 190 → 196 | +0.3% | −3.8%, +5.0% | 304 → 262 | 38.22 → 35.87 |
| Q20, C | 12 | 352 → 380 | 198 → 187 | −1.5% | −9.9%, +7.9% | 268 → 319 | 38.25 → 35.87 |
| Q17, E | 13 | 625 → 603 | 552 → 527 | 0.0% | −2.8%, +2.9% | 616 → 575 | 89.49 → 76.96 |
| Q20, E | 13 | 325 → 318 | 187 → 168 | −6.4% | −4.7%, −8.5% | 281 → 256 | 38.28 → 35.87 |

**Q17 startup remains a risk.** In the 12-call comparison the first schema moved from 108 to 112 ms, but first pull rose from 636 to 913 ms. The two cold pairs rose 22.3% and 65.1%. The 24-call comparison had a lower first-call time. E's 13-call Q17 sessions took 7.81 seconds on both builds. First pull moved from 624 to 602 ms and GC pauses from 51 to 50 ms. Q20 first pull moved from 325 to 317 ms and GC pauses from 12.7 to 10.4 ms. Warm conversion stayed under 0.1 ms on both queries. Q20's −6.4% session change was smaller than the 14.0% baseline repeat variation.

| Query | Spill runs | Written MiB | Peak live spill MiB | Peak tracked MiB |
| --- | ---: | ---: | ---: | ---: |
| Q17 | 54 | 14.24 | 4.64 | 12.60 |
| Q20 | 24 | 6.61 | 6.21 | 4.78 |

All profiles in these comparisons matched the table at the displayed precision. Q20 total writes vary slightly between calls. Neither the cap nor the merge fan-in changed.

## All 22 queries at SF 0.1

One session per leg ran each query once cold, twice warm and once more for profiling. Totals sum the per-query measurements.

| A → E | Cold ms | Warm ms | Paired warm changes | Profile CPU ms | Worker allocation MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Serial | 4,605 → 4,638 | 963 → 969 | −0.4%, +1.7% | 964 → 967 | 189.57 → 189.62 |
| Bounded | 4,931 → 4,884 | 1,585 → 1,573 | +1.5%, −3.0% | 2,314 → 2,290 | 273.97 → 272.62 |

We switched to E-first order and repeated the outliers. The serial check used two nine-call sessions per leg with three profiles. Warm Q7, Q13 and Q15 had risen 6.1%, 6.8% and 6.1% in the suite. The longer check moved −0.9%, −0.5% and −0.4%, respectively. Q18 profile CPU went from +9.4% to −4.4%. Cold Q16 was still 3.5% slower (167 → 173 ms), with unchanged CPU and an 89 ms first schema on both builds. Q16 uses neither changed path. When isolated with A first and six sessions of six calls per leg, its first call fell from 169 to 164 ms and warm time moved −0.3%.

The bounded check used two six-call sessions per leg with three profiles. Warm Q8 changed from +22.7% to −2.5%, Q13 from +29.5% to +4.7% and Q19 from +7.0% to +3.6%. Q13 CPU rose 16.3% while sessions fell 4.7%. Q18 sessions rose 9.4% (+17.9%, +0.5%) against 18.1% variation on E. Q1, Q17 and Q20 sessions moved −3.4%, +7.1% and +1.0%, with pairs of opposite signs on all three. At this scale Q17 wrote no spill files. Q20 used 19 runs.

Q10 warm time rose 5.6% (+31.4%, −19.7%) on the repeat. It evaluated 11,439 adjusted products per profile. Q11 and Q14 warm times rose 7.4% and 10.6%, respectively. Neither used adjusted products or wrote spill files. Another A-first comparison with two ten-call sessions and three profiles per leg saw warm Q11 and Q14 fall 3.1% and 1.8%. Q11 profile CPU rose 18.1% with one pair down 2.8% and the other up 38.5%.

**Q10 CPU needs a separate check.** Warm Q10 rose 4.0% against 41% baseline variation. Sessions fell 0.9%. Profile CPU moved +37.6% (+26.1%, +49.9%) after −19.0% on the preceding comparison. We isolated C → E with two ten-call sessions and seven profiles per leg. In E-first order, profile CPU fell 3.4% (+6.7%, −12.3%), but warm latency rose 19.6% (+5.1%, +38.3%) against 22% baseline variation. Session time rose 13.4% (+4.7%, +23.6%). With C first, warm time fell 11.2% (−12.5%, −9.8%), sessions fell 6.8% (−7.7%, −5.9%) and profile CPU fell 0.6%. The two orders disagree on latency. Repeat on a quiet host before drawing conclusions about Q10.

<details>
<summary>Individual cold and warm times in milliseconds</summary>

| Query | Serial cold | Serial warm | Bounded cold | Bounded warm |
| --- | ---: | ---: | ---: | ---: |
| 1 | 208.2 → 200.6 (−3.6%) | 77.9 → 71.8 (−7.9%) | 204.1 → 197.1 (−3.4%) | 88.2 → 68.8 (−22.0%) |
| 2 | 203.8 → 198.3 (−2.7%) | 18.9 → 19.5 (+3.5%) | 211.7 → 218.1 (+3.0%) | 57.1 → 57.9 (+1.4%) |
| 3 | 221.1 → 224.2 (+1.4%) | 38.8 → 38.6 (−0.6%) | 210.6 → 203.0 (−3.6%) | 51.8 → 54.4 (+5.0%) |
| 4 | 176.1 → 179.5 (+2.0%) | 26.6 → 26.0 (−2.4%) | 194.2 → 189.9 (−2.2%) | 33.4 → 30.2 (−9.5%) |
| 5 | 220.5 → 218.3 (−1.0%) | 39.0 → 38.2 (−1.9%) | 221.4 → 226.3 (+2.2%) | 63.4 → 64.6 (+1.9%) |
| 6 | 154.9 → 160.8 (+3.8%) | 31.1 → 30.8 (−1.2%) | 163.1 → 171.6 (+5.2%) | 38.7 → 35.2 (−9.1%) |
| 7 | 247.2 → 246.8 (−0.2%) | 44.1 → 46.8 (+6.1%) | 233.9 → 232.7 (−0.5%) | 61.4 → 63.1 (+2.9%) |
| 8 | 240.9 → 243.7 (+1.2%) | 55.1 → 55.8 (+1.4%) | 238.3 → 246.7 (+3.6%) | 55.1 → 67.6 (+22.7%) |
| 9 | 252.9 → 253.1 (+0.1%) | 68.2 → 69.8 (+2.2%) | 311.3 → 313.0 (+0.5%) | 178.3 → 160.6 (−9.9%) |
| 10 | 254.9 → 261.2 (+2.5%) | 60.0 → 61.1 (+1.9%) | 271.2 → 262.2 (−3.3%) | 112.2 → 119.9 (+6.9%) |
| 11 | 198.2 → 196.2 (−1.0%) | 25.2 → 25.4 (+0.9%) | 205.5 → 185.5 (−9.8%) | 33.3 → 38.3 (+14.9%) |
| 12 | 202.9 → 199.1 (−1.9%) | 43.9 → 44.6 (+1.7%) | 201.6 → 201.0 (−0.3%) | 53.6 → 52.6 (−1.7%) |
| 13 | 153.9 → 153.7 (−0.1%) | 51.0 → 54.4 (+6.8%) | 186.5 → 192.7 (+3.3%) | 68.0 → 88.1 (+29.5%) |
| 14 | 190.5 → 191.9 (+0.7%) | 34.6 → 36.1 (+4.2%) | 198.7 → 183.3 (−7.8%) | 47.1 → 40.2 (−14.7%) |
| 15 | 181.1 → 187.2 (+3.4%) | 23.4 → 24.8 (+6.1%) | 176.5 → 173.1 (−2.0%) | 30.7 → 29.1 (−5.0%) |
| 16 | 171.0 → 180.2 (+5.4%) | 13.6 → 14.1 (+3.6%) | 197.6 → 194.3 (−1.7%) | 53.7 → 50.1 (−6.8%) |
| 17 | 224.4 → 226.3 (+0.8%) | 57.8 → 56.4 (−2.5%) | 289.0 → 272.6 (−5.7%) | 132.4 → 120.2 (−9.2%) |
| 18 | 230.1 → 234.4 (+1.9%) | 47.0 → 47.8 (+1.5%) | 244.4 → 255.0 (+4.3%) | 89.7 → 96.9 (+8.1%) |
| 19 | 214.4 → 217.8 (+1.6%) | 65.2 → 67.4 (+3.4%) | 218.5 → 210.6 (−3.6%) | 64.7 → 69.2 (+7.0%) |
| 20 | 205.5 → 210.4 (+2.4%) | 42.5 → 42.6 (+0.3%) | 235.0 → 246.9 (+5.1%) | 63.2 → 63.1 (−0.2%) |
| 21 | 267.3 → 263.6 (−1.4%) | 66.2 → 63.8 (−3.6%) | 325.9 → 318.4 (−2.3%) | 175.5 → 167.7 (−4.4%) |
| 22 | 185.4 → 190.7 (+2.9%) | 33.0 → 33.5 (+1.6%) | 191.7 → 189.6 (−1.1%) | 33.7 → 34.8 (+3.4%) |

</details>

## Verification and limits

[Adjusted product tests](../../tests/RePark.Tests/AdjustedProductTests.cs) cover type binding and reuse, signed boundaries, actual coefficients outside the narrow range, precision failures, sliced nullable inputs and cancellation. [Page tests](../../tests/RePark.Tests/DecimalSpillPageTests.cs) check both grouping shapes against the general path, read the physical Arrow payloads for nulls, retain a result through enumeration and retry after a quota failure.

All 4,252 Release .NET tests, 495 benchmark tests and 2,783 installed-wheel Python tests passed. The installation check confirmed native Iceberg. The 20 matrices checked 3,556 timed calls and 740 separate profiles. The worker diagnostics checked 1,344 additional calls including the unchanged-wheel control and observer runs. All measured profiles ended with zero tracked memory and spill, and all worker diagnostics used generated data.

Builds, environments, generated data, test output and spill used a private executable tmpfs under [loopback isolation for data tests](../../scripts/iceberg/offline.sh). The [resource supervisor](../../scripts/ci/watch_resources.py) sampled every 250 ms with reserves of 40 GiB available RAM and 18 GiB free per filesystem. Across the supervised runs we observed at least 91 GiB available RAM, 55 GiB free in tmpfs and 320 GiB free on the checkout filesystem. The largest sampled child process tree used 3.42 GiB RSS. The system swap-out counter did not increase. These measurements do not cover SSD throughput, physical durability, concurrent deployments or production data.

## Reproduction

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through `run_checked`. Use the [Release wheel procedure](decimal-spill-sort-startup.md#reproduction) for each revision above with .NET SDK 11.0.100, Python 3.12.3, build 1.6.1 and setuptools 84.2.1. Install into separate environments with PyArrow 26.0.1, DuckDB 2.0.0 and duckdb-extension-tpch 2.0.0. Set A through E to the absolute Python executable paths and E2 to a second install of E. Use the drivers from `55a7c3c`.

Select four distinct physical cores. Load `matrix`, `bounded` and `q20_sessions` from the [handoff](../../docs/analytical-execution-handoff.md). Copy `q20_sessions` as `q17_sessions` with `--query 17 --warm-repeats 23`. The three numbers after scale in each matrix call are sessions, warm calls per session and total profiles per leg.

```bash
cpus=(13 14 26 28)
cores=$(IFS=,; echo "${cpus[*]}")
matrix q1ab "$A" "$B" .1 2 15 4 --mode serial --queries 1 --schema-timings
matrix q1ba "$B" "$A" .1 2 15 4 --mode serial --queries 1 --schema-timings
matrix ac "$A" "$C" .25 1 9 3 "${bounded[@]}" --queries 17,20 --schema-timings
matrix ca "$C" "$A" .25 1 11 3 "${bounded[@]}" --queries 20,17 --schema-timings
matrix cd "$C" "$D" .1 2 16 5 --mode serial --queries 1 --schema-timings
matrix dc "$D" "$C" .1 2 16 5 --mode serial --queries 1 --schema-timings
q20_sessions q20ac "$A" "$C"
q17_sessions q17ca "$C" "$A"
matrix ce "$C" "$E" .1 2 15 5 --mode serial --queries 1 --schema-timings
matrix ec "$E" "$C" .1 2 15 5 --mode serial --queries 1 --schema-timings
q20_sessions q20ca "$C" "$A"
matrix q1large "$A" "$E" .25 2 14 4 --mode serial --queries 1 --schema-timings
matrix q1repeat "$E" "$A" .1 1 36 4 --mode serial --queries 1 --schema-timings
matrix serial "$A" "$E" .1 1 2 1 --mode serial
matrix bounded "$A" "$E" .1 1 2 1 "${bounded[@]}"
matrix bounded-final "$E" "$A" .25 1 12 3 "${bounded[@]}" --queries 20,17 --schema-timings
q20_sessions q20ee "$E" "$E2"
matrix q1confirm "$E" "$A" .25 2 14 4 --mode serial --queries 1 --schema-timings
matrix serial-recheck "$E" "$A" .1 2 8 3 --mode serial --queries 7,13,15,16,18 --schema-timings
matrix bounded-recheck "$E" "$A" .1 2 5 3 "${bounded[@]}" --queries 1,3,5,6,8,10,11,13,14,15,17,18,19,20 --schema-timings
matrix q16control "$A" "$E" .1 6 5 3 --mode serial --queries 16 --schema-timings
matrix bounded-controls "$A" "$E" .1 2 9 3 "${bounded[@]}" --queries 10,11,14 --schema-timings
matrix q10isolated "$E" "$C" .1 2 9 7 "${bounded[@]}" --queries 10 --schema-timings
matrix q10reverse "$C" "$E" .1 2 9 7 "${bounded[@]}" --queries 10 --schema-timings
```

For the runtime windows run a single leg of each sessions helper with A, add `--worker-runtime-deltas` to the existing totals and residency flags and use the `prestarted_runtime` sample. Use separate output paths. Keep observer requests out of the session comparisons.
