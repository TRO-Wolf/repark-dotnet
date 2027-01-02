# Decimal row buffers and merge costs

**Decision.** Keep the exact-size row buffers in `113a50c` for reduced worker allocation. Over 24 Q17 calls, allocation fell 7.2% and elapsed time fell 5.6%. Over 40 Q20 calls, allocation fell 14.5% and elapsed time rose 1.0%. The shorter timing comparisons changed direction across run orders. These local measurements use generated data on a shared machine and do not establish a release speedup.

## What changed

The [previous change](decimal-spill-pages-and-warm-latency.md) reused the three private Arrow payloads. The [ordered reducer](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) still allocated arrays of 80-byte rows at every growth step and for every merge. We wanted to reduce repeated managed allocation without changing the number of groups the reducer can hold or the amount of live spill.

- **B** kept one idle array per power of two from 1,024 to 32,768 rows. Q17 held 4,096 groups in its adaptive stage and Q20 held 2,048. That left 28,672 and 30,720 slots for the ordered stage. Neither final generation array qualified. Q20 sessions were slower in both orders, so we did not select B.
- **C** also cached byte views of compact, null-free Int32 pages for the one-key reader. This isolated the Q17 path suggested by the [temporary probes](decimal-spill-pages-and-warm-latency.md#separate-stage-probes). The session timing reversed when we changed order. We removed the reader change in `1c813fe`.
- **D** keeps B’s merge algorithm and rounds only the [cache slot](../../src/RePark/Operators/Aggregates/DecimalGroupRows.cs). It takes an array only if its actual length matches the request. A mismatch evicts the old array. A competing query cannot obtain a checked-out array. At most one array returns to each of six slots, with a total idle cap of 64,512 rows, or 4.92 MiB of payload per process. The cache can retain that memory after the last query. Changing capacities or simultaneous consumers can reduce reuse.

Every active array has the original reservation, including both arrays during growth. The generation buffer returns after the final run is written, before the last merge. An intermediate merge can overlap generation and needs its own buffer. Each consumer assigns an entire row before use. A refill initializes the embedded index before probing it. The Arrow result owns separate storage. Disposal covers cancellation, early termination and failed writes.

| Build | Revision | Linux x64 installed Release wheel SHA-256 |
| --- | --- | --- |
| A | `bcecb85` | `c9827944c1112c3eff90f028846daf239417841444c2a0ecba68b726eaed85ea` |
| B | `0e37736` | `914cf29a602666391d2726e45d6ecb82b28856a7d530493a3148861ec84ffe7b` |
| C | `52feb2e` | `808a1843772817eb26bc6c5fb5993efc455ed1e5c3a079e04d3ff9dd3353e455` |
| D | `113a50c` | `7c5aaa7002bd5f66d553c638a02421a97bd7914a203bf8da9988ba66f6b6f2d8` |

All report version 0.100.0. A reproduces the `3edc6b0` wheel. A2 is a second installation of A. Each matrix ran left, right, right, left with the same generated inputs. The tables compare baseline → candidate, even when the candidate ran first. We average both legs for each build. Paired percentages compare the first occurrences and then the second. Repeats compare each build's second leg with its first.

## Bounded SF 0.25

This scale had 1,499,579 lineitem rows. We used four physical cores, four execution lanes, four Parquet readers, 8,192-row batches, 32,768 state rows, 64 MiB tracked memory and a 1 GiB live spill limit. All builds kept the same run counts, peak live spill and peak tracked memory at this scale. The total written includes other operators.

| Query | Runs | Written MiB | Peak live spill MiB | Peak tracked MiB |
| --- | ---: | ---: | ---: | ---: |
| Q17 | 54 | 14.24 | 4.64 | 12.60 |
| Q20 | 24 | 6.61 | 6.21 | 4.78 |

### Query and profile comparisons

Each leg used one session. Cold time is the first action. Warm time is the median of the remaining actions. Session time includes all timed calls. The driver collected profile CPU and worker-wide allocation separately after timing. We used the median of three profiles on A/A2 and four elsewhere.

| Query, comparison, first build | Calls | Cold ms | Warm ms | Session change | Paired session changes | CPU ms | Allocation MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q17, A → A2, A | 9 | 575 → 602 | 577 → 625 | +9.9% | +25.0%, −3.4% | 1122 → 1119 | 76.98 → 77.00 |
| Q17, A → B, A | 13 | 637 → 552 | 579 → 564 | −1.7% | −4.3%, +0.6% | 681 → 657 | 76.98 → 73.36 |
| Q17, A → B, B | 13 | 632 → 610 | 625 → 580 | −5.6% | −9.1%, −2.1% | 625 → 842 | 77.02 → 73.35 |
| Q17, B → C, B | 20 | 570 → 566 | 535 → 462 | −5.5% | −4.3%, −6.6% | 552 → 527 | 73.34 → 73.37 |
| Q17, B → C, C | 20 | 623 → 632 | 483 → 503 | +4.5% | +2.1%, +6.9% | 627 → 584 | 73.37 → 73.34 |
| Q17, A → D, A | 13 | 652 → 636 | 586 → 575 | +3.0% | +7.2%, −0.7% | 672 → 715 | 76.99 → 71.17 |
| Q17, A → D, D | 13 | 590 → 597 | 624 → 548 | −6.1% | −8.7%, −3.3% | 769 → 718 | 76.99 → 71.12 |
| Q20, A → A2, A | 9 | 325 → 302 | 148 → 162 | +5.3% | +0.2%, +10.4% | 248 → 254 | 35.88 → 35.85 |
| Q20, A → B, A | 13 | 313 → 312 | 166 → 190 | +9.9% | +8.3%, +11.5% | 270 → 325 | 35.86 → 32.81 |
| Q20, A → B, B | 13 | 324 → 330 | 156 → 219 | +27.3% | +41.7%, +15.1% | 255 → 400 | 35.81 → 32.81 |
| Q20, A → D, A | 13 | 348 → 360 | 165 → 172 | +3.6% | +2.9%, +4.5% | 287 → 279 | 35.86 → 30.47 |
| Q20, A → D, D | 13 | 328 → 352 | 174 → 161 | −2.5% | +8.7%, −11.9% | 288 → 330 | 35.80 → 30.47 |

Profile allocation fell 7.6% in both orders on Q17. On Q20 it fell 15.0% with A first and 14.9% with D first. GC pauses fell 12.7% and 36.9% on Q17, 13.9% and 23.7% on Q20. Session changes stayed within baseline repeat variation of 9.0% and 7.8% on Q17 and 9.6% and 20.0% on Q20. Q17's peak working set fell 4.6% and 6.4%, while Q20's changed −0.2% and +7.0%.

**The first Q20 batch took longer in both short comparisons.** Comparing A to D, the first schema took 123 → 123 ms and 114 → 121 ms. First pull took 347 → 359 ms and 327 → 351 ms. Q17 first schema took 119 → 116 ms and 110 → 124 ms. First pull took 651 → 634 ms and 589 → 595 ms. Warm Python conversion stayed below 0.1 ms across all four comparisons.

### Longer worker sessions

Each leg averaged the session totals of a fresh worker and a worker prestarted with two parses. We checked worker identity and process start ticks after every action. Worker CPU covers the timed actions. GC pauses, compilation and allocation cover process lifetime through the final observation. RSS is the worker high-water mark.

| Query | Fresh s | Prestarted s | Mean s | Paired changes | Repeats | CPU s | First ms | Warm ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q17 | 11.36 → 10.89 | 11.36 → 10.55 | 11.36 → 10.72 | −6.6%, −4.7% | −1.3%, +0.7% | 20.84 → 20.30 | 620 → 548 | 401 → 410 |
| Q20 | 7.90 → 7.33 | 7.25 → 7.97 | 7.57 → 7.65 | +7.7%, −5.5% | +1.1%, −11.3% | 12.84 → 12.97 | 310 → 298 | 189 → 189 |

| Query | Allocated MiB | Gen 2 collections | Pause ms | Compilation ms | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q17 | 1856 → 1722 | 515.0 → 439.8 | 1282 → 950 | 4097 → 3802 | 313 → 316 |
| Q20 | 1448 → 1238 | 559.0 → 493.5 | 487 → 427 | 2234 → 2432 | 282 → 281 |

Q17 ran 24 calls per worker, D first. The 5.6% session improvement exceeded repeat variation in both pairs. Warm median latency rose from 401 to 410 ms. Q20 ran 40 calls, A first. Its fresh-worker time fell 7.2%, while prestarted time rose 10.0%. First-call latency fell 3.8% in this sample, reversing the shorter comparisons. GC pauses fell 25.9% on Q17 and 12.3% on Q20. Peak RSS was close on both builds.

## What changed after the first call

We used two different diagnostics. The [worker action driver](tpch-cold-actions.md#per-action-runtime-changes) ran A with a primed observer on a prestarted worker. These are means per action in milliseconds. Compilation is process-wide and can overlap the query. CPU can span several cores. Neither quantity measures blocked time.

| Query | Calls | Elapsed | CPU | JIT | GC pause |
| --- | --- | ---: | ---: | ---: | ---: |
| Q17 | 1 | 528 | 770 | 33 | 59 |
| Q17 | 4–7 | 642 | 1,235 | 179 | 57 |
| Q17 | 12–14 | 488 | 867 | 174 | 56 |
| Q17 | 22–24 | 340 | 673 | 205 | 52 |
| Q20 | 1 | 528 | 730 | 46 | 21 |
| Q20 | 4–7 | 237 | 380 | 72 | 20 |
| Q20 | 20–22 | 185 | 290 | 34 | 11 |
| Q20 | 38–40 | 167 | 303 | 79 | 9 |

Q17 had more compilation time in the final three calls than in calls 4–7, yet completed much sooner. GC pauses also explain little of that difference. Reducing JIT time alone is an unreliable target.

### Separate merge probes

We built temporary Release CLIs from A, B and D. A `Stopwatch` timed `DecimalGroupRuns.Merge` from its initial reservation through reader initialization and page production, pausing at each yield. This includes Arrow input and page construction and excludes consumption by the writer or caller. We summed the five Q17 merges or the single Q20 merge. We sampled process-wide `JitInfo.GetCompilationTime` at those same boundaries. A runtime `EventListener` counted method compilation starts for merge and cursor types inside `DecimalGroupRuns` during the whole reduction. Event delivery can lag. These counts are diagnostic, and observer overhead affects the times. The installed wheels contain no probes.

Each temporary CLI ran `tpch.py` with `REPARK_CLI` set to that CLI, queries 17 and 20, the limits above, one session, 23 warm calls and one separate profile. We took means within each time window and excluded the profile.

| Query | Calls | Merge ms A → D | JIT ms during merge A → D | Merge and cursor starts A → D |
| --- | --- | ---: | ---: | ---: |
| Q17 | 1 | 203.1 → 202.0 | 67.6 → 63.4 | 26 → 24 |
| Q17 | 4–7 | 42.6 → 65.2 | 10.8 → 20.1 | 1.25 → 1.75 |
| Q17 | 12–14 | 34.7 → 39.2 | 11.6 → 18.0 | 0 → 0.67 |
| Q17 | 22–24 | 32.1 → 35.2 | 4.9 → 2.5 | 0 → 0 |
| Q20 | 1 | 111.8 → 117.7 | 52.3 → 56.2 | 17 → 17 |
| Q20 | 4–7 | 58.4 → 84.1 | 10.1 → 35.6 | 0 → 1.25 |
| Q20 | 12–14 | 43.2 → 26.3 | 5.4 → 13.6 | 1.67 → 0 |
| Q20 | 22–24 | 18.8 → 17.6 | 5.7 → 6.7 | 0 → 0 |

The cache reduced allocations throughout generation and merging. On the driving thread `GC.GetAllocatedBytesForCurrentThread` showed that merge allocation on calls 22–24 fell from 4.45 to 3.20 MiB for Q17 and from 5.08 to 4.45 MiB for Q20. On D we counted identical-length checkouts. Both cold calls needed six new arrays. Subsequent Q17 calls reused all 11 buffers, representing 6,144,000 bytes of array payload per call. Q20 reused all seven, representing 5,652,480 bytes. A cache hit still requires copying existing rows during growth. There was no change to index traffic or ordering logic. Hardware cache misses were unmeasured.

## Alternating aggregation shapes

We also used one fresh, reusable worker per leg to alternate single-key sum and count with two-key sum. Both grouped the same 276,489 generated rows. The state allowance of 30,721 rows forces exact-size growth, eight initial runs, their carry and the final run. Each leg timed ten calls per shape and profiled three more. Outside timing we sorted by key, then compared every Arrow column with its expected values and checked cleanup. The output schema was stable across builds.

| Shape and first leg | Warm ms | Ten-call change | Paired changes | Allocation MiB | Peak working set MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sum and count, A | 45.2 → 33.4 | −13.6% | −15.7%, −11.0% | 7.415 → 1.872 | 133 → 135 |
| Sum and count, D | 56.0 → 49.4 | −2.7% | +12.6%, −14.8% | 7.416 → 1.869 | 139 → 132 |
| Two-key sum, A | 55.4 → 46.3 | −16.3% | −26.0%, −0.9% | 7.431 → 1.882 | 133 → 135 |
| Two-key sum, D | 83.4 → 54.1 | −21.0% | −11.2%, −28.5% | 7.429 → 1.884 | 139 → 132 |

Allocation fell 74.6–74.8% per profile on this isolated workload. Baseline session repeat variation reached 36.7%, so the timings remain inconclusive. All profiles held tracked memory at 4,414,576 bytes. Sum and count wrote 3,727,280 bytes with 3,354,552 live at peak. Two-key sum wrote 3,727,200 bytes with 3,354,480 live at peak.

## Regression controls at SF 0.1

The input had 600,572 lineitem rows. Each leg ran one first call, two warm calls and one separate profile for each of 22 queries. The totals sum query first calls, median warm times or profile counters.

| A → D | First ms | Warm ms | Paired warm changes | CPU ms | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Serial | 4,876 → 5,055 | 1,010 → 1,057 | −2.1%, +11.6% | 997 → 1,050 | 189.67 → 189.79 |
| Bounded | 4,823 → 4,799 | 1,431 → 1,460 | +6.9%, −2.7% | 2,297 → 2,289 | 272.60 → 267.02 |

Serial warm time rose 4.6%. This no-spill mode bypasses the [ordered reducer](../../src/RePark/Operators/Aggregates/StatefulAggregate.cs). Bounded warm time rose 2.0%, while allocation fell 2.0%. At this scale Q17 stayed resident, and Q20 processed 87,688 rows through the two-key reducer. We repeated the outliers in D-first order with two six-call sessions and three profiles per leg.

Across ten repeated serial queries, total warm time fell 2.3% and total session time fell 3.2%. Warm Q9 moved from +21.9% in the suite to −9.1% in the repeat. Warm Q13 moved from +20.5% to +0.5%. Q12 and Q15 were still slower in the repeat, by 3.8% (+5.3%, +2.1%) and 7.9% (+9.1%, +6.6%). Neither uses these buffers in serial mode.

Across ten repeated bounded queries, total warm time rose 0.4% (−7.6%, +8.2%) and total session time fell 2.3%. Warm Q1, Q8 and Q9 had risen 37.3%, 19.1% and 31.4% in the short suite. Their repeats moved −6.2%, −2.3% and −1.3%. Warm Q20 fell 7.0% and its sessions fell 8.3%. Resident Q17 needs investigation. Its warm time rose 12.1% (−11.1%, +33.6%) and profile CPU rose 43.1% (+111.5%, +7.1%) after a 48.2% CPU increase in the short suite. Its repeated sessions moved +0.8%. Q3 profile CPU rose 17.3% even as session time fell 5.7%.

<details>
<summary>Individual warm medians and paired changes at SF 0.1</summary>

| Query | Serial ms | Serial pairs | Bounded ms | Bounded pairs |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 71.8 → 71.6 | −2.4%, +1.9% | 40.6 → 55.8 | +39.2%, +35.3% |
| Q2 | 20.0 → 20.6 | +5.4%, +1.2% | 77.6 → 62.2 | −23.0%, −17.1% |
| Q3 | 41.3 → 39.8 | −5.3%, −2.0% | 38.2 → 46.5 | +34.3%, +5.6% |
| Q4 | 26.5 → 26.7 | −1.1%, +2.8% | 26.3 → 24.7 | −25.4%, +22.2% |
| Q5 | 38.8 → 40.9 | −1.0%, +11.7% | 55.2 → 64.3 | −1.7%, +38.7% |
| Q6 | 31.7 → 32.6 | −2.0%, +8.1% | 25.7 → 31.8 | +47.1%, −0.3% |
| Q7 | 47.0 → 53.5 | +1.1%, +25.9% | 44.7 → 43.1 | −8.0%, +1.4% |
| Q8 | 56.3 → 61.9 | +1.8%, +18.6% | 40.3 → 47.9 | +19.5%, +18.6% |
| Q9 | 73.2 → 89.3 | −3.7%, +48.1% | 139.0 → 182.7 | +48.2%, +15.6% |
| Q10 | 65.6 → 68.3 | +5.6%, +2.7% | 113.8 → 111.1 | +16.9%, −16.5% |
| Q11 | 27.5 → 28.2 | −2.3%, +7.9% | 44.6 → 41.6 | +10.5%, −17.9% |
| Q12 | 46.0 → 51.3 | +15.0%, +8.2% | 46.9 → 40.9 | −2.1%, −23.8% |
| Q13 | 56.6 → 68.3 | +9.1%, +31.8% | 76.2 → 71.8 | +4.2%, −14.6% |
| Q14 | 36.5 → 36.6 | −2.1%, +2.8% | 56.3 → 51.6 | +3.9%, −22.3% |
| Q15 | 27.4 → 30.1 | −18.9%, +42.7% | 27.0 → 19.8 | −30.5%, −21.0% |
| Q16 | 15.5 → 15.1 | −8.6%, +4.3% | 72.0 → 51.6 | −21.1%, −34.7% |
| Q17 | 59.4 → 58.0 | −2.3%, −2.6% | 90.0 → 97.8 | +4.1%, +13.9% |
| Q18 | 49.0 → 47.1 | −8.9%, +1.2% | 92.9 → 101.7 | +8.6%, +10.4% |
| Q19 | 75.9 → 68.8 | −18.6%, +2.1% | 56.1 → 54.6 | +12.0%, −17.4% |
| Q20 | 45.0 → 45.7 | +0.4%, +2.7% | 59.6 → 57.0 | +9.3%, −16.4% |
| Q21 | 66.2 → 67.3 | −6.9%, +10.9% | 164.4 → 154.7 | −5.9%, −5.8% |
| Q22 | 33.3 → 35.6 | +7.5%, +6.6% | 43.8 → 47.1 | −10.9%, +29.9% |

</details>

### Q10

Q10 evaluated the adjusted decimal product but used neither changed row-buffer path. Even A against its second installation changed from 1.795 to 1.606 seconds per ten-call session (+2.4% and −23.0% in the two pairs). The four warm medians ranged from 117 to 185 ms. Profile CPU changed by −31.1% on unchanged code. Exclusive aggregate and join-chain times changed from 84.9 to 52.8 ms and 96.1 to 60.5 ms with identical wheels.

With D first, D used 24.1% more profile CPU than A (+28.3% and +19.4%). Warm time rose 3.2% (−13.1%, +20.6%) and sessions rose 3.7%. With A first, profile CPU again rose, by 14.0% (+10.6%, +17.0%), but warm time fell 5.3% and sessions fell 1.5%. Join-chain self time rose 14.7% and 25.3% across the two orders. Aggregate self time changed +7.3% and −2.8%. This warrants follow-up on a quiet machine given the same-wheel variation. All Q10 comparisons used two ten-call sessions and seven separate profiles per leg. The operator times include work beyond the discount calculation. We did not measure CPU for that expression alone.

## Verification

The [buffer tests](../../tests/RePark.Tests/DecimalGroupRowBufferTests.cs) alternate limits within a cache slot, force carries with cancelling wide subtotals, retry after quota failure and suspend one reader during a second query. They check the previously returned Arrow result after cancellation and reuse. The [spill page tests](../../tests/RePark.Tests/DecimalSpillPageTests.cs) also inspect null payloads.

All 4,259 Release .NET tests, 495 benchmark tests and 2,783 installed-wheel Python tests passed. The installed package check confirmed native Iceberg. The 14 installed-wheel matrices verified 2,376 timed calls against DuckDB and ran 684 separate profiles. Worker diagnostics checked 704 further calls. The alternating fixture added 160 timed calls and 48 profiles. These counts exclude the instrumented CLIs and a fixture setup check. All measured profiles released their tracked memory and spill reservations.

The shared Linux x64 host used a Ryzen Threadripper 3970X. Builds, wheel installations, data, spills and logs used private RAM-backed scratch. Data tests used [loopback isolation](../../scripts/iceberg/offline.sh), generated inputs and temporary stores. Some correctness tests and builds used other cores during measurements. The [supervisor](../../scripts/ci/watch_resources.py) sampled every 250 ms with reserves of 40 GiB available RAM and 18 GiB free per filesystem. Minimum observed headroom was 86 GiB available RAM, 56 GiB free on tmpfs and 225 GiB free on the checkout filesystem. The largest sampled child process tree used 3.56 GiB RSS. The host swap-out counter did not increase. These runs did not measure physical storage performance or concurrent production workloads.

## Reproduction

Use the [RAM-backed workflow](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through `run_checked`. Build [Release wheels](decimal-spill-sort-startup.md#reproduction) with SDK 11.0.100, Python 3.12.3, build 1.6.1 and setuptools 84.2.1. Use PyArrow 26.0.1, DuckDB 2.0.0 and duckdb-extension-tpch 2.0.0. Let A, A2, B, C and D point to the absolute paths of the corresponding installed interpreters. Use the drivers from `bcecb85` throughout.

Take `matrix`, `bounded` and `q20_sessions` from the [handoff](../../docs/analytical-execution-handoff.md). Copy `q20_sessions` as `q17_sessions` with `--query 17` and `--warm-repeats 23`. Choose four available physical cores. The three matrix counts after scale are sessions, warm calls per session and total profiles per query in each leg. For the observer runs invoke one leg of each sessions helper on A with `--worker-runtime-deltas` added and keep the `prestarted_runtime` sample separate.

```bash
cpus=(12 13 14 15)
cores=$(IFS=,; echo "${cpus[*]}")
matrix q10aa "$A" "$A2" .1 2 9 7 "${bounded[@]}" --queries 10 --schema-timings
matrix bounded-aa "$A" "$A2" .25 1 8 3 "${bounded[@]}" --queries 17,20 --schema-timings
matrix ab "$A" "$B" .25 1 12 4 "${bounded[@]}" --queries 17,20 --schema-timings
matrix ba "$B" "$A" .25 1 12 4 "${bounded[@]}" --queries 20,17 --schema-timings
matrix bc "$B" "$C" .25 1 19 4 "${bounded[@]}" --queries 17 --schema-timings
matrix cb "$C" "$B" .25 1 19 4 "${bounded[@]}" --queries 17 --schema-timings
matrix ad "$A" "$D" .25 1 12 4 "${bounded[@]}" --queries 17,20 --schema-timings
matrix da "$D" "$A" .25 1 12 4 "${bounded[@]}" --queries 20,17 --schema-timings
q20_sessions q20ad "$A" "$D"
q17_sessions q17da "$D" "$A"
matrix serial "$A" "$D" .1 1 2 1 --mode serial
matrix bounded "$A" "$D" .1 1 2 1 "${bounded[@]}"
matrix q10da "$D" "$A" .1 2 9 7 "${bounded[@]}" --queries 10 --schema-timings
matrix serial-repeat "$D" "$A" .1 2 5 3 --mode serial --queries 5,7,8,9,10,11,12,13,15,22 --schema-timings
matrix bounded-repeat "$D" "$A" .1 2 5 3 "${bounded[@]}" --queries 1,3,5,6,8,9,12,17,18,20 --schema-timings
matrix q10ad "$A" "$D" .1 2 9 7 "${bounded[@]}" --queries 10 --schema-timings
```

For the alternating workload, create one uncompressed Parquet file with dictionary encoding off. Use a block of `k = (131 * i + 17) % 30721` for `i` from 0 through 30,720 and repeat the block nine times. Store `k` and `b = k % 257` as Int64 and `v = 1` as Decimal128(18, 0). Use the session setup from the [recurring-key example](dense-refill-and-worker-counters.md#reproduction) with 30,721 state rows, 8,192-row batches, one core, 64 MiB tracked memory, 1 GiB live spill, adaptive aggregation disabled and worker reuse enabled. Alternate these two statements in order, timing `session.sql(stmt).toArrow()`. The total and count for each key must equal nine. Repeat with fresh sessions in A, D, D, A then D, A, A, D order.

```sql
SELECT k, SUM(v) AS total, COUNT(v) AS n FROM t GROUP BY k
```

```sql
SELECT k, b, SUM(v) AS total FROM t GROUP BY k, b
```
