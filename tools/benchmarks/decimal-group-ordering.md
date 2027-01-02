# Ordering decimal groups in bounded memory

**Q20 took 11.2% less time over 40 calls.** Sorting integer indices removed millions of comparisons of wide rows. The first call was effectively unchanged. Worker allocation rose 0.5%. **Q17 now writes about half as many full rows during compaction and ordering.** We keep that change for the reduction in row copies. The timing comparisons do not establish a Q17 speedup.

## What changed

| Build | Revision | Linux x64 Release wheel SHA-256 |
| --- | --- | --- |
| A, [batch input](decimal-group-input.md) | `42a80f7` | `7bec378b8d7b33641f67de59695c9b48be37a254fb244dd2ab9cc6cef1a641e9` |
| B, pair ordering | `3c1de23` | `6727f587dc1a2e05853005af65ab3d0e6822f2a7e3a7d8cffc3c7447fbebd0e0` |
| C, shared ordering and single-key compaction | `2c81a02` | `d4e1f704dffad6a466a50409cc88da71fb611c95f581b2230efc652592406d2a` |

A reproduces the wheel from `ff1e937`. All three report version 0.100.0. The goal was to reduce time spent sorting Q20 or the number of wide rows moved during Q17 compaction while preserving exact answers, run counts and peak live spill. We used [the performance criteria](../../docs/roadmap.md#performance-decisions) for complete sessions.

**Q20.** At SF 0.25 the baseline ordered 223,984 rows in the initial buffers. It made 3,642,556 comparisons and combined 16,018 duplicates. At least 223,972 positions changed keys during sorting. With 80-byte rows this requires at least 17.09 MiB of destination writes, even before the 207,958 copy assignments in the subsequent fold. The sort library's internal moves were unmeasured. The largest key spans were 50,000 and 2,500 values. No key was null.

The [pair sorter](../../src/RePark/Operators/Aggregates/DecimalGroupPairSort.cs) uses two stable counting passes on row indices. It charges two histograms and two index lists in one rental. At 32,768 rows with those spans, the charge is 524,320 bytes including pool rounding and the header. It publishes no partially sorted state if the reservation fails. Small buffers, null keys, sparse ranges and insufficient headroom use the existing sort. Both paths use the same exact reduction and IPC format.

**Q17.** The 1,373,564 incoming rows included 332,208 indexed lookups. Across 67 passes the reducer visited 1,904,937 rows, including some previously combined prefixes. There were 1,612,813 first occurrences across those passes, 292,124 duplicate reductions and 33 retained maps. The old fold assigned 873,173 rows to themselves. Final ordering swapped 908,864 pairs for 909,215 groups.

The [range reducer](../../src/RePark/Operators/Aggregates/DecimalGroupRangeSort.cs) skips those self-copies. When ordering becomes necessary, it packs occupied positions into the front of the existing map. Each successive write stays at or behind the bucket just read. Both reducers now use [one cycle walker](../../src/RePark/Operators/Aggregates/DecimalGroupRuns.cs) to move each displaced row once. The map retained for future input stays intact until ordering. The Q17 path needs no new reservation.

### What the temporary probes measured

In Q20, C used counting passes for 215,040 rows. The cycles wrote 215,030 full rows (16.41 MiB). The remaining 8,944 rows used the comparison sort. We did not count moves inside that fallback. The two-key fold still combined 16,018 duplicates.

In Q17, A executed 1,612,813 full-row assignments in the fold plus twice 908,864 in swaps. C executed 739,640 in the fold plus 909,180 cycle writes. This reduces logical assignments from 3,430,541 to 1,648,820 (−51.9%, 261.73 → 125.79 MiB). Excluding all self-assignments on A still gives a 35.5% reduction. These figures count destinations in the group buffer. They exclude index writes, stack temporaries and input initialization. Actual memory bus traffic and any JIT elimination of copies were unmeasured.

| Stage, ms per warm call | A first | C first | C repeat | A repeat |
| --- | ---: | ---: | ---: | ---: |
| Q20 input | 6.87 | 5.23 | 5.61 | 5.69 |
| Q20 sort including fallback | 63.19 | 7.96 | 7.05 | 71.21 |
| Q20 fold | 1.76 | 1.65 | 1.63 | 1.65 |
| Q17 input outside indexed refill | 32.23 | 19.54 | 23.94 | 18.80 |
| Q17 indexed refill | 20.10 | 8.64 | 8.99 | 8.50 |
| Q17 range discovery | 7.17 | 5.04 | 4.79 | 5.72 |
| Q17 map rental and fill | 0.51 | 0.40 | 0.31 | 0.34 |
| Q17 fold including duplicate reduction | 14.85 | 12.95 | 12.01 | 14.67 |
| Q17 retained index setup | 0.60 | 0.62 | 0.25 | 0.59 |
| Q17 ordering | 11.26 | 11.73 | 12.15 | 10.72 |

The Q17 fold took less time, while converting the map and following cycles took slightly longer than swapping. The high input and refill times in the first leg did not repeat. These measurements help locate work. They exclude spill, merge and upstream reads and cannot substitute for whole queries.

For diagnosis only, we built separate Release CLIs from A and C. An initial A probe counted comparisons in `RowOrder.Compare`, compared keys before and after sorting, and counted fold assignments, self-copies and swaps. We removed the per-comparison and per-copy counters for the timings above. In C we used the existing cycle move count and counted rows taking the comparison fallback. We used `Stopwatch.GetTimestamp` around batch consumption, pausing for compaction and spill, and timed range discovery, map fill, folding, refill setup and ordering separately. We split indexed input at refill transitions. We ran `tpch.py` with `REPARK_CLI` pointing at each temporary CLI, Q20 then Q17, one session per leg at the limits below, and took the median of eight warm calls excluding the first call and profile. No probe code is in the measured wheels.

## Installed wheels at SF 0.25

Each comparison used four legs in left, right, right, left order. Pair percentages compare first occurrences and then second occurrences. Repeat variation compares each build's second leg with its first. We report the mean of each build's two legs. Session time sums all timed actions. Warm values are medians within each session. All queries used 1,499,579 generated lineitem rows, batches of 8,192, four execution lanes and four readers on four physical cores, a 32,768-row limit, 64 MiB tracked memory and 1 GiB live spill.

### Worker sessions

Each [diagnostic](tpch-cold-actions.md) leg averaged a fresh worker and one that parsed two SQL statements before querying. CPU comes from the worker during the same actions. Worker allocation, GC pauses and JIT time cover the process lifetime including startup. RSS is the process high-water mark. We checked worker identity and start ticks on every action. No session left spill files.

| Query and builds | Calls per worker | Session seconds | Paired changes | Repeats | Worker CPU seconds | First call ms | Warm ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q20 A → C | 40 | 9.04 → 8.04 | −8.2%, −14.0% | +4.1%, −2.6% | 13.16 → 12.25 | 315 → 316 | 214 → 200 |
| Q17 B → C | 10 | 6.82 → 6.66 | −4.2%, −0.4% | −0.9%, +3.1% | 11.02 → 10.91 | 650 → 599 | 629 → 658 |
| Q17 B → C | 24 | 11.53 → 11.70 | +3.6%, −0.7% | −1.2%, −5.2% | 19.65 → 19.48 | 581 → 626 | 399 → 377 |

Q20 session gains exceeded both repeat changes. The CPU reduction was less consistent (−2.7%, −10.9% with 7.2% baseline variation). The last three calls averaged 174 → 178 ms and changed direction by pair. The 40-call result does not establish faster steady-state execution in longer sessions.

| Query and calls | Worker allocation MiB | GC pause ms | Gen 2 collections | JIT ms | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q20 × 40 | 1,535 → 1,543 | 631 → 424 | 630 → 576 | 2,914 → 2,630 | 277 → 280 |
| Q17 × 10 | 900 → 900 | 534 → 537 | 243 → 242 | 1,931 → 1,893 | 272 → 275 |
| Q17 × 24 | 2,158 → 2,157 | 1,169 → 1,163 | 540 → 547 | 3,745 → 3,825 |

Q17's ten-call comparison was 2.3% faster overall but 4.5% slower on warm medians (+3.7%, +5.4%). CPU on the median warm call rose 17.3%. Starting with C and extending to 24 calls reversed both results. Sessions averaged 1.5% longer, warm medians fell 5.3% (−6.0%, −4.6%) and warm CPU fell 3.5%. First calls rose 7.7% after falling 7.9% in the shorter comparison. There is no consistent latency or CPU improvement across these runs.

### Separate timing and profiles

We isolated pair sorting with A and B, then single-key compaction with B and C. The combined repeat started with C and ran Q17 first. Each leg had one session and three additional profiles per query. Profile columns use the median within each leg. CPU from profiles can differ substantially from CPU during timed calls.

| Query and builds | Calls | Session seconds | Paired changes | First ms | Warm ms | Profile CPU ms | Worker allocation MiB | GC pause ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q20 A → B | 11 | 2.71 → 2.34 | −10.5%, −16.9% | 367 → 353 | 233 → 192 | 432 → 246 | 38.12 → 38.25 | 22.7 → 10.1 |
| Q17 B → C | 10 | 6.96 → 6.89 | −0.4%, −1.5% | 629 → 612 | 681 → 673 | 699 → 691 | 89.51 → 89.51 | 55.9 → 49.3 |
| Q20 A → C | 13 | 3.76 → 2.88 | −27.6%, −18.7% | 465 → 343 | 283 → 212 | 368 → 293 | 38.15 → 38.26 | 24.6 → 12.0 |
| Q17 A → C | 13 | 9.52 → 8.91 | −15.8%, +3.0% | 816 → 655 | 721 → 627 | 627 → 629 | 89.49 → 89.49 | 59.6 → 52.4 |

Q20 first schema arrival changed from 118 to 111 ms, first pull from 367 to 352 ms and Python conversion from 0.12 to 0.18 ms. For Q17 these were 104 → 101 ms, 627 → 611 ms and 0.15 → 0.15 ms. First pull includes schema arrival. Baseline session variation reached 10.6% on Q20 and 5.4% on Q17. The short comparisons alone were inconclusive.

| Query | Runs | Total written MiB | Peak live spill MiB | Peak tracked memory MiB |
| --- | ---: | ---: | ---: | ---: |
| Q20 | 24 | 6.61 | 6.21 | 4.78 |
| Q17 | 54 | 14.24 | 4.64 | 12.60 |

These values held across the compared profiles at the precision shown. Q20 writes ranged from 6,934,304 to 6,934,856 bytes. Q17 wrote 14,935,552 bytes in every profile. Spill counts and bytes refer to logical files on tmpfs. Physical SSD traffic was unmeasured.

## Single-key controls without spill

The [recurring-key fixture](dense-refill-and-worker-counters.md#recurring-keys) exercises repeated indexed updates. A second fixture fills exactly one 32,768-row buffer with 27,700 distinct signed keys. It forces ordering at end of input and avoids disk I/O and merging. Each command used one core and compared B and C in both starting orders. We checked every ordered key, count and total against a Python counter outside the timer. Each leg used three extra profiles. Both workloads finished with zero spill runs.

| B → C | First build | Session ms | Paired changes | B and C repeats | Warm ms | Peak tracked bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 864 keys × 10 calls | B | 355 → 292 | −32.1%, +1.4% | −23.3%, +14.6% | 25.0 → 20.0 | 166,944 |
| 864 keys × 10 calls | C | 274 → 270 | −1.0%, −1.8% | +0.6%, −0.3% | 19.9 → 19.5 | 166,944 |
| 27,700 keys × 64 calls | B | 554 → 512 | −15.0%, +0.7% | −10.7%, +5.8% | 7.22 → 6.54 | 3,932,224 |
| 27,700 keys × 64 calls | C | 550 → 508 | −8.2%, −7.4% | +3.6%, +4.6% | 7.00 → 6.60 | 3,932,224 |

The full-buffer workload improved in three of four session pairs. The faster repeat on recurring keys was small compared with variation in the first comparison. Neither workload establishes a general speedup.

## All 22 queries at SF 0.1

The smaller scale used 600,572 lineitem rows. We ran one session with two warm calls and one extra profile per query per leg. Totals sum the per-query first calls, median warm calls or profile counters. Serial used one core without spill. Bounded used the same settings as at SF 0.25.

| A → C | First calls ms | Warm ms | Paired warm changes | Profile CPU ms | Worker allocation MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Serial | 4,602 → 4,603 | 957 → 963 | +1.4%, −0.2% | 953 → 962 | 189.74 → 189.61 |
| Bounded | 5,039 → 5,036 | 1,566 → 1,648 | +2.9%, +7.6% | 2,227 → 2,121 | 273.85 → 273.48 |

Serial Q1 warm time rose 5.8% in the suite. This serial path bypasses both changes. In the bounded comparison Q17 warm time rose from 126 to 173 ms (+76.2%, +1.7%). Q20 fell from 78 to 67 ms (−19.3%, −10.0%). Warm Q4 and Q16 rose 15.9% and 11.2%. Q10 and Q12 first calls rose 7.9% and 7.0%. Profile CPU rose on Q12, Q15, Q18 and Q21 by 13.6%, 32.4%, 16.5% and 12.9%.

We reversed the starting build in two follow-ups. The serial run used three sessions of nine calls per leg. Q1 warm time rose 3.3% (+1.1%, +5.5%) while session time changed by +0.5% (−2.3%, +3.6%) and profile CPU by +0.2%. Q17 and Q20 session times fell 3.0% and 4.1%.

The bounded repeat used two sessions of seven calls. Q17 warm time changed from 151 to 149 ms (+1.4%, −4.8%) and sessions rose 1.1%. The large increase in the short suite did not repeat. Q20 sessions fell 6.0% with up to 10.0% repeat variation. Warm Q16, Q18 and Q21 improved in both pairs. Q4 still averaged 15.1% slower on warm calls (+28.9%, −0.3%). Q10 and Q12 first calls improved in both pairs. Q10 profile CPU rose 11.4%. Q12 and Q18 profile CPU fell, and Q21 CPU changed direction.

Q15 sessions rose 9.6% (+15.3%, +3.3%) and profile CPU rose 7.2% (+11.1%, +3.2%). Its [query](tpch.py) groups one key for a sum without a matching count. All 16 Q15 profiles across those two comparisons recorded zero overflow rows, ordered pair rows and spills. It does not exercise either changed reducer.

Finally we ran Q15 alone with bounded spill and Q1 alone in serial mode. Each leg had two sessions of 16 calls and five profiles. Q15 sessions fell 11.1% and profile CPU fell 17.7% (−14.2%, −21.4%). The earlier CPU increase did not persist. Q1 warm medians remained 2.5% higher (+3.8%, +1.1%) with up to 5.9% repeat variation. Sessions rose 3.9% (+7.3%, +0.1%) and profile CPU rose 5.1%. The Q1 warm changes have the same sign in all three comparisons. Repeat on quiet hardware before attributing them to this build.

## Verification and limits

The [six pair-order cases and memory-pressure check](../../tests/RePark.Tests/DecimalPairSortTests.cs) cover Int32 and Int64 keys, cancellation of wide totals across a carry, null and full-width fallback, and a 1,024-row buffer with only 8 KiB available for sorting. The [seven range cases](../../tests/RePark.Tests/DecimalGroupRangeSortTests.cs) cover a 1,451-element cycle, gaps, signed limits, nullable inputs, late keys, retained maps and exact sums. The final locked Release suite passed 4,234 .NET tests, including 81 focused decimal tests. The installed wheel confirmed the native Iceberg catalog. Pytest reported 2,783 passing tests against the installed wheel. The 495 benchmark tests also passed separately.

Nine matrices verified 1,800 timed calls against DuckDB, with 408 separate profiles. Worker diagnostics checked another 592 calls. The two single-key fixtures added 592 exact results and 48 profiles. These counts exclude baseline smoke tests and instrumented runs. Every measured profile ended with zero tracked memory and live spill.

The shared Linux x64 host used a Ryzen Threadripper 3970X. We used private executable tmpfs for build outputs, environments, test inputs, spill and reports. Data tests used [loopback isolation](../../scripts/iceberg/offline.sh) and generated data only. We ran comparisons sequentially. Some builds and correctness tests overlapped them. Performance numbers are local observations. The tests do not measure physical storage speed, durability or behavior on production tables.

The [resource supervisor](../../scripts/ci/watch_resources.py) sampled at 250 ms intervals with reserves of 40 GiB available RAM and 18 GiB free per filesystem. The Python suite's original supervisor exited before pytest finished. We verified the final pytest log directly and monitored host resources during the remaining tests. Its process-tree RSS record is incomplete. Across recorded samples, available RAM stayed above 90 GiB and free scratch above 57 GiB. Benchmark process trees peaked below 0.8 GiB of sampled RSS and wheel builds below 3.9 GiB. Sampling can miss short peaks.

## Reproduction

Follow the [RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) through `run_checked`. Build [Release wheels](decimal-spill-sort-startup.md#reproduction) from the revisions above with SDK 11.0.100, Python 3.12.3, build 1.6.1 and setuptools 84.2.1. Use separate environments with PyArrow 26.0.1, DuckDB 2.0.0 and duckdb-extension-tpch 2.0.0. Set A, B and C to their absolute Python interpreter paths. Keep the drivers from `42a80f7` fixed.

Choose four allowed physical cores. Load just `matrix`, `bounded` and `q20_sessions` from the [handoff](../../docs/analytical-execution-handoff.md). Copy `q20_sessions` as `q17_sessions` and `q17_repeat` with query 17 and 9 or 23 warm repeats respectively. Matrix counts after the scale are sessions, warm calls and additional profiles.

```bash
cpus=(13 14 26 28)
cores=$(IFS=,; echo "${cpus[*]}")
matrix q20ab "$A" "$B" .25 1 10 3 "${bounded[@]}" --queries 20 --schema-timings
matrix q17bc "$B" "$C" .25 1 9 3 "${bounded[@]}" --queries 17 --schema-timings
q20_sessions q20ac "$A" "$C"
q17_sessions q17bc_long "$B" "$C"
matrix serial "$A" "$C" .1 1 2 1 --mode serial
matrix bounded "$A" "$C" .1 1 2 1 "${bounded[@]}"
matrix reverse "$C" "$A" .25 1 12 3 "${bounded[@]}" --queries 17,20 --schema-timings
q17_repeat q17cb "$C" "$B"
matrix serial-recheck "$C" "$A" .1 3 8 3 --mode serial --queries 1,17,20 --schema-timings
matrix bounded-recheck "$C" "$A" .1 2 6 3 "${bounded[@]}" --queries 17,20,4,10,12,15,16,18,21 --schema-timings
matrix q15control "$A" "$C" .1 2 15 5 "${bounded[@]}" --queries 15 --schema-timings
matrix q1control "$A" "$C" .1 2 15 5 --mode serial --queries 1 --schema-timings
```

Use the [recurring-key script](dense-refill-and-worker-counters.md#reproduction) unchanged for 864 keys. For the full buffer use a new uncompressed Parquet file with dictionary encoding disabled, an Int64 key column and a Decimal128(18, 0) amount column containing ones, and the following input in Python 3.12.

```python
import random

rng = random.Random(1701)
unique = rng.sample(range(-25000, 25000), 27700)
keys = unique + rng.choices(unique, k=32768 - len(unique))
rng.shuffle(keys)
```

Use `sorted(Counter(keys).items())` from `collections` to obtain the expected key, sum and count (both equal to the frequency). Use 32,768 state rows, 64 MiB tracked memory, adaptive aggregation off, a reusable worker, spill enabled and 64 calls. Time `session.sql(sql).toArrow()` and compare each column against its Arrow reference after stopping the clock. Run both fixtures in B, C, C, B then C, B, B, C order.
