# First joins, sparse filters and long Q21 sessions

December 31, 2026. The [previous comparison](resident-joins-and-worker-latency.md) found a slower first Q7 action, higher bounded Q5 and Q6 times and a late Q21 slowdown. We tested whether we could eliminate first-use compilation, skip work on rejected rows and simplify integer pair sorting without increasing tracked state or spill. A is `96ab713`, Z is `0ae5abe` and H is the older `fdf99f8` control. [Builds and commands](#reproduction) are below.

**Q5 took 16.9% less time in the focused comparison and 27.0% less on repeat.** Fresh Q7 improved 8.1% while warm Q7 slowed. Q6 used less scan time, with mixed elapsed results. Q21 was flat over 48 warm calls. The [bounded suite](#all-22-queries) slowed 4.5%, so keep the release performance decision open.

## Q7 first action

Q7 finished **20.21 ms earlier** on a fresh worker, a ratio of 0.92. That includes the cost of starting the worker. With the worker already started by a parse, the change was only 0.14 ms. The [cold action driver](tpch_cold_actions.py) used a new worker for each sample with two subsequent warm calls. A separate prestarted mode also primes the runtime observer before the first action. Its counters include concurrent compilation. Times below are pooled medians in milliseconds across 16 workers per build and mode. Each order had eight workers per build and mode.

| Start | First action A → Z | First pull | Worker CPU | Warm |
| --- | ---: | ---: | ---: | ---: |
| Fresh | 249.87 → 229.66 | 248.63 → 228.20 | 230 → 215 | 53.30 → 52.61 |
| Prestarted | 204.81 → 204.67 | 204.10 → 203.86 | 200 → 190 | 50.15 → 51.51 |
| Prestarted with counters | 205.67 → 197.93 | 204.91 → 197.09 | 200 → 190 | 51.98 → 51.71 |

Fresh first actions fell from 253.87 to 231.48 ms forward and 241.95 to 226.97 ms reverse. Observed compilation fell from 60.49 to 51.60 ms and the method count from 90 to 89. GC pauses were 7.73 → 7.56 ms and both builds allocated 6.39 MiB. Peak sampled process-tree RSS was 597.8 MiB.

### Which methods to compile

In a separate six-worker comparison per build and mode, H → A increased fresh time from 234.61 to 245.01 ms and observed compilation from 49.91 to 60.87 ms. The diagnostic JIT log showed three new optimized methods on first use. Two were the int and long variants of [GatherJoinFixedIds](../../src/RePark/Operators/Joins/JoinBuildProjection.cs). The other was `JoinProbeOutput.AppendCore`. We tested removing forced optimization from each site independently with six workers per mode in A B C C B A order.

| Trial | Fresh | Prestarted | Observed compilation | Methods |
| --- | ---: | ---: | ---: | ---: |
| A | 247.07 | 203.18 | 58.00 | 90 |
| B, use published gathers | 238.92 | 180.29 | 45.60 | 88 |
| C, change append only | 252.26 | 208.80 | 60.78 | 89 |

Keep B. Its warm Q7 results were mixed (+6.7% and −10.6%). In Z the JIT log still shows the append and neither gather. The extra method count relative to B is included in the combined measurements. Tiering and all execution defaults stayed unchanged.

## Q5 and Q6 controls

Comparing H → A again, bounded Q5 warm latency rose 5.0% and 10.9% in the two orders. Q6 moved +5.4% and −5.8%, so the original Q6 loss did not reproduce consistently. Two installs of the same A wheel on the initial short control moved −19.5% for Q5, −5.4% for Q6 and −11.6% for Q7. This shared host needs longer checks and corroborating operator measurements.

- **Q5.** The [bitset probe](../../src/RePark/Operators/Joins/JoinBatchProbe.cs) scans consecutive misses on typed Arrow values. Only candidates return to the [inner join iterator](../../src/RePark/Operators/Joins/StatefulJoin.cs) for exact lookup, duplicate expansion and charged output. It reuses the existing filter, checks validity and cancellation, and leaves left joins alone. With this change alone (E), warm time fell 28.1% and 32.3% across the two orders. Mean join chain self time fell from 87.62 to 48.98 ms and CPU from 152.99 to 112.15 ms. Worker allocation rose from 6.72 to 6.75 MiB. Q7 moved +1.0% overall.
- **Q6.** The [decimal comparison](../../src/RePark/Expressions/FilterKernel.Numeric.cs) intersects valid positions with the rows where the left side of `AND` was not false. Unknown rows still need evaluation because `UNKNOWN AND FALSE` is false. When at most a quarter of the rows survive, a scalar loop visits only set bits. Dense words still use vectors when available. In isolation (F), warm time fell 15.2% and 7.3%. Mean scan self time fell from 9.26 to 4.56 ms and CPU from 39.25 to 37.40 ms. Worker allocation stayed at 0.24 MiB. Cold time rose from 178.8 to 197.9 ms in this trial. The combined comparison below went the other way.

## Paired comparisons

These are installed Release wheels on an AMD Threadripper 3970X. DuckDB 2.0.0 with its matching extension generated the eight SF 0.1 tables as Snappy Parquet with 32,768-row groups, including 600,572 line items and 150,000 orders. We used 8,192-row batches. Bounded tests used four physical cores, four lanes and readers, 64 MiB of tracked memory, 32,768 state rows and 1 GiB of spill space. Serial tests used one core, lane and reader with 256 MiB, one million state rows and spill disabled. Independent jobs overlapped on separate CPU sets. The machine was shared.

Forward ran A Z Z A and reverse ran Z A A Z. All pairs read A → Z unless specified. Times are milliseconds. Warm times are means of per-leg medians. MAD is the mean within-leg median absolute deviation. Each leg had one first action per query and 24 warm calls for Q5–Q7 or 48 for Q21. First pull includes time to obtain the first batch. Python is the warm conversion phase. We used four separate profiles per query and leg after timing.

| Query | Forward warm | Reverse warm | Both warm | Change | MAD | Cold | Cold first pull | Warm Python |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q5 | 70.55 → 56.98 | 74.76 → 63.81 | 72.66 → 60.40 | -16.9% | 8.30 → 7.41 | 233.4 → 218.9 | 232.14 → 217.64 | 0.09 → 0.08 |
| Q6 | 36.19 → 31.78 | 34.84 → 29.50 | 35.51 → 30.64 | -13.7% | 4.47 → 3.55 | 168.8 → 153.4 | 167.55 → 152.22 | 0.06 → 0.06 |
| Q7 | 54.40 → 56.61 | 57.93 → 59.32 | 56.16 → 57.97 | +3.2% | 4.65 → 3.66 | 254.3 → 245.6 | 253.32 → 244.36 | 0.10 → 0.10 |
| Q21 | 139.06 → 141.06 | 145.49 → 143.57 | 142.28 → 142.31 | +0.0% | 9.19 → 10.63 | 315.3 → 307.4 | 314.35 → 306.46 | 0.09 → 0.09 |

| Query | Worker CPU | Join chain self | Scan self | Filtered distinct self | JIT | GC pause | Worker MiB allocated |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q5 | 145.15 → 105.67 | 80.12 → 48.86 | 12.97 → 12.58 | 0.00 → 0.00 | 0.08 → 1.64 | 16.50 → 12.36 | 6.74 → 6.71 |
| Q6 | 38.21 → 35.72 | 0.00 → 0.00 | 8.31 → 4.18 | 0.00 → 0.00 | 0.00 → 0.99 | 4.66 → 4.56 | 0.24 → 0.24 |
| Q7 | 71.14 → 74.03 | 17.23 → 17.88 | 36.63 → 38.39 | 0.00 → 0.00 | 0.04 → 0.05 | 9.16 → 9.44 | 4.90 → 4.87 |
| Q21 | 200.62 → 232.75 | 44.90 → 59.28 | 33.57 → 38.14 | 50.15 → 48.69 | 4.62 → 16.27 | 18.17 → 19.41 | 24.55 → 24.56 |

| Query | Cold schema | Warm first pull | GC collections Gen 0 / 1 / 2 | LOH change, MiB | Peak working set, MiB | Tracked peak bytes, both |
| --- | ---: | ---: | --- | ---: | ---: | ---: |
| Q5 | 84.53 → 84.20 | 72.34 → 60.07 | 6.50 / 6.50 / 6.50 → 5.50 / 5.50 / 5.50 | 0.026 → 0.000 | 240.8 → 232.7 | 2,135,477 |
| Q6 | 114.42 → 108.38 | 35.27 → 30.36 | 6.88 / 6.88 / 6.88 → 6.31 / 6.31 / 6.31 | 0 → 0 | 152.3 → 155.5 | 33,088 |
| Q7 | 118.64 → 120.36 | 55.82 → 57.61 | 7.25 / 7.25 / 7.25 → 7.50 / 7.50 / 7.50 | 0.016 → 0.000 | 208.8 → 207.8 | 2,288,718 |
| Q21 | 74.97 → 76.18 | 141.96 → 141.99 | 10.31 / 10.12 / 10.12 → 10.31 / 10.31 / 10.31 | −0.360 → 0.027 | 249.8 → 234.5 | 3,221,176 |

Worker counters cover managed allocation across threads. Large object heap (LOH) change measures net growth. Separate native Arrow allocations were unavailable. Join self allocations on the driving thread were 5.728 → 5.702 MiB for Q5, 3.045 → 3.016 for Q7 and 14.433 for both Q21 builds. Q6 scan self allocation was 0.012 MiB on both. Only Q21 spilled here, with identical peaks of 52 runs, 10,029,544 bytes written and 3,721,504 live bytes. Sampled process-tree RSS peaked at 599.4 MiB for Q5–Q7 and 622.8 MiB for Q21.

### Longer bounded checks

On another four cores we ran an unchanged-wheel control and both orders with 36 warm calls and four profiles per leg. The control column shows the warm change between separate installations of A.

| Query | Control | Forward | Reverse | Both warm | Change | CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q5 | -0.3% | -18.4% | -35.3% | 82.87 → 60.52 | -27.0% | 154.40 → 110.30 |
| Q6 | -10.7% | -2.5% | +4.3% | 32.90 → 33.17 | +0.8% | 48.52 → 36.75 |
| Q7 | +1.8% | +3.5% | +0.3% | 59.16 → 60.29 | +1.9% | 79.00 → 73.27 |

Q5 saved 22.35 ms with a ratio of 0.73. Q6 scan self time fell from 12.70 to 4.49 ms, but its elapsed gain disappeared. Keep the reduced work and avoid predicting a wall-time gain on every machine. Q7 cold time fell from 248.2 to 230.7 ms. Warm latency increased in both orders here and in the first matrix, even though profile CPU fell on this repeat. Check the cost of the published gathers once the worker is warm before promotion.

## Q21 worker lifetime

Q21's first ten warm calls in the 48-call matrix fell from 137.19 to 124.19 ms. Calls 11–32 rose from 144.70 to 147.67 ms and 33–48 from 132.34 to 140.11 ms. The mean of the four leg medians for all 48 calls was essentially unchanged. We therefore measured longer sequences with the same initial action and 96 additional calls per worker.

The tables below average per-worker medians in each window. CPU, JIT, GC pause and allocation are per-call means from separate prestarted workers with runtime observations. The observations can change scheduling. The initial action is excluded. We verified the same worker PID throughout each sequence.

| A → Z calls | Fresh | Prestarted | Observed | CPU | JIT | GC pause | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1–10 | 137.9 → 127.5 | 121.5 → 128.2 | 122.3 → 129.5 | 192.0 → 205.5 | 14.8 → 23.2 | 14.9 → 14.7 | 24.8 → 24.9 |
| 11–32 | 131.9 → 144.1 | 147.3 → 142.7 | 156.6 → 146.9 | 256.4 → 237.3 | 47.5 → 38.9 | 15.0 → 14.6 | 24.8 → 24.8 |
| 33–48 | 125.3 → 147.7 | 141.3 → 134.4 | 136.8 → 135.3 | 245.6 → 239.1 | 55.6 → 55.1 | 14.0 → 14.3 | 24.8 → 24.8 |
| 49–72 | 115.6 → 115.7 | 111.5 → 110.0 | 107.8 → 110.1 | 185.6 → 189.8 | 29.2 → 34.3 | 13.3 → 13.8 | 24.8 → 24.8 |
| 73–96 | 100.1 → 98.4 | 101.8 → 98.5 | 99.9 → 101.5 | 197.7 → 195.6 | 60.6 → 53.8 | 12.8 → 13.3 | 24.8 → 24.8 |
| 1–96 | 121.4 → 125.3 | 118.9 → 118.9 | 114.4 → 118.4 | 215.5 → 212.0 | 44.2 → 42.5 | 13.8 → 14.0 | 24.8 → 24.8 |

With two workers per build and mode in A Z Z A order, calls 49–72 moved by +0.1, −1.5 and +2.3 ms. Fresh workers showed the largest loss at calls 33–48. Peak sampled worker RSS was 250.2 → 237.4 MiB fresh, 239.4 → 242.9 prestarted and 250.3 → 247.9 observed. The tree peaked at 599.3 MiB.

### Older worker baseline

To check the previous calls 49–72 slowdown directly, we ran both orders against H on a separate group of cores with four workers per build and mode. This comparison includes the [prior join and replay changes](resident-joins-and-worker-latency.md).

| H → Z calls | Fresh | Prestarted | Observed | CPU | JIT | GC pause | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1–10 | 151.3 → 124.2 | 145.3 → 133.9 | 147.2 → 130.6 | 228.8 → 208.5 | 25.7 → 24.6 | 14.7 → 14.6 | 27.4 → 24.9 |
| 11–32 | 168.0 → 141.9 | 165.4 → 129.4 | 167.3 → 143.5 | 274.3 → 241.0 | 49.7 → 39.8 | 15.1 → 14.9 | 27.3 → 24.8 |
| 33–48 | 154.7 → 137.6 | 146.2 → 125.5 | 160.4 → 132.9 | 270.8 → 233.1 | 59.7 → 46.1 | 15.0 → 14.6 | 27.3 → 24.8 |
| 49–72 | 125.3 → 111.5 | 116.8 → 111.7 | 125.9 → 108.9 | 210.5 → 195.7 | 44.1 → 37.4 | 13.6 → 13.5 | 27.3 → 24.8 |
| 73–96 | 99.8 → 98.5 | 100.6 → 97.1 | 100.6 → 99.5 | 199.4 → 192.4 | 59.9 → 54.7 | 12.1 → 13.0 | 27.3 → 24.8 |
| 1–96 | 135.7 → 118.4 | 130.3 → 120.2 | 134.9 → 120.3 | 234.3 → 212.8 | 50.0 → 42.4 | 13.9 → 14.0 | 27.3 → 24.8 |

Calls 49–72 were faster on average in all three modes. In the reverse order prestarted workers were slightly slower (111.5 → 112.0 ms). Calls 73–96 also split by order on fresh and observed workers. The [previous comparison](resident-joins-and-worker-latency.md#q21-worker-lifetime) already showed an overall gain against H. There is no consistent incremental Q21 latency win over A.

Observed mean worker RSS over calls 49–72 was 239.7 → 231.0 MiB and over 73–96 was 242.3 → 232.4 MiB. The highest worker sample across modes was 261.4 → 255.1 MiB. Tree RSS peaked at 614.7 MiB. This short session cannot establish long-run memory stability.

### Q21 profile check

The four profiles immediately after the 48 timed calls showed 32.13 ms more CPU on Z. To see whether this lasted, we ran A Z Z A with a cold call, one warm call and then 96 profiles per worker. These are mean profile measurements. Profile indices differ from the action numbers above. Compilation can overlap execution and operator self times can include waiting.

| Profile | CPU | JIT | Join self | Filtered distinct self | Scan self | Parquet decoder |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1–10 | 203.4 → 199.5 | 12.7 → 10.5 | 47.5 → 46.8 | 46.8 → 43.2 | 29.6 → 33.9 | 67.7 → 66.7 |
| 11–32 | 273.7 → 252.1 | 52.3 → 43.4 | 74.4 → 67.0 | 46.5 → 43.9 | 33.9 → 34.9 | 65.2 → 65.5 |
| 33–48 | 274.9 → 279.2 | 53.4 → 56.7 | 70.4 → 74.2 | 47.9 → 44.6 | 35.8 → 38.0 | 65.6 → 67.3 |
| 49–72 | 210.3 → 246.4 | 32.8 → 46.4 | 38.2 → 54.7 | 44.6 → 45.7 | 33.2 → 36.7 | 63.7 → 65.8 |
| 73–96 | 207.3 → 215.5 | 49.9 → 58.3 | 31.1 → 32.3 | 44.8 → 42.4 | 30.2 → 33.4 | 59.2 → 61.2 |
| 1–96 | 234.1 → 240.6 | 42.9 → 46.7 | 51.0 → 54.4 | 45.8 → 44.0 | 32.7 → 35.4 | 63.7 → 64.9 |

The second Z worker used 280.75 ms of CPU in profiles 49–72 versus 211.97 on the first, with join self time at 70.00 versus 39.41 ms. A workers used 208.20 and 212.35 ms of CPU. The profile increase is a reason to investigate join and compilation timing. It did not carry through uniformly to the unprofiled actions.

### Integer pair input

We kept the [null-free input loop](../../src/RePark/Operators/Distinct/IntegerPairInput.cs) in G. It checks order on raw values while retaining the last key across windows. A prior null sorts before the minimum signed key. Once input is out of order, it stays on the fallback path. Isolated Q21 moved +0.5% and −2.0% in the two orders, 140.81 → 139.72 ms overall. We saw a clearer gain when sorting dominated.

For that check, pin one process to a single physical core with `DOTNET_PROCESSOR_COUNT=1`. Use one execution lane and the bounded limits. Create a PyArrow table with nullable int64 fields `k` and `v`. For 600,000 rows starting at zero, set `k = i // 4` and repeat `[5, -3, 5, 7]` for `v`. Register the table as a temporary view `pairs` with `Session.createDataFrame` and `createOrReplaceTempView`. Bind this SQL once per worker.

```sql
SELECT k, count(*) AS cnt FROM (SELECT DISTINCT k, v FROM pairs) t GROUP BY k
```

Time `toArrow()` through complete materialization. Check every result outside the timer against ordered nullable int64 keys 0–149,999 and non-null int64 counts of three. Run a cold call, 36 warm calls and eight separate `profile()` calls per leg. Each profile replayed 600,000 pairs, wrote 4,814,376 bytes and allocated about 2.72 MiB in the worker.

- A G G A and G A A G reduced mean warm medians from 23.56 to 22.28 ms (−5.4%, ratio 0.95). All G medians (22.06–22.55) were below the A range (23.21–23.86). CPU fell from 21.46 to 20.28 ms.
- An alternative reducer D counted runs directly on null-free narrow spill pages. A D D A yielded medians of 22.44, 22.75, 22.01 and 23.31 ms. Full Q21 fell just 0.2% and 1.0% in the two orders. We dropped this extra reducer.

## All 22 queries

Each build had four legs per mode with two warm calls and one subsequent profile per query and leg. These short checks flag possible regressions. Sums add per-query means across legs. Serial warm totals moved +1.9% forward and −1.9% reverse. Bounded warm totals moved +9.7% and −0.8%. Overall the bounded total **rose 63.1 ms (+4.5%, ratio 1.05)**. Q9 had the largest absolute bounded warm loss and Q4 the largest relative loss. One forward Z leg measured Q9 at 328.3 ms and Q10 at 240.9 ms. Both remain in the results.

| Query | Serial warm | Serial cold | Bounded warm | Bounded cold |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 73.8 → 85.0 (+15.2%) | 213.5 → 227.4 (+6.5%) | 46.9 → 50.8 (+8.4%) | 176.4 → 168.3 (-4.5%) |
| Q2 | 22.7 → 20.8 (-8.3%) | 216.1 → 213.0 (-1.4%) | 61.8 → 64.7 (+4.7%) | 246.8 → 228.6 (-7.4%) |
| Q3 | 45.1 → 43.9 (-2.7%) | 255.8 → 230.9 (-9.7%) | 50.3 → 53.5 (+6.3%) | 217.7 → 261.7 (+20.3%) |
| Q4 | 29.2 → 30.2 (+3.4%) | 189.4 → 196.6 (+3.8%) | 25.1 → 39.2 (+56.0%) | 198.7 → 209.3 (+5.4%) |
| Q5 | 47.6 → 43.9 (-7.8%) | 234.8 → 257.2 (+9.5%) | 58.6 → 50.3 (-14.2%) | 225.4 → 221.2 (-1.9%) |
| Q6 | 32.9 → 29.8 (-9.6%) | 168.0 → 168.7 (+0.4%) | 48.5 → 44.4 (-8.4%) | 162.7 → 157.8 (-3.0%) |
| Q7 | 47.3 → 56.0 (+18.3%) | 258.8 → 277.4 (+7.2%) | 59.6 → 68.3 (+14.5%) | 253.9 → 241.9 (-4.7%) |
| Q8 | 62.5 → 64.1 (+2.5%) | 257.5 → 265.2 (+3.0%) | 55.1 → 47.2 (-14.4%) | 262.9 → 252.5 (-4.0%) |
| Q9 | 78.1 → 80.0 (+2.5%) | 276.5 → 300.4 (+8.6%) | 124.1 → 172.2 (+38.7%) | 302.2 → 297.8 (-1.5%) |
| Q10 | 74.8 → 72.5 (-3.2%) | 289.2 → 260.8 (-9.8%) | 90.4 → 117.1 (+29.6%) | 262.0 → 263.3 (+0.5%) |
| Q11 | 31.1 → 32.4 (+4.2%) | 214.9 → 215.2 (+0.2%) | 44.4 → 45.8 (+3.1%) | 199.7 → 192.8 (-3.4%) |
| Q12 | 48.0 → 48.5 (+1.0%) | 227.5 → 220.7 (-3.0%) | 41.4 → 41.1 (-0.7%) | 211.9 → 208.1 (-1.8%) |
| Q13 | 65.7 → 63.3 (-3.7%) | 173.1 → 165.5 (-4.4%) | 80.5 → 78.0 (-3.0%) | 193.6 → 199.2 (+2.9%) |
| Q14 | 42.0 → 45.3 (+7.8%) | 206.8 → 201.1 (-2.8%) | 49.7 → 55.4 (+11.5%) | 208.3 → 193.2 (-7.3%) |
| Q15 | 25.9 → 27.0 (+3.9%) | 199.3 → 197.0 (-1.1%) | 28.2 → 22.8 (-18.9%) | 181.4 → 187.1 (+3.1%) |
| Q16 | 14.9 → 15.3 (+2.2%) | 199.1 → 189.1 (-5.0%) | 57.5 → 52.9 (-8.1%) | 211.3 → 206.8 (-2.1%) |
| Q17 | 65.9 → 59.1 (-10.3%) | 265.8 → 233.2 (-12.3%) | 82.9 → 71.0 (-14.3%) | 241.1 → 229.9 (-4.7%) |
| Q18 | 46.3 → 49.7 (+7.3%) | 259.1 → 233.7 (-9.8%) | 99.7 → 106.1 (+6.5%) | 246.0 → 248.3 (+0.9%) |
| Q19 | 75.0 → 77.1 (+2.8%) | 251.1 → 255.0 (+1.6%) | 58.1 → 55.3 (-4.9%) | 230.0 → 208.6 (-9.3%) |
| Q20 | 48.9 → 50.2 (+2.6%) | 226.2 → 220.8 (-2.4%) | 49.1 → 52.7 (+7.3%) | 227.3 → 219.7 (-3.3%) |
| Q21 | 78.5 → 67.7 (-13.7%) | 314.1 → 275.9 (-12.2%) | 142.8 → 128.7 (-9.9%) | 306.6 → 305.9 (-0.2%) |
| Q22 | 40.5 → 34.6 (-14.5%) | 225.7 → 193.0 (-14.5%) | 39.9 → 40.1 (+0.6%) | 195.1 → 195.6 (+0.2%) |
| Sum | 1,097.0 → 1,096.3 (-0.1%) | 5,122.3 → 4,997.9 (-2.4%) | 1,394.4 → 1,457.5 (+4.5%) | 4,960.9 → 4,897.9 (-1.3%) |

Serial profile CPU summed to 1,065.8 → 1,090.4 ms and worker allocation to 190.02 → 188.98 MiB. Bounded CPU was 2,037.4 → 2,109.5 ms and worker allocation 192.06 → 192.01 MiB. Each query retained the same tracked peak state and spill totals. The highest tracked peaks were 58.46 MiB serial and 8.45 MiB bounded. Bounded profiles wrote 22,162,480 bytes per suite and peaked at 4.93 MiB live spill. Serial wrote none. Sampled process-tree RSS peaked at 632.0 MiB serial and 631.9 MiB bounded.

### Regression checks

For the serial rerun we used 24 warm calls and three profiles per leg. Q1 still cost 2.09 ms more. Q7's cold time fell from 253.9 to 239.2 ms and its warm change was smaller than the control.

| Serial | Control | Forward | Reverse | Both warm | Change | CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | +0.3% | +4.6% | +1.5% | 67.96 → 70.05 | +3.1% | 70.92 → 73.30 |
| Q7 | +3.5% | +3.0% | -0.6% | 45.01 → 45.57 | +1.3% | 47.36 → 48.26 |
| Q14 | -2.2% | +2.9% | -0.4% | 33.55 → 33.97 | +1.3% | 35.27 → 34.65 |

Bounded reruns used 12 warm calls and three profiles per leg.

| Bounded | Control | Forward | Reverse | Both warm | Change | CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | -16.5% | +5.6% | +2.6% | 56.47 → 58.79 | +4.1% | 132.98 → 138.65 |
| Q4 | +7.5% | +7.4% | +9.5% | 23.73 → 25.74 | +8.5% | 51.73 → 53.39 |
| Q9 | +11.4% | -10.4% | -20.6% | 160.32 → 135.21 | -15.7% | 250.75 → 225.56 |
| Q10 | -32.2% | -24.7% | -14.5% | 114.73 → 91.63 | -20.1% | 186.15 → 184.17 |
| Q18 | -11.6% | +16.4% | -3.8% | 128.64 → 136.64 | +6.2% | 210.22 → 182.03 |

Q9 and Q10 reversed direction. Q18 split by order, and Q1 and Q4 stayed slower in both. The controls also varied substantially. Repeat Q1 serial and Q4 bounded on quiet cores with decoder, scan and GC measurements before attributing the losses to a change. Retain Q7 as a warm control. These data do not establish a release speedup.

## Verification

The full Release suite passed 4,349 .NET tests. The installed-wheel suite passed 2,783 Python tests including 495 benchmark tests. The install smoke check selected the native Iceberg catalog. Regression tests cover [sparse signed keys, nulls and duplicate output batches](../../tests/RePark.Tests/BatchJoinProbeTests.cs), [sliced decimal masks, negation and fractional boundaries](../../tests/RePark.Tests/NumericFilterKernelTests.cs) and [retained null prefixes and late disorder across spill pages](../../tests/RePark.Tests/ClusteredDistinctCountTests.cs).

An initial focused test run used the old argument count in the reflection helper. After passing the optional mask argument, all 155 focused tests passed. The first pair fixture expected a nullable count. We corrected the expected schema to non-null and checked it on every timed result. A reused diagnostic report name was refused before execution and retried with a unique name. Failed attempts are excluded from comparisons.

All 22 queries matched DuckDB in each mode and order. We checked identical input metadata and hashes across generated tables and matched ordered results, columns and output schemas across 163 result files including diagnostic runs. Checked profiles ended with zero current tracked counters. Worker sessions left no spill files. We used only generated test data and disposable catalogs under loopback isolation. No production tables were accessed.

The [resource supervisor](../../scripts/ci/watch_resources.py) sampled every 250 ms with reserves of 52 GiB available RAM and 25 GiB free per filesystem. Available RAM stayed above 99 GiB, free tmpfs above 58 GiB and free workspace disk above 70 GiB during successful runs. Maximum sampled RSS for any one process tree was 4.06 GiB. Builds, installs, tests, Parquet, spill and raw results used RAM-backed scratch. The host-wide swap-out counter increased by 9.48 MiB through the last measurement. Disk traffic from these jobs was not measured separately.

## Reproduction

Use the [Linux RAM-backed setup](ram-backed-analytical-checks.md#reproduce-safely-on-linux) with the reserves above. Install each Linux x64 Release wheel into a separate environment and assign each label to its absolute Python path. AA is another installation of A. We used `scripts/build_wheel.py --no-isolation` with the pinned .NET SDK 11.0.100, a locked restore, Python 3.12.3, PyArrow 26.0.1 and RePark .NET 0.100.0. B through G are independent experimental builds on A. H and A reproduced the previous wheel hashes.

| Label | Revision or change | Wheel SHA-256 |
| --- | --- | --- |
| H | `fdf99f8` | `1323b53dd03f7b1cae874461d965ae7922713b7909181a338fbecf4add667762` |
| A | `96ab713` | `5282e4afc090c8afd3da7d927460abbfd2037c3485969c3c15daf2d8e3856f8c` |
| B | Published gathers | `2e98040c7acacff9e585dd7574939437ee13a1e98c346c3dd040212b55e02cab` |
| C | Append only, rejected | `5dd91008a7d8e817347adb9780e5b9ebbea2dfff091e62d235f300ccd750bf8b` |
| D | Narrow spill reducer, rejected | `9764a7c26b49e28e033b0032646a6daed5b9013f57b7b53fdc2ebfe40c0bdf65` |
| E | Typed bitset probe | `060c6beb6fa7bb29275c39953138e641eed7dfe3b91abfd9dca90c5f74f8c2fa` |
| F | Decimal mask | `adda2794f46848982c0b18f75e71ce23d9450ebbe8b6536ff58e97ac0791c9f3` |
| G | Null-free pair input | `b2fd46d5dfdf96752f7e95a16e6fd6cd4265c832e92dd4109a1363d23f29827e` |
| Z | `0ae5abe`, B + E + F + G | `145a4466723ae58738b0fd489455da9a0e2b09dc24f1c5cc923c8e8c28afbb6c` |

Define [measure](short-scans-and-order-lookups.md#reproduction) and `bounded` from the linked example. Use available physical cores in place of the example sets. The commands show the forward matrices. Repeat each comparison with a fresh name and the interpreters swapped. Reverse the explicit query list only for `focus` and `sfocus`. For `repeat`, `sfocus` and `follow` first run an unchanged-wheel control with AA in place of Z. Serial ran reverse first.

```bash
cpus=(12 13 14 15)
measure focus "$A" "$Z" .1 1 24 4 "${bounded[@]}" --schema-timings --queries 5,6,7
measure full "$A" "$Z" .1 1 2 1 "${bounded[@]}" --schema-timings
measure follow "$A" "$Z" .1 1 12 3 "${bounded[@]}" --schema-timings --queries 1,4,9,10,18
cpus=(20 21 22 23)
measure repeat "$A" "$Z" .1 1 36 4 "${bounded[@]}" --schema-timings --queries 7,5,6
cpus=(8 9 10 11)
measure windows "$A" "$Z" .1 1 48 4 "${bounded[@]}" --schema-timings --queries 21
cpus=(18)
measure serial "$A" "$Z" .1 1 2 1 --mode serial --schema-timings
measure sfocus "$A" "$Z" .1 1 24 3 --mode serial --schema-timings --queries 1,7,14
```

The initial bounded matrices used the same options. H versus A used Q5,6 with 18 warm calls and four profiles. A versus AA used Q5,6,7 with 12 and two, forward only. A versus B used Q7,5 with 36 and four. A versus E used Q5,7 with 24 and four. Reverse these explicit lists in the opposite order. On cores 8–11, A versus F used Q6 with 32 and six, A versus D used Q21 with 42 and five, and A versus G used Q21 with 24 and four.

For worker checks, set `cores` to the CPU list and use a new name on each invocation. Run Q7 with four samples per mode in A Z Z A Z A A Z order. The Q7 historical and trial controls used three samples per mode in A H H A and A B C C B A order. Run Q21 with 96 warm actions and one sample per mode in A Z Z A order on cores 8–11 and H Z Z H Z H H Z order on cores 4–7.

```bash
limits=(--batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768
        --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4)
actions() {
    run_checked "$1" taskset -c "$cores" "$2" -m tools.benchmarks.tpch_cold_actions \
        --query "$3" --scale-factor .1 --runs "$4" --warm-repeats "$5" "${limits[@]}" \
        --worker-totals --worker-residency --worker-runtime-deltas --output "$scratch/$1.json"
}
cores=12-15
actions first-a1 "$A" 7 4 2
cores=8-11
actions life-a1 "$A" 21 1 96
run_checked profiles-a1 taskset -c "$cores" "$A" -m tools.benchmarks.tpch \
    --queries 21 --scale-factor .1 --runs 1 --warm-repeats 1 --profile-repeats 96 \
    "${limits[@]}" --output "$scratch/profiles-a1.json"
```

Repeat the profile command in A Z Z A order. For the separate Q7 JIT diagnosis use one profile, `--queries 7` and insert `env DOTNET_JitDisasmSummary=1 DOTNET_JitStdOutFile="$scratch/jit-a.txt"` before the interpreter. Use separate logs for H, A, B, C and Z. Exclude traced runs from timings.
