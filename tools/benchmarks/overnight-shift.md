# Overnight comparison across all 22 queries

Across 22 queries at SF 0.1, the bounded warm sum fell 3.4% and the serial sum rose 0.5%. First-action sums rose 1.5% and 2.6% respectively. Bounded profiles showed 4.9% lower worker allocation and 1.61 MiB less spill written. Keep the resource reductions. The measurements on this shared host do not establish a general latency improvement.

The comparison covers the changes from the [opening baseline](overnight-reader-widths.md) through the [combined Q3 and Q21 engine](date-groups-and-count-joins.md). Use the [checkpoint index](../../docs/overnight-performance-plan.md#evidence-by-checkpoint) for individual changes. The [worker comparisons](overnight-workers.md) separate launch, warm-up and sustained CPU on Q3, Q8, Q9 and Q21.

Use installed Release wheels on the [same shared host](overnight-reader-widths.md#inputs-and-method) with generated local Parquet data. A and AA are two installations of the starting wheel. B is the final engine. Match the installed CLI bytes to each wheel. Hold the benchmark harness fixed with one DuckDB reference thread and the default .NET tiering settings.

| Artifact | Revision or rows | SHA-256 |
| --- | --- | --- |
| A and AA | `cac82cf` | `9f1852c74a7177b2c44300b3872b598df1ca287312529682b8b3230692b8db9a` |
| B | `fc233f2` | `e73d0cd914d8ef037e781bc71da1d45799c60a6e4092f72e9e3c0551f763a2a1` |
| SF 0.1 customer | 15,000 rows | `df709df64b5db563e49408b581dd4235f53fca5be0599b0fd4e4cc459e7d40c1` |
| SF 0.1 lineitem | 600,572 rows | `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447` |
| SF 0.1 nation | 25 rows | `76f07d16e165d67d54a12d466bc04c6ba5e6fea484a5fa7ebfe2071e7b2b866a` |
| SF 0.1 orders | 150,000 rows | `cdef0144eddec6d6346298d993636700ae4f9c09db50b8ca8f8f945d92d9db3b` |
| SF 0.1 part | 20,000 rows | `c897b441a5bb73041cb1ac6618ea67f12c523891a8d6d989cc7b0bda1a01faae` |
| SF 0.1 partsupp | 80,000 rows | `7c818e4d70e200c5597d764610fe519760ac4c6c4d32844561ea6c018db5695b` |
| SF 0.1 region | 5 rows | `c0a50f0cce76e1ab00c7535adff70ce3909344b0c25a9c8fda06245eed0cb1df` |
| SF 0.1 supplier | 1,000 rows | `d2b497272114e56e9d65848514d635e9687ac65fcf8f3c5a68f48ab1709afbe6` |

## All 22 queries

Use SF 0.1, 8,192-row batches and the same generated files in both modes. Serial runs on one lane and reader with 256 MiB of tracked memory, one million state rows and no spill. Bounded uses four lanes and readers with 64 MiB of tracked memory, 32,768 state rows and 1 GiB spill. The two modes ran concurrently on separate physical cores. The shared host can affect the timing of either mode.

For each mode run A B B A and B A A B with three warm actions and a separate profile per session. Warm times average the four session medians on each side. Cold times average the four first actions per query. CPU, allocation, pauses, generation 2 collections and bytes written are medians across profiles. Sums add per-query measurements. They do not estimate the duration of a single process executing a job. Memory, queue and spill peaks are maxima across profiles. Tree is the sampled process-tree peak across both orders of the entire command, shared by both sides. Sizes are MiB.

| Mode | Sum | A | B | Change |
| --- | --- | --- | --- | --- |
| serial | Warm ms | 995.74 | 1000.50 | +0.5% |
| serial | Cold ms | 4984.40 | 5112.26 | +2.6% |
| serial | CPU ms | 924.52 | 920.35 | -0.5% |
| serial | Worker MiB | 188.90 | 186.18 | -1.4% |
| bounded | Warm ms | 1413.09 | 1365.06 | -3.4% |
| bounded | Cold ms | 5892.42 | 5980.84 | +1.5% |
| bounded | CPU ms | 2270.11 | 2217.11 | -2.3% |
| bounded | Worker MiB | 161.52 | 153.54 | -4.9% |

| Run | Side | RSS | Tracked | Queue | Peak spill | Written | Pause ms | Gen2 | Tree |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| finalserial | A | 142.78 | 58.46 | 0.00 | 0.00 | 0.00 | 62.54 | 92.00 | 633 |
| finalserial | B | 135.17 | 58.46 | 0.00 | 0.00 | 0.00 | 61.01 | 94.50 | 633 |
| finalbounded | A | 153.39 | 8.45 | 3.25 | 4.93 | 21.13 | 158.09 | 110.50 | 628 |
| finalbounded | B | 154.50 | 8.45 | 3.25 | 4.93 | 19.52 | 143.84 | 101.50 | 628 |

No serial query lost warm time in both orders in this short sweep. Serial Q3 changed by −6.5% and +29.7%. In bounded runs Q10 was the only two-order warm loss. It rose from 90.8 to 108.9 ms, with increases of 8.0% and 36.6%. Its first actions averaged 313.8 / 396.2 ms. Bounded Q8 and Q9 were also slower on average, but each split by order. Q3 and Q21 were faster in both orders. The longer checks below compare these observations against same-wheel variation.

Peak tracked memory and peak live spill for the whole suite were unchanged. Peak worker RSS rose by 1.11 MiB in bounded mode. Q8 added 212 KiB of tracked memory, while Q21 used about 390 KiB less. Q14 used 36 KiB less in both modes.

### Resource use on the four target queries

The two suites, controls and repeats on the first two core sets covered 11,136 timed query actions and 2,144 separate profiles. After every profile tracked memory, spill, queued batches, queued bytes, sliced parent bytes and reader pool bytes returned to zero.

Across the bounded measurements, peak tracked bytes, spill counters and row counts were stable for each build. Worker allocation, pause time and generation 2 collections use medians across the 16 profiles per side in the second comparison on cores 20–23. Each cell compares A / B.

| Q | Worker MiB | Pause ms | Gen2 | Tracked B | Spill runs | Peak spill B | Written B |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | 5.43 / 3.90 | 7.13 / 6.01 | 3.50 / 4.00 | 3,376,916 / 3,376,916 | 0 / 0 | 0 / 0 | 0 / 0 |
| 8 | 6.58 / 4.39 | 7.40 / 4.85 | 4.00 / 2.00 | 3,506,066 / 3,723,154 | 0 / 0 | 0 / 0 | 0 / 0 |
| 9 | 15.47 / 12.58 | 19.38 / 16.01 | 9.00 / 8.50 | 3,618,816 / 3,618,816 | 16 / 16 | 5,171,232 / 5,171,232 | 5,171,232 / 5,171,232 |
| 21 | 18.68 / 17.02 | 17.38 / 5.44 | 9.50 / 2.00 | 3,221,176 / 2,821,848 | 52 / 20 | 3,721,504 / 2,366,232 | 10,029,544 / 8,338,304 |

Q3 stayed resident. For Q8 the first lineitem scan returned 600,572 / 4,485 rows. B checked 600,572 part keys. Its four payload columns skipped 1,042,000 values and decoded 1,360,288, including gaps within selected ranges. Only 17,940 went into output arrays. The scan counters measure logical values. Physical file reads can cover larger ranges.

Q21 compact replay fell to zero for the two grouped builds. The replay counters recorded 162,314 / 0 build keys and 8,833 / 0 probe rows. Other stages still spill. Q9 retained its spill volume.

### Selecting repeats

Keep Q3, Q4, Q6, Q8, Q9, Q10, Q14 and Q21. Add every query slower in both orders or with changed tracked peaks, spill, membership filter counts, compact replay work, late predicate rows or aggregate overflow. Compare the two installations of the starting wheel first, then repeat the comparison with 16 warm actions for serial and 12 for bounded, each followed by three profiles. Reverse the query list as well as the build order for the second half. Compare percentage changes separately in each order. Require both to exceed same-wheel movement in the same direction before attributing a timing change to the engine.

With no competing benchmark job, repeat Q3, Q4, Q6, Q7, Q8, Q9, Q10 and Q21. Include any other warm loss exceeding both controls. Use 24 warm calls per serial session or 20 per bounded session, with four separate profiles. Run one mode at a time.

Include Q10 regardless of the first longer comparison because it lost warm time in both orders of the bounded sweep and showed [higher CPU in the earlier repeat](date-groups-and-count-joins.md#selecting-repeats).

In the first longer comparison serial Q4 moved from 24.18 to 24.50 ms. Its losses of 1.20% and 1.42% just exceeded control movements of 1.17% and −0.66%. Serial Q9 lost less than 1% in each order within controls. Bounded Q4 also slowed in both orders, inside controls. Q10 reversed its short-sweep result, falling from 140.4 to 102.2 ms warm.

Bounded Q3, Q9 and Q21 improved beyond both controls in this first comparison. Q8 improved in both orders, but the same-wheel movement was larger. Treat this result separately from [time across an entire worker session](overnight-workers.md#total-warm-time-per-worker).

On the second core set, serial Q4 and Q9 split by order. Q6 lost less than 0.1 ms within controls. Q10 rose from 55.58 to 56.15 ms, with losses of 0.71% and 1.34% against control movements of −0.69% and −0.61%. The forward difference clears the control by only 0.02 percentage points. Serial Q8 improved beyond both controls on both core sets. Serial Q3 used 16.46 / 15.15 MiB with mixed warm results. The Q6 and Q7 repeat also showed large first-action increases, 85.2 and 77.0 ms respectively.

On cores 20–23, bounded Q6 lost warm time beyond both controls, rising from 22.38 to 23.46 ms. It improved beyond both controls on the first set. Q8 split by order on the second set. Q9 improved in both orders, but the forward difference fell inside control movement. Bounded Q3 and Q21 cleared both controls on both sets. Q3 fell from 30.80 to 28.45 ms and Q21 from 115.53 to 84.11 ms in the repeat. These results compare against the opening wheel. They do not close the [older Q3 comparison](narrowing-filtered-builds.md#resident-regression) against a different baseline.

### Q10 in bounded execution

Q10 went from a two-order warm loss in the short sweep to two-order improvements beyond controls in both longer comparisons. The CPU evidence is weaker. In the repeat the forward CPU reduction was 2.4%, well inside the 22.4% control shift. Revisit Q10 with the other jobs idle on a dedicated host before attributing a change to a particular operator.

All bounded Q10 profiles tested 168,978 rows in join filters and rejected 136,862. The join produced 11,439 rows for 3,767 groups, with 8,860,589 peak tracked bytes. No profile spilled. The table shows profile medians in milliseconds. CPU covers the worker, while join and aggregate self time cover elapsed work on the driving thread. Decoder time sums across readers. Timers can overlap. The control rows compare A and AA. CPU changes use the medians in each order.

| Q10 study | CPU | CPU F / R | Join | Aggregate | Decode | Wait | JIT | GC pause |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Sweep | 164.76 / 213.89 | +4.6% / +46.9% | 42.25 / 62.41 | 25.90 / 31.12 | 77.11 / 91.31 | 5.90 / 6.47 | 0.29 / 0.33 | 14.80 / 16.77 |
| Control | 197.13 / 198.73 | -4.9% / +14.6% | 66.90 / 60.04 | 36.63 / 39.16 | 89.05 / 85.95 | 6.30 / 5.24 | 0.00 / 0.00 | 16.62 / 17.61 |
| Longer | 200.48 / 199.73 | -13.7% / +7.5% | 70.72 / 70.46 | 37.81 / 41.78 | 84.52 / 85.81 | 4.48 / 4.96 | 0.15 / 0.00 | 17.31 / 17.01 |
| Control 2 | 210.38 / 178.15 | -22.4% / +3.6% | 71.26 / 47.35 | 38.93 / 37.18 | 84.62 / 82.08 | 5.37 / 5.30 | 0.30 / 0.00 | 17.79 / 16.37 |
| Repeat | 204.80 / 191.17 | -2.4% / -11.8% | 68.47 / 53.47 | 41.07 / 38.86 | 83.24 / 82.79 | 4.88 / 4.04 | 0.00 / 0.00 | 17.46 / 16.87 |

### First actions to recheck

Include every first action that rose in both orders in the longer comparisons and repeats. The two orders each have only two first actions per side. A separate worker times launch plus parse. Schema and pull are cumulative from SQL submission on the measured worker. Compare milliseconds, excluding session setup and view registration.

| Mode | Study | Q | Control F / R | Change F / R | Beyond both | Launch and parse | Schema | Pull | Elapsed |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| serial | Longer | 14 | +11.9% / -3.7% | +14.1% / +6.9% | Yes | 43.2 / 43.2 | 120.0 / 129.3 | 215.9 / 238.3 | 216.7 / 238.9 |
| serial | Repeat | 6 | -22.6% / +6.1% | +104.4% / +3.1% | No | 43.3 / 42.8 | 117.9 / 113.0 | 160.3 / 245.4 | 161.2 / 246.3 |
| serial | Repeat | 7 | +27.8% / -3.7% | +41.7% / +24.7% | Yes | 43.0 / 42.8 | 126.2 / 156.1 | 233.3 / 310.5 | 234.0 / 311.0 |
| bounded | Repeat | 3 | -2.9% / -6.5% | +2.3% / +17.4% | No | 40.9 / 40.2 | 92.2 / 89.8 | 278.9 / 304.5 | 280.0 / 305.7 |
| bounded | Repeat | 7 | -22.6% / +17.6% | +22.2% / +41.1% | No | 40.2 / 41.0 | 116.7 / 118.4 | 267.3 / 350.9 | 268.4 / 351.7 |

### Serial startup on a third core

Repeat Q7 and Q14 with Q6, Q3 and Q10 on a third core. Use 16 new sessions per query and side in each comparison. Each leg takes the median of four first actions and their median absolute deviation. Average these statistics across four legs. Warm uses one subsequent action per session. Profile once after the timed actions of the fourth session in each leg. Across the comparison and control this adds 320 first actions, 320 warm actions and 80 profiles.

| Serial | First control F / R | First change F / R | First | MAD | Schema | Pull | Warm |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | -10.08% / +1.01% | +33.68% / +5.48% | 214.65 / 255.84 | 13.90 / 34.45 | 83.91 / 86.78 | 214.21 / 255.30 | 57.78 / 44.72 |
| 6 | +3.19% / +3.08% | +6.67% / -9.14% | 157.39 / 155.05 | 13.04 / 10.23 | 104.38 / 105.73 | 156.59 / 154.25 | 28.42 / 28.82 |
| 7 | +9.05% / -6.15% | -6.55% / +0.39% | 231.05 / 223.89 | 10.69 / 15.43 | 111.07 / 104.06 | 230.42 / 223.42 | 47.09 / 45.02 |
| 10 | -14.21% / -5.43% | +14.76% / +3.57% | 287.84 / 313.77 | 25.29 / 17.21 | 84.36 / 89.89 | 287.31 / 313.14 | 103.67 / 77.38 |
| 14 | -11.68% / +4.90% | -6.80% / +11.00% | 200.12 / 202.78 | 19.28 / 22.27 | 109.31 / 108.95 | 199.17 / 202.36 | 47.68 / 37.15 |

The sampled process-tree peak for these checks was 637 MiB.

Q7 and Q14 split by order on this core. Q6 also split. Q10 first actions rose in both orders, within the reverse control. **Q3 first actions rose from 214.65 to 255.84 ms**, beyond both controls. The time to schema increased by only 2.87 ms, and almost the entire delay was present at the first pull. The other serial comparisons showed lower average Q3 first-action time on B. Isolate the interval from schema to first pull before calling the startup issue resolved.

### Serial

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 64.14 / 64.70 | 0.56 / 1.28 | -1.6% | +3.5% | 214.51 / 230.31 | 63.73 / 64.27 | 0.46 / 0.46 |
| 2 | 20.10 / 19.24 | 2.27 / 1.07 | +1.2% | -9.6% | 231.13 / 188.65 | 17.43 / 16.72 | 6.09 / 6.09 |
| 3 | 44.30 / 49.65 | 4.13 / 9.86 | -6.5% | +29.7% | 250.98 / 239.97 | 38.77 / 39.04 | 16.46 / 15.15 |
| 4 | 26.51 / 25.75 | 0.72 / 0.75 | -1.7% | -4.0% | 217.47 / 188.12 | 26.35 / 26.60 | 7.35 / 7.35 |
| 5 | 41.67 / 41.06 | 4.66 / 2.29 | -4.0% | +1.2% | 216.71 / 234.77 | 38.03 / 37.92 | 3.86 / 3.58 |
| 6 | 27.35 / 28.29 | 1.25 / 2.49 | -1.8% | +8.9% | 156.46 / 221.10 | 26.97 / 25.99 | 0.24 / 0.24 |
| 7 | 45.65 / 45.03 | 1.79 / 0.39 | +0.2% | -3.0% | 278.84 / 248.60 | 44.22 / 44.72 | 12.71 / 12.71 |
| 8 | 56.97 / 55.72 | 1.55 / 2.01 | +3.0% | -7.1% | 252.50 / 293.84 | 54.29 / 53.99 | 6.09 / 5.39 |
| 9 | 69.37 / 70.01 | 3.56 / 2.28 | +11.4% | -9.1% | 255.23 / 287.48 | 68.62 / 67.72 | 7.62 / 7.62 |
| 10 | 79.51 / 72.23 | 15.73 / 7.00 | -4.5% | -14.7% | 297.07 / 318.37 | 57.33 / 58.92 | 12.89 / 12.89 |
| 11 | 30.81 / 29.88 | 3.44 / 2.36 | -3.7% | -2.3% | 184.12 / 233.47 | 25.73 / 21.04 | 3.70 / 3.70 |
| 12 | 45.70 / 46.05 | 1.38 / 2.25 | +3.0% | -1.4% | 215.88 / 240.45 | 44.82 / 45.84 | 1.84 / 1.84 |
| 13 | 48.70 / 58.61 | 6.13 / 9.15 | +44.8% | -4.6% | 197.89 / 168.62 | 42.83 / 44.14 | 8.75 / 8.75 |
| 14 | 37.85 / 36.91 | 5.36 / 4.29 | -7.2% | +2.4% | 234.97 / 190.58 | 33.65 / 33.80 | 2.10 / 1.67 |
| 15 | 27.99 / 24.03 | 3.89 / 1.32 | -7.4% | -20.2% | 183.52 / 185.77 | 26.16 / 24.04 | 2.80 / 2.80 |
| 16 | 14.79 / 16.07 | 2.17 / 1.37 | -2.1% | +20.6% | 173.25 / 172.52 | 12.05 / 14.14 | 2.89 / 2.89 |
| 17 | 58.48 / 58.56 | 3.92 / 4.25 | -5.0% | +5.7% | 243.54 / 246.42 | 57.55 / 57.07 | 18.78 / 18.77 |
| 18 | 49.58 / 46.59 | 4.74 / 3.38 | +1.7% | -13.4% | 273.09 / 233.81 | 46.57 / 41.98 | 22.95 / 22.95 |
| 19 | 68.20 / 73.21 | 5.84 / 8.94 | +22.5% | -6.7% | 206.32 / 214.15 | 63.66 / 63.73 | 2.53 / 2.53 |
| 20 | 42.91 / 42.57 | 2.12 / 2.43 | +1.5% | -3.0% | 235.12 / 229.84 | 41.42 / 42.77 | 12.18 / 12.18 |
| 21 | 63.46 / 64.85 | 2.81 / 1.55 | -1.0% | +5.4% | 266.75 / 288.09 | 61.27 / 63.00 | 29.83 / 29.83 |
| 22 | 31.70 / 31.49 | 0.46 / 0.57 | +0.3% | -1.6% | 199.03 / 257.33 | 33.06 / 32.91 | 6.80 / 6.80 |

With longer sessions and same-wheel controls

| Q | Control F / R | Change F / R | Warm | MAD | Cold | CPU | Worker MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | +0.4% / -1.0% | -2.7% / +1.1% | 36.89 / 36.57 | 0.84 / 0.81 | 230.94 / 225.58 | 39.41 / 39.03 | 16.46 / 15.15 |
| 4 | +1.2% / -0.7% | +1.2% / +1.4% | 24.18 / 24.50 | 0.28 / 0.42 | 221.68 / 215.13 | 26.40 / 26.42 | 7.35 / 7.35 |
| 6 | -0.8% / +0.6% | +0.5% / -0.2% | 24.10 / 24.14 | 0.24 / 0.33 | 158.51 / 171.47 | 26.46 / 26.60 | 0.24 / 0.24 |
| 8 | -0.3% / -0.4% | -2.3% / -1.1% | 52.91 / 52.01 | 0.85 / 0.70 | 227.46 / 228.89 | 54.12 / 53.79 | 6.08 / 5.38 |
| 9 | -1.5% / +1.7% | +1.0% / +0.4% | 63.90 / 64.34 | 0.59 / 0.87 | 323.30 / 283.39 | 64.94 / 65.41 | 7.61 / 7.61 |
| 10 | -0.6% / +1.2% | -1.3% / +0.7% | 56.53 / 56.36 | 1.15 / 1.11 | 307.53 / 307.48 | 58.53 / 59.81 | 12.89 / 12.89 |
| 14 | +0.4% / -0.3% | -0.2% / +1.0% | 31.88 / 32.01 | 0.61 / 0.95 | 216.72 / 238.85 | 33.41 / 33.40 | 2.10 / 1.67 |
| 21 | +1.3% / +3.3% | -1.4% / +1.6% | 61.78 / 61.84 | 2.11 / 1.86 | 324.64 / 273.83 | 62.21 / 63.13 | 29.83 / 29.83 |

On the second core set with the other mode idle

| Q | Control F / R | Change F / R | Warm | MAD | Cold | CPU | Worker MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | -0.1% / -0.3% | -1.4% / +0.1% | 36.35 / 36.12 | 0.59 / 0.67 | 278.40 / 210.48 | 38.34 / 38.76 | 16.46 / 15.15 |
| 4 | +1.2% / +0.0% | -0.6% / +0.5% | 24.05 / 24.03 | 0.26 / 0.27 | 260.75 / 181.38 | 26.10 / 26.25 | 7.35 / 7.35 |
| 6 | +0.4% / +0.2% | +0.3% / +0.1% | 23.87 / 23.92 | 0.24 / 0.30 | 161.19 / 246.34 | 25.93 / 26.05 | 0.24 / 0.24 |
| 7 | +0.9% / +0.3% | +0.4% / -0.0% | 41.88 / 41.95 | 0.31 / 0.39 | 234.01 / 311.01 | 43.41 / 43.74 | 12.71 / 12.71 |
| 8 | +0.5% / -0.1% | -1.3% / -0.4% | 52.03 / 51.58 | 0.47 / 0.52 | 342.25 / 306.95 | 53.60 / 54.27 | 6.08 / 5.39 |
| 9 | +0.1% / -0.6% | -1.5% / +0.5% | 64.26 / 63.95 | 0.92 / 0.55 | 346.08 / 267.15 | 64.00 / 64.69 | 7.62 / 7.61 |
| 10 | -0.7% / -0.6% | +0.7% / +1.3% | 55.58 / 56.15 | 0.70 / 0.98 | 339.18 / 328.21 | 57.56 / 58.12 | 12.89 / 12.89 |
| 21 | -1.8% / +1.6% | -0.9% / +3.4% | 60.62 / 61.36 | 1.44 / 1.89 | 331.78 / 277.75 | 60.95 / 63.07 | 29.82 / 29.83 |

### Bounded

| Q | Warm | MAD | Forward | Reverse | Cold | CPU | Worker alloc MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 57.50 / 54.62 | 8.26 / 6.89 | -13.1% | +1.5% | 215.17 / 215.96 | 126.03 / 100.81 | 0.54 / 0.54 |
| 2 | 77.85 / 73.39 | 19.73 / 14.14 | -22.2% | +16.0% | 264.27 / 292.62 | 84.68 / 108.75 | 15.31 / 15.31 |
| 3 | 33.34 / 30.67 | 3.33 / 2.82 | -8.8% | -7.2% | 275.19 / 289.38 | 58.09 / 55.21 | 5.55 / 4.01 |
| 4 | 25.56 / 25.02 | 2.29 / 1.92 | +13.7% | -14.7% | 241.83 / 214.82 | 143.19 / 54.20 | 1.06 / 1.09 |
| 5 | 61.30 / 51.63 | 9.40 / 12.28 | -13.0% | -17.5% | 232.88 / 249.91 | 103.95 / 80.39 | 6.83 / 6.44 |
| 6 | 28.42 / 26.46 | 2.66 / 4.16 | -0.3% | -13.2% | 192.02 / 212.50 | 45.97 / 42.47 | 0.33 / 0.29 |
| 7 | 40.09 / 42.40 | 1.72 / 4.06 | +22.4% | -9.1% | 298.81 / 297.96 | 71.52 / 71.96 | 4.90 / 4.91 |
| 8 | 47.35 / 57.59 | 5.93 / 14.41 | +50.6% | -7.8% | 316.45 / 295.45 | 77.63 / 69.69 | 6.59 / 4.51 |
| 9 | 126.68 / 143.96 | 10.52 / 28.87 | -2.8% | +34.3% | 362.48 / 361.04 | 179.28 / 180.29 | 15.47 / 12.78 |
| 10 | 90.83 / 108.89 | 9.07 / 22.68 | +8.0% | +36.6% | 313.84 / 396.25 | 164.76 / 213.89 | 11.22 / 11.50 |
| 11 | 38.23 / 53.14 | 1.42 / 7.60 | -0.4% | +87.1% | 234.66 / 245.51 | 40.43 / 50.96 | 4.19 / 4.22 |
| 12 | 58.12 / 49.33 | 11.92 / 5.95 | -21.6% | -6.1% | 258.34 / 281.86 | 109.62 / 89.66 | 1.31 / 1.41 |
| 13 | 75.31 / 72.34 | 7.69 / 6.90 | -18.7% | +10.9% | 231.28 / 231.17 | 111.26 / 106.81 | 26.28 / 26.28 |
| 14 | 56.70 / 46.70 | 15.22 / 9.48 | +13.8% | -39.9% | 220.20 / 209.35 | 45.40 / 65.85 | 3.98 / 3.55 |
| 15 | 29.72 / 28.30 | 6.49 / 6.95 | -22.6% | +13.8% | 200.18 / 239.35 | 46.75 / 41.12 | 3.31 / 3.35 |
| 16 | 60.80 / 65.92 | 5.37 / 8.61 | -2.4% | +22.1% | 248.73 / 226.58 | 74.31 / 89.83 | 8.15 / 8.30 |
| 17 | 58.00 / 57.18 | 2.85 / 9.61 | +14.0% | -16.9% | 272.03 / 269.63 | 91.38 / 109.60 | 2.39 / 2.39 |
| 18 | 169.05 / 130.89 | 6.89 / 15.83 | -28.7% | -17.3% | 318.22 / 336.73 | 256.16 / 245.32 | 6.38 / 6.55 |
| 19 | 59.44 / 60.60 | 3.99 / 7.74 | -11.7% | +18.6% | 278.77 / 281.97 | 103.38 / 147.44 | 2.59 / 2.59 |
| 20 | 50.62 / 48.31 | 5.59 / 3.37 | +19.0% | -24.3% | 315.30 / 241.53 | 103.58 / 102.46 | 9.44 / 9.44 |
| 21 | 120.53 / 93.20 | 3.40 / 6.75 | -24.7% | -20.4% | 355.72 / 318.88 | 191.18 / 138.79 | 18.67 / 17.02 |
| 22 | 47.64 / 44.52 | 10.03 / 2.90 | -5.7% | -7.3% | 246.04 / 272.41 | 41.55 / 51.61 | 7.02 / 7.05 |

With longer sessions and same-wheel controls

| Q | Control F / R | Change F / R | Warm | MAD | Cold | CPU | Worker MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | -2.9% / +1.6% | -16.2% / -19.2% | 33.28 / 27.40 | 3.46 / 2.25 | 403.19 / 257.02 | 62.63 / 51.90 | 5.43 / 3.90 |
| 4 | -12.9% / -9.0% | +11.8% / +2.5% | 23.14 / 24.78 | 2.75 / 2.44 | 245.83 / 222.34 | 48.73 / 53.03 | 1.06 / 1.06 |
| 6 | -4.3% / +0.6% | -7.3% / -5.7% | 24.34 / 22.75 | 2.79 / 1.80 | 205.55 / 177.67 | 39.75 / 39.82 | 0.28 / 0.28 |
| 8 | -17.3% / +21.6% | -15.1% / -5.3% | 43.34 / 38.81 | 3.58 / 1.82 | 338.52 / 343.48 | 74.65 / 73.10 | 6.58 / 4.39 |
| 9 | -15.1% / +11.7% | -24.3% / -17.4% | 136.09 / 107.91 | 12.00 / 13.37 | 394.62 / 384.44 | 212.45 / 195.11 | 15.47 / 12.59 |
| 10 | -12.7% / -8.0% | -29.4% / -25.0% | 140.36 / 102.19 | 21.15 / 9.34 | 416.29 / 375.13 | 200.48 / 199.73 | 11.22 / 11.23 |
| 14 | +10.8% / +0.2% | -13.5% / +0.2% | 45.35 / 42.34 | 5.26 / 3.02 | 228.61 / 238.43 | 69.86 / 45.01 | 3.99 / 3.56 |
| 21 | +6.9% / -16.6% | -22.0% / -27.9% | 111.52 / 83.73 | 7.89 / 4.29 | 392.91 / 333.29 | 191.87 / 151.86 | 18.68 / 17.02 |

On the second core set with the other mode idle

| Q | Control F / R | Change F / R | Warm | MAD | Cold | CPU | Worker MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | +1.6% / -9.4% | -5.0% / -10.1% | 30.80 / 28.45 | 1.79 / 2.11 | 280.05 / 305.70 | 67.11 / 57.79 | 5.43 / 3.90 |
| 4 | +2.3% / +7.9% | +6.2% / -1.7% | 23.10 / 23.59 | 2.97 / 2.73 | 225.53 / 229.49 | 44.00 / 47.57 | 1.06 / 1.06 |
| 6 | +0.6% / +4.6% | +3.1% / +6.6% | 22.38 / 23.46 | 1.80 / 2.63 | 197.34 / 209.92 | 38.50 / 40.16 | 0.28 / 0.28 |
| 7 | +4.3% / +7.2% | +15.7% / -1.2% | 39.43 / 42.31 | 3.19 / 3.00 | 268.42 / 351.67 | 85.13 / 85.00 | 4.90 / 4.90 |
| 8 | -2.7% / +4.4% | +3.7% / -4.4% | 40.64 / 40.51 | 4.32 / 3.91 | 312.44 / 322.45 | 77.70 / 72.11 | 6.58 / 4.39 |
| 9 | +14.3% / -0.9% | -11.7% / -27.6% | 136.70 / 109.75 | 10.43 / 17.12 | 386.37 / 360.21 | 259.94 / 194.36 | 15.47 / 12.58 |
| 10 | +1.3% / +2.8% | -6.6% / -17.6% | 133.20 / 116.83 | 12.09 / 11.64 | 372.35 / 324.99 | 204.80 / 191.17 | 11.22 / 11.23 |
| 21 | +4.8% / -8.5% | -27.9% / -26.5% | 115.53 / 84.11 | 11.03 / 4.57 | 363.97 / 325.92 | 193.80 / 151.47 | 18.68 / 17.02 |

## Verification and reproduction

The [combined engine](date-groups-and-count-joins.md#verification-and-reproduction) passed 4,488 Release .NET tests, 2,785 installed-wheel Python tests, the native Iceberg smoke check and 96 generated join cases. The opening and final CLI files matched the contents of their respective wheels. The final source and tests matched the qualified snapshot. Ruff, formatting and mypy passed on the same Python sources. Every complete comparison verified identical inputs, exact reference output and matching schemas.

All data was synthetic. Tests ran under loopback isolation with no production catalogs or service credentials. All 120 supervised commands in the final comparison passed their resource and isolation checks. Across the overnight work the lowest sampled headroom was 82.85 GiB of available RAM, 40.85 GiB free on tmpfs and 83.57 GiB free on the checkout volume. The host swap-out counter did not increase.

Four earlier DuckDB reference failures are excluded. See the [four-thread incidents](filtered-count-join.md#measurements) and [single-thread retries](membership-prefix-ownership.md#q21-measurements). On this Linux host the system crash handler wrote about 196 MiB of compressed dumps for three earlier crashes despite the shell core limit. Benchmark data and temporary files remained on tmpfs. For these runs use a single reference thread, guard against native crash files and keep the harness from `9c3b7ad` or later for both wheels. A single thread does not guarantee reference stability.

Follow the [RAM-backed procedure](overnight-reader-widths.md#reproduce) and [sweep function](early-spill-selection.md#verification-and-reproduction). Keep generated data, reports, builds, spill and temporary files in a private executable tmpfs. Reserve 60 GiB of available RAM and 32 GiB free per volume. Use the supervisor at 250 ms intervals and the offline wrapper. Replace CPU numbers with available physical cores. Set the reserves in `run_checked` to the values above. Use separate output paths in the same private scratch space. Run both modes together for the sweep and first checks, then run each repeat alone.

```bash
set -euo pipefail
(
    cpus=(14)
    sweep finalserial serial "$A" "$B" 3 1 all all --duckdb-threads 1
    sweep finalserialctrl serial "$A" "$AA" 16 3 3,4,6,8,9,10,14,21 21,14,10,9,8,6,4,3 --duckdb-threads 1
    sweep finalserialcheck serial "$A" "$B" 16 3 3,4,6,8,9,10,14,21 21,14,10,9,8,6,4,3 --duckdb-threads 1
) &
serial_pid=$!
(
    cpus=(28 29 30 31)
    sweep finalbounded bounded "$A" "$B" 3 1 all all --duckdb-threads 1
    sweep finalboundedctrl bounded "$A" "$AA" 12 3 3,4,6,8,9,10,14,21 21,14,10,9,8,6,4,3 --duckdb-threads 1
    sweep finalboundedcheck bounded "$A" "$B" 12 3 3,4,6,8,9,10,14,21 21,14,10,9,8,6,4,3 --duckdb-threads 1
) &
bounded_pid=$!
failed=0
wait "$serial_pid" || failed=1
wait "$bounded_pid" || failed=1
test "$failed" -eq 0

cpus=(20)
sweep finalserialsame serial "$A" "$AA" 24 4 3,4,6,7,8,9,10,21 21,10,9,8,7,6,4,3 --duckdb-threads 1
sweep finalserialrepeat serial "$A" "$B" 24 4 3,4,6,7,8,9,10,21 21,10,9,8,7,6,4,3 --duckdb-threads 1
cpus=(20 21 22 23)
sweep finalboundedsame bounded "$A" "$AA" 20 4 3,4,6,7,8,9,10,21 21,10,9,8,7,6,4,3 --duckdb-threads 1
sweep finalboundedrepeat bounded "$A" "$B" 20 4 3,4,6,7,8,9,10,21 21,10,9,8,7,6,4,3 --duckdb-threads 1
```

For the third-core startup check, use the same sweep function with `--runs 4` in place of `--runs 1`. Run each line separately after the other jobs have stopped.

```bash
cpus=(16)
sweep finalstartaa serial "$A" "$AA" 1 1 3,6,7,10,14 14,10,7,6,3 --duckdb-threads 1
sweep finalstarth14run serial "$A" "$B" 1 1 3,6,7,10,14 14,10,7,6,3 --duckdb-threads 1
```
