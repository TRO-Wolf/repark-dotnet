# Q21 worker lifetime, Q9 replay and serial Q13–Q15

December 31, 2026. These measurements follow the [clustered sorting and lookup study](clustered-sort-and-lookup-batches.md). The goal was to reduce repeated work in long sessions and isolate the reported serial regressions. We used generated inputs with no production access.

The clearest latency gain was in serial Q13, down 9.7–10.1% over two 12-call comparisons. Q21 allocated 2.81 MiB less per observed warm call. Q9 used less CPU for selection and output. The 22-query warm total fell slightly in serial execution and rose about 1% with four execution lanes and bounded spill. [See each query](#all-22-queries).

## What changed

- [Integer pair sorting](../../src/RePark/Operators/Distinct/IntegerPairBuffer.cs) can reuse one idle array at each of four exact capacities from 4,096 through 32,768, shared across concurrent queries in the process. That caps idle payload at 61,440 pairs, or 1.41 MiB with 24-byte pairs. The sorter charges the full capacity before acquisition and both arrays during growth. Each sort overwrites the active prefix. The arrays contain no references, and an incomplete sort can abandon its array for normal collection. No Arrow result borrows a pooled pair.
- [Indexed replay](../../src/RePark/Operators/Joins/IndexedJoinReplay.cs) checks uniqueness and requires one resolved block covering the full probe frame. [Join output](../../src/RePark/Operators/Joins/JoinProbe.cs) verifies every handle and computes the same row and capacity charges before reserving for the block. It only batches 32–256 rows with a non-null fixed-width build payload. Misses, multiple blocks, duplicates, insufficient headroom and nullable build payloads retain row selection. Contiguous, non-null fixed-width probe values can be copied in bulk. Each output owns its copies after cursor disposal. The [4,096-row packing limit](../../src/RePark/Operators/Joins/JoinProbePacking.cs) stays in place.
- [Resident hash joins](../../src/RePark/Operators/Joins/StatefulJoin.cs) now keep one index entry per key. A singleton retains its original sentinel. Once a duplicate arrives, the entry identifies the last build row and its link goes to the first. This removes the second dictionary while preserving build order across input pages and output boundaries. Hash and row charges remain conservative.

The [pair tests](../../tests/RePark.Tests/ClusteredPairSpillTests.cs) cover changing capacities, concurrent queries, and resident and spilled results. [Join tests](../../tests/RePark.Tests/BatchJoinProbeTests.cs) cross a sorted prefix, interleaved keys, nulls, missing keys and multiple outputs. [Spill tests](../../tests/RePark.Tests/ArrowJoinSpillTests.cs) compare complete blocks, a late miss, duplicate and null payloads against scalar replay after closing the cursors.

## Method

We installed separate Linux x64 Release wheels using SDK 11.0.100, locked packages, CPython 3.12, PyArrow 26.0.1 and DuckDB 2.0.0 with its matching TPC-H extension. The earlier baseline and branch head reproduced their previous wheel hashes. Temporary diagnostic builds included timers only for the stage measurements.

| Wheel | Source | SHA-256 |
| --- | --- | --- |
| A | [`1aa556d`](https://github.com/TRO-Wolf/repark-dotnet/commit/1aa556d) | `249a78a03d3911a825e789f61ab8ff6c7041929927ae2a3696894c855279414a` |
| B | [`92cc3f9`](https://github.com/TRO-Wolf/repark-dotnet/commit/92cc3f9) | `1323b53dd03f7b1cae874461d965ae7922713b7909181a338fbecf4add667762` |
| D | [`416382c`](https://github.com/TRO-Wolf/repark-dotnet/commit/416382c) | `08316c6b046c0f55cd8af3b3f3d4ed619dd53bcea096542501e6be44dd17e1f0` |
| E | A with timers | `7fbfac6e6753fd9c86eec90845a3f62a41112cf1817baf616c3b1e8d4209f497` |
| F | B with timers | `5a0d62c36dbd166cb2a529702f7fc5544ae92b42538e31fa31bc940cb12320cb` |


DuckDB generated Snappy Parquet in 32,768-row groups. Scale factors 0.1, 0.5 and 0.55 had 600,572, 2,999,671 and 3,299,774 line items. The order counts were 150,000, 750,000 and 825,000. We compared input hashes, columns, rows and Arrow output schemas between builds. The matrix checks timed results against DuckDB, then runs native profiles separately.

Every matrix uses four legs. The order labels F and R mean forward (A, B, B, A) and reverse (B, A, A, B). Historical comparisons use D → A. Arrows always point from the older build to the newer one. Warm latency averages two per-leg medians. Adjacent percentages compare legs 1 and 2, then 3 and 4, in the same older-to-newer direction. CPU, GC, JIT and operator costs average profiles. Times are milliseconds. Worker allocation covers the managed process, while exclusive operator allocation covers the driving thread. RSS in profiles is the worker high-water mark. State is peak tracked memory. The two measures have different scopes.

Serial used one CPU, one reader, 256 MiB and one million state rows without spill. Bounded used 64 MiB, 32,768 state rows and a 1 GiB spill limit, with either one CPU and one reader or four CPUs and four readers. Batch size was 8,192. The physical cores were shared with other workloads. Initial A versus A controls on a separate core showed how far the same wheel could drift. The two sides differed by 49.9% on serial Q13, 25.9% on Q14 and 20.2% on Q15. A timing change that depends on placement or order needs another check. The allocation and work counts help distinguish such effects.

## Q21 worker lifetime

Each leg used three separate workers. Fresh starts with the first query. Prestarted issues two parse requests first. Observed also primes the runtime counters and samples between actions. Every worker then ran 48 warm actions on the same plan. The last eight columns describe the observed session. CPU has 10 ms sampling granularity. CPU, JIT, GC and allocations use window means, and the other columns use window medians. RSS here samples resident memory after the action.

| Warm calls | Fresh | Prestarted | Observed | CPU | JIT | GC pause | Gen 2 | Allocated MiB | RSS MiB | First pull | Python |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Cold | 467.0 → 397.1 | 297.6 → 281.0 | 279.7 → 301.6 | 330.0 → 340.0 | 61.4 → 68.7 | 16.9 → 15.4 | 10.5 | 31.27 → 29.87 | 140.9 → 148.3 | 279.1 → 300.9 | 0.09 |
| 1–5 | 141.0 → 142.9 | 159.5 → 146.9 | 182.2 → 132.8 | 259.0 → 203.0 | 23.3 → 15.3 | 16.8 → 15.1 | 10.6 → 10.9 | 30.22 → 27.39 | 183.3 → 172.9 | 181.5 → 132.2 | 0.09 → 0.08 |
| 6–10 | 147.6 → 176.7 | 180.2 → 168.6 | 145.7 → 171.7 | 251.0 → 259.0 | 46.0 → 37.8 | 15.4 → 15.7 | 10.8 → 10.9 | 30.14 → 27.36 | 192.8 → 191.1 | 145.1 → 171.1 | 0.08 → 0.07 |
| 11–20 | 185.0 → 176.3 | 182.6 → 192.6 | 148.6 → 187.8 | 246.5 → 309.5 | 41.6 → 62.6 | 15.6 → 15.4 | 10.9 → 10.8 | 30.13 → 27.33 | 201.7 → 207.2 | 148.0 → 187.1 | 0.08 → 0.09 |
| 21–32 | 210.7 → 206.5 | 176.6 → 195.4 | 183.5 → 184.2 | 300.0 → 298.8 | 58.1 → 60.7 | 17.2 → 15.4 | 10.5 → 11.0 | 30.14 → 27.31 | 216.4 → 218.7 | 182.8 → 183.6 | 0.09 |
| 33–48 | 161.6 → 169.3 | 146.2 → 141.9 | 164.8 → 142.6 | 288.4 → 254.4 | 65.4 → 55.2 | 15.8 → 14.8 | 10.7 → 10.8 | 30.12 → 27.31 | 226.1 → 222.8 | 164.2 → 141.9 | 0.08 → 0.09 |
| 1–48 | 172.4 → 185.9 | 169.3 → 170.2 | 167.1 → 169.0 | 275.6 → 272.1 | 52.2 → 52.1 | 16.2 → 15.2 | 10.7 → 10.9 | 30.14 → 27.33 | 210.4 → 215.7 | 166.4 → 168.3 | 0.08 → 0.09 |

The matrix also ran fresh workers separately with schema timings. Each row below compares the average of the two per-worker medians for that window. The reverse 48-call run and forward 96-call run both profile after the final timed action.

| Matrix | Calls 1–10 | 11–20 | 21–32 | 33–48 | 49–72 | 73–96 | All warm |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 48 R | 165.5 → 146.4 | 156.1 → 174.0 | 158.6 → 189.2 | 161.9 → 152.4 | — | — | 160.3 → 165.2 |
| 96 F | 149.3 → 133.8 | 153.6 → 178.0 | 172.6 → 199.6 | 162.7 → 152.8 | 119.0 → 116.6 | 102.7 → 101.4 | 138.0 → 130.2 |

Allocation fell from 30.14 to 27.33 MiB per warm action on observed workers, a 9.3% saving. Both middle windows still showed substantial JIT activity. An initial baseline pilot had slowed from 130 ms for the first five fresh calls to 200 ms at calls 21–32. The four-leg run showed why stopping there would be misleading. Calls 33–48 recovered on both builds. Python conversion stayed below 0.1 ms in the warm window medians.

At 48 warm calls, latency rose 3.1% in reverse order. At 96 it fell 5.7% in forward order, with both adjacent comparisons improving. Both matrices showed a slowdown at calls 11–32 and lower latency at 33–48. The final 24-call window was nearly even at 102.7 → 101.4 ms. After 96 calls, profiles put the join chain at 35.2 → 33.2 ms and filtered distinct count at 50.6 → 44.4 ms. Worker peak RSS rose by 12 MiB in that comparison, despite lower allocation. JIT time per profile had fallen below 1 ms. Keep the allocation saving and investigate the middle window before claiming a general latency improvement.

A baseline thread-clock diagnostic tracked four clustered runs and 917,427 replayed rows per Q21 action. After the cold call and first repeat, opening and reading took 4.2 ms and reduction took 10.9 ms on average over the next 21 actions. This separates replay from the rest of filtered distinct counting. Worker CPU includes all threads. JIT time can overlap query work, so subtracting it from wall time would give a misleading result.

## Q9 probe and output

At SF 0.5 the date lookup used 24 partitions for 750,000 build rows and 160,635 probe rows. At SF 0.55 it used 32 partitions for 825,000 build rows and 176,081 probe rows. The earlier [larger probe batch trial](clustered-sort-and-lookup-batches.md#driving-thread-cpu) changed the number of frames. This change works within the original frames.

The SF 0.5 warm latency change went from +8.6% to −0.5% when repeated in reverse order. The SF 0.55 comparison was 26.8% faster. Treat elapsed time as unresolved across scales. The three uninstrumented comparisons had more consistent reductions of 2.7–6.2% in profile CPU and 0.56–0.80 MiB in worker allocation. The follow-up table below includes both SF 0.5 comparisons.

### Driving thread CPU

The instrumented workers visited 984 frames per action at SF 0.5 and 1,440 at SF 0.55. Every probe matched once. All those frames took the new complete-block route in B. The table compares separate diagnostic builds E → F. We ran F at 0.55 then 0.5, then E at 0.5 then 0.55. The numbers sum thread CPU per action across all date partitions, excluding downstream consumers. Probe total is the sum after build. Selection includes handle iteration and byte accounting. Output includes gathering and copying. We sampled each phase at block or page boundaries, so instrumentation still has a cost. This single session per build and scale explains where the work went. Use the uninstrumented comparisons for latency.

| Scale | Call | Build | Read frames | Lookup | Select | Output | Probe total |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.5 | Cold | 20.30 → 20.64 | 16.51 → 17.92 | 5.00 → 4.99 | 68.55 → 50.82 | 10.21 → 10.59 | 100.28 → 84.32 |
| 0.5 | 1–2 | 13.32 → 16.21 | 28.56 → 24.46 | 8.59 → 8.10 | 14.97 → 12.43 | 13.11 → 12.28 | 65.22 → 57.27 |
| 0.5 | 3–6 | 27.82 → 28.28 | 36.76 → 34.21 | 3.76 → 3.60 | 15.23 → 13.58 | 10.37 → 8.93 | 66.12 → 60.32 |
| 0.5 | Profile | 22.58 → 15.99 | 14.01 → 17.87 | 2.05 | 14.68 → 6.92 | 7.33 → 5.20 | 38.08 → 32.04 |
| 0.55 | Cold | 20.22 → 20.51 | 26.78 → 21.37 | 10.29 → 9.21 | 74.46 → 52.06 | 12.92 → 9.61 | 124.45 → 92.26 |
| 0.55 | 1–2 | 27.92 → 27.40 | 37.29 → 36.57 | 8.30 → 8.00 | 16.35 → 15.24 | 18.74 → 15.45 | 80.68 → 75.26 |
| 0.55 | 3–6 | 29.56 → 29.93 | 31.45 → 30.99 | 4.00 → 3.76 | 15.77 → 12.69 | 9.96 → 7.35 | 61.18 → 54.79 |
| 0.55 | Profile | 23.16 → 14.65 | 24.34 → 18.27 | 3.84 → 3.22 | 11.27 → 8.05 | 8.67 → 5.92 | 48.12 → 35.46 |

For calls 3–6, selection plus output fell from 25.60 to 22.51 ms at SF 0.5 and from 25.73 to 20.04 ms at SF 0.55. Reading IPC frames took more time than selection and output combined at both scales. The 48 and 64 runs still wrote exactly 26,175,976 and 28,931,224 bytes respectively.

### Complete and incomplete blocks

An isolated join used generated Arrow frames and an independent Python reference for every row. Each leg ran in one reused worker per case. The order was B, A, A, B. We timed `toArrow()`, then sorted by probe ordinal and date and compared all columns outside the timer. The hits case had nine warm calls. The others had four. Two profiles per case checked that all build and probe rows used indexed replay, and that no tracked state or files remained. Each case used 16 runs.

| Fixture | Cold ms | Warm ms | CPU ms | Worker MiB | Rows | State bytes | Spill bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| hits | 181.3 → 185.0 | 238.1 → 189.2 | 88.8 → 113.6 | 16.72 → 16.56 | 131072 | 559744 | 5235304 |
| tail | 148.1 → 153.9 | 87.3 → 79.6 | 48.8 → 70.3 | 11.86 → 11.71 | 65536 | 347648 | 2841472 |
| large | 118.6 → 113.6 | 37.4 → 37.7 | 25.8 → 26.4 | 6.81 → 6.79 | 65536 | 889826 | 2513848 |
| miss | 130.4 → 128.8 | 59.3 → 56.5 | 40.4 → 44.1 | 8.86 → 8.78 | 63488 | 559744 | 2653032 |

The isolated hits fixture saved 0.16 MiB and finished warm calls sooner, but worker CPU rose from 88.8 to 113.6 ms in the two profiles. CPU was also higher for the duplicate tail. Those short profiles do not establish a general CPU saving. State, output schema, multiplicity and spill agreed in each fixture.

For reproduction, join on an Int32 key with build-right placement and runtime join filters disabled. Allow 4,096 state rows and 128 MiB spill. Build keys 0 through 8,191 carry their ordinal as Date32 days since the epoch. Probe row i carries i modulo 8,192, three Int64 values i, 3i and −7i, and the string 北 followed by i modulo 23. Use these variations.

- **hits** uses 131,072 probes, batches of 1,024 and 16 MiB.
- **tail** replaces the last eight build keys with 7 and uses 65,536 probes, batches of 512 and 4 MiB.
- **large** uses 65,536 probes, batches of 4,096 and 8 MiB.
- **miss** adds 8,192 to every 32nd probe key starting at ordinal 31. It uses 65,536 probes, batches of 1,024 and 8 MiB.

## Serial regressions

We first replayed the earlier D → A transition, then compared A → B. The main comparisons used a cold action, 12 warm actions and three profiles per query. The final scan check used 32 warm actions and four profiles. The operator columns show join for Q13, scan pipeline for Q14 and scan filter for Q15. Q1 and Q19 use scan pipeline as controls.

| Workload | Cold ms | Warm ms | Change | Adjacent changes | CPU ms | Operator ms | Operator MiB | Worker MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q13 D → A F | 160.7 → 159.2 | 50.6 → 51.9 | +2.4% | -0.1%, +5.1% | 51.1 → 52.3 | 18.5 → 19.6 | 4.99 | 9.40 → 9.39 |
| Q14 D → A F | 187.8 → 196.1 | 32.5 → 33.6 | +3.3% | +3.2%, +3.5% | 34.5 → 35.8 | 24.6 → 25.3 | 1.14 | 2.10 |
| Q15 D → A F | 189.5 → 216.4 | 23.4 → 23.2 | -0.7% | -5.0%, +3.8% | 24.8 → 24.7 | 20.5 → 20.4 | 2.10 | 2.80 |
| Q13 D → A R | 173.8 → 163.9 | 55.2 → 53.2 | -3.5% | -3.0%, -3.9% | 56.7 → 52.2 | 22.3 → 19.8 | 4.99 | 9.39 |
| Q14 D → A R | 196.6 → 192.0 | 34.5 → 34.2 | -0.7% | +1.8%, -3.1% | 36.5 → 35.7 | 25.8 → 25.3 | 1.14 | 2.10 → 2.12 |
| Q15 D → A R | 191.2 → 197.1 | 23.8 → 23.9 | +0.4% | +2.0%, -1.2% | 25.8 → 25.0 | 21.3 → 20.3 | 2.11 → 2.10 | 2.82 → 2.80 |
| Q13 F | 173.9 → 173.8 | 53.4 → 48.0 | -10.1% | -6.2%, -13.7% | 56.0 → 51.3 | 22.2 → 16.9 | 4.99 → 4.35 | 9.39 → 8.75 |
| Q14 F | 205.2 → 203.3 | 36.3 → 34.8 | -4.0% | +4.2%, -11.6% | 36.4 → 35.9 | 25.3 → 25.2 | 1.14 | 2.10 |
| Q15 F | 189.6 → 195.3 | 24.5 → 26.0 | +5.9% | +15.5%, -3.6% | 26.5 → 24.9 | 21.9 → 20.4 | 2.10 | 2.80 |
| Q19 F | 243.4 → 390.4 | 68.1 → 68.3 | +0.3% | -4.6%, +5.6% | 80.5 → 72.0 | 75.1 → 66.0 | 1.60 | 2.52 |
| Q1 F | 240.3 → 254.5 | 74.7 → 70.1 | -6.2% | -8.1%, -4.2% | 76.6 → 73.1 | 31.1 → 28.1 | 0.13 | 0.46 |
| Q13 R | 164.2 → 156.3 | 52.3 → 47.2 | -9.7% | -7.5%, -11.9% | 51.9 → 48.7 | 19.2 → 15.6 | 4.99 → 4.35 | 9.39 → 8.75 |
| Q14 R | 190.6 → 194.6 | 33.4 → 33.6 | +0.5% | +1.7%, -0.7% | 35.4 → 34.6 | 25.0 → 24.6 | 1.14 | 2.10 |
| Q15 R | 181.4 → 185.9 | 23.0 → 23.3 | +1.4% | +3.3%, -0.5% | 24.4 → 24.7 | 19.8 → 20.5 | 2.10 → 2.11 | 2.80 → 2.81 |
| Q19 R | 225.6 → 245.0 | 65.4 → 66.4 | +1.5% | +3.7%, -0.6% | 68.1 → 69.2 | 62.7 → 63.7 | 1.60 | 2.52 |
| Q1 R | 204.3 → 211.8 | 70.7 → 68.0 | -3.7% | -3.1%, -4.3% | 72.9 → 71.5 | 30.1 → 27.8 | 0.13 | 0.46 |
| Q14 32 calls | 174.4 → 187.8 | 32.2 → 31.8 | -1.4% | -1.7%, -1.1% | 32.6 → 33.5 | 23.0 | 1.14 | 2.10 |
| Q15 32 calls | 177.9 → 178.8 | 22.1 → 22.4 | +1.6% | +0.2%, +2.9% | 23.8 → 23.9 | 19.8 → 19.7 | 2.10 | 2.80 → 2.81 |

Q13 improved in all four adjacent comparisons. The join saved 0.64 MiB per profile and the entire worker saved the same amount. Q14 built 20,000 distinct keys. The two Q15 builds held 1,000 keys and a single key. Neither required duplicate chains. Q14 tested 600,572 predicate rows, materialized 22,890 payload values and skipped 638,910. Q15 decoded 601,572 rows and reused 1,000 aggregate rows. Both retained the same scan strategy.

The two historical orders gave +2.4% and −3.5% for Q13, +3.3% and −0.7% for Q14, and −0.7% and +0.4% for Q15. The earlier regression did not reproduce in both orders. The new Q13 results against A were −10.1% and −9.7%. The difference between Q14 and Q15 warrants separate profiling. At 12 warm calls about 4 ms of Q14 and 16–18 ms of Q15 were in the measured Parquet decoder. These timings can overlap parent work. Leave selectivity and reader thresholds unchanged.

At 32 warm calls Q14 improved 1.4%, while Q15 increased 1.6% (22.1 → 22.4 ms). The combined time was nearly flat. Q15's scan filter held at 19.8 → 19.7 ms and worker CPU was 23.8 → 23.9 ms. The small Q15 latency increase remains open. No scan threshold or code was changed in this wave.

## Latency and resource checks

These timings use the uninstrumented builds. The operator columns show join chain for Q9, filtered distinct count for Q21 and the same operators as the serial table for Q13–Q15. The resource table lists cold schema and cold first pull separately. These phases are not additive.

| Workload | Cold ms | Warm ms | Change | Adjacent changes | CPU ms | Operator ms | Operator MiB | Worker MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 0.5 F | 824.8 → 787.8 | 721.6 → 783.8 | +8.6% | +16.9%, -1.5% | 908.1 → 877.0 | 452.5 → 447.0 | 91.83 → 91.27 | 112.98 → 112.41 |
| Q9 0.55 R | 944.5 → 943.2 | 998.2 → 730.7 | -26.8% | -26.1%, -27.5% | 1229.5 → 1152.8 | 744.9 → 689.7 | 105.00 → 104.20 | 128.59 → 127.79 |
| Q9 0.5 R | 748.6 → 784.8 | 653.3 → 650.1 | -0.5% | +2.4%, -3.2% | 671.6 → 653.3 | 317.5 → 303.1 | 91.83 → 91.27 | 112.98 → 112.42 |
| Q21 48 calls R | 298.7 → 297.5 | 160.3 → 165.2 | +3.1% | -0.4%, +6.9% | 242.3 → 236.7 | 65.6 | 4.86 → 2.04 | 29.89 → 27.08 |
| Q21 96 calls F | 287.9 → 299.1 | 138.0 → 130.2 | -5.7% | -3.5%, -7.8% | 174.8 → 165.5 | 50.6 → 44.4 | 4.85 → 2.04 | 29.88 → 27.08 |
| Q21 7 calls R | 319.5 → 298.6 | 151.0 → 139.5 | -7.6% | -12.5%, -2.5% | 261.5 → 225.7 | 55.2 → 51.1 | 4.91 → 2.06 | 30.01 → 27.12 |
| Q9 7 calls R | 271.8 → 272.6 | 144.7 → 124.2 | -14.2% | +13.2%, -33.8% | 209.6 → 220.7 | 98.0 → 93.8 | 23.25 → 23.24 | 27.60 → 27.59 |
| Q13 7 calls R | 181.8 → 192.2 | 94.2 → 88.8 | -5.7% | -13.3%, +2.7% | 114.8 → 124.0 | 47.4 → 54.6 | 18.79 → 18.80 | 26.92 → 26.27 |
| Q14 7 calls R | 180.8 → 177.4 | 41.3 → 39.0 | -5.5% | -10.5%, -0.3% | 37.4 → 51.9 | 23.5 → 27.3 | 1.14 | 4.04 |
| Q15 7 calls R | 175.3 → 162.2 | 17.0 → 20.2 | +18.5% | +20.7%, +16.2% | 37.5 | 11.2 → 12.4 | 1.99 → 1.98 | 3.29 → 3.28 |

| Workload | Cold schema | First pull | Warm Python | GC pause | Gen 2 | JIT | RSS MiB | State MiB | Runs | Peak spill bytes | Bytes written |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 0.5 F | 104.8 → 102.4 | 824.0 → 787.0 | 0.34 → 0.32 | 77.8 → 72.5 | 65.5 → 64.0 | 0.0 → 3.5 | 147.5 → 144.2 | 7.04 | 48 | 26175976 | 26175976 |
| Q9 0.55 R | 111.0 → 109.9 | 943.7 → 942.3 | 0.34 → 0.36 | 89.4 → 88.5 | 72.2 → 73.0 | 0.0 → 12.5 | 141.7 | 7.58 | 64 | 28931224 | 28931224 |
| Q9 0.5 R | 99.7 → 100.5 | 747.8 → 784.0 | 0.31 | 68.9 → 67.3 | 65.8 → 65.0 | 0.0 | 147.9 → 144.6 | 7.04 | 48 | 26175976 | 26175976 |
| Q21 48 calls R | 75.5 → 74.7 | 297.8 → 296.6 | 0.09 | 20.2 → 19.6 | 10.4 → 10.0 | 30.2 → 22.2 | 247.4 → 225.0 | 3.07 | 52 | 3721504 | 10029544 |
| Q21 96 calls F | 71.0 → 77.5 | 286.9 → 298.1 | 0.08 → 0.09 | 17.9 → 15.2 | 10.0 → 9.6 | 0.7 → 0.2 | 237.8 → 249.8 | 3.07 | 52 | 3721504 | 10029544 |
| Q21 7 calls R | 73.8 → 74.6 | 318.9 → 297.9 | 0.08 → 0.07 | 20.0 → 18.9 | 11.0 → 10.5 | 10.5 → 1.4 | 198.4 → 201.6 | 3.07 | 52 | 3721504 | 10029544 |
| Q9 7 calls R | 97.1 → 90.3 | 270.8 → 271.5 | 0.51 → 0.47 | 20.4 → 21.2 | 11.2 → 9.2 | 5.5 → 4.0 | 242.7 → 255.3 | 3.58 | 16 | 5172368 | 5172368 |
| Q13 7 calls R | 67.8 → 70.4 | 181.0 → 191.4 | 0.07 → 0.08 | 7.1 → 8.7 | 3.5 | 0.1 → 0.2 | 202.8 → 216.5 | 7.52 | 16 | 2509856 | 2509856 |
| Q14 7 calls R | 111.8 → 106.8 | 179.6 → 176.2 | 0.06 | 0.6 → 0.9 | 0.5 | 0.0 | 139.8 → 151.6 | 3.37 | 0 | 0 | 0 |
| Q15 7 calls R | 85.7 → 83.1 | 174.2 → 161.0 | 0.07 | 4.7 → 4.0 | 3.8 → 3.0 | 0.1 | 184.6 → 188.1 | 2.26 | 0 | 0 | 0 |
| Q13 F | 73.9 → 79.4 | 172.8 → 173.2 | 0.07 | 3.6 → 3.8 | 2.3 | 0.0 | 134.2 → 141.5 | 11.63 | 0 | 0 | 0 |
| Q14 F | 121.7 → 128.8 | 204.2 → 202.7 | 0.06 | 1.9 → 2.0 | 1.0 | 0.0 | 130.8 → 124.4 | 3.24 | 0 | 0 | 0 |
| Q15 F | 90.3 → 90.1 | 188.5 → 194.7 | 0.08 | 4.5 → 4.6 | 4.8 → 5.2 | 0.0 | 129.7 → 134.2 | 1.42 | 0 | 0 | 0 |
| Q19 F | 104.2 → 82.6 | 242.3 → 389.6 | 0.06 | 8.7 → 8.3 | 11.3 → 11.2 | 0.0 | 114.6 → 132.7 | 0.01 | 0 | 0 | 0 |
| Q1 F | 98.1 → 120.4 | 239.7 → 253.8 | 0.14 | 6.4 → 6.1 | 10.8 → 11.0 | 0.0 | 107.5 → 113.7 | 0.04 | 0 | 0 | 0 |
| Q13 R | 76.1 → 74.6 | 163.2 → 156.1 | 0.07 | 2.9 → 3.4 | 2.3 | 0.0 | 142.5 → 141.9 | 11.63 | 0 | 0 | 0 |
| Q14 R | 121.5 → 122.0 | 189.7 → 193.6 | 0.06 → 0.05 | 1.9 → 1.8 | 1.0 | 0.0 | 128.7 → 131.6 | 3.24 | 0 | 0 | 0 |
| Q15 R | 97.1 → 89.1 | 180.4 → 184.9 | 0.07 | 4.3 | 5.0 → 4.8 | 0.0 | 125.3 → 138.4 | 1.42 | 0 | 0 | 0 |
| Q19 R | 91.9 → 92.6 | 225.0 → 243.7 | 0.06 → 0.05 | 7.4 → 7.5 | 11.2 → 11.3 | 0.0 | 134.4 → 130.3 | 0.01 | 0 | 0 | 0 |
| Q1 R | 85.9 → 94.0 | 203.1 → 210.7 | 0.12 → 0.11 | 5.7 → 6.1 | 11.0 | 0.0 | 117.8 → 110.8 | 0.04 | 0 | 0 | 0 |
| Q14 32 calls | 104.9 → 113.1 | 173.2 → 186.7 | 0.05 → 0.04 | 1.3 → 1.2 | 0.8 | 0.0 | 137.4 → 136.3 | 3.24 | 0 | 0 | 0 |
| Q15 32 calls | 94.3 → 84.9 | 176.9 → 177.7 | 0.05 | 4.2 → 4.3 | 4.9 → 5.1 | 0.0 | 141.9 → 139.0 | 1.42 | 0 | 0 | 0 |

## All 22 queries

Each leg used one cold action, two warm actions and one profile per query at SF 0.1. Totals sum query latencies, worker allocation and CPU. For RSS, tracked memory and live spill, each leg uses its largest per-query observation. Short sessions are sensitive to scheduling and compilation. The focused runs above include more repetitions.

| Suite | Cold ms | Warm ms | Adjacent changes | CPU ms | Worker MiB | GC ms | Max RSS MiB | Max state MiB | Peak spill bytes | Total bytes written |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Serial F | 4441.4 → 4505.0 | 954.8 → 945.9 | -2.4%, +0.5% | 953.5 → 955.9 | 189.55 → 189.22 | 64.9 → 66.8 | 155.4 → 157.0 | 58.46 | 0 | 0 |
| Serial R | 4606.1 → 4684.6 | 982.6 → 980.6 | -3.0%, +2.6% | 979.1 → 971.8 | 189.73 → 188.99 | 65.1 → 65.0 | 158.1 → 154.3 | 58.46 | 0 | 0 |
| Bounded F | 4582.1 → 4641.7 | 1375.1 → 1389.1 | +0.8%, +1.2% | 1971.7 → 2040.8 | 198.30 → 194.94 | 153.5 → 161.8 | 215.8 → 211.6 | 8.47 | 5172368 | 22162480 |
| Bounded R | 4533.7 → 4511.7 | 1355.7 → 1366.9 | +4.6%, -3.0% | 2015.9 → 1924.4 | 198.27 → 194.69 | 157.0 → 153.9 | 211.6 → 220.1 | 8.47 | 5172368 | 22162480 |

| Query | Serial F warm ms | Serial R warm ms | Bounded F warm ms | Bounded R warm ms |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 71.8 → 67.6 (-5.7%) | 70.0 → 68.7 (-1.9%) | 57.7 → 57.2 (-0.9%) | 47.1 → 50.3 (+6.9%) |
| Q2 | 18.4 → 18.2 (-1.5%) | 18.8 → 20.0 (+6.4%) | 72.0 → 72.8 (+1.2%) | 64.1 → 62.5 (-2.6%) |
| Q3 | 39.1 → 38.7 (-1.0%) | 38.5 → 40.6 (+5.4%) | 43.3 (-0.1%) | 59.5 → 45.7 (-23.3%) |
| Q4 | 25.9 (+0.2%) | 26.1 → 26.8 (+2.4%) | 29.5 → 23.8 (-19.4%) | 28.2 → 29.8 (+5.7%) |
| Q5 | 39.1 → 37.6 (-3.9%) | 39.2 → 40.0 (+1.9%) | 52.9 → 72.0 (+36.0%) | 60.5 → 49.1 (-18.8%) |
| Q6 | 30.8 → 30.9 (+0.2%) | 31.4 → 30.9 (-1.6%) | 43.5 → 41.1 (-5.4%) | 40.9 → 41.8 (+2.1%) |
| Q7 | 44.6 → 44.0 (-1.2%) | 46.0 → 47.8 (+4.0%) | 51.8 → 65.0 (+25.5%) | 53.3 → 57.9 (+8.7%) |
| Q8 | 54.7 → 55.1 (+0.7%) | 59.5 → 55.6 (-6.6%) | 38.5 → 45.9 (+19.1%) | 45.3 → 44.4 (-2.0%) |
| Q9 | 67.8 → 69.5 (+2.4%) | 77.9 → 70.8 (-9.2%) | 150.4 → 109.2 (-27.4%) | 121.9 → 125.5 (+2.9%) |
| Q10 | 59.3 → 60.6 (+2.1%) | 60.8 → 60.0 (-1.4%) | 95.1 → 81.5 (-14.3%) | 79.8 → 82.1 (+2.9%) |
| Q11 | 25.1 → 25.6 (+2.1%) | 25.9 → 27.4 (+5.9%) | 39.7 → 49.7 (+25.2%) | 42.4 → 45.0 (+6.2%) |
| Q12 | 43.3 → 44.7 (+3.4%) | 45.2 → 46.5 (+2.8%) | 43.1 → 44.9 (+4.1%) | 41.6 → 47.4 (+13.9%) |
| Q13 | 52.5 → 46.7 (-10.9%) | 53.8 → 50.0 (-7.0%) | 76.6 → 66.9 (-12.7%) | 71.6 → 79.3 (+10.7%) |
| Q14 | 35.6 → 35.3 (-0.9%) | 35.8 → 37.3 (+4.0%) | 46.5 → 55.5 (+19.3%) | 51.5 → 47.8 (-7.3%) |
| Q15 | 23.5 → 24.1 (+2.5%) | 25.5 → 25.2 (-1.3%) | 20.2 → 20.3 (+0.6%) | 20.0 → 20.7 (+3.5%) |
| Q16 | 13.8 → 14.0 (+1.3%) | 13.8 → 14.4 (+4.0%) | 66.8 → 60.2 (-9.9%) | 48.6 → 50.1 (+3.1%) |
| Q17 | 56.2 → 58.0 (+3.1%) | 58.4 → 57.4 (-1.7%) | 68.4 → 73.0 (+6.7%) | 83.3 → 77.3 (-7.2%) |
| Q18 | 44.7 → 45.7 (+2.4%) | 48.4 → 49.0 (+1.2%) | 96.4 → 93.2 (-3.3%) | 87.6 → 110.3 (+26.0%) |
| Q19 | 66.1 → 64.6 (-2.3%) | 65.8 → 67.9 (+3.2%) | 59.9 → 54.6 (-8.8%) | 45.9 → 59.1 (+28.7%) |
| Q20 | 42.7 → 43.2 (+1.0%) | 43.3 → 45.4 (+5.0%) | 46.3 → 55.0 (+18.8%) | 47.5 → 61.7 (+30.0%) |
| Q21 | 65.4 → 64.0 (-2.1%) | 66.1 → 66.4 (+0.4%) | 139.9 → 162.8 (+16.4%) | 160.0 → 133.2 (-16.8%) |
| Q22 | 34.3 → 31.8 (-7.4%) | 32.2 → 32.7 (+1.7%) | 36.5 → 41.3 (+13.0%) | 55.1 → 46.0 (-16.4%) |


The serial warm totals moved −0.9% and −0.2%. Bounded warm totals rose 1.0% and 0.8%. Serial cold totals rose 1.4% and 1.7%, while bounded cold moved +1.3% and −0.5%. The bounded worker allocated about 3.4–3.6 MiB less across the 22 profiles. The maximum tracked memory and total spill bytes were unchanged. This is a local resource improvement with mixed latency.

Q7, Q15 and Q20 were slower in both short bounded orders. The largest repeat was Q20 at +18.8% and +30.0%. Every Q20 profile still had three runs with 884,688 bytes of peak spill and used neither indexed payload replay nor pair sorting. Q21 swung from +16.4% to −16.8%, and Q14 from +19.3% to −7.3%.

| Bounded follow-up | Cold ms | Warm ms | Change | Adjacent changes | CPU ms | Worker MiB | Peak spill bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q7 7 calls R | 220.4 → 237.4 | 57.2 → 60.1 | +5.1% | +6.1%, +4.0% | 61.7 → 70.1 | 4.88 → 4.94 | 0 |
| Q12 7 calls R | 176.4 → 204.7 | 44.1 → 41.5 | -5.8% | -5.2%, -6.6% | 65.8 → 92.5 | 1.22 → 1.21 | 0 |
| Q18 7 calls R | 228.7 → 271.4 | 134.6 → 112.3 | -16.6% | -16.0%, -17.3% | 238.0 → 148.9 | 6.41 → 6.42 | 3566024 |
| Q20 9 calls F | 211.2 → 206.2 | 51.3 → 53.3 | +3.9% | +14.2%, -6.0% | 91.0 → 67.2 | 9.16 → 9.05 | 884688 |
| Q7 9 calls F | 216.4 → 227.4 | 51.4 → 56.9 | +10.7% | +11.2%, +10.3% | 62.8 → 79.0 | 4.92 → 5.00 | 0 |
| Q15 9 calls F | 165.4 → 166.0 | 18.2 → 17.2 | -5.3% | -1.9%, -8.7% | 37.0 → 37.3 | 3.27 → 3.28 | 0 |
| Q7 32 calls R | 215.9 → 213.4 | 58.2 → 62.2 | +6.8% | +14.0%, +0.6% | 81.3 → 82.5 | 4.91 → 4.88 | 0 |

The seven-call follow-up was 8.5% faster across eight queries. Q13 improved 5.7%, Q14 improved 5.5% and Q15 rose 18.5%. Q15's reader wait was 6.34 → 7.86 ms. The nine-call comparison put Q15 5.3% faster with 6.86 → 6.72 ms of reader wait. No Q15 profile in those checks used indexed build replay or integer pair sorting. The opposite timing changes make a stable causal attribution premature.

Q20's nine-call increase narrowed to 3.9%, with the adjacent pairs disagreeing. Q7 remained slower at seven and nine calls. In the nine-call run its join chain rose from 13.1 to 22.9 ms. Both builds buffered 13,112 build rows, rejected 320,019 of 348,762 filter rows, and processed 33,802 batched probes. Neither spilled. The new indexed block shortcut requires a spilled build.

The isolated 32-call Q7 repeat still rose 6.8% (58.2 → 62.2 ms), with adjacent changes of +14.0% and +0.6%. Q7 is an open regression. Isolate the resident probe on the same cores, using separate builds for the selection changes and duplicate links. Monitor reader wait, join self time, JIT and GC before promoting the branch. The Q13 improvement and Q21 allocation reduction are well supported. The mixed full-suite results do not support a general throughput claim.

## Verification

The locked Release suite passed 4,331 .NET tests. The installed-wheel smoke check and 2,783 Python tests passed, including 495 benchmark tests. The API, runtime settings, Python package requirements and CI configuration did not change.

Across 20 matrices of four legs each and seven separate instrumented runs, we verified 3,727 timed actions against DuckDB and collected 843 profiles. We compared input hashes and complete typed results across builds for each scale and query. Every checked profile ended with zero tracked memory, live spill, queued pages, pinned Parquet parents and reader pool holdings. Five worker studies checked another 687 actions, including the pilot. The separate Arrow fixtures verified 104 actions against their own reference, including a four-case preflight.

All builds, disposable data, spills and reports used RAM-backed scratch. The data tests ran with loopback-only networking. Resource checks sampled every 250 ms and required 52 GiB available RAM and 25 GiB free on each monitored filesystem. The observed minima were 89.7 GiB RAM, 59.4 GiB scratch and 78.3 GiB on the source filesystem. The largest individual supervised process tree sampled 3.45 GiB RSS. Host-wide swap-out advanced about 1,009 MiB during the work. This counter includes other workloads and does not identify which process caused the writes. RAM-backed scratch cannot guarantee zero SSD activity.

## Reproduction

Use the [RAM-backed setup and resource checks](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and the [matrix function](short-scans-and-order-lookups.md#reproduction). Build each wheel from its revision in scratch and install it into a separate environment. A, B and D below are absolute interpreter paths. Use the same inputs and limits in every leg. We used CPU 13 for serial comparisons and CPUs 8–11 for four-way execution. These CPU IDs describe this machine only.

```bash
bounded=(--mode parallel-spill --spill bounded)
cpus=(13)
measure history "$D" "$A" .1 1 12 3 --mode serial --queries 13,14,15 --schema-timings
measure histr "$A" "$D" .1 1 12 3 --mode serial --queries 15,14,13 --schema-timings
measure serf "$A" "$B" .1 1 12 3 --mode serial --queries 13,14,15,19,1 --schema-timings
measure serr "$B" "$A" .1 1 12 3 --mode serial --queries 1,19,15,14,13 --schema-timings
measure halff "$A" "$B" .5 1 6 2 --mode bounded --queries 9 --schema-timings
measure halfr "$B" "$A" .55 1 6 2 --mode bounded --queries 9 --schema-timings
measure repeatr "$B" "$A" .5 1 5 2 --mode bounded --queries 9 --schema-timings
measure fullsf "$A" "$B" .1 1 2 1 --mode serial --schema-timings
measure fullsr "$B" "$A" .1 1 2 1 --mode serial --schema-timings
cpus=(8 9 10 11)
measure fullbf "$A" "$B" .1 1 2 1 "${bounded[@]}" --schema-timings
measure fullbr "$B" "$A" .1 1 2 1 "${bounded[@]}" --schema-timings
measure longr "$B" "$A" .1 1 48 4 "${bounded[@]}" --queries 21 --schema-timings
```

For the worker windows, run the following command under the same offline resource wrapper in A, B, B, A order. Choose a fresh name for each invocation. The initial A-only pilot used 32 warm calls.

```bash
taskset -c 8-11 "$python" -m tools.benchmarks.tpch_cold_actions \
  --query 21 --scale-factor .1 --runs 1 --warm-repeats 48 \
  --batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768 \
  --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4 \
  --worker-totals --worker-residency --worker-runtime-deltas --output "$scratch/$name.json"
```

For the stage split, instrument disposable copies using Linux `clock_gettime(CLOCK_THREAD_CPUTIME_ID)`. In [indexed replay](../../src/RePark/Operators/Joins/IndexedJoinReplay.cs), time entry through filter setup, then the probe iterator advances including owner disposal, each block lookup, and each drain. Attribute the remaining loop time to selection. Pause before yielding output and resume after return. Write one record per partition outside the measured sections. Sum partitions by action. Use [the TPC-H runner](tpch.py) with the same single-core bounded settings, one session and one final profile. For the [Q21 reducer](../../src/RePark/Operators/Distinct/ClusteredPairSpill.cs), separate stream opening and batch reads from the reducer loop using the same yield boundaries. Use four cores, 22 warm actions and one profile. No timer or logging code ships in B.

For the longer Q14–Q15 check, use the serial command with A then B, 32 warm actions, four profiles and `--queries 14,15`. For the bounded follow-up, use B then A on four cores with seven warm actions, two profiles and `--queries 21,9,13,14,15,7,12,18`. Repeat the 48-call Q21 command with A then B and 96 warm calls. Record windows on the same worker and profile after the last timed action.

The separate bounded regression check used A then B on four cores with nine warm calls, three profiles and `--queries 20,7,15`. Initial A versus A controls used two independent installations and were excluded from the A versus B tables. They covered Q21, Q9, Q7, Q18 and Q1 with five bounded warm calls on four cores, Q13, Q14, Q15, Q9 and Q21 with nine serial warm calls, and Q9 at SF 0.5 with four bounded warm calls on one core. Each had two profiles. Preliminary stage measurements used E at both Q9 scales with five warm calls.

For the isolated Q7 repeat use B then A, four cores, bounded mode, 32 warm actions, four profiles and `--queries 7`.
