# Join replay, worker CPU and fixed-width gathers

On 31 December 2026 we compared the [previous build](typed-join-inputs-and-decimal-reduction.md) with three C# changes. The goal was to reduce Q21 mid-session CPU and replay allocation, remove unnecessary Q9 indexing work and shorten the first Q7 action. We required equivalent results and unchanged memory and spill limits. We looked for gains in both execution orders beyond unchanged-wheel variation and separated allocation savings from latency.

- **Q21 allocated 2.48 MiB less per profile.** During calls 49–72 worker CPU fell 7.0% in observed sessions but rose 7.4% under continuous profiling. The [replay measurements](#q21-by-worker) isolate a smaller reduction in driving-thread CPU. Warm Q21 was 4.2% slower over 72 calls and 3.1% slower on repeat. Keep the allocation saving and investigate that regression before promotion.
- **Q9 skipped duplicate links for unique keys.** Worker allocation fell 0.58 MiB at SF 0.1. Larger partitions already shared buffers and saved less. Neither Q9 execution time nor frame-read CPU improved consistently.
- **Q7 spent less time compiling on first use.** Median fresh startup improved by 0.43 ms in one comparison and 11.68 ms in another. The [prestarted comparisons](#q7-startup) improved more consistently.
- **All 22 results matched DuckDB** in both serial and bounded comparisons. The sum of warm medians fell 0.8% and 0.7% respectively. Individual losses and variation by order preclude a general speedup claim.

## Focused comparisons

We used installed Release wheels on a shared AMD Ryzen Threadripper 3970X running Linux x64. Runs had CPU affinity. Independent jobs overlapped and shared caches, memory bandwidth and host load. A is `1fd4b36` and Z is `050fc81`. Values read A → Z in both orders. Times are milliseconds.

The [generated workload](tpch.md) used Snappy Parquet with 32,768-row groups and 8,192-row batches. The SF 0.1 suite read from eight tables totaling 32,074,382 bytes, including 600,572 line items and 150,000 orders. Larger Q9 checks used six tables totaling 159,732,133 bytes at SF 0.50 and 176,097,422 bytes at SF 0.55. They contained 2,999,671 and 3,299,774 line items respectively.

Each bounded leg used four cores, four execution lanes, four Parquet readers, 64 MiB tracked memory, 32,768 state rows and a 1 GiB spill limit. Forward order was A Z Z A and reverse order was Z A A Z. Each leg used one initial action, warm actions and then separate profiles. Warm time averages per-leg medians. MAD averages within-leg median absolute deviations. Cold columns average initial actions. First pull includes schema work. The Python column measures result conversion. Timing includes consuming the complete result.

SF 0.1 used 72 warm calls and five profiles per leg. SF 0.50 and 0.55 used four warm calls and two profiles. An unchanged 72-call comparison on CPUs 12–15 showed −1.3% on Q7, +4.0% on Q9 and −3.8% on Q21.

| Query · SF | Forward warm | Reverse warm | Both warm | Change | Warm MAD | Cold | Cold first pull | Cold schema | Warm Python |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q7 · 0.1 | +2.6% | -0.3% | 63.78 → 64.50 | +1.1% | 4.02 → 5.59 | 244.0 → 228.0 | 242.8 → 226.8 | 118.1 → 118.5 | 0.10 → 0.10 |
| Q9 · 0.1 | +7.0% | +4.6% | 126.74 → 134.07 | +5.8% | 24.14 → 25.89 | 278.8 → 282.8 | 277.5 → 281.6 | 90.5 → 100.4 | 0.54 → 0.53 |
| Q21 · 0.1 | +5.6% | +2.7% | 126.65 → 131.91 | +4.2% | 9.44 → 12.64 | 311.7 → 300.6 | 310.9 → 299.8 | 84.1 → 78.9 | 0.09 → 0.10 |
| Q9 · 0.50 | +2.0% | +0.9% | 775.14 → 786.26 | +1.4% | 43.13 → 32.48 | 868.1 → 879.9 | 867.0 → 878.5 | 96.4 → 93.6 | 0.47 → 0.46 |
| Q9 · 0.55 | +12.2% | +10.3% | 878.50 → 977.05 | +11.2% | 68.14 → 33.86 | 950.4 → 908.9 | 949.5 → 907.8 | 99.0 → 102.0 | 0.49 → 0.44 |

The first bounded SF 0.1 comparison showed slower overall Q9 and Q21 warm times in both orders. The 49–72 window improved for both queries. Each window takes its own per-leg median. These values do not add up to the median across 72 calls.

| Query | Calls 1–10 | 11–32 | 33–48 | 49–72 |
| --- | ---: | ---: | ---: | ---: |
| Q7 | 58.4 → 61.9 | 64.8 → 63.0 | 62.4 → 65.2 | 64.9 → 66.8 |
| Q9 | 152.7 → 144.1 | 173.6 → 169.4 | 121.2 → 133.7 | 103.3 → 100.7 |
| Q21 | 133.9 → 127.3 | 133.1 → 144.0 | 131.1 → 134.8 | 117.7 → 114.6 |

### CPU and memory

These are means per profile taken after all timed calls. Operator self time excludes children. Join allocation is managed allocation on the driving thread only. Worker allocation covers all managed threads. Native Arrow allocation was not measured separately. Worker CPU, compilation, decoder work, waits and elapsed operator times can overlap.

| Query · SF | Worker CPU | Join self | Scan self | Filtered distinct self | Decoder | Reader wait | Join MiB | Worker MiB | JIT | GC pause |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q7 · 0.1 | 72.33 → 75.75 | 17.35 → 18.62 | 39.45 → 38.85 | 0.00 → 0.00 | 34.28 → 35.01 | 3.78 → 3.79 | 3.01 → 3.01 | 4.87 → 4.87 | 0.99 → 1.73 | 9.59 → 9.50 |
| Q9 · 0.1 | 156.94 → 146.72 | 52.36 → 50.38 | 20.46 → 21.99 | 0.00 → 0.00 | 68.09 → 63.65 | 11.01 → 14.36 | 23.13 → 22.55 | 27.47 → 26.89 | 6.83 → 5.08 | 14.03 → 13.88 |
| Q21 · 0.1 | 179.72 → 174.62 | 33.98 → 31.57 | 35.35 → 31.19 | 44.94 → 43.98 | 59.97 → 56.71 | 16.14 → 14.89 | 14.43 → 11.93 | 24.56 → 22.08 | 9.92 → 11.86 | 17.56 → 15.42 |
| Q9 · 0.50 | 1200.37 → 1180.88 | 451.12 → 437.41 | 76.30 → 80.38 | 0.00 → 0.00 | 345.60 → 333.40 | 44.31 → 43.93 | 91.21 → 91.08 | 112.65 → 112.52 | 236.01 → 254.48 | 99.49 → 95.73 |
| Q9 · 0.55 | 1235.09 → 1221.46 | 478.15 → 468.13 | 74.14 → 90.26 | 0.00 → 0.00 | 375.63 → 376.32 | 41.64 → 56.68 | 104.11 → 104.02 | 128.00 → 127.91 | 205.10 → 213.07 | 99.63 → 104.41 |

Collections and large object heap (LOH) net change are means. The remaining columns show maxima. Tracked state and spill were identical. Peak worker working set rose by 16.5 MiB for Q7 and 15.0 MiB for Q21 at SF 0.1. The largest sampled process tree was 620.9 MiB for the three-query runs and 874.4 MiB for larger Q9.

| Query · SF | Gen 0 | Gen 1 | Gen 2 | LOH Δ MiB | Worker peak MiB | Tracked bytes | Runs | Written bytes | Peak spill bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q7 · 0.1 | 7.40 → 7.45 | 7.40 → 7.45 | 7.40 → 7.45 | 0.020 → 0.000 | 231.8 → 248.3 | 2288718 → 2288718 | 0 → 0 | 0 → 0 | 0 → 0 |
| Q9 · 0.1 | 7.00 → 6.70 | 6.60 → 6.25 | 6.40 → 6.20 | -0.086 → 0.115 | 343.6 → 329.8 | 3757936 → 3757936 | 16 → 16 | 5172368 → 5172368 | 5172368 → 5172368 |
| Q21 · 0.1 | 9.85 → 9.65 | 9.75 → 9.50 | 9.75 → 9.50 | 0.073 → 0.355 | 261.8 → 276.8 | 3221176 → 3221176 | 52 → 52 | 10029544 → 10029544 | 3721504 → 3721504 |
| Q9 · 0.50 | 55.50 → 54.75 | 55.38 → 54.75 | 55.25 → 54.62 | -0.235 → 0.310 | 331.5 → 337.5 | 7324423 → 7324423 | 48 → 48 | 26175976 → 26175976 | 26175976 → 26175976 |
| Q9 · 0.55 | 54.62 → 54.25 | 54.50 → 54.12 | 54.38 → 54.12 | -0.024 → 0.707 | 344.8 → 334.2 | 7889971 → 7889971 | 64 → 64 | 28931224 → 28931224 | 28931224 → 28931224 |

### Repeated comparisons

We repeated Q9 and Q21 on the same cores after the first 72-call comparison. We also repeated Q9 at SF 0.55 with six warm calls instead of four. Each repeat used the same profile count as the original and both orders.

| Query · SF | Calls | Forward | Reverse | Warm | Change | Warm MAD | Cold | CPU | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 · 0.1 | 72 | -4.4% | +1.5% | 129.96 → 127.98 | -1.5% | 27.96 → 30.38 | 269.4 → 258.9 | 148.2 → 149.2 | 27.46 → 26.90 |
| Q21 · 0.1 | 72 | +2.1% | +4.2% | 127.22 → 131.20 | +3.1% | 13.26 → 13.36 | 294.8 → 288.5 | 169.0 → 175.0 | 24.56 → 22.08 |
| Q9 · 0.55 | 6 | +0.6% | +1.1% | 834.42 → 841.58 | +0.9% | 79.58 → 75.03 | 927.7 → 910.2 | 1024.8 → 963.3 | 128.00 → 127.87 |

The Q21 increase recurred in both orders. Its size is comparable with the unchanged-wheel difference but its direction merits investigation. The SF 0.1 Q9 loss reversed. At SF 0.55 both orders remained slower, with the difference narrowing from 11.2% to 0.9%. A forward unchanged-wheel check at that scale moved −4.3%. Separate four-call forward comparisons with the [isolated changes](#isolating-the-changes) gave +1.8% for E and +0.2% for F. The full build's allocation reduction was more repeatable than its CPU result.

## Isolating the changes

We first compared two installations of the same A wheel. Each separate single-change trial used that baseline in both orders. The controls repeated exactly the same engine and changed only the installation path. The last two columns are means from four profiles after the warm calls in each leg.

| Trial | Query | Warm calls | Forward | Reverse | Warm ms | Change | Cold ms | CPU ms | Allocation MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| AA | Q7 | 32 | +0.6% | +1.8% | 59.08 → 59.80 | +1.2% | 236.9 → 241.5 | 72.6 → 74.8 | 4.87 → 4.87 |
| AA | Q9 | 32 | +2.4% | -11.1% | 168.25 → 160.78 | -4.4% | 276.2 → 280.1 | 241.5 → 227.1 | 27.47 → 27.47 |
| AA | Q21 | 32 | -7.0% | +1.8% | 135.39 → 131.75 | -2.7% | 300.4 → 307.6 | 218.4 → 213.3 | 24.57 → 24.58 |
| B | Q9 | 24 | +12.2% | +8.7% | 150.16 → 165.81 | +10.4% | 270.3 → 302.3 | 288.9 → 236.5 | 27.48 → 27.04 |
| B | Q21 | 24 | +8.1% | -0.0% | 129.49 → 134.68 | +4.0% | 299.6 → 302.8 | 207.5 → 229.7 | 24.56 → 23.25 |
| C | Q7 | 32 | +5.4% | +1.6% | 61.17 → 63.34 | +3.6% | 236.5 → 221.6 | 73.1 → 73.0 | 4.87 → 4.88 |
| D | Q21 | 72 | -0.7% | +1.8% | 134.21 → 134.90 | +0.5% | 305.3 → 309.5 | 172.2 → 157.6 | 24.56 → 22.08 |
| E | Q9 | 32 | +2.7% | -0.8% | 155.29 → 156.71 | +0.9% | 283.9 → 276.1 | 223.3 → 223.5 | 27.47 → 26.90 |
| F | Q7 | 32 | -3.0% | -25.7% | 70.09 → 58.65 | -16.3% | 244.5 → 247.7 | 72.1 → 73.7 | 4.87 → 4.87 |

### Q21 compact replay

Keep D. The [compact key set](../../src/RePark/Operators/Joins/CompactJoinKeySet.cs) reserves the usual table before trying the shared array pool. Only initial replay hints for 4,096 through 32,768 slots qualify. A larger rental goes back immediately and the existing exact allocation supplies the table. An accepted array is cleared before use and on return. Growth transfers keys before returning the old table. A failed replacement releases only the new reservation and rental. Partition admission, maximum state rows and worker idle cache settings are unchanged. The shared runtime pool may retain returned storage.

At SF 0.1 the two proven-unique builds used 162,314 rows across 16 partitions. Another eight partitions replayed 72,884 rows by counting matches. D reduced join self allocation from 14.43 to 11.93 MiB per profile and GC pauses from 17.9 to 14.6 ms. The change in warm elapsed time was small and changed direction by order. Track [the entire worker session](#q21-worker-lifetime) separately.

### Q9 indexed replay

Keep the allocation saving from E. A build with all unique keys does not need a duplicate chain. The [index](../../src/RePark/Operators/Joins/IndexedJoinReplay.cs) stores the payload position directly. On the first duplicate it initializes circular links for the unique prefix, including when a reused buffer contains links from a previous partition. Later rows extend the chains in build order. The memory reservation still covers the worst case and replay never lends the output a view of the index.

The E trial used separate Int32 and Int64 dispatch and the default compilation policy. It removed 0.57 MiB of worker allocation at SF 0.1, with mixed timings. Z uses one typed dispatch and optimizes the non-null insertion loop on first use. It also handles the single-match probe explicitly. Nullable payloads and composite keys retain the checked reader. Larger date lookups already reused the storage for adjacent partitions, limiting the additional saving there.

### Q7 startup

The baseline compiled three full [fixed-width gathers](../../src/RePark/Arrow/ArrowValues.cs) on first use. The JIT summary recorded 2,191, 2,186 and 2,248 bytes of generated code for Int64, Int32 and Int128. C removed forced optimization from the whole gather. Fresh Q7 slowed in both orders of the first-action test. F optimized only the non-null copy loop, with 154, 154 and 187 bytes of code respectively. The published gather still handles cancellation, allocation, validity, missing indices, offsets and exact decimal bits. Z includes F.

Each mode starts a separate worker per sample. Fresh includes startup. Prestarted parses first. Prestarted with counters (`prestarted_runtime`) also primes the runtime observer. Each sample includes a first action and two warm actions. Times are pooled medians in ms, with warm medians computed within worker first. The order columns show the first-action change for the first and second groups of four legs. The repeat starts with Z. Compilation time includes concurrent work.

| Trial | Start | Workers per build | First order | Second order | First action | First pull | Warm | JIT | Allocated MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| C | fresh | 12 | +15.3% | +4.6% | 225.57 → 256.28 | 224.43 → 253.92 | 57.40 → 59.36 | — | — |
| C | prestarted | 12 | -0.6% | -6.6% | 203.59 → 193.52 | 202.92 → 192.58 | 54.13 → 63.10 | — | — |
| C | prestarted_runtime | 12 | -6.0% | +1.1% | 198.85 → 185.84 | 197.15 → 184.76 | 53.86 → 60.41 | 48.22 → 40.60 | 6.39 → 6.39 |
| F | fresh | 16 | -3.2% | -13.7% | 245.20 → 224.60 | 244.19 → 223.20 | 55.37 → 52.03 | — | — |
| F | prestarted | 16 | -8.1% | -7.1% | 205.13 → 189.78 | 204.32 → 188.87 | 59.18 → 52.07 | — | — |
| F | prestarted_runtime | 16 | -8.5% | -0.1% | 193.25 → 183.67 | 192.68 → 182.52 | 53.86 → 56.44 | 50.85 → 40.64 | 6.39 → 6.39 |
| Z | fresh | 16 | +1.1% | -1.1% | 236.99 → 236.56 | 235.46 → 235.21 | 53.79 → 52.64 | — | — |
| Z | prestarted | 16 | -1.0% | -5.1% | 199.03 → 191.34 | 198.33 → 190.64 | 53.29 → 52.68 | — | — |
| Z | prestarted_runtime | 16 | +0.6% | -6.1% | 191.20 → 184.85 | 190.55 → 184.15 | 52.11 → 54.29 | 50.38 → 43.74 | 6.39 → 6.39 |
| Z repeat | fresh | 20 | -5.2% | -3.3% | 247.77 → 236.09 | 246.76 → 234.76 | 57.09 → 55.86 | — | — |
| Z repeat | prestarted | 20 | -3.7% | -2.5% | 208.41 → 200.02 | 207.76 → 199.27 | 55.51 → 54.40 | — | — |
| Z repeat | prestarted_runtime | 20 | -5.2% | +1.3% | 199.88 → 197.63 | 199.14 → 196.94 | 55.88 → 55.65 | 51.48 → 45.10 | 6.40 → 6.39 |

The isolated F result saved 20.60 ms fresh. Z saved only 0.43 ms in the first comparison on CPUs 4–7 and 11.68 ms on repeat on CPUs 0–3. Prestarted actions improved by 7.69 and 8.39 ms. Both sets of observed workers spent about 6 ms less compiling. The first Z comparison's largest sampled process tree was 603.0 MiB and the repeat peaked at 577.1 MiB. The size of the fresh-worker benefit remains uncertain.

### Smaller file buffers

Drop B. Reducing the 32 KiB stream buffer to 4 KiB only for join replay saved 0.44 MiB for Q9 and 1.31 MiB for Q21 per worker profile. Q9 warm time rose in both orders and Q21 profiles used more CPU. Keep the current reader, partition writer and 4,096-row probe cap.

## Q21 worker lifetime

The [cold action driver](tpch_cold_actions.py) followed 96 warm calls on each worker after an initial query. A Z Z A gave two workers per build per start mode. Fresh workers started with that initial query. Prestarted workers parsed first. Observed workers also primed runtime counters. The first three columns average each worker's median for the selected window. The other columns are per-action means in observed workers. RSS was sampled after each call.

| Calls | Fresh | Prestarted | Observed | CPU | JIT | GC pause | Allocated MiB | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1–10 | 135.4 → 114.0 | 127.8 → 135.3 | 124.3 → 121.0 | 197.5 → 182.5 | 21.1 → 9.1 | 15.4 → 14.4 | 24.9 → 22.5 | 184.0 → 186.0 |
| 11–32 | 128.0 → 137.2 | 143.7 → 135.7 | 148.8 → 139.9 | 240.2 → 225.9 | 42.3 → 38.4 | 15.8 → 14.5 | 24.8 → 22.4 | 216.0 → 218.1 |
| 33–48 | 131.6 → 141.4 | 139.0 → 128.4 | 151.0 → 139.5 | 265.3 → 240.6 | 63.0 → 54.9 | 15.9 → 14.5 | 24.8 → 22.3 | 225.0 → 226.7 |
| 49–72 | 120.5 → 114.7 | 119.6 → 117.1 | 123.2 → 115.0 | 214.2 → 199.2 | 47.4 → 36.9 | 15.2 → 13.5 | 24.8 → 22.3 | 239.1 → 234.6 |
| 73–96 | 104.1 → 104.7 | 108.6 → 108.3 | 105.4 → 103.0 | 203.3 → 197.7 | 61.5 → 58.0 | 14.1 → 13.0 | 24.8 → 22.3 | 238.1 → 234.5 |
| 1–96 | 123.2 → 120.1 | 125.0 → 122.5 | 130.9 → 121.5 | 224.2 → 210.1 | 49.6 → 42.6 | 15.2 → 13.9 | 24.8 → 22.4 | 225.5 → 224.4 |

During calls 49–72 the two A workers averaged 192.5 and 235.8 ms of CPU per action. Z averaged 194.6 and 203.8 ms. One pairing improved and one was close. Allocation fell across every window. The largest observed RSS across all modes changed from 252.3 to 255.9 MiB. The sampled process tree peaked at 576.7 MiB.

## Where replay spends CPU

Two disposable diagnostic builds instrumented the [compact and counted loops](../../src/RePark/Operators/Joins/CompactJoinReplay.cs), [indexed replay](../../src/RePark/Operators/Joins/IndexedJoinReplay.cs) and [Arrow reads](../../src/RePark/Operators/Joins/JoinProbe.cs). Each build ran twice in A Z Z A order. We discarded the initial and first warm action, then profiled 96 times per worker. The indices here count profiles. Continuous profiling changes execution and compilation timing.

Build and probe are CPU time on the driving thread, summed over partitions per action. Build includes reading keys and constructing the index. Probe includes lookup, selection, output and frame disposal, with timing suspended while yielding results. Read is the subset spent in successful IPC batch reads on both sides. The remaining columns are profile metrics including all worker threads for CPU, JIT and GC. Join self and reader wait are elapsed times.

| Query | Profiles | Frames | Build | Probe | Read | Worker CPU | JIT | Join self | Reader wait | GC pause |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q21 | 1–10 | 155.00 → 155.00 | 7.03 → 6.53 | 5.79 → 6.53 | 3.49 → 2.94 | 201.0 → 196.1 | 16.5 → 12.1 | 47.6 → 50.2 | 16.8 → 15.5 | 18.4 → 17.8 |
| Q21 | 11–32 | 155.00 → 155.00 | 7.08 → 7.13 | 8.51 → 9.55 | 3.23 → 4.05 | 240.5 → 244.6 | 43.4 → 43.7 | 59.9 → 64.6 | 14.8 → 16.2 | 19.2 → 18.8 |
| Q21 | 33–48 | 155.00 → 155.00 | 8.03 → 7.32 | 8.95 → 8.15 | 3.69 → 2.98 | 251.4 → 260.2 | 46.6 → 44.0 | 62.6 → 64.4 | 16.2 → 13.8 | 19.1 → 19.6 |
| Q21 | 49–72 | 155.00 → 155.00 | 7.30 → 6.75 | 5.43 → 4.55 | 2.85 → 2.00 | 220.8 → 237.2 | 39.4 → 51.1 | 46.5 → 47.5 | 15.1 → 14.9 | 17.8 → 17.4 |
| Q21 | 73–96 | 155.00 → 155.00 | 6.58 → 6.01 | 2.61 → 2.46 | 2.24 → 1.46 | 212.6 → 199.9 | 56.6 → 46.0 | 33.5 → 33.4 | 18.7 → 15.1 | 16.9 → 15.6 |
| Q21 | 1–96 | 155.00 → 155.00 | 7.16 → 6.72 | 6.05 → 5.98 | 2.99 → 2.60 | 226.3 → 229.1 | 43.4 → 42.9 | 49.1 → 51.0 | 16.3 → 15.1 | 18.2 → 17.7 |
| Q9 | 1–10 | 136.00 → 136.00 | 4.85 → 5.02 | 10.29 → 8.59 | 3.82 → 3.82 | 199.5 → 193.8 | 14.0 → 11.6 | 72.3 → 67.2 | 11.5 → 12.6 | 16.8 → 16.0 |
| Q9 | 11–32 | 136.00 → 136.00 | 5.32 → 5.37 | 13.21 → 14.04 | 4.33 → 4.42 | 252.8 → 251.1 | 44.1 → 36.9 | 92.5 → 97.5 | 11.9 → 12.5 | 20.1 → 20.5 |
| Q9 | 33–48 | 136.00 → 136.00 | 7.85 → 7.86 | 16.44 → 17.50 | 5.54 → 5.29 | 295.9 → 308.9 | 68.9 → 66.7 | 115.2 → 124.5 | 15.8 → 16.2 | 23.4 → 23.7 |
| Q9 | 49–72 | 136.00 → 136.00 | 7.12 → 7.00 | 9.99 → 10.04 | 4.85 → 4.82 | 222.9 → 223.7 | 44.2 → 45.4 | 74.1 → 76.2 | 17.2 → 17.4 | 18.4 → 18.7 |
| Q9 | 73–96 | 136.00 → 136.00 | 5.43 → 4.89 | 6.27 → 6.45 | 3.40 → 3.27 | 185.4 → 175.5 | 46.3 → 43.5 | 52.1 → 48.8 | 17.3 → 23.1 | 15.2 → 16.3 |
| Q9 | 1–96 | 136.00 → 136.00 | 6.17 → 6.04 | 10.90 → 11.15 | 4.38 → 4.31 | 230.1 → 229.0 | 45.7 → 43.0 | 79.5 → 81.3 | 15.2 → 17.0 | 18.7 → 19.1 |

### Q21 by worker

Compact and counted replay below each include build and probe. The last two columns compare CPU per action for the first pair of workers and then the second pair, normalized to A → Z. The two joins together allocated 7.49 → 5.01 MiB per action on the driving thread, including 1.68 MiB in IPC reads on both builds.

| Profiles | Compact CPU | Counted CPU | First pair worker CPU | Second pair worker CPU |
| --- | ---: | ---: | ---: | ---: |
| 1–10 | 7.7 → 7.3 | 5.2 → 5.7 | 199.6 → 192.7 | 202.3 → 199.4 |
| 11–32 | 8.6 → 9.2 | 7.0 → 7.5 | 237.3 → 235.2 | 243.7 → 254.1 |
| 33–48 | 9.0 → 8.0 | 8.0 → 7.5 | 234.8 → 255.3 | 268.0 → 265.1 |
| 49–72 | 6.9 → 5.8 | 5.8 → 5.5 | 223.9 → 234.0 | 217.8 → 240.4 |
| 73–96 | 5.4 → 4.5 | 3.8 → 4.0 | 212.1 → 205.5 | 213.1 → 194.2 |
| 1–96 | 7.3 → 6.8 | 5.9 → 6.0 | 223.3 → 226.4 | 229.3 → 231.8 |

For profiles 49–72, replay CPU fell by about 1.4 ms. Whole-worker CPU rose by 16.4 ms and compilation by 11.7 ms. In the [ordinary 96-call sessions](#q21-worker-lifetime), whole-worker CPU fell by 15.0 ms in that window and compilation by 10.5 ms. The measurements support retaining the allocation reduction. They leave the cause of the variable mid-session CPU cost open.

### Q9 at 24 and 32 partitions

At SF 0.1 the indexed path handled 150,000 build rows and 32,160 probes. The driving thread allocated 9.95 → 9.38 MiB across replay, including 0.71 MiB in frame reads. SF 0.50 used 750,000 build rows and 160,635 probes. SF 0.55 used 825,000 build rows and 176,081 probes. These larger comparisons each used two workers per build and six successive profiles after one initial and one warm action. Frame counts include both build and probe. Allocation here covers only the instrumented intervals.

| SF | Partitions | Frames | Build CPU | Probe CPU | Read CPU | Allocated MiB | Read MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.50 | 24 | 1296 → 1296 | 27.25 → 33.51 | 71.55 → 63.61 | 39.46 → 44.24 | 23.50 → 23.50 | 3.55 → 3.55 |
| 0.55 | 32 | 1792 → 1792 | 36.06 → 37.75 | 70.16 → 75.78 | 50.13 → 52.16 | 27.49 → 27.49 | 4.92 → 4.92 |

Payload buffers were already reusable across these larger partitions. The first setup of reusable storage occurs outside the measured build interval. Frame reads still consume a large share of replay CPU. The 32-partition trial had higher driving-thread build and probe costs. Treat the modest reduction in whole-worker CPU from the separate timed matrices as inconclusive.

## All 22 queries

Each leg used one cold action, two warm actions and one later profile. Serial used one core, lane and reader, 256 MiB tracked memory, 1,000,000 state rows and no spill. The bounded runs used the same limits as the [focused comparisons](#focused-comparisons). Sums use unrounded values. Serial warm sums changed by +1.6% forward and −3.1% reverse. Bounded warm sums changed by −1.4% forward and less than +0.1% reverse.

| Query | Serial warm | Serial cold | Bounded warm | Bounded cold |
| --- | ---: | ---: | ---: | ---: |
| Q1 | 68.2 → 69.3 (+1.5%) | 219.9 → 207.6 (-5.6%) | 53.3 → 53.6 (+0.5%) | 203.3 → 196.4 (-3.4%) |
| Q2 | 22.1 → 20.3 (-8.1%) | 212.4 → 196.4 (-7.5%) | 62.5 → 66.4 (+6.3%) | 246.0 → 233.4 (-5.1%) |
| Q3 | 44.4 → 42.6 (-4.1%) | 228.1 → 227.3 (-0.3%) | 49.7 → 53.7 (+8.2%) | 231.2 → 215.1 (-7.0%) |
| Q4 | 28.5 → 28.8 (+0.9%) | 196.9 → 190.2 (-3.4%) | 25.6 → 30.8 (+20.3%) | 209.2 → 210.2 (+0.5%) |
| Q5 | 44.9 → 41.5 (-7.4%) | 234.2 → 217.9 (-6.9%) | 46.7 → 50.0 (+7.0%) | 220.5 → 220.5 (+0.0%) |
| Q6 | 31.1 → 29.0 (-6.9%) | 168.7 → 163.4 (-3.2%) | 36.5 → 41.9 (+14.9%) | 172.8 → 180.5 (+4.5%) |
| Q7 | 51.4 → 49.6 (-3.6%) | 255.9 → 241.0 (-5.8%) | 60.1 → 53.6 (-10.7%) | 246.4 → 236.3 (-4.1%) |
| Q8 | 60.7 → 60.9 (+0.4%) | 251.0 → 233.8 (-6.8%) | 43.9 → 47.8 (+8.9%) | 253.1 → 249.9 (-1.2%) |
| Q9 | 78.5 → 79.1 (+0.9%) | 262.8 → 255.9 (-2.6%) | 131.6 → 116.5 (-11.5%) | 295.4 → 278.1 (-5.9%) |
| Q10 | 71.0 → 77.1 (+8.6%) | 265.6 → 270.3 (+1.8%) | 87.7 → 82.5 (-5.9%) | 275.6 → 257.6 (-6.6%) |
| Q11 | 28.9 → 32.2 (+11.4%) | 210.5 → 207.3 (-1.6%) | 46.1 → 43.9 (-4.7%) | 217.5 → 209.0 (-3.9%) |
| Q12 | 50.0 → 49.3 (-1.4%) | 225.1 → 220.8 (-1.9%) | 40.5 → 39.3 (-2.8%) | 236.0 → 223.7 (-5.2%) |
| Q13 | 66.1 → 57.7 (-12.7%) | 172.2 → 154.3 (-10.4%) | 71.1 → 77.7 (+9.2%) | 194.7 → 197.4 (+1.4%) |
| Q14 | 38.2 → 39.7 (+3.9%) | 209.2 → 210.5 (+0.6%) | 54.5 → 49.5 (-9.2%) | 206.8 → 205.8 (-0.5%) |
| Q15 | 26.1 → 27.6 (+5.8%) | 188.8 → 197.5 (+4.6%) | 24.2 → 23.2 (-4.2%) | 181.7 → 188.4 (+3.7%) |
| Q16 | 15.4 → 15.8 (+2.5%) | 184.1 → 187.1 (+1.6%) | 57.1 → 59.6 (+4.4%) | 226.0 → 221.5 (-2.0%) |
| Q17 | 64.0 → 60.3 (-5.9%) | 243.8 → 245.6 (+0.7%) | 82.3 → 81.8 (-0.6%) | 243.1 → 251.4 (+3.4%) |
| Q18 | 49.1 → 49.8 (+1.6%) | 230.9 → 227.5 (-1.5%) | 105.2 → 98.1 (-6.7%) | 257.3 → 250.4 (-2.7%) |
| Q19 | 70.7 → 71.9 (+1.6%) | 232.6 → 226.0 (-2.9%) | 54.3 → 51.8 (-4.7%) | 224.9 → 222.5 (-1.1%) |
| Q20 | 47.7 → 48.8 (+2.3%) | 221.2 → 212.0 (-4.2%) | 56.1 → 60.5 (+8.0%) | 235.7 → 233.3 (-1.0%) |
| Q21 | 71.9 → 72.1 (+0.2%) | 280.3 → 261.2 (-6.8%) | 132.3 → 127.3 (-3.8%) | 310.3 → 317.1 (+2.2%) |
| Q22 | 38.3 → 35.7 (-7.0%) | 206.3 → 191.5 (-7.2%) | 38.6 → 41.0 (+6.2%) | 213.0 → 198.2 (-7.0%) |
| Sum | 1067.2 → 1059.0 (-0.8%) | 4900.6 → 4745.1 (-3.2%) | 1359.9 → 1350.8 (-0.7%) | 5100.7 → 4996.6 (-2.0%) |

Summing mean profile CPU across the 22 queries gave 1,064.99 → 1,040.12 ms serial and 1,978.14 → 2,000.45 ms bounded. Managed allocation changed from 189.34 to 188.90 MiB serial and 186.32 to 183.85 MiB bounded. Peak tracked bytes, spill runs, bytes written and peak spill matched per query. Serial peak tracked memory was 58.46 MiB. Bounded peak tracked memory was 8.45 MiB with 4.93 MiB peak spill and 22,162,480 bytes written. The largest sampled suite process tree was 640.5 MiB.

For prioritization, compare Z against DuckDB mean warm medians across the same eight legs in each mode. DuckDB used one or four threads and a 512 MB memory limit. RePark includes the Python worker boundary and different memory limits. The largest bounded gaps were Q21 (127.28 vs 25.16 ms), Q9 (116.50 vs 24.83 ms) and Q18 (98.10 vs 19.38 ms). The largest serial gaps were Q19 (71.88 vs 25.43 ms), Q10 (77.07 vs 35.53 ms) and Q1 (69.27 vs 29.26 ms).

### Other regressions

We checked each query that slowed in both orders, plus Q4, Q10 and Q11. Each group ran against the same wheel first and then Z in both orders. Bounded used 16 warm calls and three later profiles. Serial used 12 calls and two profiles.

| Query | A/AA warm | Forward | Reverse | Warm | Change | MAD | CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Bounded Q4 | +7.7% | +5.8% | -1.2% | 22.68 → 23.22 | +2.4% | 1.82 → 2.04 | 45.2 → 52.5 |
| Bounded Q5 | -1.4% | +0.6% | +5.7% | 51.34 → 53.00 | +3.2% | 9.88 → 6.22 | 123.7 → 120.4 |
| Bounded Q6 | +8.1% | +28.5% | +2.0% | 32.24 → 36.74 | +14.0% | 4.92 → 5.38 | 39.2 → 40.0 |
| Bounded Q8 | +0.2% | -1.4% | -10.8% | 43.57 → 40.91 | -6.1% | 2.24 → 1.63 | 84.0 → 76.8 |
| Serial Q9 | -2.7% | -0.8% | +0.2% | 67.79 → 67.58 | -0.3% | 1.13 → 1.40 | 69.8 → 67.8 |
| Serial Q10 | -3.9% | +0.3% | +0.3% | 58.24 → 58.42 | +0.3% | 0.96 → 1.36 | 61.3 → 62.8 |
| Serial Q11 | +1.8% | +2.1% | +0.8% | 24.91 → 25.27 | +1.5% | 0.66 → 1.16 | 22.1 → 22.0 |
| Serial Q14 | -21.1% | -3.4% | +0.4% | 33.60 → 33.07 | -1.6% | 0.70 → 0.78 | 35.2 → 35.3 |
| Serial Q15 | -0.6% | +3.3% | -0.9% | 22.94 → 23.21 | +1.2% | 0.58 → 0.57 | 25.2 → 24.8 |

Q6 varied by order and remained slower in both comparisons. Q5 also lost time in both orders. Repeat the scan and sparse filter controls on quiet cores before promotion. Q4 kept the [previous allocation saving](typed-join-inputs-and-decimal-reduction.md#q4-existence-probe) with 1.07 → 1.06 MiB per profile but used more CPU. Q8 reversed and the longer serial differences were all within 2%.

## Verification and resource limits

All 4,364 Release .NET tests passed. The [compact replay tests](../../tests/RePark.Tests/CompactJoinKeySetTests.cs) cover growth at the exact hint boundary, reused storage and independent live tables. The [indexed join tests](../../tests/RePark.Tests/ArrowJoinSpillTests.cs) alternate unique partitions with late duplicate chains and nullable payloads. The [gather tests](../../tests/RePark.Tests/ArrowValidityTests.cs) check repeated selections from sliced buffers at three widths, cancellation, missing positions and exact output bytes after source disposal.

The installed native Iceberg smoke check passed. The initial Python run passed 2,746 cases. Java 11 could not start Spark for 37 cases. All 58 tests in the four affected files passed on OpenJDK 21. Matching the reports by test name and class confirmed passing results for all 2,783 distinct cases, including 495 benchmark tests.

Across 202 verified workload files, the per-table input hashes at each scale and per-query output columns, row counts and schemas matched. The harness compared results with DuckDB. All 2,345 profiles ended with zero outstanding tracked memory, spill and reader reservations. The worker-lifetime and first-action samples kept their worker PID throughout each session and left no spill files.

All data tests used loopback isolation, synthetic inputs and disposable storage. Builds, installations, data, spills and logs were on executable tmpfs. The supervisor sampled at 250 ms with floors of 52 GiB available RAM and 25 GiB free per filesystem. Across 112 successful jobs, one job's largest sampled child tree was 3.42 GiB, available host RAM stayed above 96.8 GiB and free space stayed above 58.4 GiB on the workspace volume and 57.4 GiB on tmpfs. Host swap-out did not increase during the checks. Physical SSD writes were not measured.

## Reproduction

Use the [RAM-backed workflow](ram-backed-analytical-checks.md#reproduce-safely-on-linux) with the reserves above and the [measure function and bounded array](short-scans-and-order-lookups.md#reproduction). Use SDK 11.0.100, .NET 11, Python 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and its matching TPC-H extension. Build in separate clean trees with `dotnet restore RePark.slnx --locked-mode` and `python scripts/build_wheel.py --no-isolation` using build 1.6.1 and setuptools 84.2.1. The installed Linux x64 wheels report RePark .NET 0.100.0. The A wheel reproduced the previous digest. Set label variables to absolute installed interpreter paths. AA uses a second installation of A.

| Label | Revision or trial | Wheel SHA-256 |
| --- | --- | --- |
| A | `1fd4b36` | `55f05ce8a9e6188ff718fd4df459dc076bde2d329ec327ad85d8950d7ef88650` |
| B | 4 KiB join replay file buffer | `d715f28c7e7365a7384da2ab04ab8cfe0560c68f5a41b1867839c5cd5f9b8a90` |
| C | Published fixed-width gather | `da4b1052b9b6a2e2f516b7ee89e1e1a7dd75ec27d625c2d6a23248fdc61d6566` |
| D | `2dbac06`, compact table reuse | `c807fdf3b755040211d03629b00fc9dbb822a42d73152f2ea1e3b7664df3a06b` |
| E | Delayed duplicate links, initial trial | `bd704f73b47264b6a548a32eb0ec712652849c04bbe00fdc3c007eb67ee1f9cb` |
| F | `050fc81` gather change alone | `eabda44a6a425a574ea775f171b8ab205aeeb662c55ab7e5da7cf6470ff69c83` |
| Z | `050fc81`, combined | `65c10f4d8bc4f0d17fd0272c033a7703c80b51ef5ec9427bb17eb09c5f217f91` |
| TA | A with diagnostic timers | `89206fbb0a8f08cb2522d25e9162d7102d8b27513b7292276d957f0c29269287` |
| TZ | Z with diagnostic timers | `7ba97d7270c855022d8a1c3e65c4e810a644acbe01b9d5c92b0f075e86c85bd6` |

Use fresh output names, swap interpreters and reverse explicit multi-query lists to repeat in reverse order. Each measure command uses one session per leg. No runtime, resource or tiering defaults changed.

```bash
cpus=(8 9 10 11)
measure focus "$A" "$Z" .1 1 72 5 "${bounded[@]}" --queries 21,9,7 --schema-timings
measure repeat "$A" "$Z" .1 1 72 5 "${bounded[@]}" --queries 9,21 --schema-timings
cpus=(20 21 22 23)
measure big50 "$A" "$Z" .50 1 4 2 "${bounded[@]}" --queries 9 --schema-timings
measure big55 "$A" "$Z" .55 1 4 2 "${bounded[@]}" --queries 9 --schema-timings
measure confirm55 "$A" "$Z" .55 1 6 2 "${bounded[@]}" --queries 9 --schema-timings
cpus=(0 1 2 3)
measure full "$A" "$Z" .1 1 2 1 "${bounded[@]}" --schema-timings
measure regress "$A" "$Z" .1 1 16 3 "${bounded[@]}" --queries 4,5,6,8 --schema-timings
cpus=(4)
measure serial "$A" "$Z" .1 1 2 1 --mode serial --schema-timings
measure sreg "$A" "$Z" .1 1 12 2 --mode serial --queries 9,10,11,14,15 --schema-timings
```

Repeat regress, sreg and big55 in forward order using A and AA. For the 32-call A/AA control use CPUs 12–15, four profiles and Q21,9,7 in both orders. Use the same cores for the 72-call A/AA control with five profiles in forward order. For the [individual trials](#isolating-the-changes), use the warm calls in the table, four profiles and both orders at SF 0.1. B used Q21,9 on CPUs 8–11, C and F used Q7 on 4–7, D used Q21 on 16–19 and E used Q9 on 20–23. Also repeat big55 in forward order with A/E and A/F on CPUs 16–19.

```bash
limits=(--batch-size 8192 --execution-parallelism 4 --parquet-parallelism 4
        --max-memory-bytes 67108864 --max-state-rows 32768 --max-spill-bytes 1073741824)
run_checked life-a1 taskset -c 16-19 "$A" -m tools.benchmarks.tpch_cold_actions \
    "${limits[@]}" --scale-factor .1 --query 21 --runs 1 --warm-repeats 96 \
    --worker-totals --worker-residency --worker-runtime-deltas --output "$scratch/life-a1.json"
run_checked diag-a1 taskset -c 12-15 "$TA" -m tools.benchmarks.tpch \
    "${limits[@]}" --scale-factor .1 --queries 21 --runs 1 --warm-repeats 1 \
    --profile-repeats 96 --output "$scratch/diag-a1.json"
```

Repeat life in A Z Z A order. For Q7 use `--query 7 --warm-repeats 2` on CPUs 4–7. Run A X X A X A A X with X set to C and three runs, then F and Z with four runs each. For the repeat use CPUs 0–3 in Z A A Z A Z Z A order with five runs. To inspect gather compilation separately, run the diag command for Q7 with A, C and F on CPUs 4–7 with one profile. Before each interpreter put `env DOTNET_JitDisasmSummary=1 DOTNET_JitStdOutFile="$scratch/unique-name.txt"` using separate log names. Exclude trace timings.

For diagnostic builds only, follow the [driving-thread procedure](worker-pair-buffers-and-replay.md#driving-thread-cpu). Use Linux `clock_gettime(CLOCK_THREAD_CPUTIME_ID)` and `GC.GetAllocatedBytesForCurrentThread()`. Start at compact replay creation, counted dictionary construction or indexed replay entry after outer buffer setup. Switch to probe before constructing key-only output or opening the indexed probe. Count successful `ReadNextRecordBatch` calls inside both intervals. Pause before each output yield and resume after it. Record one row per partition after the final drain and sum by action. Repeat diag for Q21 and Q9 separately in TA TZ TZ TA order. For Q9 at SF 0.50 and 0.55 use six profiles and CPUs 5,6,7,32. These temporary timers and logs are excluded from the production wheels.
