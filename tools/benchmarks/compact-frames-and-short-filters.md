# Compact replay, date joins and first actions

The [previous study](replay-and-overflow-routing.md) flagged Q21 compact replay CPU, Q9 warm latency with eight partitions, the first Q17 action and serial Q19. We compared the installed Python wheels on generated TPC-H data. All execution changes are in C#.

- **Q21** used 31.6% less driving-thread CPU for unique-key replay at profiles 49–72. Warm latency over calls 49–72 fell 5.5%. The [worker measurements](#q21-process-cpu) still depend on how the query is observed.

- **Q9** at eight partitions allocated 11.17 MiB less per action. Warm latency fell 4.8% over 48 calls but rose 11.6% in a separate 12-call check. The [longer checks](#longer-checks) also flag Q6.

- **Q17** improved 3.4% in the dedicated fresh-worker sample and was flat with a prestarted worker. First actions in the smaller session comparison moved the other way. Spill sizes stayed the same.

- **Q19** improved 7.9% in serial at SF 0.1 and 6.1% at SF 0.25. Serial Q12 rose 1.9% at SF 0.1 and was nearly flat at SF 0.25.

Keep these changes for the replay, allocation and filter improvements. Across [all 22 queries](#all-22-queries) the sum of warm medians rose 3.0% bounded and fell 0.8% serial. Bounded worker allocation fell 6.2%.

## Combined results

A is `9b49eba` and Z is `0aeec13`. Each row compares A → Z. Fwd runs A Z Z A and Rev runs Z A A Z. Explicit query lists are reversed in Rev. Negative changes mean lower costs. Times are in ms and sizes in MiB unless noted. Bounded uses four cores with spill to RAM. Serial uses one core with spill disabled.

Each build has four sessions per query and scale factor (SF). Warm and MAD average the within-session median and median absolute deviation. Cold averages the first action in each new query session after setup. CPU and allocation average separate profiles taken after the timed calls in the same worker. Percentages use unrounded numbers.

| Mode and SF | Query | Fwd | Rev | Warm | Change | MAD | Cold | Worker CPU | Worker allocation |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| bounded 0.1 | Q21 | -3.8% | -0.2% | 115.59 → 113.25 | -2.0% | 14.48 → 15.53 | 291.4 → 286.9 | 153.0 → 160.3 | 18.76 → 18.76 |
| bounded 0.1 | Q17 | -2.8% | -1.5% | 62.95 → 61.59 | -2.2% | 8.41 → 7.35 | 187.3 → 199.1 | 123.0 → 122.3 | 2.38 → 2.38 |
| bounded 0.1 | Q9 | -7.4% | -2.0% | 154.00 → 146.63 | -4.8% | 22.86 → 18.34 | 267.5 → 261.2 | 197.9 → 173.1 | 26.65 → 15.48 |
| bounded 0.50 | Q9 | +6.3% | -4.4% | 679.01 → 685.26 | +0.9% | 25.70 → 67.78 | 715.8 → 708.0 | 996.8 → 921.4 | 70.13 → 70.31 |
| bounded 0.55 | Q9 | +0.2% | -4.7% | 728.29 → 710.99 | -2.4% | 42.15 → 38.52 | 780.7 → 843.7 | 1127.6 → 1127.4 | 77.64 → 77.53 |
| bounded 0.25 | Q17 | -13.1% | -18.2% | 350.55 → 294.98 | -15.9% | 29.51 → 10.30 | 425.2 → 411.0 | 675.6 → 616.3 | 40.25 → 40.31 |
| bounded 0.50 | Q17 | +5.1% | +9.5% | 962.35 → 1032.08 | +7.2% | 84.30 → 160.57 | 817.6 → 850.6 | 1199.4 → 1152.9 | 85.62 → 85.52 |
| serial 0.1 | Q6 | -0.8% | -0.9% | 27.29 → 27.05 | -0.9% | 0.43 → 0.34 | 158.7 → 160.7 | 28.9 → 28.8 | 0.24 → 0.24 |
| serial 0.1 | Q12 | +1.7% | +2.1% | 45.48 → 46.35 | +1.9% | 1.15 → 0.85 | 212.5 → 211.9 | 45.3 → 46.1 | 1.84 → 1.84 |
| serial 0.1 | Q16 | +2.4% | -1.7% | 12.83 → 12.88 | +0.4% | 0.50 → 0.58 | 176.7 → 179.2 | 11.7 → 11.8 | 2.89 → 2.89 |
| serial 0.1 | Q17 | +0.9% | +1.2% | 56.56 → 57.15 | +1.0% | 1.50 → 1.73 | 231.5 → 218.1 | 57.5 → 59.0 | 18.78 → 18.77 |
| serial 0.1 | Q19 | -5.2% | -10.4% | 69.73 → 64.21 | -7.9% | 1.20 → 0.73 | 222.6 → 213.5 | 73.4 → 68.1 | 2.52 → 2.53 |
| serial 0.25 | Q19 | -4.7% | -7.5% | 162.33 → 152.37 | -6.1% | 2.93 → 1.10 | 320.2 → 300.8 | 167.1 → 156.0 | 6.27 → 6.27 |
| serial 0.25 | Q12 | +0.3% | -0.6% | 104.78 → 104.61 | -0.2% | 1.63 → 1.43 | 277.3 → 279.8 | 105.2 → 104.3 | 5.39 → 5.39 |
| bounded 0.50 repeat | Q17 | -1.0% | -6.8% | 772.26 → 740.84 | -4.1% | 144.48 → 181.09 | 870.0 → 817.2 | 946.6 → 910.3 | 85.36 → 85.51 |

The schema and first pull columns are cumulative from cold action start. Python measures the warm conversion. Join chain and scan pipeline are operator self times. They can overlap with compilation, GC and other worker activity. Zero means that operator recorded no time in the profile.

| Mode and SF | Query | Schema | First pull | Python | Join chain | Scan pipeline | JIT | GC pause |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| bounded 0.1 | Q21 | 74.7 → 75.2 | 290.5 → 286.1 | 0.08 → 0.08 | 25.8 → 25.8 | 23.3 → 26.1 | 5.4 → 7.9 | 6.9 → 7.0 |
| bounded 0.1 | Q17 | 101.5 → 109.8 | 186.2 → 197.8 | 0.06 → 0.06 | 36.9 → 36.4 | 16.2 → 16.7 | 2.4 → 2.3 | 11.4 → 11.3 |
| bounded 0.1 | Q9 | 87.7 → 90.6 | 266.4 → 260.0 | 0.52 → 0.53 | 72.8 → 62.8 | 19.7 → 20.6 | 8.8 → 1.3 | 14.9 → 14.6 |
| bounded 0.50 | Q9 | 92.9 → 91.1 | 714.6 → 706.8 | 0.40 → 0.43 | 350.0 → 338.4 | 65.0 → 65.9 | 123.8 → 121.1 | 43.4 → 42.0 |
| bounded 0.55 | Q9 | 91.3 → 91.0 | 779.5 → 842.4 | 0.47 → 0.38 | 391.4 → 382.3 | 67.3 → 56.7 | 174.7 → 171.7 | 47.2 → 45.2 |
| bounded 0.25 | Q17 | 105.9 → 108.9 | 424.1 → 409.9 | 0.06 → 0.06 | 77.0 → 86.5 | 287.7 → 237.2 | 110.3 → 98.9 | 19.3 → 19.7 |
| bounded 0.50 | Q17 | 110.9 → 107.9 | 816.5 → 849.5 | 0.06 → 0.06 | 64.1 → 41.5 | 523.1 → 481.5 | 300.9 → 323.8 | 29.9 → 27.2 |
| serial 0.1 | Q6 | 115.9 → 116.9 | 157.7 → 159.6 | 0.06 → 0.06 | 0.0 → 0.0 | 2.6 → 2.5 | 0.0 → 0.0 | 3.8 → 3.7 |
| serial 0.1 | Q12 | 118.3 → 117.9 | 211.8 → 211.4 | 0.05 → 0.06 | 0.0 → 0.0 | 36.4 → 36.7 | 0.0 → 0.0 | 1.1 → 1.1 |
| serial 0.1 | Q16 | 110.6 → 112.1 | 175.1 → 177.4 | 1.04 → 1.05 | 0.0 → 0.0 | 4.4 → 4.4 | 0.0 → 0.0 | 0.7 → 0.7 |
| serial 0.1 | Q17 | 114.7 → 106.4 | 231.0 → 217.3 | 0.06 → 0.06 | 14.6 → 14.9 | 21.7 → 21.7 | 0.0 → 0.0 | 1.6 → 1.6 |
| serial 0.1 | Q19 | 85.0 → 83.3 | 221.7 → 213.0 | 0.06 → 0.06 | 0.0 → 0.0 | 67.4 → 62.2 | 0.0 → 0.0 | 9.0 → 8.7 |
| serial 0.25 | Q19 | 94.9 → 86.1 | 318.9 → 300.1 | 0.06 → 0.06 | 0.0 → 0.0 | 157.5 → 146.5 | 0.0 → 0.0 | 17.8 → 17.1 |
| serial 0.25 | Q12 | 116.7 → 117.3 | 276.7 → 279.0 | 0.05 → 0.05 | 0.0 → 0.0 | 87.9 → 88.0 | 0.0 → 0.0 | 3.5 → 3.4 |
| bounded 0.50 repeat | Q17 | 110.0 → 113.7 | 868.8 → 816.1 | 0.06 → 0.06 | 38.7 → 37.9 | 418.2 → 405.6 | 182.1 → 170.9 | 26.3 → 26.1 |

The next table gives profile maxima. State is tracked operator memory. RSS is the worker high-water mark. Packed counts probe rows combined before partitioning. Directly staged rows bypass concatenation.

| Mode and SF | Query | State | RSS | Spill runs | Peak spill bytes | Bytes written | Packed rows |
|---|---|---:|---:|---:|---:|---:|---:|
| bounded 0.1 | Q21 | 3.07 → 3.07 | 250.8 → 253.5 | 52 → 52 | 3721504 → 3721504 | 10029544 → 10029544 | 33832 → 33832 |
| bounded 0.1 | Q17 | 0.88 → 0.88 | 265.4 → 263.6 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| bounded 0.1 | Q9 | 3.58 → 3.45 | 313.9 → 293.1 | 16 → 16 | 5172368 → 5171232 | 5172368 → 5171232 | 32160 → 0 |
| bounded 0.50 | Q9 | 8.10 → 7.60 | 346.7 → 352.7 | 48 → 48 | 25770448 → 25816000 | 25770448 → 25816000 | 0 → 0 |
| bounded 0.55 | Q9 | 8.63 → 8.63 | 343.6 → 344.7 | 64 → 64 | 28338016 → 28338016 | 28338016 → 28338016 | 0 → 0 |
| bounded 0.25 | Q17 | 4.87 → 4.87 | 243.9 → 241.3 | 37 → 37 | 3700680 → 3700680 | 9879792 → 9879792 | 0 → 0 |
| bounded 0.50 | Q17 | 4.89 → 4.89 | 259.8 → 274.3 | 115 → 115 | 8170488 → 8170488 | 34026272 → 34026272 | 0 → 0 |
| serial 0.1 | Q6 | 0.03 → 0.03 | 126.3 → 126.2 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| serial 0.1 | Q12 | 23.56 → 23.56 | 146.3 → 130.5 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| serial 0.1 | Q16 | 1.16 → 1.16 | 126.1 → 126.1 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| serial 0.1 | Q17 | 21.47 → 21.47 | 159.0 → 166.6 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| serial 0.1 | Q19 | 0.01 → 0.01 | 144.0 → 139.1 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| serial 0.25 | Q19 | 0.03 → 0.03 | 147.3 → 146.5 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| serial 0.25 | Q12 | 58.87 → 58.87 | 157.5 → 158.5 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| bounded 0.50 repeat | Q17 | 4.89 → 4.89 | 276.9 → 265.5 | 115 → 115 | 8170488 → 8170488 | 34026272 → 34026272 | 0 → 0 |

## Changes and isolated trials

### Q21 compact replay

A built 162,314 proven-unique keys for 8,833 probe rows at SF 0.1. The [compact set](../../src/RePark/Operators/Joins/CompactJoinKeySet.cs) checked table growth, bitmap mode, duplicate policy, cancellation and disposal for each insertion, even for a fully reserved hash table.

B (`b4f114a`) checks whether the actual Arrow frame fits the remaining row and load limits before using a typed insertion loop. Every non-null key can then enter the reserved table without testing growth. Zero retains its own flag. Duplicate checks remain per key and cancellation is checked every 1,024 rows and inside long collision chains. Nulls, tight hints, duplicate-tolerant sets and bitmap-enabled sets keep incremental insertion. The [set tests](../../tests/RePark.Tests/CompactJoinKeySetTests.cs) check mixed-width slices, signed extremes, duplicate zero, prefix state after an exception and row limits with spare slots.

B improved warm Q21 by 3.9% over two orders. In the [replay measurements](#replay-cpu) most of the saving came from constructing the table. The separate counted replay has no engine change here.

### Q9 date lookup

At SF 0.1, A combined 32,160 probe rows and split them across eight partitions. The 150,000 build rows carried one date per integer key. The [staging path](../../src/RePark/Operators/Joins/JoinProbePacking.cs) previously handled only the 24- and 32-partition layouts.

- C extended direct staging to smaller single-key date joins and scaled the [buffer budget](../../src/RePark/Operators/Joins/JoinPartitionBuffers.cs) to 64 KiB per partition. C saved 6.73 MiB of worker allocation and 7.5% warm elapsed time at eight partitions. Its separate replay diagnostic used 10.1% more CPU over the first 16 profiles.
- F added reuse of the payload dictionary and backing arrays on all single-key date layouts. Against C this saved another 4.5 MiB and reduced warm latency by 5.9%. F against A and the 24-partition C run shared a CPU set for part of their execution. Use the C versus F comparison to isolate reuse.
- Z keeps the previous parallel index rules for unrelated probes. The new exception applies only when every nonempty batch stayed on direct text staging. A first implementation with broader reuse failed the existing 65,536-row boundary test for a key-only probe. We narrowed [index reuse](../../src/RePark/Operators/Joins/JoinSpill.cs) and retained that test. The [sliced input tests](../../tests/RePark.Tests/BufferedInnerJoinTests.cs) now cover eight through 32 partitions with four execution lanes, duplicate matches, nulls and a late 33-byte value that restores ordinary packing.

Z reused storage for 131,250 of 150,000 indexed build rows at eight partitions. The 512 KiB staging limit left peak tracked state 0.13 MiB lower than A. At 24 partitions the 1.5 MiB cap saved 0.50 MiB of tracked state while increasing total spill writes by 45,552 bytes. Warm time rose 0.9% with mixed orders. At 32 partitions the budget remained 2 MiB. Warm time fell 2.4% with mixed orders, but the first action rose from 780.7 to 843.7 ms.

### Q17 first action

The SF 0.1 filter passed just 43 rows across 29 batches. A fresh process still compiled `DecimalReduction.Sum` and `AddValues` with full optimizations, generating 1,009 and 411 bytes of code. The isolated change E applied the engine patch from `42c13f1` to A. The [accumulator](../../src/RePark/Operators/Aggregates/StatefulAggregate.cs) now reads up to eight values directly into the same 192-bit running total. It commits the high limb once per range. Longer ranges retain the block reducer. [Tests](../../tests/RePark.Tests/DecimalReductionTests.cs) cover one, eight and nine rows per batch with nulls and signed cancellation across the Int128 boundary.

Neither method appeared in the E trace. Separate action tests used a new process per mode. Fresh includes startup. Prestarted parses first. Prestarted with counters also primes the runtime observer. Each worker ran one first action and two warm calls. Values are medians over workers, taking the warm median within each worker first. CPU uses process counters with 10 ms resolution. JIT is compiler time and can overlap other work.

| Build | Mode | Workers per build | Fwd | Rev | First action | Change | First pull | Warm | CPU | JIT |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| E | fresh | 12 | -3.0% | +0.0% | 186.5 → 184.0 | -1.3% | 185.3 → 182.8 | 42.5 → 42.6 | 210.0 → 210.0 | — |
| E | prestarted | 12 | -3.5% | -4.7% | 163.8 → 155.1 | -5.3% | 163.2 → 154.7 | 44.1 → 41.7 | 190.0 → 180.0 | — |
| E | prestarted_runtime | 12 | -7.3% | -4.3% | 158.8 → 150.2 | -5.4% | 158.3 → 149.7 | 44.5 → 44.5 | 185.0 → 180.0 | 32.6 → 29.2 |
| Z | fresh | 16 | -1.9% | -4.7% | 191.7 → 185.2 | -3.4% | 190.4 → 184.0 | 44.0 → 45.5 | 220.0 → 210.0 | — |
| Z | prestarted | 16 | -0.0% | -1.5% | 158.2 → 158.2 | -0.0% | 157.7 → 157.6 | 44.0 → 45.1 | 190.0 → 190.0 | — |
| Z | prestarted_runtime | 16 | -2.2% | -2.4% | 157.1 → 153.1 | -2.6% | 156.5 → 152.6 | 45.0 → 45.2 | 185.0 → 190.0 | 32.1 → 29.2 |

The combined comparison had a 3.4% faster fresh action. Prestarted elapsed time was effectively flat. The observer mode improved 2.6% with JIT time down from 32.1 to 29.2 ms. The first two warm calls were slightly slower for each mode. The 96-call series below checks later behavior independently.

At SF 0.25 the combined warm median fell 15.9% with 37 spill runs. At SF 0.50 it rose 7.2% in the five-call series and fell 4.1% in the eight-call repeat. Both produced 115 runs and wrote 34,026,272 logical bytes. The variation between series exceeds either within-series change. The larger query has no stable latency improvement here.

### Serial Q19

The baseline read 620,572 rows and applied batch predicates to 641,733 rows including intermediate inputs. For `s = 'AIR' OR s = 'AIR REG'`, the old [UTF-8 mask](../../src/RePark/Expressions/FilterKernel.String.cs) computed a prefix for every valid row and searched the two candidates. D applied the engine patch from `7af41dd` to A. The two-literal path now accepts different widths up to eight bytes. It checks the Arrow offsets before touching the byte buffer and compares both length and prefix for each candidate. The [differential tests](../../tests/RePark.Tests/StringPredicateTests.cs) include equal padded prefixes with different lengths, multibyte text, invalid UTF-8, embedded zeros and the eight-byte boundary.

D improved serial Q19 by 6.4% and moved Q12 by +1.1% with mixed orders. Q12 uses equal widths. Q19 post-timing worker CPU rose from 68.7 to 69.4 ms. Keep the two measurements distinct.

### Trial comparisons

Only the named change varies from the reference in each row. C and F were temporary experiments. All use SF 0.1 except where indicated. Q12 and Q19 were serial.

| Builds | Query | Fwd | Rev | Warm | Change | MAD | Cold | CPU | Alloc |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A → B | Q21 | -3.5% | -4.3% | 134.05 → 128.81 | -3.9% | 9.05 → 8.01 | 286.9 → 284.6 | 236.4 → 228.1 | 18.74 → 18.78 |
| A → C | Q9 | -8.7% | -6.4% | 156.45 → 144.65 | -7.5% | 16.47 → 17.19 | 264.4 → 264.5 | 202.1 → 182.0 | 26.65 → 19.92 |
| A → D | Q19 | -5.9% | -6.9% | 66.91 → 62.62 | -6.4% | 1.26 → 0.82 | 221.0 → 206.0 | 68.7 → 69.4 | 2.52 → 2.52 |
| A → D | Q12 | -0.8% | +3.1% | 44.66 → 45.17 | +1.1% | 1.37 → 1.39 | 204.4 → 214.7 | 48.0 → 46.7 | 1.84 → 1.84 |
| A → C 0.50 | Q9 | +4.1% | -7.7% | 735.88 → 721.15 | -2.0% | 46.33 → 47.66 | 765.8 → 772.0 | 1040.5 → 1022.6 | 70.07 → 70.48 |
| A → F | Q9 | -0.5% | -0.2% | 158.81 → 158.18 | -0.4% | 17.15 → 18.10 | 283.5 → 306.6 | 205.9 → 187.2 | 26.67 → 15.50 |
| C → F | Q9 | -6.5% | -5.3% | 152.28 → 143.30 | -5.9% | 12.28 → 11.26 | 261.1 → 261.5 | 257.5 → 249.8 | 20.05 → 15.55 |

| Builds | Query | State | RSS | Runs | Peak spill bytes | Bytes written | Packed rows |
|---|---|---:|---:|---:|---:|---:|---:|
| A → B | Q21 | 3.07 → 3.07 | 242.8 → 236.4 | 52 → 52 | 3721504 → 3721504 | 10029544 → 10029544 | 33832 → 33832 |
| A → C | Q9 | 3.58 → 3.45 | 307.7 → 316.1 | 16 → 16 | 5172368 → 5171232 | 5172368 → 5171232 | 32160 → 0 |
| A → D | Q19 | 0.01 → 0.01 | 144.1 → 144.3 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| A → D | Q12 | 23.56 → 23.56 | 131.1 → 147.1 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| A → C 0.50 | Q9 | 8.10 → 7.60 | 341.3 → 348.5 | 48 → 48 | 25770448 → 25816000 | 25770448 → 25816000 | 0 → 0 |
| A → F | Q9 | 3.58 → 3.45 | 318.9 → 314.6 | 16 → 16 | 5172368 → 5171232 | 5172368 → 5171232 | 32160 → 0 |
| C → F | Q9 | 3.45 → 3.45 | 294.2 → 289.1 | 16 → 16 | 5171232 → 5171232 | 5171232 → 5171232 | 0 → 0 |

## Replay CPU

The following diagnostic used the A Python client and temporary instrumented Release CLI builds. The driving thread sampled Linux `CLOCK_THREAD_CPUTIME_ID` and `GC.GetAllocatedBytesForCurrentThread()` after partition admission and before construction of the replay index. We paused both counters across every output yield, then stopped after replay enumeration, before disposing the outer compact set. The interval includes opening the files, reading Arrow frames, insertion, lookup, gathering and iterator cleanup. It excludes staging, downstream consumption and work on other threads. Build CPU ends at the return from `TryBuildCompactReplay`. The other paths build inside their probe iterators. Logging followed each interval. Traces and diagnostic binaries remained local.

Each leg executes one first action, one warm call and then consecutive profiles. We checked the number of timed partitions and build rows against every profile. Rows and allocation are per query. Q21 has 16 unique and eight counted partitions. Q9 has eight payload partitions.

| Build | Replay | Profiles | Build rows | Thread CPU | Change | Build CPU | Thread alloc MiB |
|---|---|---|---:|---:|---:|---:|---:|
| B | unique | 1–96 | 162314 → 162314 | 5.16 → 4.71 | -8.7% | 3.09 → 1.97 | 0.782 → 0.785 |
| B | counted | 1–96 | 72884 → 72884 | 4.06 → 4.81 | +18.7% | — | 0.835 → 0.837 |
| B | unique | 49–72 | 162314 → 162314 | 3.96 → 2.66 | -32.8% | 2.92 → 1.65 | 0.767 → 0.767 |
| B | counted | 49–72 | 72884 → 72884 | 2.35 → 2.12 | -9.9% | — | 0.829 → 0.829 |
| B | unique | 73–96 | 162314 → 162314 | 3.94 → 2.62 | -33.4% | 2.93 → 1.64 | 0.766 → 0.774 |
| B | counted | 73–96 | 72884 → 72884 | 1.89 → 1.96 | +3.8% | — | 0.830 → 0.832 |
| C | payload | 1–16 | 150000 → 150000 | 27.16 → 29.89 | +10.1% | — | 9.186 → 9.131 |
| Z | unique | 1–96 | 162314 → 162314 | 6.02 → 4.33 | -28.0% | 3.17 → 1.99 | 0.785 → 0.785 |
| Z | counted | 1–96 | 72884 → 72884 | 4.53 → 4.42 | -2.6% | — | 0.837 → 0.837 |
| Z | unique | 49–72 | 162314 → 162314 | 3.91 → 2.68 | -31.6% | 2.94 → 1.66 | 0.780 → 0.767 |
| Z | counted | 49–72 | 72884 → 72884 | 2.30 → 2.30 | +0.1% | — | 0.835 → 0.830 |
| Z | unique | 73–96 | 162314 → 162314 | 3.84 → 2.61 | -32.0% | 2.89 → 1.65 | 0.767 → 0.773 |
| Z | counted | 73–96 | 72884 → 72884 | 1.95 → 1.89 | -3.3% | — | 0.829 → 0.832 |
| Z order 1 | payload | 1–40 | 150000 → 150000 | 17.65 → 19.48 | +10.4% | — | 9.160 → 4.661 |
| Z order 1 | payload | 17–40 | 150000 → 150000 | 13.99 → 13.62 | -2.7% | — | 9.137 → 4.644 |
| Z order 2 | payload | 1–40 | 150000 → 150000 | 17.89 → 17.32 | -3.2% | — | 9.160 → 4.670 |
| Z order 2 | payload | 17–40 | 150000 → 150000 | 14.13 → 11.91 | -15.7% | — | 9.137 → 4.665 |

In profiles 49–72, unique replay saved 1.23 ms of CPU per query. Building the compact set saved 1.28 ms. Counted replay was essentially unchanged. The 40-profile Q9 comparison varied from +10.4% to −3.2% across orders. Profiles 17–40 used less CPU in both. The allocation saving of about 4.5 MiB inside replay was steadier. The rest of the worker allocation saving includes changes outside replay, particularly eliminating probe concatenation.

## Worker lifetime

Each interval counts warm calls from one, excluding the first action. Values average each worker's median over that interval. These measurements have no action observer.

| Query | 1–10 | 11–32 | 33–48 | 49–72 | 73–96 |
|---|---:|---:|---:|---:|---:|
| Q21 | 111.19 → 119.56 (+7.5%) | 130.75 → 130.15 (-0.5%) | 133.36 → 129.40 (-3.0%) | 113.67 → 107.45 (-5.5%) | 96.21 → 92.50 (-3.9%) |
| Q17 | 48.61 → 48.36 (-0.5%) | 51.17 → 49.61 (-3.1%) | 63.25 → 57.68 (-8.8%) | 68.84 → 64.87 (-5.8%) | 65.47 → 65.44 (-0.1%) |

Q21 ran 5.5% faster at calls 49–72 and 3.9% faster at 73–96. It ran 7.5% slower at 1–10. Profiles after the timed calls used 4.7% more worker CPU despite the reduction inside compact replay. Q17 improved 5.8% at 49–72 and was effectively flat at 73–96. The Q17 first action in this four-session matrix rose from 187.3 to 199.1 ms. That disagrees with the larger dedicated startup sample. Startup remains sensitive to session configuration and load.

### Q21 process CPU

A separate A Z Z A series ran a fresh worker for each mode in every leg. We averaged CPU and elapsed time around individual warm calls after the first query. Elapsed time includes first-pull observation, shown separately. The kernel did not expose runnable wait.

| Mode | Calls | CPU | Change | Elapsed | Change | Observer | JIT | GC pause |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| fresh | 49–72 | 200.0 → 193.3 | -3.3% | 118.5 → 110.6 | -6.7% | 3.8 → 3.7 | — | — |
| fresh | 73–96 | 189.8 → 192.5 | +1.4% | 95.4 → 95.6 | +0.3% | 3.7 → 3.5 | — | — |
| fresh | 1–96 | 206.7 → 207.9 | +0.6% | 117.9 → 118.3 | +0.3% | 3.8 → 3.7 | — | — |
| prestarted | 49–72 | 197.7 → 194.8 | -1.5% | 111.3 → 110.7 | -0.5% | 3.8 → 3.7 | — | — |
| prestarted | 73–96 | 183.8 → 189.4 | +3.1% | 95.1 → 94.9 | -0.2% | 3.5 → 3.5 | — | — |
| prestarted | 1–96 | 208.9 → 201.9 | -3.3% | 119.1 → 113.9 | -4.3% | 3.7 → 3.7 | — | — |
| prestarted_runtime | 49–72 | 187.9 → 192.3 | +2.3% | 111.2 → 109.3 | -1.7% | 3.2 → 4.5 | 37.7 → 35.9 | 7.0 → 6.7 |
| prestarted_runtime | 73–96 | 193.1 → 187.3 | -3.0% | 99.6 → 93.8 | -5.8% | 3.6 → 3.9 | 58.4 → 55.2 | 6.9 → 6.0 |
| prestarted_runtime | 1–96 | 201.7 → 206.2 | +2.2% | 118.1 → 117.6 | -0.5% | 3.6 → 4.1 | 40.6 → 40.8 | 8.1 → 8.4 |

At calls 49–72 process CPU decreased 3.3% on fresh workers and 1.5% on prestarted workers. It increased 2.3% with runtime deltas. The compact build improvement applies to a small fraction of total worker CPU. Continue measuring compilation, scans and the first ten warm calls separately.

## All 22 queries

The SF 0.1 sweeps used one first action, two warm calls and one profile per session, in ascending query order. The totals sum the per-query values in each mode. They describe short sessions. A longer session can have different compiler, cache and GC activity.

| Mode | Quantity | A → Z | Change | Fwd | Rev |
|---|---|---:|---:|---:|---:|
| bounded | warm | 1278.48 → 1317.35 | +3.0% | +2.6% | +3.5% |
| bounded | cold | 4641.69 → 4632.57 | -0.2% | +0.0% | -0.4% |
| bounded | cpu | 1925.83 → 2024.19 | +5.1% | +3.2% | +6.9% |
| bounded | alloc | 173.26 → 162.59 | -6.2% | -6.0% | -6.3% |
| serial | warm | 979.45 → 971.85 | -0.8% | -1.0% | -0.6% |
| serial | cold | 4458.03 → 4437.93 | -0.5% | -0.9% | -0.0% |
| serial | cpu | 987.87 → 964.98 | -2.3% | -1.9% | -2.8% |
| serial | alloc | 189.19 → 188.98 | -0.1% | -0.1% | -0.1% |

| Query | Bounded warm | Change | Fwd | Rev | Serial warm | Change | Fwd | Rev |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Q1 | 49.33 → 50.03 | +1.4% | +7.4% | -3.3% | 67.16 → 65.98 | -1.8% | +1.8% | -5.1% |
| Q2 | 66.95 → 60.34 | -9.9% | +4.4% | -21.2% | 20.52 → 19.96 | -2.8% | -6.8% | +1.5% |
| Q3 | 44.77 → 48.11 | +7.5% | +9.9% | +5.0% | 40.52 → 40.29 | -0.6% | -2.2% | +1.0% |
| Q4 | 28.61 → 29.38 | +2.7% | -5.8% | +11.1% | 26.82 → 26.49 | -1.2% | -2.3% | -0.1% |
| Q5 | 47.23 → 47.86 | +1.3% | +2.0% | +0.6% | 38.91 → 38.89 | -0.1% | -1.2% | +1.1% |
| Q6 | 33.89 → 43.44 | +28.2% | +58.6% | +4.6% | 32.61 → 27.99 | -14.2% | +4.1% | -26.9% |
| Q7 | 54.53 → 58.08 | +6.5% | -2.2% | +15.8% | 45.88 → 45.68 | -0.4% | -1.5% | +0.6% |
| Q8 | 46.94 → 43.41 | -7.5% | -3.1% | -11.6% | 56.70 → 56.73 | +0.0% | -1.5% | +1.6% |
| Q9 | 109.76 → 120.28 | +9.6% | +12.1% | +7.2% | 71.30 → 72.22 | +1.3% | -3.5% | +6.5% |
| Q10 | 79.29 → 87.07 | +9.8% | +5.2% | +14.8% | 62.64 → 63.29 | +1.0% | +0.5% | +1.6% |
| Q11 | 46.66 → 52.25 | +12.0% | +6.1% | +18.2% | 26.45 → 26.73 | +1.1% | +1.9% | +0.2% |
| Q12 | 43.71 → 42.43 | -2.9% | -0.3% | -5.3% | 45.38 → 46.35 | +2.1% | +1.1% | +3.2% |
| Q13 | 77.98 → 73.10 | -6.3% | -17.2% | +5.9% | 49.09 → 49.21 | +0.2% | +2.4% | -1.8% |
| Q14 | 56.26 → 55.75 | -0.9% | +1.4% | -3.0% | 35.72 → 35.96 | +0.7% | -1.1% | +2.5% |
| Q15 | 21.31 → 22.41 | +5.2% | +19.6% | -8.8% | 24.68 → 25.94 | +5.1% | +6.5% | +3.6% |
| Q16 | 54.13 → 57.86 | +6.9% | +28.9% | -12.5% | 14.16 → 14.50 | +2.4% | +1.8% | +3.0% |
| Q17 | 49.44 → 49.57 | +0.3% | -11.7% | +13.9% | 57.99 → 56.92 | -1.8% | -4.0% | +0.4% |
| Q18 | 101.60 → 116.34 | +14.5% | -2.8% | +32.4% | 48.49 → 47.46 | -2.1% | -5.3% | +1.1% |
| Q19 | 53.66 → 51.99 | -3.1% | -2.5% | -3.7% | 67.99 → 64.11 | -5.7% | -9.1% | -2.2% |
| Q20 | 50.16 → 48.45 | -3.4% | -7.8% | +1.2% | 44.24 → 43.83 | -0.9% | +1.0% | -2.8% |
| Q21 | 121.73 → 121.85 | +0.1% | -1.2% | +1.4% | 66.93 → 69.48 | +3.8% | +1.8% | +5.9% |
| Q22 | 40.52 → 37.35 | -7.8% | -1.9% | -12.7% | 35.25 → 33.84 | -4.0% | +3.4% | -10.7% |

### Longer checks

Bounded Q3, Q5, Q6, Q9, Q10 and Q11 took longer in both short orders. We repeated them with 12 warm actions plus two profiles, including Q18 because of its large absolute increase. AA is a second installation of the unchanged A wheel on another core set. Serial Q10, Q11, Q12, Q15, Q16 and Q21 were slower in both short orders. The 16-call serial comparisons include Q12 and Q16 [above](#combined-results). We report the controls directly without subtracting their changes.

| Mode | Query | Fwd | Rev | Warm | Change | MAD | Cold | CPU | Alloc |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A → Z bounded | Q3 | -0.2% | -5.5% | 47.74 → 46.34 | -2.9% | 2.62 → 2.55 | 206.1 → 206.1 | 64.1 → 62.1 | 5.46 → 5.46 |
| A → Z bounded | Q5 | -2.4% | -9.1% | 49.22 → 46.35 | -5.8% | 5.20 → 4.98 | 205.6 → 209.3 | 96.9 → 99.0 | 6.74 → 6.80 |
| A → Z bounded | Q6 | +2.3% | +3.7% | 31.37 → 32.32 | +3.0% | 3.04 → 4.14 | 160.9 → 166.7 | 45.2 → 40.0 | 0.24 → 0.25 |
| A → Z bounded | Q9 | +4.2% | +19.4% | 134.29 → 149.87 | +11.6% | 14.96 → 19.88 | 264.3 → 263.0 | 212.0 → 223.5 | 26.71 → 15.58 |
| A → Z bounded | Q10 | -15.7% | +8.4% | 114.54 → 110.17 | -3.8% | 17.89 → 27.95 | 239.2 → 239.0 | 198.9 → 221.5 | 11.29 → 11.33 |
| A → Z bounded | Q11 | +1.2% | -14.3% | 49.16 → 45.98 | -6.5% | 6.92 → 6.67 | 187.5 → 187.2 | 54.4 → 52.3 | 4.21 → 4.19 |
| A → Z bounded | Q18 | +17.0% | -23.2% | 120.44 → 114.61 | -4.8% | 7.05 → 13.80 | 246.0 → 244.3 | 198.7 → 185.6 | 6.44 → 6.44 |
| A → AA bounded | Q3 | +3.7% | -7.5% | 45.43 → 44.54 | -2.0% | 2.09 → 2.69 | 200.9 → 204.2 | 58.1 → 65.0 | 5.43 → 5.43 |
| A → AA bounded | Q5 | -0.6% | -4.4% | 45.54 → 44.39 | -2.5% | 4.24 → 4.00 | 206.8 → 203.2 | 97.9 → 100.9 | 6.71 → 6.77 |
| A → AA bounded | Q6 | +12.7% | +4.7% | 32.67 → 35.51 | +8.7% | 5.20 → 6.10 | 151.5 → 158.2 | 44.5 → 47.2 | 0.24 → 0.25 |
| A → AA bounded | Q9 | +2.1% | +12.1% | 128.55 → 137.46 | +6.9% | 10.72 → 12.76 | 269.2 → 261.8 | 236.4 → 232.9 | 26.80 → 26.76 |
| A → AA bounded | Q10 | -14.7% | -19.9% | 107.25 → 88.82 | -17.2% | 14.41 → 5.63 | 235.7 → 240.3 | 193.7 → 170.3 | 11.22 → 11.26 |
| A → AA bounded | Q11 | -11.4% | +35.5% | 41.69 → 45.44 | +9.0% | 5.33 → 5.08 | 192.6 → 184.8 | 54.1 → 59.9 | 4.19 → 4.20 |
| A → AA bounded | Q18 | -24.0% | +12.8% | 114.10 → 105.71 | -7.4% | 9.72 → 14.46 | 242.5 → 239.7 | 189.1 → 195.7 | 6.37 → 6.37 |
| A → Z 24 calls | Q6 | +3.6% | +5.8% | 31.10 → 32.55 | +4.7% | 3.17 → 2.82 | 163.3 → 174.1 | 36.6 → 43.7 | 0.24 → 0.25 |
| A → Z 24 calls | Q9 | -10.3% | -0.4% | 156.85 → 148.50 | -5.3% | 15.71 → 16.01 | 278.9 → 267.5 | 248.3 → 266.7 | 26.75 → 15.53 |
| A → Z serial | Q10 | -0.7% | +4.3% | 63.00 → 64.12 | +1.8% | 1.23 → 1.15 | 247.6 → 247.5 | 66.5 → 67.9 | 12.89 → 12.89 |
| A → Z serial | Q11 | -2.0% | -2.1% | 26.66 → 26.12 | -2.0% | 0.79 → 1.16 | 193.4 → 193.6 | 24.9 → 22.8 | 3.70 → 3.70 |
| A → Z serial | Q15 | -1.9% | -8.0% | 24.88 → 23.63 | -5.0% | 0.55 → 0.46 | 182.3 → 182.7 | 26.1 → 24.9 | 2.80 → 2.80 |
| A → Z serial | Q21 | -0.0% | -0.4% | 65.25 → 65.12 | -0.2% | 1.86 → 1.92 | 257.9 → 262.6 | 67.9 → 67.1 | 29.83 → 29.83 |

Bounded Q6 (+3.0%) and Q9 (+11.6%) were slower in both 12-call orders. The AA control also slowed in both orders on Q6 (+8.7%) and Q9 (+6.9%). We repeated Q6 and Q9 together on the original control cores with 24 calls. Q6 rose 4.7%. Q9 improved 5.3%, including a 4.8% improvement over the first 12 calls. In contrast, within the isolated 48-call Q9 series, calls 1–12 rose 4.8%, calls 13–24 rose 1.8% and calls 25–48 fell 17.6%. The allocation saving persisted, but short-session latency is unresolved. For serial runs, only Q12 (+1.9%) and Q17 (+1.0%) were slower in both 16-call orders.

## Reproduction

Use the [RAM-backed procedure](ram-backed-analytical-checks.md#reproduce-safely-on-linux) and its `run_checked` function with 60 GiB of available RAM and 32 GiB free on each filesystem as floors. Define [measure](short-scans-and-order-lookups.md#reproduction) from the earlier study. The machine was a shared Linux x64 Threadripper 3970X. We used .NET SDK 11.0.100, .NET 11, CPython 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 with the matching packaged TPC-H extension and Polars 2.2.0. The generator used one thread, default seeds, 32,768-row groups and Snappy. CPU affinity was pinned. Background work, tests and other experiments ran concurrently.

| Queries | SF | Line items | Parquet bytes |
|---|---:|---:|---:|
| All 22 | 0.1 | 600,572 | 32,074,382 |
| Q17, Q21 | 0.1 | 600,572 | 26,543,582 |
| Q9 | 0.1 | 600,572 | 30,835,654 |
| Q21 | 0.1 | 600,572 | 25,911,168 |
| Q17 | 0.1 | 600,572 | 20,896,440 |
| Q12, Q19 | 0.1 | 600,572 | 26,459,131 |
| Q6, Q12, Q16, Q17, Q19 | 0.1 | 600,572 | 30,833,214 |
| Q9 | 0.5 | 2,999,671 | 159,732,133 |
| Q9 | 0.55 | 3,299,774 | 176,097,422 |
| Q17 | 0.25 | 1,499,579 | 53,343,239 |
| Q17 | 0.5 | 2,999,671 | 109,219,816 |
| Q3, Q5, Q6, Q9, Q10, Q11, Q18 | 0.1 | 600,572 | 32,074,382 |
| Q10, Q11, Q15, Q21 | 0.1 | 600,572 | 31,440,903 |
| Q12, Q19 | 0.25 | 1,499,579 | 67,358,378 |
| Q6, Q9 | 0.1 | 600,572 | 30,835,654 |

Build A and Z from the revisions [above](#combined-results). Use `dotnet restore RePark.slnx --locked-mode` and `python scripts/build_wheel.py --no-isolation` in separate RAM-backed source archives with build 1.6.1 and setuptools 84.2.1. Variables A through Z below refer to installed interpreters. All wheels report version 0.100.0. A and Z suffice for the combined comparison. B, D and E are the individual engine changes described above. C and F were exploratory builds. These SHA-256 values identify the local artifacts.

| Build | Wheel SHA-256 |
|---|---|
| A | `bd9e3ad684d7161f803659679582c487abe5620f48b0f600da218d39b6ad50c9` |
| B | `84a800b8adc10b7811da3eb8a766a12250e9e5bae04a40781a887976f7c2856d` |
| C | `a938b5b0df1e3add1cac8970088d22036ea8611a8c4c8dbb97f8855995e1a61f` |
| D | `817e713f87a0a01e38c0cc13bc7974fcbba412b38dddd44fdb3248da4a5ff17f` |
| E | `627fa91f8dc0c404f18d0c93a8de3faadcc9a6152dc1a396f568ae395e59be6d` |
| F | `b5a204e3da800211bbcf16a8c8df96ce9b9d2c0ce0bf0cd21f7b37794152e5be` |
| Z | `4904140677c6e649a70217bc52ae7dd41185492287ea56356a682737caa0f60e` |

Every `measure` below runs once as shown and once with the interpreter arguments swapped, a new output name and the explicit query list reversed. The two full suites retain the default ascending order. The wrapper sets `DOTNET_PROCESSOR_COUNT=4`. Runtime tiering uses the installed default. Bounded uses 8,192-row batches, 64 MiB tracked memory, 32,768 state rows, 1 GiB logical spill and four readers. Serial uses one reader, 256 MiB tracked memory, 1,000,000 state rows and no spill.

```bash
bounded=(--mode parallel-spill --spill bounded --schema-timings)
serial=(--mode serial --schema-timings)
cpus=(8 9 10 11)
measure fast "$A" "$B" .1 1 40 4 "${bounded[@]}" --queries 21
measure index "$C" "$F" .1 1 24 3 "${bounded[@]}" --queries 9
measure focus "$A" "$Z" .1 1 96 5 "${bounded[@]}" --queries 21,17
measure twin "$A" "$AA" .1 1 12 2 "${bounded[@]}" --queries 3,5,6,9,10,11,18
cpus=(12 13 14 15)
measure dates "$A" "$C" .1 1 36 4 "${bounded[@]}" --queries 9
measure budget "$A" "$C" .5 1 5 2 "${bounded[@]}" --queries 9
measure reuse "$A" "$F" .1 1 32 4 "${bounded[@]}" --queries 9
measure small "$A" "$Z" .1 1 48 4 "${bounded[@]}" --queries 9
measure wide "$A" "$Z" .5 1 6 2 "${bounded[@]}" --queries 9
measure large "$A" "$Z" .55 1 5 2 "${bounded[@]}" --queries 9
cpus=(16 17 18 19)
measure full "$A" "$Z" .1 1 2 1 "${bounded[@]}"
cpus=(24 25 26 27)
measure spill "$A" "$Z" .25 1 5 2 "${bounded[@]}" --queries 17
measure big "$A" "$Z" .5 1 5 2 "${bounded[@]}" --queries 17
measure confirm "$A" "$Z" .5 1 8 2 "${bounded[@]}" --queries 17
cpus=(28 29 30 31)
measure early "$A" "$Z" .1 1 24 2 "${bounded[@]}" --queries 6,9
measure control "$A" "$Z" .1 1 12 2 "${bounded[@]}" --queries 3,5,6,9,10,11,18
cpus=(5)
measure modes "$A" "$D" .1 1 20 4 "${serial[@]}" --queries 19,12
cpus=(20)
measure serial "$A" "$Z" .1 1 2 1 "${serial[@]}"
measure single "$A" "$Z" .1 1 16 3 "${serial[@]}" --queries 6,12,16,17,19
cpus=(22)
measure text25 "$A" "$Z" .25 1 10 3 "${serial[@]}" --queries 19,12
cpus=(21)
measure scontrol "$A" "$Z" .1 1 16 3 "${serial[@]}" --queries 10,11,15,21
```

For Q17 run the first command in A E E A then E A A E order on 20–23 with three runs per leg. Repeat with Z replacing E on 24–27 with four runs per leg. Set `py`, `cores`, `runs` and a distinct `name` per leg. For Q21 action counters run the second command in A Z Z A order. The third command illustrates the separate A and E compilation traces on 20–23. Exclude traced runs from timing.

```bash
limits=(--batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768
        --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4)
run_checked "$name" taskset -c "$cores" "$py" -m tools.benchmarks.tpch_cold_actions \
    --query 17 --scale-factor .1 --runs "$runs" --warm-repeats 2 "${limits[@]}" \
    --worker-totals --worker-runtime-deltas --output "$scratch/$name.json"
run_checked "$name" taskset -c 16-19 "$py" -m tools.benchmarks.tpch_cold_actions \
    --query 21 --scale-factor .1 --runs 1 --warm-repeats 96 "${limits[@]}" \
    --worker-totals --worker-residency --worker-runtime-deltas --thread-scheduler \
    --output "$scratch/$name.json"
run_checked "$name" taskset -c 20-23 env DOTNET_JitDisasmSummary=1 \
    DOTNET_JitStdOutFile="$scratch/$name.txt" "$py" -m tools.benchmarks.tpch \
    --queries 17 --scale-factor .1 --runs 1 --warm-repeats 1 --profile-repeats 1 \
    "${limits[@]}" --output "$scratch/$name.json"
```

The temporary [replay timers](#replay-cpu) used the same `tpch` command without the two JIT variables. Set `REPARK_CLI` inside isolation to the instrumented framework-dependent Release DLL. Q21 used 96 profiles in A B B A order on 16–19 and A Z Z A on 28–31. Q9 used 16 profiles in A C C A order on 20–23 and 40 profiles in Z A A Z then A Z Z A order on 28–31.

## Verification and host usage

After a locked restore the final build passed `dotnet test RePark.slnx -c Release --no-restore` with 4,393 tests. The isolated changes also passed 159 join checks, 130 filter checks and 33 decimal checks. The final installed wheel passed `uv pip check` and the native Iceberg installation smoke test. All 2,784 installed-wheel Python tests passed with no skips.

All 42 paired groups (168 legs, 688 first actions, 7,312 warm calls and 1,264 profiles) passed DuckDB verification. The A versus Z subset comprised 112 legs, including 5,224 warm calls. We checked generated input hashes at each scale and compared output schemas and row counts. Profiled queries stayed within memory and spill limits and finished with no outstanding tracked balances. Only Q9 at SF 0.1 and 0.50 changed the number of bytes written. Peak sampled child tree RSS across paired groups was 875.4 MiB.

The supervisor sampled every 250 ms. Builds, wheel installs, datasets, spills and logs used private tmpfs. We used `scripts/iceberg/offline.sh` for loopback isolation with synthetic test data and disposable local state. No production tables were accessed. Available RAM stayed above 95 GiB. Free space stayed above 148 GiB on the checkout filesystem and 55 GiB on tmpfs. The host swap-out counter was unchanged over the run.
