# Decimal ranges and join replay

December 31, 2026 · Linux x64 · .NET 11 · Python 3.12 · synthetic Parquet

This follows the [compact replay and short filter study](compact-frames-and-short-filters.md). The baseline A is its final wheel at `ead2c09`. Z contains the three changes through `dfbf2a0`. All comparisons below read A → candidate. A negative latency or CPU change means less time.

## Decision

Keep the three local reductions in filter and replay work. Each saves CPU or kernel time in both orders in at least one targeted comparison. **End-to-end performance is mixed.** Treat these measurements as diagnostics on a shared host. The engine defaults, limits and spill format stay unchanged.

- Q6 warm calls 1–12 took 6.7% less time in the 48-call comparison. The entire session improved 2.6% with opposite signs by order. Decoding, collections and setup still dominate.
- Q9 completed 32,140 of 32,160 probe rows with block appends, up from 320. Replay CPU fell in both orders for calls 1–12 and 25–53 of the longer trace. Calls 13–24 varied. Whole-query latency over 48 calls was flat and calls 25–48 took 9.7% longer.
- Q21 used less CPU to build the unique index. The first ten warm calls were slower in both the 48- and 96-call comparisons. The 96-call median fell 3.1%, with a 7.4% improvement at calls 25–48. The profiles that followed the 96 calls used 11.6% more worker CPU. Keep early and late CPU open.
- Q17 is a control. The overflow and merge code is unchanged. Fresh and prestarted first actions improved about 5% in the separate process study.

Across the two short 22-query sweeps the bounded warm sum rose 5.6% then 1.6%. The serial sum rose 8.0% then 11.3%. The longer serial controls narrowed most gaps, though Q7 (+3.3%), Q8 (+1.3%) and Q13 (+5.0%) were slower in both orders. On bounded Q6 the 12-call repeat improved 7.3% in both orders combined. Q9 at SF 0.5 still varied from a 2.7% improvement to a 15.5% loss. Keep the broader regressions open. No suite-wide speedup is established.

Once the large parallel runs finished, the serial warm sum rose just 0.9% while a concurrent comparison of two installations of A rose 1.1%. The serial cold sum fell 0.2%. The larger aggregate losses did not reproduce under lighter load. Q7, Q8 and Q13 improved 2.9%, 3.4% and 1.6% in that repeat. The CPU placements differed, so this does not rule out an individual regression.

## What changed

### Decimal filters

The [range binder](../../src/RePark/Expressions/FilterKernel.Range.cs) recognizes a total prefix followed by two inclusive, same-scale bounds on the same Decimal128 column in either order. Each surviving row needs one coefficient read. Unsigned modular distance handles intervals wider than the signed maximum. A false prefix can skip the row. An unknown prefix must still see a false comparison because NOT can expose the difference. Empty intervals retain nulls and the scalar fallback retains exception order. Different scales and unsupported shapes keep the existing comparison logic. See the [kernel tests](../../tests/RePark.Tests/NumericFilterKernelTests.cs).

On Q6 alone the median profiled scan pipeline fell from 3.69 to 2.65 ms at SF 0.1 and from 36.38 to 20.49 ms at SF 0.5. Parallel operator times can overlap. The larger scan source rose from 44.05 to 52.59 ms. No change to native memory pressure or GC policy was made.

For an isolated check, a temporary Release test in the numeric kernel fixture bound the selection once inside a query resource scope. It used 8,192 non-null rows, a date in 1970 or a day before it, and scale-two coefficients uniformly drawn from 0 through 10. Use a new `Random(42)` per case, draw the dates first with `Next(100) < percent`, then the coefficients with `Next(11)`. Select dates in 1970 and coefficients 5 through 7. Check total selected counts. Measure 12 blocks of 512 selections with the same buffers, discard four and take the median ns per input row. Each cell is the mean of two process medians, pinned to CPU 6 in A B B A then B A A B order with tiering off in this diagnostic alone.

| Prefix selectivity | Order 1 ns | Order 2 ns |
| --- | ---: | ---: |
| 3% | 1.12 → 0.80 | 1.12 → 0.80 |
| 15% | 1.98 → 1.12 | 1.92 → 1.13 |
| 50% | 6.05 → 2.26 | 6.06 → 2.26 |
| 100% | 6.98 → 5.37 | 7.09 → 5.37 |

A separate default-tier run on CPU 5 varied with compilation. At 3% the four-process average rose from 0.86 to 2.25 ns per row, with two B medians below 0.67 and two above 3.8. The other three selectivities improved on average. The installed-wheel results use default tiering throughout.

### Indexed replay

[Indexed replay](../../src/RePark/Operators/Joins/IndexedJoinReplay.cs) previously tried an all-hit append only when the complete probe frame fit in one lookup block. The [output builder](../../src/RePark/Operators/Joins/JoinProbe.cs) now checks each resolved block of 32–256 rows independently on an unambiguous build. It verifies every handle before updating the selection, accounts for the cumulative row count and preserves gaps after misses. Tight budgets, split batches, duplicates and missing keys can still use individual appends. [Boundary tests](../../tests/RePark.Tests/ArrowJoinSpillTests.cs) retain all output until the files and readers have closed.

### Compact replay

The [unique key set](../../src/RePark/Operators/Joins/CompactJoinKeySet.cs) can use a rented array as bits before inserting keys. The first eligible frame has at least 64 rows. Only the large 16,384- and 32,768-word rentals qualify. A range check covers every non-null frame before insertion. Zero remains separate. An outlier uses the existing memory-accounted transition to hashing. A refused build leaves the original runs available. [Tests](../../tests/RePark.Tests/CompactJoinKeySetTests.cs) cover slices, table limits, cancellation, duplicates, sign changes and cleanup.

The rejected trial C admitted rentals starting at 4,096 words and checked outliers during insertion. Eight smaller Q21 partitions had to rebuild. Allocation rose by 0.49 MiB per query and early build CPU rose 32–40%. G restricted admission and checked the frame first. Z also guards unusually long frames and any later growth outside the rental. It handled 128,605 of the 162,314 unique build rows as bits. The remaining keys stayed hashed. The separate 72,884 counted build rows kept their original representation.

## Replay CPU

Temporary Release CLI builds measured driving-thread CPU with Linux `CLOCK_THREAD_CPUTIME_ID`. We measured Q21 from entry to the unique build through completion before returning the set. Q9 spans payload index construction through the end of replay enumeration, pausing around output yields. Its build interval ends when the payload has been read. Probe and output is the per-call difference. Sum eight Q9 partitions or sixteen Q21 unique partitions before taking medians. Logging follows measurement. This excludes scan workers and downstream processing. Diagnostic builds and raw logs stayed local.

Each order contains two sessions per build. Each session has a first action, one warm action and 28 profiles, or 52 in the longer Q9 run. Exclude the first action and count the warm call as 1. The first trace used A versus C plus the block append edit. The second and third traces use A versus the final engine. The two index stages have different compilation schedules. They need separate interpretation at calls 13–29.

| Trace | Calls | Metric | Forward ms | Reverse ms | Change 1 | Change 2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Trial Q9 | 1–12 | Replay | 28.47 → 22.14 | 25.52 → 22.87 | -22.2% | -10.4% |
| Trial Q9 | 1–12 | Build | 5.60 → 5.52 | 5.53 → 5.64 | -1.5% | +2.0% |
| Trial Q9 | 1–12 | Probe and output | 22.84 → 16.57 | 19.80 → 17.21 | -27.5% | -13.1% |
| Trial Q9 | 13–29 | Replay | 19.28 → 15.48 | 20.39 → 17.89 | -19.7% | -12.3% |
| Trial Q9 | 13–29 | Build | 5.45 → 5.36 | 5.58 → 5.41 | -1.7% | -3.1% |
| Trial Q9 | 13–29 | Probe and output | 14.02 → 10.21 | 14.69 → 12.66 | -27.2% | -13.8% |
| Trial Q21 | 1–12 | Build | 2.69 → 3.55 | 2.58 → 3.61 | +31.7% | +40.2% |
| Trial Q21 | 13–29 | Build | 2.69 → 3.41 | 2.38 → 3.54 | +26.6% | +49.0% |
| Z Q9 | 1–12 | Replay | 26.08 → 21.18 | 28.69 → 24.61 | -18.8% | -14.2% |
| Z Q9 | 1–12 | Build | 5.78 → 5.63 | 6.01 → 5.81 | -2.5% | -3.4% |
| Z Q9 | 1–12 | Probe and output | 20.56 → 15.57 | 22.60 → 18.76 | -24.3% | -17.0% |
| Z Q9 | 13–29 | Replay | 15.60 → 16.30 | 12.84 → 15.94 | +4.4% | +24.2% |
| Z Q9 | 13–29 | Build | 5.08 → 5.53 | 2.39 → 5.49 | +9.0% | +129.8% |
| Z Q9 | 13–29 | Probe and output | 10.91 → 10.68 | 10.56 → 10.27 | -2.1% | -2.8% |
| Z Q21 | 1–12 | Build | 2.47 → 1.90 | 2.37 → 1.99 | -22.9% | -16.1% |
| Z Q21 | 13–29 | Build | 2.32 → 1.87 | 2.28 → 2.00 | -19.6% | -12.6% |
| Z longer Q9 | 1–12 | Replay | 26.57 → 23.13 | 26.55 → 24.38 | -12.9% | -8.2% |
| Z longer Q9 | 1–12 | Build | 5.90 → 5.96 | 6.31 → 6.07 | +1.0% | -3.8% |
| Z longer Q9 | 1–12 | Probe and output | 20.71 → 17.19 | 20.32 → 18.19 | -17.0% | -10.5% |
| Z longer Q9 | 13–24 | Replay | 18.82 → 20.62 | 20.39 → 14.89 | +9.6% | -27.0% |
| Z longer Q9 | 13–24 | Build | 5.32 → 5.70 | 5.94 → 5.20 | +7.1% | -12.5% |
| Z longer Q9 | 13–24 | Probe and output | 13.46 → 14.55 | 14.34 → 10.74 | +8.1% | -25.1% |
| Z longer Q9 | 25–53 | Replay | 9.47 → 9.04 | 9.25 → 8.94 | -4.4% | -3.4% |
| Z longer Q9 | 25–53 | Build | 2.03 → 2.15 | 2.15 → 2.16 | +6.0% | +0.6% |
| Z longer Q9 | 25–53 | Probe and output | 7.38 → 6.87 | 7.17 → 6.76 | -7.0% | -5.7% |

## Installed wheels

Each order runs four legs with one first action per query per leg. Order 1 runs A Z Z A, order 2 runs Z A A Z, substituting the trial or a second install of A for Z where indicated. Each leg measures each query in a fresh session. Warm time is the arithmetic mean of the four per-build session medians. MAD is the mean of within-session median absolute deviations. Cold time averages the four initial actions. CPU and managed allocation are worker-wide medians from separate profiles after timing. Operator allocation covers only the driving thread. No compilation traces or manual timers are included in the wheel timings.

| Study | Query | Order 1 | Order 2 | Warm ms | Change | MAD ms | Cold ms | CPU ms | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| six | Q6 | +0.8% | -3.2% | 30.64 → 30.28 | -1.2% | 3.29 → 2.73 | 165.7 → 172.5 | 34.3 → 34.1 | 0.24 → 0.24 |
| sixbig | Q6 | +0.5% | -0.7% | 79.33 → 79.25 | -0.1% | 4.95 → 4.60 | 221.4 → 206.9 | 174.9 → 170.4 | 1.23 → 1.25 |
| mid | Q21 | +3.9% | +5.4% | 126.76 → 132.60 | +4.6% | 8.72 → 8.11 | 290.2 → 300.8 | 181.4 → 189.5 | 18.76 → 19.25 |
| repeatmid | Q21 | +5.9% | +6.4% | 123.35 → 130.92 | +6.1% | 6.30 → 9.19 | 291.7 → 292.7 | 199.3 → 198.7 | 18.75 → 18.75 |
| nine | Q9 | -3.9% | +5.6% | 152.74 → 153.84 | +0.7% | 18.15 → 26.20 | 271.9 → 269.3 | 179.0 → 176.5 | 15.48 → 15.46 |
| checkaa | Q6 | +3.6% | +11.8% | 29.42 → 31.70 | +7.7% | 2.40 → 3.79 | 158.4 → 164.1 | 32.0 → 39.5 | 0.24 → 0.24 |
| checkaa | Q9 | +3.0% | +0.5% | 147.69 → 150.32 | +1.8% | 20.14 → 20.01 | 260.2 → 274.6 | 176.9 → 177.1 | 15.48 → 15.48 |
| checkaa | Q21 | -2.5% | +7.7% | 126.85 → 130.09 | +2.6% | 7.83 → 8.32 | 288.0 → 297.5 | 189.7 → 198.4 | 18.76 → 18.74 |
| focus | Q6 | -5.7% | +0.4% | 31.98 → 31.14 | -2.6% | 3.04 → 2.43 | 170.3 → 175.1 | 31.4 → 32.9 | 0.24 → 0.24 |
| focus | Q9 | +3.0% | -3.0% | 156.86 → 156.70 | -0.1% | 21.92 → 20.71 | 293.7 → 284.4 | 167.2 → 194.0 | 15.48 → 15.47 |
| focus | Q21 | +1.5% | -4.4% | 137.11 → 135.04 | -1.5% | 9.01 → 9.01 | 312.9 → 322.7 | 203.1 → 191.1 | 18.78 → 18.75 |
| life | Q21 | -1.0% | -5.2% | 122.94 → 119.08 | -3.1% | 16.65 → 12.05 | 312.8 → 327.0 | 147.2 → 164.3 | 18.76 → 18.75 |
| q25 | Q17 | -22.8% | +13.2% | 497.17 → 464.60 | -6.6% | 52.48 → 47.45 | 560.9 → 590.1 | 911.8 → 998.6 | 40.21 → 40.19 |
| short17 | Q17 | +1.5% | -6.2% | 936.95 → 914.58 | -2.4% | 125.71 → 239.18 | 942.6 → 934.4 | 1151.7 → 1147.2 | 85.33 → 85.30 |
| spill | Q17 | -9.2% | -1.9% | 875.79 → 828.30 | -5.4% | 182.23 → 183.94 | 960.4 → 960.4 | 974.2 → 1083.2 | 85.30 → 85.30 |
| qnine | Q9 | -2.7% | +15.5% | 750.52 → 792.03 | +5.5% | 105.91 → 52.89 | 1004.0 → 955.8 | 1012.5 → 999.8 | 70.27 → 70.22 |
| single | Q6 | -1.2% | -5.1% | 33.62 → 32.46 | -3.4% | 1.62 → 0.94 | 191.5 → 206.0 | 30.9 → 31.2 | 0.24 → 0.24 |
| single | Q12 | +4.3% | -1.7% | 54.64 → 55.15 | +0.9% | 1.61 → 1.75 | 249.7 → 247.4 | 49.4 → 58.8 | 1.84 → 1.84 |
| single | Q17 | +4.7% | -5.9% | 69.99 → 68.96 | -1.5% | 3.08 → 5.83 | 346.4 → 250.2 | 63.0 → 63.7 | 18.78 → 18.78 |
| single | Q19 | +3.1% | -26.9% | 84.99 → 72.17 | -15.1% | 1.70 → 3.09 | 281.8 → 233.4 | 79.6 → 72.7 | 2.52 → 2.52 |

### Worker age

The unchanged-wheel comparison uses the same CPUs, query order, inputs, limits and call counts as focus. Its movement illustrates host and worker variation. It is a separate experiment and has no role in adjusting the other numbers.

| Study | Query | Warm calls | Order 1 | Order 2 | Warm ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| checkaa | Q6 | 1–12 | -2.5% | +6.4% | 31.19 → 31.77 | +1.9% |
| checkaa | Q6 | 13–24 | +11.6% | +17.2% | 30.37 → 34.72 | +14.4% |
| checkaa | Q6 | 25–48 | -4.5% | +7.0% | 29.79 → 30.19 | +1.3% |
| checkaa | Q9 | 1–12 | +12.9% | +5.3% | 127.93 → 139.10 | +8.7% |
| checkaa | Q9 | 13–24 | +12.2% | -1.8% | 161.85 → 169.94 | +5.0% |
| checkaa | Q9 | 25–48 | -6.7% | -4.0% | 151.26 → 143.05 | -5.4% |
| checkaa | Q21 | 1–10 | +1.6% | -4.4% | 118.43 → 116.74 | -1.4% |
| checkaa | Q21 | 11–24 | -0.7% | +1.1% | 128.47 → 128.70 | +0.2% |
| checkaa | Q21 | 25–48 | -3.3% | +12.7% | 126.47 → 132.24 | +4.6% |
| focus | Q6 | 1–12 | -3.4% | -9.5% | 33.75 → 31.50 | -6.7% |
| focus | Q6 | 13–24 | -12.3% | +16.5% | 33.26 → 33.84 | +1.8% |
| focus | Q6 | 25–48 | -9.1% | +4.6% | 31.43 → 30.62 | -2.6% |
| focus | Q9 | 1–12 | -14.2% | +3.7% | 140.95 → 133.04 | -5.6% |
| focus | Q9 | 13–24 | -19.2% | -23.7% | 191.70 → 150.52 | -21.5% |
| focus | Q9 | 25–48 | +22.2% | -1.7% | 148.79 → 163.18 | +9.7% |
| focus | Q21 | 1–10 | +9.4% | +9.7% | 116.63 → 127.76 | +9.5% |
| focus | Q21 | 11–24 | +4.3% | -5.3% | 134.41 → 133.76 | -0.5% |
| focus | Q21 | 25–48 | -1.8% | -3.6% | 140.66 → 136.83 | -2.7% |
| life | Q21 | 1–10 | +2.0% | +8.7% | 120.05 → 126.54 | +5.4% |
| life | Q21 | 11–24 | +0.7% | -13.2% | 140.85 → 132.16 | -6.2% |
| life | Q21 | 25–48 | -10.9% | -3.7% | 140.27 → 129.84 | -7.4% |
| life | Q21 | 49–72 | +4.0% | -6.0% | 115.40 → 113.89 | -1.3% |
| life | Q21 | 73–96 | +4.8% | -3.6% | 99.41 → 99.99 | +0.6% |

### Phases and resources

Times are milliseconds. Schema, first pull and Arrow completion are cumulative from action start. Python conversion is incremental. Warm phases average session medians. Collections, pause time and JIT time come from the post-timing profiles.

| Study | Query | Cold schema | First pull | Arrow | Python | Warm pull | Warm Python | GC pause | Gen 2 | JIT |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| focus | Q6 | 121.76 → 117.67 | 169.07 → 173.85 | 170.17 → 174.96 | 0.10 → 0.10 | 31.65 → 30.85 | 0.07 → 0.07 | 4.18 → 4.75 | 6.00 → 7.00 | 0.00 → 0.00 |
| focus | Q9 | 96.95 → 95.14 | 292.60 → 283.33 | 293.29 → 283.98 | 0.40 → 0.38 | 156.10 → 155.96 | 0.50 → 0.51 | 13.87 → 17.00 | 7.00 → 9.00 | 0.00 → 0.07 |
| focus | Q21 | 82.01 → 87.45 | 311.95 → 321.75 | 312.79 → 322.58 | 0.11 → 0.11 | 136.75 → 134.73 | 0.10 → 0.09 | 7.94 → 9.89 | 9.00 → 10.00 | 0.34 → 0.14 |
| life | Q21 | 77.57 → 91.39 | 311.84 → 326.09 | 312.65 → 326.84 | 0.14 → 0.13 | 122.63 → 118.78 | 0.09 → 0.09 | 6.84 → 8.02 | 9.00 → 9.00 | 0.00 → 0.11 |
| q25 | Q17 | 127.77 → 179.10 | 559.65 → 588.98 | 560.72 → 589.96 | 0.16 → 0.14 | 496.83 → 464.30 | 0.07 → 0.07 | 24.00 → 25.99 | 22.00 → 22.00 | 222.12 → 225.09 |
| short17 | Q17 | 123.41 → 116.52 | 941.31 → 933.27 | 942.48 → 934.24 | 0.16 → 0.15 | 936.69 → 914.24 | 0.07 → 0.07 | 29.79 → 28.61 | 39.50 → 36.50 | 325.27 → 290.62 |
| spill | Q17 | 121.79 → 123.33 | 959.23 → 959.26 | 960.30 → 960.28 | 0.13 → 0.14 | 875.01 → 828.00 | 0.07 → 0.06 | 26.33 → 27.51 | 36.00 → 34.50 | 235.62 → 302.18 |
| qnine | Q9 | 98.19 → 105.42 | 1002.88 → 954.69 | 1003.57 → 955.29 | 0.46 → 0.52 | 749.77 → 791.32 | 0.46 → 0.42 | 46.94 → 49.28 | 42.50 → 44.50 | 173.74 → 101.26 |
| single | Q6 | 135.85 → 156.01 | 190.32 → 204.71 | 191.43 → 205.85 | 0.11 → 0.11 | 33.34 → 32.20 | 0.07 → 0.07 | 4.32 → 5.02 | 6.00 → 6.00 | 0.00 → 0.00 |
| single | Q12 | 135.39 → 130.44 | 248.57 → 246.56 | 249.61 → 247.35 | 0.08 → 0.08 | 54.36 → 54.82 | 0.06 → 0.06 | 1.72 → 1.90 | 2.00 → 2.00 | 0.00 → 0.00 |
| single | Q17 | 134.15 → 124.34 | 345.52 → 249.13 | 346.34 → 250.17 | 0.07 → 0.08 | 69.72 → 68.65 | 0.07 → 0.07 | 1.81 → 1.91 | 2.00 → 2.00 | 0.00 → 0.00 |
| single | Q19 | 113.67 → 100.05 | 280.74 → 232.69 | 281.72 → 233.27 | 0.11 → 0.09 | 84.67 → 71.89 | 0.07 → 0.07 | 11.32 → 10.54 | 11.00 → 11.00 | 0.00 → 0.00 |

| Study | Query | Tree MiB¹ | Worker MiB | State MiB | Spill runs | Peak spill bytes | Bytes written |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| focus | Q6 | 629.9 | 167.2 → 166.2 | 0.03 → 0.03 | 0 → 0 | 0 → 0 | 0 → 0 |
| focus | Q9 | 629.9 | 320.6 → 312.7 | 3.45 → 3.45 | 16 → 16 | 5171232 → 5171232 | 5171232 → 5171232 |
| focus | Q21 | 629.9 | 244.0 → 251.0 | 3.07 → 3.07 | 52 → 52 | 3721504 → 3721504 | 10029544 → 10029544 |
| life | Q21 | 611.6 | 252.7 → 248.3 | 3.07 → 3.07 | 52 → 52 | 3721504 → 3721504 | 10029544 → 10029544 |
| q25 | Q17 | 768.1 | 257.7 → 259.5 | 4.87 → 4.87 | 37 → 37 | 3700680 → 3700680 | 9879792 → 9879792 |
| short17 | Q17 | 871.9 | 243.7 → 250.8 | 4.89 → 4.89 | 115 → 115 | 8170488 → 8170488 | 34026272 → 34026272 |
| spill | Q17 | 872.8 | 275.0 → 294.2 | 4.89 → 4.89 | 115 → 115 | 8170488 → 8170488 | 34026272 → 34026272 |
| qnine | Q9 | 874.9 | 335.6 → 327.2 | 7.60 → 7.60 | 48 → 48 | 25816000 → 25816000 | 25816000 → 25816000 |
| single | Q6 | 623.4 | 126.5 → 126.3 | 0.03 → 0.03 | 0 → 0 | 0 → 0 | 0 → 0 |
| single | Q12 | 623.4 | 128.4 → 132.4 | 23.56 → 23.56 | 0 → 0 | 0 → 0 | 0 → 0 |
| single | Q17 | 623.4 | 166.2 → 160.2 | 21.47 → 21.47 | 0 → 0 | 0 → 0 | 0 → 0 |
| single | Q19 | 623.4 | 146.4 → 147.3 | 0.01 → 0.01 | 0 → 0 | 0 → 0 | 0 → 0 |

¹ Tree RSS is the largest 250 ms supervisor sample across both orders including clients and the reference engine. The worker column is the largest lifetime process peak recorded by a profile. State is the largest tracked query reservation. Spill columns show the observed range across profiles. Sampling can miss brief peaks.

## First actions and process CPU

On CPUs 28–31 the cold action tool alternated A Z Z A then Z A A Z. Each leg used three runs for Q17 or one for Q9 and Q21, with fresh, prestarted and separately instrumented prestarted workers. Each mode therefore has 12 Q17 sessions per build or four for the other queries. The table averages action values within each window and then across sessions. RSS is resident memory after an action. CPU comes from process ticks with 10 ms resolution. Runtime snapshots add overhead and are reported separately. The counters include compilation, GC and other threads. A change in a single interval does not establish a cause.

| Query | Worker | Actions | Elapsed ms | Pull ms | CPU ms | RSS MiB | JIT ms | GC pause ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q17 | fresh | First | 228.5 → 216.9 | 225.4 → 213.4 | 245.0 → 236.7 | 141.3 → 139.3 | — | — |
| Q17 | fresh | 1–2 | 60.4 → 58.3 | 57.6 → 55.3 | 92.9 → 93.3 | 158.9 → 158.5 | — | — |
| Q17 | prestarted | First | 187.0 → 176.6 | 183.8 → 173.6 | 211.7 → 202.5 | 139.7 → 140.9 | — | — |
| Q17 | prestarted | 1–2 | 63.4 → 56.0 | 60.6 → 53.4 | 93.8 → 87.5 | 159.0 → 157.7 | — | — |
| Q17 | prestarted with counters | First | 181.7 → 167.0 | 178.8 → 164.3 | 205.0 → 195.0 | 144.9 → 147.0 | 27.7 → 28.3 | 10.2 → 9.5 |
| Q17 | prestarted with counters | 1–2 | 57.3 → 64.3 | 54.4 → 61.5 | 94.2 → 95.4 | 164.0 → 170.1 | 2.1 → 3.9 | 8.6 → 8.6 |
| Q21 | fresh | First | 335.9 → 324.2 | 332.4 → 321.0 | 377.5 → 362.5 | 138.4 → 139.2 | — | — |
| Q21 | fresh | 1–10 | 133.4 → 124.3 | 130.0 → 120.6 | 194.8 → 186.2 | 178.0 → 178.5 | — | — |
| Q21 | fresh | 11–20 | 156.8 → 139.0 | 153.2 → 135.2 | 236.5 → 219.8 | 205.8 → 204.0 | — | — |
| Q21 | prestarted | First | 304.6 → 274.9 | 301.0 → 271.5 | 322.5 → 310.0 | 141.6 → 140.7 | — | — |
| Q21 | prestarted | 1–10 | 155.1 → 125.3 | 151.7 → 121.6 | 214.2 → 185.2 | 184.1 → 182.5 | — | — |
| Q21 | prestarted | 11–20 | 164.9 → 135.7 | 161.3 → 132.1 | 259.5 → 218.8 | 207.1 → 207.5 | — | — |
| Q21 | prestarted with counters | First | 293.5 → 271.2 | 289.4 → 266.8 | 337.5 → 317.5 | 148.8 → 145.1 | 73.2 → 70.9 | 17.7 → 15.7 |
| Q21 | prestarted with counters | 1–10 | 142.0 → 126.1 | 138.8 → 122.6 | 204.5 → 190.0 | 187.9 → 191.0 | 25.7 → 20.4 | 15.0 → 14.2 |
| Q21 | prestarted with counters | 11–20 | 170.2 → 135.2 | 166.5 → 131.6 | 257.0 → 217.8 | 217.2 → 216.3 | 54.0 → 35.5 | 13.7 → 12.0 |
| Q9 | fresh | First | 326.5 → 425.2 | 323.1 → 421.7 | 392.5 → 502.5 | 165.8 → 155.7 | — | — |
| Q9 | fresh | 1–10 | 177.4 → 158.5 | 173.5 → 154.7 | 259.5 → 234.8 | 216.3 → 213.9 | — | — |
| Q9 | fresh | 11–20 | 180.7 → 179.4 | 176.7 → 175.5 | 283.5 → 280.8 | 254.2 → 249.3 | — | — |
| Q9 | prestarted | First | 257.7 → 264.5 | 254.1 → 261.1 | 297.5 → 315.0 | 167.6 → 163.6 | — | — |
| Q9 | prestarted | 1–10 | 168.4 → 154.9 | 164.6 → 150.8 | 252.0 → 231.2 | 225.4 → 217.5 | — | — |
| Q9 | prestarted | 11–20 | 174.5 → 166.0 | 170.6 → 162.1 | 275.5 → 258.0 | 259.0 → 256.8 | — | — |
| Q9 | prestarted with counters | First | 233.7 → 252.1 | 230.1 → 247.8 | 277.5 → 287.5 | 172.1 → 170.2 | 41.2 → 44.4 | 15.3 → 15.7 |
| Q9 | prestarted with counters | 1–10 | 165.6 → 178.6 | 161.8 → 174.7 | 247.2 → 253.0 | 223.2 → 220.8 | 41.1 → 43.8 | 17.3 → 17.6 |
| Q9 | prestarted with counters | 11–20 | 185.8 → 185.5 | 182.0 → 181.6 | 288.8 → 290.2 | 263.4 → 260.4 | 69.2 → 70.9 | 17.8 → 17.5 |

Q9 had a 789 ms fresh action on Z and a 450 ms one on A. All samples were kept. With twelve sessions per build and two warm actions, the repeated first-action means were 267.3 → 267.3 ms fresh and 236.8 → 233.4 ms prestarted.

## All 22 queries

Each cell compares sums or averages of session medians, in milliseconds unless marked otherwise. The first sweep used two warm calls and one profile. Several unrelated queries moved in the same direction while other jobs ran on the host. We repeated both modes with four warm calls, moved to different CPUs and ran the second bounded order first. The two sweeps remain separate.

### Two warm calls

| Query | Bounded ms | Change | Order 1 | Order 2 | Serial ms | Change | Order 1 | Order 2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 44.40 → 57.62 | +29.8% | +29.7% | +29.9% | 68.59 → 76.10 | +11.0% | +14.7% | +7.3% |
| Q2 | 60.87 → 65.55 | +7.7% | -6.2% | +25.7% | 21.14 → 22.50 | +6.5% | +8.9% | +4.2% |
| Q3 | 42.65 → 45.53 | +6.8% | +3.1% | +10.3% | 42.27 → 48.36 | +14.4% | +27.9% | +2.2% |
| Q4 | 26.16 → 35.81 | +36.9% | +88.7% | -6.1% | 28.42 → 30.74 | +8.2% | +15.5% | +1.2% |
| Q5 | 43.16 → 47.36 | +9.7% | +3.3% | +15.9% | 42.12 → 44.19 | +4.9% | +2.2% | +7.5% |
| Q6 | 29.75 → 37.44 | +25.8% | +29.1% | +22.5% | 31.55 → 33.78 | +7.1% | +17.6% | -3.0% |
| Q7 | 56.13 → 55.87 | -0.5% | -5.6% | +5.0% | 56.54 → 63.52 | +12.4% | +6.7% | +19.0% |
| Q8 | 48.41 → 56.38 | +16.5% | +17.7% | +15.0% | 65.14 → 77.66 | +19.2% | +18.9% | +19.5% |
| Q9 | 123.74 → 149.16 | +20.5% | +28.2% | +12.5% | 81.30 → 87.27 | +7.3% | -8.9% | +24.5% |
| Q10 | 80.53 → 84.95 | +5.5% | -2.3% | +13.9% | 74.13 → 84.12 | +13.5% | +2.9% | +24.3% |
| Q11 | 42.00 → 38.90 | -7.4% | -12.8% | -1.5% | 31.37 → 32.33 | +3.1% | +5.0% | +1.5% |
| Q12 | 41.53 → 44.02 | +6.0% | -13.2% | +30.1% | 56.90 → 58.23 | +2.3% | -0.6% | +4.9% |
| Q13 | 80.41 → 75.40 | -6.2% | -21.0% | +14.0% | 67.44 → 69.95 | +3.7% | +6.7% | +1.8% |
| Q14 | 49.31 → 48.92 | -0.8% | -7.8% | +7.3% | 45.81 → 43.74 | -4.5% | -10.0% | +0.2% |
| Q15 | 23.02 → 26.89 | +16.8% | +5.2% | +30.7% | 31.18 → 30.59 | -1.9% | -10.0% | +6.2% |
| Q16 | 57.97 → 59.61 | +2.8% | -5.8% | +13.7% | 16.23 → 17.26 | +6.3% | -7.5% | +20.9% |
| Q17 | 62.08 → 56.62 | -8.8% | -12.7% | -4.6% | 65.32 → 72.41 | +10.9% | -3.5% | +27.8% |
| Q18 | 124.95 → 119.17 | -4.6% | -1.1% | -8.4% | 49.20 → 59.57 | +21.1% | +0.7% | +42.1% |
| Q19 | 58.57 → 55.31 | -5.6% | -19.2% | +11.7% | 68.85 → 69.54 | +1.0% | +5.7% | -3.5% |
| Q20 | 55.72 → 59.32 | +6.5% | +6.9% | +6.1% | 52.60 → 52.36 | -0.5% | +6.0% | -7.2% |
| Q21 | 122.00 → 126.82 | +3.9% | -9.0% | +16.3% | 71.67 → 78.98 | +10.2% | +9.4% | +11.0% |
| Q22 | 44.06 → 43.88 | -0.4% | -4.3% | +3.9% | 38.08 → 41.08 | +7.9% | +12.7% | +3.0% |
| Warm sum | 1317.4 → 1390.6 | +5.6% | +0.9% | +10.6% | 1105.9 → 1194.3 | +8.0% | +5.3% | +10.6% |
| Cold sum | 5009.8 → 5273.7 | +5.3% | +4.3% | +6.2% | 4992.4 → 5274.6 | +5.7% | +4.4% | +6.9% |
| CPU sum | 1844.6 → 1948.6 | +5.6% | -2.9% | +11.7% | 1094.5 → 1142.9 | +4.4% | +2.7% | +7.0% |
| Allocated MiB | 161.8 → 162.1 | +0.2% | +0.1% | +0.2% | 189.0 → 189.0 | +0.0% | +0.1% | +0.0% |

### Four warm calls

| Query | Bounded ms | Change | Order 1 | Order 2 | Serial ms | Change | Order 1 | Order 2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 43.75 → 48.09 | +9.9% | +23.1% | -1.9% | 68.06 → 79.63 | +17.0% | +31.4% | +1.5% |
| Q2 | 66.87 → 57.05 | -14.7% | -4.1% | -23.2% | 20.14 → 22.86 | +13.5% | +28.9% | -2.4% |
| Q3 | 45.37 → 42.34 | -6.7% | -6.8% | -6.5% | 43.98 → 47.20 | +7.3% | +19.0% | -4.7% |
| Q4 | 25.18 → 24.61 | -2.3% | -7.6% | +4.3% | 28.04 → 28.15 | +0.4% | +2.6% | -1.9% |
| Q5 | 44.33 → 45.51 | +2.7% | -0.0% | +5.1% | 39.96 → 41.28 | +3.3% | +6.4% | +0.1% |
| Q6 | 37.52 → 32.45 | -13.5% | -20.2% | -7.2% | 28.75 → 27.83 | -3.2% | -3.5% | -2.9% |
| Q7 | 59.96 → 57.61 | -3.9% | -4.8% | -3.2% | 47.91 → 61.03 | +27.4% | +42.2% | +12.1% |
| Q8 | 49.31 → 42.88 | -13.0% | +0.2% | -22.1% | 57.80 → 60.50 | +4.7% | +10.9% | -1.6% |
| Q9 | 151.22 → 118.38 | -21.7% | -10.8% | -30.5% | 77.91 → 83.29 | +6.9% | +15.2% | -2.3% |
| Q10 | 76.07 → 90.38 | +18.8% | +7.0% | +28.1% | 77.70 → 85.72 | +10.3% | +14.7% | +4.4% |
| Q11 | 42.61 → 41.44 | -2.7% | -15.5% | +9.6% | 26.85 → 38.65 | +44.0% | +80.7% | +5.5% |
| Q12 | 52.12 → 41.73 | -19.9% | -9.8% | -27.5% | 47.60 → 50.99 | +7.1% | +13.7% | +0.4% |
| Q13 | 81.44 → 87.77 | +7.8% | +3.6% | +11.5% | 52.94 → 65.45 | +23.6% | +49.4% | -2.9% |
| Q14 | 48.60 → 47.41 | -2.4% | -1.9% | -3.0% | 36.79 → 42.04 | +14.3% | +21.0% | +7.3% |
| Q15 | 23.54 → 26.16 | +11.1% | +1.7% | +17.8% | 25.11 → 26.65 | +6.1% | +12.4% | -0.1% |
| Q16 | 59.03 → 62.17 | +5.3% | +8.5% | +2.1% | 13.56 → 14.17 | +4.5% | +6.5% | +2.2% |
| Q17 | 52.88 → 59.15 | +11.9% | -3.1% | +24.2% | 60.34 → 64.97 | +7.7% | +8.5% | +6.8% |
| Q18 | 129.16 → 157.76 | +22.1% | +47.5% | +1.8% | 47.75 → 51.74 | +8.4% | +7.9% | +8.9% |
| Q19 | 54.83 → 60.29 | +10.0% | -4.7% | +24.9% | 67.16 → 84.98 | +26.5% | +50.8% | +1.6% |
| Q20 | 51.13 → 59.18 | +15.8% | +6.4% | +23.7% | 46.18 → 51.82 | +12.2% | +13.7% | +10.5% |
| Q21 | 115.86 → 130.09 | +12.3% | -1.5% | +26.4% | 68.39 → 67.68 | -1.0% | +2.0% | -4.2% |
| Q22 | 41.17 → 41.54 | +0.9% | -24.1% | +30.3% | 35.28 → 36.37 | +3.1% | +9.8% | -3.5% |
| Warm sum | 1352.0 → 1374.0 | +1.6% | +1.5% | +1.7% | 1018.2 → 1133.0 | +11.3% | +20.3% | +1.6% |
| Cold sum | 5257.2 → 5222.5 | -0.7% | -0.9% | -0.5% | 4760.6 → 5472.4 | +15.0% | +27.5% | +1.4% |
| CPU sum | 2052.7 → 2014.4 | -1.9% | +0.8% | -27.2% | 1008.3 → 1067.5 | +5.9% | +11.9% | +2.3% |
| Allocated MiB | 161.4 → 161.6 | +0.1% | +0.7% | -0.2% | 188.9 → 188.9 | +0.0% | -1.4% | -0.0% |

### Serial repeat and identical wheels

After the large parallel runs finished we repeated the two-call serial suite on CPU 15. CPU 17 ran the same jobs at the same time with two installations of A. The placements differ. This checks for whole-suite variation and cannot remove noise from an individual result.

| Query | Serial repeat ms | Change | Order 1 | Order 2 | Identical wheel ms | Change | Order 1 | Order 2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 64.13 → 64.32 | +0.3% | +0.0% | +0.6% | 63.89 → 63.95 | +0.1% | +0.0% | +0.1% |
| Q2 | 18.45 → 19.56 | +6.0% | +5.6% | +6.5% | 19.58 → 19.75 | +0.9% | +4.4% | -2.7% |
| Q3 | 39.53 → 38.29 | -3.1% | -3.7% | -2.6% | 38.73 → 41.02 | +5.9% | +12.7% | -0.8% |
| Q4 | 25.75 → 25.54 | -0.8% | -1.1% | -0.6% | 25.22 → 25.43 | +0.8% | +1.1% | +0.6% |
| Q5 | 38.04 → 38.01 | -0.1% | -2.1% | +2.0% | 39.25 → 38.25 | -2.6% | -6.7% | +1.9% |
| Q6 | 27.09 → 26.72 | -1.3% | +0.6% | -3.3% | 29.54 → 26.59 | -10.0% | -16.8% | -2.0% |
| Q7 | 45.63 → 44.32 | -2.9% | -2.2% | -3.5% | 43.69 → 44.08 | +0.9% | +1.3% | +0.5% |
| Q8 | 57.52 → 55.58 | -3.4% | +0.1% | -6.6% | 55.29 → 55.97 | +1.2% | -2.2% | +4.7% |
| Q9 | 68.21 → 71.85 | +5.3% | -0.0% | +10.7% | 68.36 → 69.30 | +1.4% | +0.2% | +2.5% |
| Q10 | 60.68 → 60.69 | +0.0% | -0.6% | +0.6% | 59.00 → 60.47 | +2.5% | -0.1% | +5.1% |
| Q11 | 25.68 → 25.58 | -0.4% | -0.8% | +0.0% | 26.02 → 26.00 | -0.0% | +0.9% | -0.9% |
| Q12 | 45.12 → 45.05 | -0.2% | +0.6% | -0.9% | 44.73 → 45.13 | +0.9% | -1.0% | +2.8% |
| Q13 | 48.28 → 47.50 | -1.6% | -0.9% | -2.3% | 47.30 → 50.29 | +6.3% | +6.7% | +6.0% |
| Q14 | 35.63 → 35.95 | +0.9% | +4.1% | -2.1% | 34.71 → 36.74 | +5.9% | +7.4% | +4.3% |
| Q15 | 24.54 → 24.83 | +1.2% | +3.2% | -0.7% | 23.98 → 24.60 | +2.6% | +6.3% | -1.0% |
| Q16 | 14.10 → 14.28 | +1.3% | +4.4% | -1.8% | 14.54 → 14.62 | +0.6% | +9.0% | -6.5% |
| Q17 | 55.91 → 58.27 | +4.2% | +3.0% | +5.4% | 56.34 → 56.39 | +0.1% | +1.9% | -1.7% |
| Q18 | 46.03 → 48.63 | +5.6% | +10.3% | +1.3% | 46.67 → 47.04 | +0.8% | -2.4% | +3.9% |
| Q19 | 63.44 → 64.41 | +1.5% | +3.5% | -0.4% | 63.11 → 64.43 | +2.1% | +5.1% | -0.7% |
| Q20 | 42.45 → 44.40 | +4.6% | +5.8% | +3.4% | 43.23 → 45.12 | +4.4% | +3.5% | +5.2% |
| Q21 | 66.27 → 66.43 | +0.2% | +0.4% | +0.1% | 65.28 → 63.92 | -2.1% | -4.4% | +0.2% |
| Q22 | 32.71 → 33.18 | +1.4% | -2.7% | +5.7% | 33.49 → 33.01 | -1.4% | +0.3% | -3.0% |
| Warm sum | 945.2 → 953.4 | +0.9% | +1.1% | +0.7% | 941.9 → 952.1 | +1.1% | +0.8% | +1.4% |
| Cold sum | 4279.9 → 4273.5 | -0.2% | +0.6% | -0.9% | 4234.5 → 4269.1 | +0.8% | +1.1% | +0.5% |

### Longer checks

The bounded controls repeat the queries that slowed in both initial orders plus Q21. The serial controls include the slower queries, with separate filter checks in single. Individual regressions remain visible.

| Study | Query | Order 1 | Order 2 | Warm ms | Change | MAD ms | Cold ms | CPU ms | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| controls | Q1 | -8.8% | +22.0% | 49.61 → 51.76 | +4.3% | 3.48 → 4.88 | 219.7 → 191.3 | 87.2 → 101.7 | 0.53 → 0.53 |
| controls | Q3 | -10.5% | +3.5% | 48.19 → 46.25 | -4.0% | 2.86 → 1.88 | 208.2 → 208.8 | 76.7 → 58.8 | 5.52 → 5.40 |
| controls | Q5 | -24.8% | -8.4% | 56.46 → 46.78 | -17.1% | 7.39 → 4.13 | 233.4 → 214.8 | 102.0 → 82.6 | 6.71 → 6.71 |
| controls | Q6 | -10.8% | -3.6% | 32.09 → 29.76 | -7.3% | 2.38 → 2.29 | 165.3 → 161.1 | 32.2 → 32.1 | 0.24 → 0.24 |
| controls | Q8 | -4.2% | -5.9% | 44.33 → 42.11 | -5.0% | 2.32 → 2.05 | 235.7 → 237.9 | 77.0 → 79.6 | 6.59 → 6.59 |
| controls | Q9 | -17.7% | +3.5% | 144.88 → 132.96 | -8.2% | 17.87 → 8.19 | 293.3 → 272.0 | 190.5 → 201.9 | 15.49 → 15.47 |
| controls | Q15 | +12.2% | -10.5% | 21.33 → 21.44 | +0.5% | 1.31 → 1.79 | 173.2 → 170.1 | 37.9 → 38.1 | 3.27 → 3.28 |
| controls | Q20 | -15.1% | -12.9% | 64.88 → 55.80 | -14.0% | 5.45 → 6.19 | 219.7 → 233.0 | 76.4 → 84.4 | 9.04 → 9.05 |
| controls | Q21 | +0.3% | +3.2% | 118.39 → 120.48 | +1.8% | 6.21 → 8.12 | 310.0 → 303.9 | 185.0 → 196.3 | 18.99 → 18.67 |
| ctrls | Q1 | -1.3% | +1.1% | 64.58 → 64.50 | -0.1% | 0.65 → 0.78 | 200.4 → 208.5 | 66.7 → 68.9 | 0.46 → 0.46 |
| ctrls | Q2 | -1.4% | +3.4% | 17.81 → 17.97 | +0.9% | 1.36 → 0.87 | 178.9 → 187.0 | 16.4 → 17.6 | 6.09 → 6.09 |
| ctrls | Q3 | -0.7% | +4.0% | 38.85 → 39.46 | +1.5% | 0.84 → 0.45 | 209.9 → 211.2 | 41.3 → 42.6 | 16.46 → 16.46 |
| ctrls | Q4 | -1.3% | +2.8% | 26.20 → 26.36 | +0.6% | 0.40 → 0.36 | 180.8 → 182.5 | 27.5 → 28.8 | 7.35 → 7.35 |
| ctrls | Q5 | -2.1% | +4.4% | 37.81 → 38.17 | +1.0% | 0.87 → 0.89 | 199.6 → 210.2 | 39.7 → 40.2 | 3.86 → 3.86 |
| ctrls | Q7 | +5.0% | +1.4% | 44.59 → 46.04 | +3.3% | 0.64 → 0.78 | 228.5 → 227.0 | 48.6 → 47.5 | 12.71 → 12.71 |
| ctrls | Q8 | +1.0% | +1.6% | 54.79 → 55.51 | +1.3% | 0.82 → 0.71 | 226.2 → 228.1 | 57.2 → 57.9 | 6.08 → 6.08 |
| ctrls | Q10 | -0.5% | +23.9% | 61.04 → 67.77 | +11.0% | 1.21 → 2.68 | 247.4 → 244.6 | 63.5 → 66.8 | 12.89 → 12.89 |
| ctrls | Q11 | -2.0% | +2.0% | 26.15 → 26.12 | -0.1% | 1.32 → 0.79 | 187.7 → 192.3 | 23.1 → 23.1 | 3.70 → 3.70 |
| ctrls | Q13 | +3.7% | +6.4% | 49.84 → 52.33 | +5.0% | 1.76 → 1.66 | 148.0 → 155.8 | 50.2 → 53.2 | 8.75 → 8.75 |
| ctrls | Q18 | +18.5% | -5.1% | 46.57 → 49.88 | +7.1% | 2.56 → 2.53 | 215.1 → 231.8 | 43.3 → 44.9 | 22.95 → 22.95 |
| ctrls | Q21 | -3.0% | +2.1% | 65.29 → 64.95 | -0.5% | 1.88 → 2.34 | 257.5 → 290.3 | 68.8 → 67.4 | 29.83 → 29.82 |
| ctrls | Q22 | +0.5% | +0.7% | 33.09 → 33.28 | +0.6% | 0.49 → 0.54 | 175.3 → 181.7 | 34.1 → 34.4 | 6.80 → 6.80 |

## Reproduction

Start with [RAM-backed analytical checks](ram-backed-analytical-checks.md#reproduce-safely-on-linux). Build the locked Linux Release wheels in private executable tmpfs and verify them before installing into separate Python 3.12 environments. Keep both package caches offline. Use its `run_checked` wrapper with 60 GiB RAM and 32 GiB filesystem free-space floors. All local data tests used loopback isolation. The pinned .NET SDK is 11.0.100. Each wheel is version 0.100.0. The final wheel uses the same engine and Python sources as `dfbf2a0`. Three additional small or wide replay tests and the extra overflow assertions were added to the test tree after the wheel snapshot. Trial wheels are local experiments, retained here by hash only.

| Build | Contents | Wheel SHA-256 |
| --- | ---: | ---: |
| A | Baseline and AA | `4904140677c6e649a70217bc52ae7dd41185492287ea56356a682737caa0f60e` |
| B | Range trial before final prefix binding | `9d58ba008266f73990c877a9dd9f828a6a843e00a62548933c09d91fc52e6ae0` |
| C | First bitmap trial | `4ea283aabbba6cf9fc0fab8c18c056985333b31dc3256c5ef207aea8ed680056` |
| D | Block append trial | `de48b3785d12246d312d332d85051c073cf771875ea37603c01162c0107c6825` |
| G | Restricted bitmap trial | `a810de850d564b208262b973798aadaa3f9ee8174fd0a0d06b57de017bb45aac` |
| Z | Final engine | `393a5177618eaf0acbfef0d3b090867ef5ed11607e04bd6ad54f705157553c94` |

| Studies | SF | Line items | Total Parquet bytes |
| --- | ---: | ---: | ---: |
| six | 0.1 | 600,572 | 20,264,026 |
| sixbig | 0.5 | 2,999,671 | 106,031,332 |
| mid, repeatmid, life | 0.1 | 600,572 | 25,911,168 |
| nine, checkaa, focus | 0.1 | 600,572 | 30,835,654 |
| q25 | 0.25 | 1,499,579 | 53,343,239 |
| short17, spill | 0.5 | 2,999,671 | 109,219,816 |
| qnine | 0.5 | 2,999,671 | 159,732,133 |
| single | 0.1 | 600,572 | 26,459,131 |
| full, serial, full2, serial2, controls, ctrls, light, same | 0.1 | 600,572 | 32,074,382 |

Set `DOTNET_PROCESSOR_COUNT=4` inside the wrapper. Bounded runs use four readers and execution lanes, 8,192 rows per batch, 64 MiB of query memory, 32,768 state rows and 1 GiB of spill. Serial runs use one lane and reader with spill disabled.

Use the following Bash commands from the project root. Set the interpreter variables for the installed builds. AA is a second install of A. The trial commands describe the intermediate measurements. B is the initial decimal range trial, C and G are the two bitmap trials and D is the block append change alone. The final and unchanged-wheel checks require only A, AA and Z. Use separate output names and reverse the explicit query lists along with the interpreters in order 2. Keep the default 22-query order for both complete suites.

```bash
measure() {
    local name=$1 left=$2 right=$3 sf=$4 warm=$5 profiles=$6
    shift 6
    run_checked "$name" python3 -m tools.benchmarks.run_tpch_matrix \
        --baseline "$left" --candidate "$right" --cpus "${cpus[@]}" \
        --scale-factor "$sf" --runs 1 --warm-repeats "$warm" \
        --profile-repeats "$profiles" --schema-timings --output-dir "$scratch/$name" "$@"
}
bounded=(--mode parallel-spill --spill bounded)
serial=(--mode serial)
cpus=(8 9 10 11)
measure six "$A" "$B" .1 48 6 "${bounded[@]}" --queries 6
measure sixbig "$A" "$B" .5 16 6 "${bounded[@]}" --queries 6
measure checkaa "$A" "$AA" .1 48 3 "${bounded[@]}" --queries 6,9,21
measure focus "$A" "$Z" .1 48 5 "${bounded[@]}" --queries 6,9,21
measure full2 "$A" "$Z" .1 4 1 "${bounded[@]}"
cpus=(12 13 14 15)
measure mid "$A" "$C" .1 64 5 "${bounded[@]}" --queries 21
measure repeatmid "$A" "$G" .1 48 5 "${bounded[@]}" --queries 21
measure life "$A" "$Z" .1 96 5 "${bounded[@]}" --queries 21
measure short17 "$A" "$Z" .5 5 2 "${bounded[@]}" --queries 17
cpus=(16 17 18 19)
measure nine "$A" "$D" .1 48 6 "${bounded[@]}" --queries 9
measure full "$A" "$Z" .1 2 1 "${bounded[@]}"
measure q25 "$A" "$Z" .25 6 2 "${bounded[@]}" --queries 17
measure controls "$A" "$Z" .1 12 2 "${bounded[@]}" --queries 1,3,5,6,8,9,15,20,21
cpus=(24 25 26 27)
measure spill "$A" "$Z" .5 8 3 "${bounded[@]}" --queries 17
measure qnine "$A" "$Z" .5 6 2 "${bounded[@]}" --queries 9
cpus=(22)
measure serial "$A" "$Z" .1 2 1 "${serial[@]}"
measure single "$A" "$Z" .1 14 3 "${serial[@]}" --queries 6,12,17,19
measure ctrls "$A" "$Z" .1 10 2 "${serial[@]}" --queries 1,2,3,4,5,7,8,10,11,13,18,21,22
cpus=(15)
measure light "$A" "$Z" .1 2 1 "${serial[@]}"
cpus=(17)
measure same "$A" "$AA" .1 2 1 "${serial[@]}"
cpus=(21)
measure serial2 "$A" "$Z" .1 4 1 "${serial[@]}"
```

For action counters, set `py`, `q`, `runs`, `warm` and a unique `name` per leg. Use three runs and two warm calls for Q17 and the Q9 startup repeat. Use one run and twenty warm calls for Q21 and the initial Q9 check.

```bash
limits=(--batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768
        --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4)
run_checked "$name" taskset -c 28-31 "$py" -m tools.benchmarks.tpch_cold_actions \
    --query "$q" --scale-factor .1 --runs "$runs" --warm-repeats "$warm" "${limits[@]}" \
    --worker-totals --worker-residency --worker-runtime-deltas --thread-scheduler \
    --output "$scratch/$name.json"
```

Use the [same temporary timing approach](compact-frames-and-short-filters.md#replay-cpu) with the intervals above for a diagnostic rebuild. Set `REPARK_CLI` inside isolation to the framework-dependent instrumented Release DLL. Invoke `python -m tools.benchmarks.tpch` with the same bounded limits, SF 0.1, one run, one warm repeat and the stated profile count. The two-query traces use Q9 then Q21 on CPUs 24–27 for the trial and 28–31 for Z. The longer Q9 trace uses CPUs 20,21,23. This is a three-CPU affinity with four execution lanes. Do not combine its absolute timings with the four-CPU results.

## Verification

All 168 matrix legs passed DuckDB verification across 1,392 first actions, 10,232 warm actions and 2,032 profiles. Input hashes, complete output rows and schemas agreed across legs of each study. Profiles ended with zero tracked memory and spill. The separate cold-action runs checked results and left zero spill files. The runtime controls used generated data from DuckDB 2.0.0 with the default dbgen seeds, one generator thread, Snappy compression and 32,768-row groups.

The Release solution passed 4,404 tests. The isolated installed wheel passed the native Iceberg smoke check and 2,784 Python tests with 0 skipped. Local verification used the following commands inside the resource and loopback wrapper.

```bash
dotnet restore RePark.slnx --locked-mode
dotnet test RePark.slnx -c Release --no-restore
python scripts/iceberg/check_install.py
DOTNET_PROCESSOR_COUNT=1 JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=1 \
    python -m pytest -q -n 3 --dist loadfile --max-worker-restart=0 tests
```

Across the monitored builds, tests and measurements, minimum available RAM was 92.2 GiB, minimum free tmpfs was 57.1 GiB and minimum free checkout filesystem space was 133.6 GiB. Maximum sampled RSS for any one supervised process tree was 3.34 GiB. Several runs overlapped on distinct CPU sets. This is shared host evidence and does not isolate external processes or shared memory bandwidth.
