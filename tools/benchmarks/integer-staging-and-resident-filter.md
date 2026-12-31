# Integer staging and resident filters

This follow-up to [decimal ranges and join replay](decimal-ranges-and-join-replay.md) compares installed Linux Release wheels on generated TPC-H Parquet data. The primary comparison is `cff03bf` (A) to `e98d7fa` (Z). The [earlier serial regressions](decimal-ranges-and-join-replay.md#longer-checks) also get a direct comparison from `ead2c09` (O). This is a shared-host diagnostic. There is no release speed claim.

## Decision

- **Q21 startup.** Keep the narrow partition writer. Its early CPU cost fell in both orders, and warm calls 1–10 took 142.48 → 121.75 ms. The prestarted first action improved 14.2%. A fresh process still took about 318 ms. One order's early warm gain was smaller than the 7% movement between two installs of A.
- **Q9 worker age.** The orders build used less CPU at both ends of the trace. The wide filtered probe remained expensive. In the 64-call study, calls 25–48 slowed 11.4%. The 96-call repeat improved 4.4% in that interval, 5.7% on calls 73–96 and 7.0% overall. SF 0.5 changed by +2.2% with split orders. Keep late latency open.
- **Q17 spill.** Keep the optional resident filter. At SF 0.5 warm time fell 4.4% in aggregate, both orders improved, and median profile CPU fell 10.3%. Routing savings were consistent. Merge CPU and warm variation remain large. SF 0.25 split by order and the resident control rose 1.9%.
- **Q7, Q8 and Q13.** Compared directly with O at SF 0.1, serial Q7 changed by −2.0%, Q8 by −0.4% and Q13 by −6.2%. In bounded mode the 32-call repeat slowed Q7 and Q8 by 5.3% and 13.1%. At the same call count with just those two queries, Q7 changed by −8.6% and Q8 by +2.9%. Q8 slowed in both orders of both studies. Its identical-wheel control moved by −12.7% and +5.1%, so the cause remains open. Keep the unanchored text search for the measured kernel reduction. Leave resident join policy unchanged.

The objective was to reduce measured work in both orders while matching DuckDB, keeping resource limits and preserving spill behavior. The retained changes have local evidence. End-to-end timings include compilation, collection, scan and scheduling effects. The two complete sweeps and all follow-ups below include slower cases.

## Stage CPU

The [partition writer](../../src/RePark/Operators/Joins/JoinPartitionBuffers.cs) binds the key span and optional payload once when the key is the first column, the input is null-free, and there is no probe filter. Row charges are constant. Both paths share flush and accounting logic, including validity for pages started by a nullable batch. The [runtime filter](../../src/RePark/Operators/Joins/JoinRuntimeFilter.cs) compiles its add and probe loops with optimization on first use. Its hash functions and bits are unchanged. Two preliminary trials separated the compilation hints from the typed loop. The hints alone took Q21 from 20.93 to 9.50 ms over actions 1–4 (two sessions per build, 16 profiles, CPUs 8–11). Adding a typed loop brought actions 5–32 from 7.71 to 5.55 ms in a separate trial (four sessions per build, 30 profiles, CPUs 24–27).

For Q17, three quarters of the preceding window must overflow before the [parallel reducer](../../src/RePark/Operators/Aggregates/ParallelAggregate.cs) considers a filter. It only builds one for full shards on the integer-key, null-free decimal sum and count path. Once those keys are fixed, a missing bit proves the row belongs in the ordered overflow stream. A hit still checks the dictionary. This costs at most 16,416 tracked bytes and requires 256 times that amount of available memory for the largest filter. A failed reservation leaves the ordinary lookup in use.

The preceding diagnostic timings and the following tables report **driver thread CPU milliseconds** from temporary instrumented Release rebuilds. Each entry averages per-session medians. Each order in the stage tables has two sessions per build. Actions here include the first call, one warm call and the subsequent profiles in sequence. Installed-wheel warm call numbers elsewhere start after the first call.

| Stage | Actions | Order 1 ms | Order 2 ms | Pooled ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q21 builds | 1–4 | 19.11 → 6.35 | 25.89 → 6.20 | 22.50 → 6.27 | -72.1% |
| Q21 builds | 25–48 | 15.19 → 5.49 | 11.05 → 6.17 | 13.12 → 5.83 | -55.6% |
| Q9 orders build | 1–4 | 18.78 → 5.17 | 21.59 → 5.37 | 20.19 → 5.27 | -73.9% |
| Q9 orders build | 25–48 | 14.67 → 4.77 | 9.43 → 6.01 | 12.05 → 5.39 | -55.3% |
| Q9 filtered probe | 1–4 | 28.31 → 27.32 | 27.85 → 28.88 | 28.08 → 28.10 | +0.1% |
| Q9 filtered probe | 25–48 | 11.89 → 9.33 | 10.63 → 12.19 | 11.26 → 10.76 | -4.4% |

| Stage | Actions | Order 1 ms | Order 2 ms | Pooled ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q17 routing | 1–2 | 163.33 → 47.56 | 189.17 → 57.73 | 176.25 → 52.65 | -70.1% |
| Q17 routing | 4–8 | 65.24 → 36.75 | 63.57 → 24.28 | 64.40 → 30.52 | -52.6% |
| Overflow gather | 1–2 | 23.66 → 23.22 | 28.16 → 27.15 | 25.91 → 25.18 | -2.8% |
| Overflow gather | 4–8 | 20.64 → 22.00 | 22.44 → 20.41 | 21.54 → 21.21 | -1.5% |
| Run generation | 1–2 | 252.27 → 259.90 | 295.98 → 289.66 | 274.13 → 274.78 | +0.2% |
| Run generation | 4–8 | 177.15 → 219.49 | 177.68 → 162.10 | 177.41 → 190.79 | +7.5% |
| Merge | 1–2 | 349.94 → 313.42 | 411.60 → 517.36 | 380.77 → 415.39 | +9.1% |
| Merge | 4–8 | 151.23 → 168.23 | 151.40 → 156.98 | 151.31 → 162.60 | +7.5% |

Q21 sums three build stages with 33,709, 72,884 and 128,605 rows per action. Q9 stages 150,000 orders and examines 32,160 wide rows at the filtered probe. The clock surrounds `StageBatch`, including synchronous page flushes during staging. It excludes upstream reads and the final drain. Each study uses the same input sizes across all actions.

Q17 at SF 0.5 kept 4,096 groups with 126,386 resident and 2,873,285 overflow rows in every trace. Routing covers dispatch and local updates. Gather covers slice or gather preparation before yielding. Run generation covers incoming overflow batches, including interim writes and compaction, excluding merge intervals and the final tail. Merge covers opening runs and producing pages with time suspended at yields removed. These clocks omit helper threads. They cannot be added to obtain process CPU. A separate trial moving the merge loop into a helper had early two-action medians of 599 and 605 ms in two sessions, versus 307 and 295 ms for the corresponding filter-only sessions. We dropped that trial. Even the retained version shows a 7.5% increase in later merge CPU.

## Text search

The [string kernel](../../src/RePark/Expressions/FilterKernel.StringSearch.cs) searches up to 64 Arrow rows for the first unanchored literal of at least three bytes. It advances through offsets, checks validity, rejects occurrences spanning rows and verifies the suffix within one row. The earliest occurrence leaves the most room for subsequent terms. Short literals and anchored prefixes keep the previous path. Existing Unicode and escape fallbacks still apply.

A scratch selection test on CPU 5 used 8,192 comments, 128 selections per block, nine blocks, and the median of the final six. The table averages four process medians per build in two opposite orders. Only this isolated kernel check disabled tiered compilation. Rates describe the probability of the first term. Every other row ends with a requests clause. Match counts agreed. The first trial searched the opening term again on candidate rows and lost time on dense matches. Reusing its position removed that penalty.

| Pattern | Term rate | A → rescan ns/row | A → reuse ns/row |
| --- | ---: | ---: | ---: |
| `%special%requests%` | 0% | 24.69 → 6.85 | 24.54 → 7.32 |
| `%special%requests%` | 1% | 23.69 → 7.77 | 26.74 → 8.52 |
| `%special%requests%` | 5% | 24.78 → 10.19 | 24.84 → 11.81 |
| `%special%requests%` | 100% | 31.71 → 42.75 | 32.07 → 30.63 |
| `%green%` | 0% | 19.71 → 2.96 | 19.65 → 3.34 |
| `%green%` | 1% | 22.55 → 3.26 | 19.78 → 3.16 |
| `%green%` | 5% | 21.65 → 6.63 | 20.22 → 4.36 |
| `%green%` | 100% | 23.06 → 34.13 | 22.65 → 18.19 |

To repeat the local kernel check, use a temporary test alongside [NumericFilterKernelTests](../../tests/RePark.Tests/NumericFilterKernelTests.cs). Reset `Random(42)` for each pattern and rate. In each row use the first term if `Next(100) < rate` and `across` otherwise. Format the comment as `quickly {word} μ reports {i} climb silently {ending} today` with `requests` for even indices and `packages` for odd indices. Bind a batch LIKE selection once and reuse its integer destination. Measure only selection with `Stopwatch`. Trial B reused the row matcher on the whole candidate row.

## Installed wheels

For each query, each leg starts a worker and times one first action, then warm calls and then separate profiles. Warm ms is the mean of four session medians per build. MAD is the mean within-session median absolute deviation in milliseconds. Cold is the mean first action. CPU and allocated MiB are medians of the profiles. Order 1 runs left, right, right, left. Order 2 swaps builds and reverses explicit query lists. Each order reports the right build relative to the left, so negative means less time. See [configuration](#configuration) for the build pair, scale and call counts for each row.

| Study | Query | Order 1 | Order 2 | Warm ms | Change | MAD ms | Cold ms | CPU ms | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| warm | Q9 | -0.5% | +6.4% | 144.90 → 149.12 | +2.9% | 26.32 → 30.53 | 305.3 → 302.3 | 134.0 → 135.9 | 15.47 → 15.46 |
| warm | Q21 | -11.9% | -0.7% | 135.65 → 126.97 | -6.4% | 18.46 → 18.31 | 340.5 → 330.0 | 147.0 → 156.1 | 18.77 → 18.76 |
| late | Q9 | -1.9% | -12.1% | 122.29 → 113.79 | -7.0% | 29.20 → 29.68 | 291.2 → 280.2 | 131.7 → 123.6 | 15.46 → 15.46 |
| higher | Q9 | -2.9% | +7.8% | 731.99 → 748.04 | +2.2% | 75.47 → 22.81 | 855.2 → 849.3 | 988.2 → 997.7 | 70.25 → 70.20 |
| spill | Q17 | -3.9% | -4.9% | 862.33 → 824.25 | -4.4% | 251.07 → 157.51 | 1006.1 → 811.3 | 1047.5 → 939.8 | 85.30 → 85.30 |
| small | Q17 | +6.2% | -17.0% | 408.15 → 382.59 | -6.3% | 46.81 → 32.77 | 459.1 → 460.9 | 909.4 → 804.6 | 40.19 → 40.21 |
| resident | Q17 | +4.3% | -0.3% | 56.50 → 57.59 | +1.9% | 4.10 → 5.46 | 215.0 → 212.2 | 104.2 → 107.8 | 2.38 → 2.39 |

### Worker age

| Study | Query | Calls | Order 1 | Order 2 | Warm ms | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| warm | Q9 | 1–12 | -4.4% | -13.3% | 145.09 → 131.97 | -9.0% |
| warm | Q9 | 13–24 | -8.3% | -0.2% | 174.66 → 167.15 | -4.3% |
| warm | Q9 | 25–48 | +5.0% | +17.9% | 143.98 → 160.40 | +11.4% |
| warm | Q9 | 49–64 | +0.5% | +0.3% | 110.72 → 111.13 | +0.4% |
| warm | Q21 | 1–10 | -23.9% | -2.4% | 142.48 → 121.75 | -14.5% |
| warm | Q21 | 11–24 | -12.1% | +3.6% | 137.87 → 131.94 | -4.3% |
| warm | Q21 | 25–48 | -13.4% | +6.4% | 140.15 → 135.01 | -3.7% |
| warm | Q21 | 49–64 | +5.1% | -2.8% | 116.29 → 117.62 | +1.1% |
| late | Q9 | 1–12 | +2.5% | -0.7% | 134.82 → 135.91 | +0.8% |
| late | Q9 | 13–24 | -0.4% | -17.0% | 178.55 → 162.41 | -9.0% |
| late | Q9 | 25–48 | -2.0% | -6.9% | 148.65 → 142.14 | -4.4% |
| late | Q9 | 49–64 | -2.7% | -7.5% | 110.62 → 105.02 | -5.1% |
| late | Q9 | 65–72 | -10.2% | -9.3% | 97.06 → 87.57 | -9.8% |
| late | Q9 | 73–96 | -9.3% | -1.9% | 86.25 → 81.30 | -5.7% |
| noise | Q9 | 1–12 | -3.6% | -7.4% | 149.55 → 141.43 | -5.4% |
| noise | Q9 | 13–24 | +11.1% | +14.4% | 152.75 → 172.17 | +12.7% |
| noise | Q9 | 25–48 | +1.8% | -5.0% | 138.35 → 136.12 | -1.6% |
| noise | Q9 | 49–64 | -3.4% | -9.5% | 110.27 → 103.20 | -6.4% |
| noise | Q21 | 1–10 | -7.4% | -6.5% | 129.77 → 120.75 | -7.0% |
| noise | Q21 | 11–24 | -1.3% | +3.3% | 132.26 → 133.35 | +0.8% |
| noise | Q21 | 25–48 | -6.2% | +11.3% | 140.63 → 143.55 | +2.1% |
| noise | Q21 | 49–64 | -5.1% | +1.4% | 120.14 → 117.95 | -1.8% |

### First actions and process CPU

Separate cold-action sessions alternated A Z Z A then Z A A Z. Each worker mode has eight sessions per build for Q21 and four for Q9. Each cell averages per-session medians within the indicated window. CPU uses 10 ms process ticks. RSS is sampled after each action. Runtime snapshots add overhead and the last two columns are available only in that mode. Compilation and GC can overlap other work.

| Query | Mode | Calls | Time ms | Change | First pull ms | CPU ms | RSS MiB | JIT ms | GC pause ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q21 | fresh | First | 317.95 → 318.98 | +0.3% | 314.21 → 315.77 | 357.50 → 355.00 | 142.2 → 142.8 | — | — |
| Q21 | fresh | 1–10 | 130.33 → 120.11 | -7.8% | 126.87 → 116.71 | 190.00 → 180.00 | 183.5 → 180.8 | — | — |
| Q21 | prestarted | First | 311.64 → 267.48 | -14.2% | 308.12 → 264.31 | 353.75 → 315.00 | 140.8 → 140.3 | — | — |
| Q21 | prestarted | 1–10 | 129.42 → 125.45 | -3.1% | 125.47 → 121.79 | 195.00 → 184.38 | 178.2 → 181.7 | — | — |
| Q21 | prestarted_runtime | First | 314.88 → 277.22 | -12.0% | 311.19 → 273.49 | 348.75 → 322.50 | 143.0 → 145.4 | 79.33 → 71.58 | 16.81 → 16.58 |
| Q21 | prestarted_runtime | 1–10 | 131.85 → 126.54 | -4.0% | 128.42 → 123.09 | 196.88 → 191.25 | 190.1 → 184.7 | 8.33 → 12.18 | 14.64 → 14.63 |
| Q9 | fresh | First | 303.38 → 304.17 | +0.3% | 299.97 → 301.22 | 347.50 → 337.50 | 167.6 → 167.8 | — | — |
| Q9 | fresh | 1–12 | 152.81 → 162.26 | +6.2% | 149.31 → 158.29 | 225.00 → 236.25 | 229.7 → 224.6 | — | — |
| Q9 | fresh | 13–24 | 180.05 → 169.76 | -5.7% | 176.00 → 165.70 | 277.50 → 262.50 | 266.4 → 260.2 | — | — |
| Q9 | fresh | 25–40 | 162.07 → 128.37 | -20.8% | 158.24 → 124.71 | 270.00 → 207.50 | 291.2 → 280.2 | — | — |
| Q9 | prestarted | First | 265.79 → 257.69 | -3.0% | 261.52 → 253.05 | 322.50 → 307.50 | 170.3 → 168.8 | — | — |
| Q9 | prestarted | 1–12 | 154.56 → 147.51 | -4.6% | 151.06 → 143.95 | 226.25 → 216.25 | 229.2 → 225.6 | — | — |
| Q9 | prestarted | 13–24 | 185.85 → 175.46 | -5.6% | 181.65 → 171.55 | 288.75 → 281.25 | 270.3 → 261.4 | — | — |
| Q9 | prestarted | 25–40 | 165.29 → 136.46 | -17.4% | 161.14 → 132.86 | 257.50 → 207.50 | 296.0 → 288.9 | — | — |
| Q9 | prestarted_runtime | First | 261.48 → 237.05 | -9.3% | 257.76 → 232.79 | 305.00 → 277.50 | 172.7 → 176.4 | 45.98 → 46.87 | 16.61 → 14.81 |
| Q9 | prestarted_runtime | 1–12 | 153.73 → 158.26 | +2.9% | 150.24 → 154.37 | 225.00 → 237.50 | 236.1 → 232.7 | 28.25 → 33.84 | 16.96 → 17.34 |
| Q9 | prestarted_runtime | 13–24 | 176.14 → 156.47 | -11.2% | 172.20 → 152.66 | 287.50 → 245.00 | 279.6 → 269.8 | 69.62 → 50.75 | 18.12 → 16.95 |
| Q9 | prestarted_runtime | 25–40 | 162.79 → 140.48 | -13.7% | 158.38 → 135.59 | 253.75 → 227.50 | 303.8 → 304.1 | 58.04 → 46.01 | 16.56 → 15.57 |

In this independent check, Q9 calls 25–40 improved in all three modes. The instrumented worker showed less compilation time in the same interval. The mixed results across sessions make it unsafe to attribute the latency swing to compilation alone.

## Regression checks

| Study | Query | Order 1 | Order 2 | Warm ms | Change | MAD ms | Cold ms | CPU ms | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ss | Q7 | +0.3% | -6.2% | 51.83 → 50.23 | -3.1% | 2.89 → 1.65 | 317.9 → 244.9 | 54.3 → 52.0 | 12.71 → 12.71 |
| ss | Q8 | -1.3% | +1.2% | 58.34 → 58.31 | -0.1% | 1.32 → 1.31 | 267.8 → 244.9 | 62.9 → 60.6 | 6.08 → 6.08 |
| ss | Q13 | -4.5% | -1.5% | 57.70 → 56.00 | -2.9% | 5.26 → 4.62 | 167.1 → 169.3 | 54.6 → 57.6 | 8.75 → 8.75 |
| ss25 | Q7 | -0.1% | +0.5% | 117.31 → 117.55 | +0.2% | 3.37 → 6.71 | 321.8 → 329.0 | 126.1 → 117.9 | 31.32 → 31.31 |
| ss25 | Q8 | +0.2% | +6.4% | 135.90 → 140.46 | +3.4% | 4.03 → 7.63 | 338.9 → 325.9 | 160.8 → 156.8 | 14.45 → 14.45 |
| ss25 | Q13 | +7.8% | -10.5% | 216.54 → 212.83 | -1.7% | 19.68 → 11.24 | 351.6 → 319.3 | 222.3 → 216.5 | 22.11 → 22.11 |
| ctrl | Q6 | +21.2% | -7.7% | 29.55 → 31.80 | +7.6% | 2.13 → 2.53 | 179.3 → 192.8 | 31.0 → 29.7 | 0.24 → 0.24 |
| ctrl | Q7 | +5.9% | +1.2% | 51.36 → 53.22 | +3.6% | 2.30 → 3.31 | 255.2 → 260.7 | 52.3 → 56.5 | 12.71 → 12.71 |
| ctrl | Q8 | -13.5% | +8.0% | 64.37 → 61.90 | -3.8% | 3.18 → 2.27 | 259.0 → 245.3 | 66.6 → 60.9 | 6.08 → 6.08 |
| ctrl | Q13 | -21.8% | -1.4% | 69.87 → 60.54 | -13.4% | 5.77 → 4.11 | 191.2 → 188.2 | 77.2 → 64.4 | 8.75 → 8.75 |
| ctrl | Q16 | -25.5% | -0.2% | 15.98 → 13.65 | -14.6% | 0.99 → 0.98 | 189.3 → 199.4 | 14.1 → 12.7 | 2.89 → 2.89 |
| guard | Q6 | +11.5% | -4.9% | 29.31 → 30.25 | +3.2% | 1.24 → 2.34 | 166.6 → 174.8 | 31.0 → 30.0 | 0.24 → 0.24 |
| guard | Q7 | +1.1% | +8.7% | 59.76 → 62.60 | +4.8% | 5.87 → 4.65 | 232.0 → 235.6 | 63.2 → 69.4 | 4.87 → 4.87 |
| guard | Q8 | +14.0% | -4.6% | 43.72 → 45.70 | +4.5% | 5.09 → 5.10 | 240.7 → 246.8 | 76.0 → 78.6 | 6.59 → 6.58 |
| guard | Q13 | -14.0% | -1.7% | 96.82 → 89.11 | -8.0% | 9.63 → 7.96 | 198.4 → 211.8 | 131.6 → 113.3 | 26.25 → 26.25 |
| guard | Q14 | -1.5% | +10.0% | 48.41 → 50.36 | +4.0% | 4.90 → 3.31 | 213.6 → 222.3 | 45.3 → 49.9 | 3.99 → 3.99 |
| guard | Q15 | +8.6% | -5.2% | 21.50 → 21.87 | +1.7% | 2.25 → 2.18 | 176.5 → 183.1 | 41.0 → 40.0 | 3.28 → 3.28 |
| guard | Q22 | +2.5% | +6.0% | 41.49 → 43.27 | +4.3% | 3.61 → 5.04 | 202.8 → 203.1 | 48.5 → 49.5 | 7.03 → 7.03 |
| repeat | Q7 | +9.5% | +1.3% | 58.95 → 62.09 | +5.3% | 5.53 → 5.58 | 249.3 → 234.6 | 67.8 → 69.1 | 4.87 → 4.87 |
| repeat | Q8 | +20.8% | +5.7% | 43.11 → 48.76 | +13.1% | 5.13 → 7.77 | 240.2 → 239.9 | 77.2 → 79.6 | 6.58 → 6.58 |
| repeat | Q13 | +9.8% | -15.6% | 96.46 → 93.77 | -2.8% | 11.51 → 13.31 | 210.1 → 202.3 | 115.9 → 109.6 | 26.25 → 26.25 |
| repeat | Q22 | +12.6% | -8.9% | 44.36 → 44.95 | +1.3% | 6.58 → 6.80 | 198.6 → 196.6 | 55.5 → 59.4 | 7.03 → 7.03 |
| joina | Q7 | -11.5% | -5.6% | 60.35 → 55.17 | -8.6% | 5.16 → 3.58 | 213.2 → 230.3 | 68.0 → 67.2 | 4.87 → 4.87 |
| joina | Q8 | +0.5% | +5.3% | 40.08 → 41.23 | +2.9% | 2.83 → 2.33 | 218.5 → 206.8 | 76.0 → 78.3 | 6.58 → 6.58 |
| compareold | Q7 | -0.6% | -3.4% | 43.98 → 43.10 | -2.0% | 1.09 → 0.61 | 225.3 → 228.3 | 45.1 → 45.8 | 12.71 → 12.71 |
| compareold | Q8 | +0.0% | -0.9% | 53.92 → 53.68 | -0.4% | 1.12 → 0.61 | 227.4 → 219.7 | 56.0 → 55.6 | 6.08 → 6.08 |
| compareold | Q13 | -4.3% | -8.0% | 46.66 → 43.76 | -6.2% | 1.60 → 1.31 | 148.5 → 139.3 | 47.7 → 45.8 | 8.75 → 8.75 |

The short serial sweep showed a 15.8% Q13 increase. Its longer SF 0.1 serial checks moved by −2.9% and −13.4%, and at SF 0.25 the orders disagreed. The wider Q13 join still merits separate profiling. For Q7 and Q8 the serial SF 0.1 filters examined 166,000 and 662,221 rows and rejected 152,888 and 613,612 respectively in both builds. Neither query staged integer spill rows. The decoder accounts for more time than resident join probing. Decoder wall time can overlap scan pipeline self time. The table reports median per-profile totals, with self time summed across operators of each kind.

| Study | Query | Decoder ms | Scan pipeline ms | Join chain ms | Join ms | Decoder batches | Groups read |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ss | Q7 | 33.34 → 31.60 | 41.84 → 39.97 | 5.00 → 4.94 | 0.00 → 0.00 | 98 → 98 | 28 → 28 |
| ss | Q8 | 41.32 → 40.34 | 47.06 → 46.41 | 5.81 → 5.48 | 0.00 → 0.00 | 102 → 102 | 30 → 30 |
| ss | Q13 | 19.22 → 19.88 | 26.57 → 25.08 | 0.00 → 0.00 | 19.89 → 24.57 | 21 → 21 | 6 → 6 |
| ss25 | Q7 | 82.68 → 79.38 | 103.80 → 98.33 | 12.09 → 11.18 | 0.00 → 0.00 | 238 → 238 | 63 → 63 |
| ss25 | Q8 | 115.51 → 111.80 | 131.90 → 127.48 | 15.13 → 14.37 | 0.00 → 0.00 | 246 → 246 | 66 → 66 |
| ss25 | Q13 | 49.23 → 47.75 | 73.52 → 61.57 | 0.00 → 0.00 | 128.44 → 133.30 | 51 → 51 | 14 → 14 |
| compareold | Q7 | 28.67 → 29.55 | 35.19 → 35.86 | 3.91 → 4.01 | 0.00 → 0.00 | 98 → 98 | 28 → 28 |
| compareold | Q8 | 38.09 → 37.65 | 42.84 → 42.42 | 4.89 → 4.94 | 0.00 → 0.00 | 102 → 102 | 30 → 30 |
| compareold | Q13 | 18.71 → 19.02 | 25.75 → 23.29 | 0.00 → 0.00 | 15.41 → 16.70 | 21 → 21 | 6 → 6 |
| repeat | Q7 | 34.32 → 31.73 | 37.45 → 35.81 | 15.79 → 18.17 | 0.00 → 0.00 | 98 → 98 | 28 → 28 |
| repeat | Q8 | 48.34 → 49.97 | 22.14 → 26.36 | 10.15 → 9.09 | 0.00 → 0.00 | 102 → 102 | 30 → 30 |
| repeat | Q13 | 25.75 → 26.90 | 27.50 → 16.85 | 0.00 → 0.00 | 40.91 → 45.76 | 21 → 21 | 6 → 6 |
| repeat | Q22 | 6.22 → 7.94 | 31.52 → 31.18 | 0.00 → 0.00 | 3.61 → 3.82 | 23 → 23 | 7 → 7 |
| samejoin | Q7 | 34.89 → 33.91 | 36.79 → 34.39 | 17.40 → 17.80 | 0.00 → 0.00 | 98 → 98 | 28 → 28 |
| samejoin | Q8 | 48.95 → 51.51 | 23.68 → 23.22 | 8.91 → 9.34 | 0.00 → 0.00 | 102 → 102 | 30 → 30 |
| joina | Q7 | 34.37 → 33.41 | 34.54 → 35.07 | 17.02 → 16.37 | 0.00 → 0.00 | 98 → 98 | 28 → 28 |
| joina | Q8 | 47.35 → 50.33 | 22.58 → 25.08 | 8.37 → 9.73 | 0.00 → 0.00 | 102 → 102 | 30 → 30 |

### Controls and intermediate trial

The identical-wheel controls use separate installations. The noise check matches the warm call count on another CPU set. The serial controls match their respective comparisons on the same CPU. These comparisons show variation and do not adjust any reported timings. The str trial used the initial search that repeated the first match.

| Study | Query | Order 1 | Order 2 | Warm ms | Change | MAD ms | Cold ms | CPU ms | Allocated MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| identical | Q7 | -1.4% | +8.1% | 45.05 → 46.63 | +3.5% | 1.51 → 1.52 | 230.0 → 232.7 | 47.1 → 47.1 | 12.71 → 12.71 |
| identical | Q8 | +5.6% | +8.2% | 54.48 → 58.24 | +6.9% | 1.11 → 3.05 | 229.4 → 263.1 | 56.1 → 58.9 | 6.08 → 6.08 |
| identical | Q13 | +7.1% | +17.2% | 48.19 → 54.14 | +12.4% | 2.17 → 6.01 | 145.9 → 162.3 | 51.3 → 66.7 | 8.75 → 8.75 |
| compareplacebo | Q7 | +0.4% | -0.2% | 42.73 → 42.77 | +0.1% | 0.40 → 0.44 | 218.1 → 218.8 | 44.2 → 44.0 | 12.71 → 12.71 |
| compareplacebo | Q8 | +1.1% | -0.6% | 52.56 → 52.67 | +0.2% | 0.41 → 0.54 | 216.6 → 218.0 | 54.4 → 54.4 | 6.08 → 6.08 |
| compareplacebo | Q13 | +1.9% | +0.1% | 45.93 → 46.40 | +1.0% | 1.17 → 1.25 | 142.7 → 151.3 | 47.6 → 47.6 | 8.75 → 8.75 |
| noise | Q9 | -0.9% | -7.1% | 139.15 → 133.66 | -3.9% | 16.73 → 21.91 | 276.4 → 293.6 | 157.0 → 143.7 | 15.46 → 15.46 |
| noise | Q21 | -4.1% | +5.5% | 132.01 → 132.68 | +0.5% | 9.97 → 14.99 | 313.5 → 307.0 | 176.5 → 165.1 | 18.77 → 18.75 |
| samejoin | Q7 | -1.7% | -4.1% | 58.23 → 56.56 | -2.9% | 3.52 → 4.87 | 208.1 → 214.3 | 70.1 → 68.6 | 4.87 → 4.87 |
| samejoin | Q8 | -12.7% | +5.1% | 42.53 → 40.61 | -4.5% | 3.88 → 2.65 | 222.9 → 219.4 | 76.3 → 78.4 | 6.58 → 6.58 |
| str | Q9 | +0.3% | -8.2% | 74.39 → 71.42 | -4.0% | 4.88 → 2.20 | 301.3 → 265.2 | 72.3 → 72.0 | 7.61 → 7.61 |
| str | Q13 | -6.4% | -7.1% | 54.32 → 50.65 | -6.8% | 3.48 → 2.41 | 173.2 → 156.6 | 57.5 → 50.7 | 8.75 → 8.75 |

## Phases and resources

Phase times are milliseconds. Schema, first pull and Arrow are cumulative from the first action start. Python covers conversion after Arrow collection. Warm columns average within-session phase medians. GC pauses, generation 2 collections and compilation use profile medians. Tree RSS is the largest sample across both orders for the whole study. Worker working set and tracked state are maxima from profiles. Spill columns show profile ranges.

| Study | Query | Cold schema | First pull | Arrow | Python | Warm pull | Warm Python | GC pause | Gen 2 | JIT |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| warm | Q9 | 112.84 → 100.75 | 304.14 → 301.03 | 304.86 → 301.83 | 0.45 → 0.45 | 144.24 → 148.38 | 0.46 → 0.44 | 13.29 → 15.63 | 8.00 → 8.00 | 0.00 → 0.00 |
| warm | Q21 | 93.11 → 80.20 | 339.77 → 328.95 | 340.37 → 329.85 | 0.11 → 0.11 | 135.31 → 126.67 | 0.09 → 0.09 | 7.31 → 8.64 | 9.00 → 9.00 | 0.00 → 0.00 |
| late | Q9 | 94.40 → 91.65 | 290.17 → 279.20 | 290.75 → 279.83 | 0.45 → 0.35 | 121.49 → 113.08 | 0.45 → 0.43 | 12.57 → 12.95 | 6.50 → 6.50 | 0.06 → 0.00 |
| higher | Q9 | 92.36 → 96.78 | 854.23 → 848.29 | 854.83 → 848.91 | 0.35 → 0.38 | 730.60 → 747.24 | 0.37 → 0.46 | 45.92 → 45.70 | 43.50 → 41.50 | 140.13 → 198.72 |
| spill | Q17 | 112.50 → 114.41 | 1005.25 → 810.23 | 1006.00 → 811.22 | 0.12 → 0.13 | 862.02 → 823.94 | 0.07 → 0.06 | 30.61 → 27.17 | 35.00 → 36.50 | 289.42 → 219.89 |
| small | Q17 | 122.03 → 120.62 | 458.01 → 459.45 | 459.00 → 460.74 | 0.13 → 0.16 | 407.86 → 382.32 | 0.07 → 0.07 | 24.94 → 22.45 | 23.00 → 22.00 | 198.87 → 181.94 |
| resident | Q17 | 114.27 → 114.18 | 213.56 → 210.88 | 214.89 → 212.10 | 0.13 → 0.14 | 56.20 → 57.28 | 0.06 → 0.07 | 10.05 → 10.80 | 8.00 → 7.50 | 0.00 → 0.00 |
| ss | Q7 | 154.59 → 126.79 | 317.26 → 243.22 | 317.79 → 244.81 | 0.12 → 0.14 | 51.55 → 49.92 | 0.10 → 0.09 | 10.20 → 8.76 | 7.00 → 7.00 | 0.00 → 0.00 |
| ss | Q8 | 131.61 → 129.87 | 266.99 → 244.10 | 267.70 → 244.80 | 0.09 → 0.08 | 58.05 → 58.06 | 0.08 → 0.08 | 10.16 → 9.75 | 7.00 → 8.00 | 0.00 → 0.00 |
| ss | Q13 | 83.23 → 84.09 | 165.84 → 168.13 | 166.99 → 169.21 | 0.12 → 0.09 | 57.45 → 55.71 | 0.07 → 0.08 | 3.55 → 4.16 | 2.00 → 2.00 | 0.00 → 0.00 |
| ss25 | Q7 | 129.93 → 135.87 | 320.93 → 328.34 | 321.71 → 328.86 | 0.12 → 0.13 | 117.02 → 117.25 | 0.10 → 0.10 | 24.94 → 22.44 | 17.50 → 16.50 | 0.00 → 0.00 |
| ss25 | Q8 | 145.11 → 135.84 | 338.00 → 325.46 | 338.75 → 325.77 | 0.12 → 0.09 | 135.63 → 140.15 | 0.08 → 0.08 | 28.16 → 26.43 | 22.00 → 20.50 | 0.00 → 0.00 |
| ss25 | Q13 | 85.71 → 80.51 | 350.29 → 318.60 | 351.51 → 319.24 | 0.11 → 0.09 | 216.24 → 212.55 | 0.08 → 0.08 | 9.13 → 7.73 | 4.00 → 4.00 | 0.00 → 0.00 |
| repeat | Q7 | 135.22 → 125.77 | 247.83 → 233.55 | 249.16 → 234.44 | 0.13 → 0.12 | 58.65 → 61.76 | 0.09 → 0.09 | 9.88 → 9.26 | 7.00 → 7.50 | 0.00 → 0.00 |
| repeat | Q8 | 123.54 → 125.54 | 238.85 → 239.46 | 240.12 → 239.82 | 0.07 → 0.07 | 42.83 → 48.47 | 0.07 → 0.07 | 8.26 → 9.36 | 4.50 → 5.00 | 0.00 → 0.00 |
| repeat | Q13 | 78.60 → 82.45 | 209.18 → 201.36 | 209.97 → 202.17 | 0.09 → 0.08 | 96.17 → 93.48 | 0.07 → 0.07 | 11.33 → 9.59 | 3.50 → 3.50 | 0.00 → 0.00 |
| repeat | Q22 | 127.72 → 128.48 | 196.56 → 195.56 | 198.44 → 196.53 | 0.11 → 0.12 | 44.06 → 44.62 | 0.08 → 0.09 | 1.63 → 2.22 | 0.50 → 1.00 | 1.01 → 1.35 |

| Study | Query | Tree MiB | Worker MiB | State MiB | Spill runs | Peak spill bytes | Bytes written |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| warm | Q9 | 611.1 | 328.4 → 316.2 | 3.45 → 3.45 | 16 → 16 | 5171232 → 5171232 | 5171232 → 5171232 |
| warm | Q21 | 611.1 | 247.4 → 260.3 | 3.07 → 3.07 | 52 → 52 | 3721504 → 3721504 | 10029544 → 10029544 |
| late | Q9 | 623.4 | 349.2 → 337.1 | 3.45 → 3.45 | 16 → 16 | 5171232 → 5171232 | 5171232 → 5171232 |
| higher | Q9 | 872.8 | 350.3 → 345.7 | 7.60 → 7.60 | 48 → 48 | 25816000 → 25816000 | 25816000 → 25816000 |
| spill | Q17 | 872.7 | 278.7 → 267.6 | 4.89 → 4.90 | 115 → 115 | 8170488 → 8170488 | 34026272 → 34026272 |
| small | Q17 | 770.0 | 283.1 → 263.8 | 4.87 → 4.89 | 37 → 37 | 3700680 → 3700680 | 9879792 → 9879792 |
| resident | Q17 | 632.8 | 221.1 → 228.2 | 0.88 → 0.88 | 0 → 0 | 0 → 0 | 0 → 0 |
| ss | Q7 | 636.9 | 146.5 → 146.6 | 1.94 → 1.94 | 0 → 0 | 0 → 0 | 0 → 0 |
| ss | Q8 | 636.9 | 143.0 → 145.0 | 1.97 → 1.97 | 0 → 0 | 0 → 0 | 0 → 0 |
| ss | Q13 | 636.9 | 149.3 → 148.6 | 11.63 → 11.63 | 0 → 0 | 0 → 0 | 0 → 0 |
| ss25 | Q7 | 769.3 | 157.3 → 155.4 | 4.89 → 4.89 | 0 → 0 | 0 → 0 | 0 → 0 |
| ss25 | Q8 | 769.3 | 151.3 → 158.6 | 4.95 → 4.95 | 0 → 0 | 0 → 0 | 0 → 0 |
| ss25 | Q13 | 769.3 | 149.0 → 149.3 | 28.89 → 28.89 | 0 → 0 | 0 → 0 | 0 → 0 |
| repeat | Q7 | 611.3 | 227.8 → 218.8 | 2.18 → 2.18 | 0 → 0 | 0 → 0 | 0 → 0 |
| repeat | Q8 | 611.3 | 281.5 → 265.2 | 3.34 → 3.34 | 0 → 0 | 0 → 0 | 0 → 0 |
| repeat | Q13 | 611.3 | 266.8 → 255.7 | 7.52 → 7.52 | 16 → 16 | 2509856 → 2509856 | 2509856 → 2509856 |
| repeat | Q22 | 611.3 | 220.6 → 219.1 | 0.91 → 0.91 | 0 → 0 | 0 → 0 | 0 → 0 |

The SF 0.5 Q17 runs wrote 34,026,272 bytes in both builds and the SF 0.25 runs wrote 9,879,792. The filter changes routing work without reducing write volume. The SF 0.1 resident case wrote zero.

## All 22 queries

Three warm calls and one profile per leg at SF 0.1. The totals sum per-query values. The bounded warm sum rose 0.5% while the serial sum fell 0.7%. Bounded Q14 and Q15 slowed over 30% in the short sweep but changed by +4.0% and +1.7% with opposite order signs at 14 calls. Q6 also split on the longer checks. Serial Q16 recovered in the longer run. Q22 rose 4.3% in both orders combined at 14 calls and split by order at 32 calls (+1.3% combined).

| Query | Bounded ms | Change | Order 1 | Order 2 | Serial ms | Change | Order 1 | Order 2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 47.62 → 46.77 | -1.8% | -8.9% | +7.2% | 72.79 → 72.12 | -0.9% | -3.1% | +1.5% |
| Q2 | 62.32 → 58.98 | -5.4% | +0.1% | -10.0% | 20.84 → 22.13 | +6.2% | -1.1% | +13.8% |
| Q3 | 49.96 → 47.46 | -5.0% | -10.3% | +1.3% | 46.31 → 44.45 | -4.0% | -11.1% | +4.1% |
| Q4 | 25.31 → 27.23 | +7.6% | +36.2% | -17.6% | 29.16 → 29.06 | -0.4% | -8.3% | +8.6% |
| Q5 | 66.15 → 58.95 | -10.9% | +7.3% | -26.5% | 43.73 → 44.19 | +1.0% | +1.3% | +0.8% |
| Q6 | 30.98 → 32.02 | +3.3% | +5.4% | +1.4% | 30.19 → 31.46 | +4.2% | +5.6% | +2.7% |
| Q7 | 61.29 → 54.57 | -11.0% | -7.5% | -13.9% | 54.82 → 51.90 | -5.3% | -14.0% | +6.1% |
| Q8 | 49.59 → 56.21 | +13.3% | -6.9% | +38.5% | 62.98 → 62.67 | -0.5% | -1.7% | +0.9% |
| Q9 | 126.95 → 133.98 | +5.5% | -4.4% | +19.5% | 82.61 → 76.09 | -7.9% | -6.5% | -9.3% |
| Q10 | 87.65 → 84.71 | -3.4% | -4.0% | -2.8% | 68.06 → 70.41 | +3.5% | +10.1% | -3.1% |
| Q11 | 43.75 → 42.33 | -3.2% | -12.4% | +8.4% | 32.17 → 30.76 | -4.4% | -3.4% | -5.3% |
| Q12 | 39.50 → 40.62 | +2.8% | +32.8% | -21.8% | 52.19 → 56.24 | +7.8% | -5.0% | +21.2% |
| Q13 | 71.96 → 76.05 | +5.7% | +13.2% | -2.2% | 57.66 → 66.77 | +15.8% | +8.5% | +23.7% |
| Q14 | 44.53 → 58.08 | +30.4% | +40.2% | +22.0% | 44.35 → 44.18 | -0.4% | -21.2% | +26.0% |
| Q15 | 25.40 → 34.64 | +36.4% | +84.2% | +5.3% | 27.55 → 27.50 | -0.2% | +3.7% | -3.7% |
| Q16 | 54.80 → 53.56 | -2.3% | -5.1% | +0.9% | 14.71 → 15.35 | +4.3% | +5.7% | +3.0% |
| Q17 | 52.30 → 55.70 | +6.5% | +1.4% | +12.3% | 61.72 → 62.88 | +1.9% | -2.7% | +6.6% |
| Q18 | 126.03 → 116.37 | -7.7% | -11.0% | -3.3% | 54.01 → 54.67 | +1.2% | -5.3% | +8.3% |
| Q19 | 57.90 → 53.86 | -7.0% | -3.4% | -9.8% | 79.54 → 70.25 | -11.7% | -25.8% | +7.7% |
| Q20 | 53.54 → 51.95 | -3.0% | +0.8% | -6.3% | 56.95 → 52.26 | -8.2% | -18.8% | +6.2% |
| Q21 | 121.66 → 114.44 | -5.9% | -5.6% | -6.3% | 74.58 → 72.51 | -2.8% | -8.3% | +3.5% |
| Q22 | 37.03 → 43.99 | +18.8% | +7.1% | +29.5% | 36.48 → 37.54 | +2.9% | +4.0% | +1.7% |
| Warm sum | 1336.2 → 1342.4 | +0.5% | +0.9% | +0.0% | 1103.4 → 1095.4 | -0.7% | -6.0% | +5.2% |
| Cold sum | 5247.1 → 5212.2 | -0.7% | -0.1% | -1.2% | 5004.0 → 5320.2 | +6.3% | -4.1% | +17.7% |
| CPU sum | 1867.7 → 1749.2 | -6.3% | -9.0% | -3.8% | 1074.4 → 1089.5 | +1.4% | -5.8% | +6.9% |
| Allocation MiB | 161.8 → 161.3 | -0.3% | +0.2% | -0.1% | 188.9 → 188.9 | +0.0% | -0.1% | -0.1% |

## Configuration

| Build | Contents | Wheel SHA-256 |
| --- | ---: | ---: |
| O | Earlier baseline `ead2c09` and OO | `4904140677c6e649a70217bc52ae7dd41185492287ea56356a682737caa0f60e` |
| A | Previous study `cff03bf` and AA | `393a5177618eaf0acbfef0d3b090867ef5ed11607e04bd6ad54f705157553c94` |
| B | First text trial with a second search | `35f94e658308bfe928d269e5bc467946b4bff734156c8219d78808f7775bfabb` |
| Z | Final engine `e98d7fa` | `6ed5d0b01c651026de985652408f84bf36cf1844ef6f3e00a91e822f0df634f7` |

| Study | Builds | Mode | CPUs | SF | Queries | Warm | Profiles | Line items | Parquet bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| warm | A → Z | bounded | 8–11 | 0.1 | 21,9 | 64 | 4 | 600,572 | 30,835,654 |
| late | A → Z | bounded | 8–11 | 0.1 | 9 | 96 | 4 | 600,572 | 30,835,654 |
| higher | A → Z | bounded | 8–11 | 0.5 | 9 | 5 | 2 | 2,999,671 | 159,732,133 |
| spill | A → Z | bounded | 16–19 | 0.5 | 17 | 8 | 3 | 2,999,671 | 109,219,816 |
| small | A → Z | bounded | 16–19 | 0.25 | 17 | 7 | 3 | 1,499,579 | 53,343,239 |
| resident | A → Z | bounded | 16–19 | 0.1 | 17 | 24 | 4 | 600,572 | 20,896,440 |
| ss | A → Z | serial | 21 | 0.1 | 7,8,13 | 20 | 4 | 600,572 | 27,782,310 |
| ss25 | A → Z | serial | 21 | 0.25 | 13,8,7 | 10 | 3 | 1,499,579 | 70,653,134 |
| ctrl | A → Z | serial | 22 | 0.1 | 6,7,8,13,16 | 14 | 3 | 600,572 | 32,074,382 |
| guard | A → Z | bounded | 12–15 | 0.1 | 6,7,8,13,14,15,22 | 14 | 3 | 600,572 | 27,782,310 |
| repeat | A → Z | bounded | 12–15 | 0.1 | 7,8,22,13 | 32 | 4 | 600,572 | 27,782,310 |
| joina | A → Z | bounded | 12–15 | 0.1 | 7,8 | 32 | 4 | 600,572 | 27,782,310 |
| compareold | O → Z | serial | 22 | 0.1 | 7,8,13 | 24 | 4 | 600,572 | 27,782,310 |
| identical | A → AA | serial | 21 | 0.1 | 7,8,13 | 20 | 4 | 600,572 | 27,782,310 |
| compareplacebo | O → OO | serial | 22 | 0.1 | 7,8,13 | 24 | 4 | 600,572 | 27,782,310 |
| noise | A → AA | bounded | 24–27 | 0.1 | 21,9 | 64 | 4 | 600,572 | 30,835,654 |
| samejoin | A → AA | bounded | 12–15 | 0.1 | 7,8 | 32 | 4 | 600,572 | 27,782,310 |
| str | A → B | serial | 6 | 0.1 | 13,9 | 20 | 4 | 600,572 | 32,073,317 |
| full | A → Z | bounded | 12–15 | 0.1 | 1–22 | 3 | 1 | 600,572 | 32,074,382 |
| serial | A → Z | serial | 22 | 0.1 | 1–22 | 3 | 1 | 600,572 | 32,074,382 |

The processor was an AMD Ryzen Threadripper 3970X on x86-64 Linux. The engine used .NET SDK 11.0.100, Python 3.12.3 and wheel version 0.100.0. DuckDB 2.0.0 generated the data with dbgen default seeds, one generator thread, Snappy compression and 32,768-row groups. Bounded mode uses four execution lanes and readers, 8,192 rows per batch, 64 MiB of query memory, 32,768 state rows and 1 GiB of spill. Serial uses one reader and lane, 256 MiB, one million state rows and spill disabled. Runs on different CPU sets overlapped. The host also ran unrelated work. CPU affinity does not isolate shared memory bandwidth or power limits.

## Reproduction

Use the [RAM-backed workflow](ram-backed-analytical-checks.md#reproduce-safely-on-linux) in private executable tmpfs. Use its `run_checked` wrapper with 60 GiB of free RAM and 32 GiB free on each filesystem as floors and a 250 ms sample interval. Keep the package caches offline and use `DOTNET_PROCESSOR_COUNT=4` for query runs. Build each revision in its own tree with a locked restore and `python scripts/build_wheel.py --no-isolation`. Install the verified wheels in separate environments and set the matching interpreter variables. AA and OO are second installations of A and O. The str command records the discarded intermediate trial and can be skipped for the committed comparisons.

```bash
study() {
    local name=$1 left=$2 right=$3 sf=$4 warm=$5 profiles=$6 mode=$7 query=$8 reverse=$9
    local -a options=(--mode serial) selection=()
    if [[ $mode == bounded ]]; then options=(--mode parallel-spill --spill bounded); fi
    for suffix in '' r; do
        if [[ $query != all ]]; then selection=(--queries "$query"); fi
        run_checked "$name$suffix" python3 -m tools.benchmarks.run_tpch_matrix \
            --baseline "$left" --candidate "$right" --cpus "${cpus[@]}" \
            --scale-factor "$sf" --runs 1 --warm-repeats "$warm" --profile-repeats "$profiles" \
            --schema-timings --output-dir "$scratch/$name$suffix" "${options[@]}" "${selection[@]}"
        left=$3
        right=$2
        query=$reverse
    done
}
cpus=(8 9 10 11); study warm "$A" "$Z" 0.1 64 4 bounded 21,9 9,21
cpus=(8 9 10 11); study late "$A" "$Z" 0.1 96 4 bounded 9 9
cpus=(8 9 10 11); study higher "$A" "$Z" 0.5 5 2 bounded 9 9
cpus=(16 17 18 19); study spill "$A" "$Z" 0.5 8 3 bounded 17 17
cpus=(16 17 18 19); study small "$A" "$Z" 0.25 7 3 bounded 17 17
cpus=(16 17 18 19); study resident "$A" "$Z" 0.1 24 4 bounded 17 17
cpus=(21); study ss "$A" "$Z" 0.1 20 4 serial 7,8,13 13,8,7
cpus=(21); study ss25 "$A" "$Z" 0.25 10 3 serial 13,8,7 7,8,13
cpus=(22); study ctrl "$A" "$Z" 0.1 14 3 serial 6,7,8,13,16 16,13,8,7,6
cpus=(12 13 14 15); study guard "$A" "$Z" 0.1 14 3 bounded 6,7,8,13,14,15,22 22,15,14,13,8,7,6
cpus=(12 13 14 15); study repeat "$A" "$Z" 0.1 32 4 bounded 7,8,22,13 13,22,8,7
cpus=(12 13 14 15); study joina "$A" "$Z" 0.1 32 4 bounded 7,8 8,7
cpus=(22); study compareold "$O" "$Z" 0.1 24 4 serial 7,8,13 13,8,7
cpus=(21); study identical "$A" "$AA" 0.1 20 4 serial 7,8,13 13,8,7
cpus=(22); study compareplacebo "$O" "$OO" 0.1 24 4 serial 7,8,13 13,8,7
cpus=(24 25 26 27); study noise "$A" "$AA" 0.1 64 4 bounded 21,9 9,21
cpus=(12 13 14 15); study samejoin "$A" "$AA" 0.1 32 4 bounded 7,8 8,7
cpus=(6); study str "$A" "$B" 0.1 20 4 serial 13,9 9,13
cpus=(12 13 14 15); study full "$A" "$Z" 0.1 3 1 bounded all all
cpus=(22); study serial "$A" "$Z" 0.1 3 1 serial all all
```

For the process counters, use the following inside the same wrapper.

```bash
limits=(--batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768
        --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4)
for q in 21 9; do
    runs=2
    warm=10
    if [[ $q == 9 ]]; then runs=1; warm=40; fi
    leg=0
    for py in "$A" "$Z" "$Z" "$A" "$Z" "$A" "$A" "$Z"; do
        leg=$((leg+1))
        name="worker-$q-$leg"
        run_checked "$name" taskset -c 28-31 "$py" -m tools.benchmarks.tpch_cold_actions \
            --query "$q" --scale-factor .1 --runs "$runs" --warm-repeats "$warm" "${limits[@]}" \
            --worker-totals --worker-residency --worker-runtime-deltas --thread-scheduler \
            --output "$scratch/$name.json"
    done
done
```

To repeat the stage diagnostics, instrument the intervals described above with Linux `clock_gettime(CLOCK_THREAD_CPUTIME_ID)` in temporary builds. Sum nanoseconds per action and write outside the measured interval. Set `REPARK_CLI` inside isolation to the instrumented Release DLL using A's Python environment. Run `python -m tools.benchmarks.tpch` with the bounded limits, one run, one warm call and the same two build orders as above. For joins use CPUs 24–27, SF 0.1, Q21 then Q9 and 46 profiles. For routing use CPUs 12–15, SF 0.5, Q17 and six profiles. The dropped merge trial used CPUs 16–19. The shipped engine contains no timing hooks.

## Verification

All 160 matrix legs passed DuckDB verification across 720 first actions, 10,288 warm actions and 1,672 profiles. Input metadata and hashes, full rows and output schemas matched across legs of each study. Every profile ended with zero tracked memory and spill. All 72 process-counter sessions verified and left zero spill files. The Release suite passed 4,410 .NET tests. The installed wheel passed the native Iceberg smoke check and all 2,784 Python tests.

```bash
dotnet restore RePark.slnx --locked-mode
dotnet test RePark.slnx -c Release --no-restore
python scripts/iceberg/check_install.py
DOTNET_PROCESSOR_COUNT=1 JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=1 \
    python -m pytest -q -n 3 --dist loadfile --max-worker-restart=0 tests
```

The data checks used generated fixtures under loopback isolation. Builds, environments, query files and spill used RAM-backed scratch. Minimum available RAM was 90.3 GiB. Minimum free space was 55.7 GiB on tmpfs and 133.2 GiB on the checkout volume. The largest sampled RSS for a single supervised process tree was 3.65 GiB.
