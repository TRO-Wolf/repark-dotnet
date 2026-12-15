# Q10 across repeated queries

**Keep the runtime defaults.** The first repeat gave conflicting results with four workers. Over 31 actions in one session the buffered dimension joins reduced total query time by 15.5% and 17.6% in two execution orders. Median time for the final ten repeats fell by 18.2% and 22.2%. A short interactive session and a long series of queries see different parts of the .NET runtime's compilation cycle.

These local measurements use the [same two installed wheels](resident-dimension-joins.md#reproduce) as the original study. A predates the dimension change and B includes it. The code at `d594ef0` matches the engine at `4342653`. Each invocation recreated scale factor (SF) 0.25 Parquet data, including 1,499,579 line items. Both versions returned the same 20 rows as DuckDB. Both used the default 256 MiB tracked limit, 1,000,000 state rows and 1 GiB spill allowance. Neither spilled.

## What changes with session length

For each worker count we ran B against itself, then A against B. Each invocation started two independent sessions. Both engines ran one cold action and 30 repeats in each session. We added the 31 action times per session and took the median of four sessions per build and order. For repeats 21–30 we took the median within each session before combining sessions. Times include Python collection and exclude setup, validation, worker probes and the subsequent profiling call. Pair changes use the first and second pair of invocations separately. A negative change means less time.

| Workers and readers | Order | Same wheel total Δ | Total s A → B | Change | Pair 1 | Pair 2 | Cold ms | First repeat ms | Repeats 21–30 ms | Max sibling load |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | ABBA | +4.7% | 23.93 → 21.37 | -10.7% | -22.7% | -9.4% | 757.19 → 611.82 | 551.07 → 429.31 | 598.64 → 651.98 | 3.5% |
| 1 | BAAB | +2.7% | 26.78 → 21.40 | -20.1% | -17.4% | -20.4% | 760.84 → 642.43 | 580.74 → 444.20 | 723.91 → 665.74 | 8.0% |
| 4 | ABBA | -1.4% | 13.07 → 10.77 | -17.6% | -18.6% | -17.3% | 691.52 → 622.95 | 642.56 → 669.03 | 348.32 → 270.94 | 21.8% |
| 4 | BAAB | -1.7% | 13.47 → 11.38 | -15.5% | -17.0% | -15.9% | 722.71 → 620.60 | 811.66 → 580.79 | 364.35 → 297.99 | 99.2% |

Each session used one or four pinned physical cores. The worker count, Parquet reader count, runtime processor count and DuckDB thread count all matched the number of cores. The busiest paired hardware thread averaged 99.2% during one reverse-order invocation. We retained that outlier. At one worker, the final ten repeats moved in opposite directions even though total time improved in both orders.

The next table shows profiling after the last timed query and the sampled process-tree peak over the entire invocation. CPU is process time. GC pause and managed allocation cover the worker. Process-tree RSS also includes Python, data generation and DuckDB. Neither RSS nor the worker peak is equivalent to tracked query state.

| Workers | Order | CPU ms | GC pause ms | Allocated MB | Tracked MiB | Worker peak MiB | Tree peak MiB | Warm first pull ms | Warm Python ms | DuckDB total s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | ABBA | 506.78 → 650.45 | 66.51 → 39.33 | 127.53 → 97.00 | 48.11 → 33.96 | 250.79 → 194.35 | 639.44 → 634.91 | 790.72 → 666.62 | 0.16 → 0.16 | 2.00 → 1.96 |
| 1 | BAAB | 534.64 → 576.22 | 68.17 → 39.66 | 127.53 → 96.99 | 48.11 → 33.96 | 276.54 → 191.89 | 632.87 → 638.56 | 858.28 → 700.92 | 0.16 → 0.16 | 2.17 → 2.04 |
| 4 | ABBA | 636.79 → 464.69 | 86.16 → 48.71 | 127.68 → 97.18 | 48.11 → 33.96 | 443.33 → 395.87 | 687.35 → 642.16 | 360.77 → 287.83 | 0.19 → 0.18 | 1.19 → 1.15 |
| 4 | BAAB | 675.07 → 471.19 | 88.71 → 46.08 | 127.66 → 97.14 | 48.11 → 33.96 | 421.35 → 393.31 | 689.89 → 650.01 | 378.51 → 307.73 | 0.19 → 0.18 | 1.19 → 1.18 |

## Separating scans from runtime settings

The standard benchmark performs one repeat per fresh worker. Here each invocation ran four cold and warm pairs. For the four-core rows we kept the runtime processor count and DuckDB threads at four and varied only the execution and Parquet settings between rows. The one-core results are a separate reference. The control is B against B with the same settings. Reader counts matched the requested values. The profile recorded zero parallel join probe workers throughout.

| CPUs | Workers × readers | Order | Same wheel Δ | Warm ms A → B | Change | First pull ms | CPU ms | Worker peak MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 1 × 1 | ABBA | -0.7% | 545.29 → 426.62 | -21.8% | 544.75 → 426.08 | 537.55 → 421.75 | 231.95 → 192.36 |
| 4 | 1 × 1 | ABBA | +7.8% | 802.39 → 770.45 | -4.0% | 801.76 → 769.71 | 1158.30 → 1005.92 | 245.15 → 198.97 |
| 4 | 4 × 1 | ABBA | -2.6% | 782.40 → 719.07 | -8.1% | 781.74 → 718.54 | 1180.64 → 1008.24 | 248.75 → 210.88 |
| 4 | 1 × 4 | ABBA | +21.0% | 617.54 → 708.66 | +14.8% | 617.01 → 707.97 | 1319.98 → 1020.87 | 312.42 → 265.03 |
| 4 | 4 × 4 | ABBA | +1.3% | 650.43 → 606.06 | -6.8% | 649.80 → 605.38 | 1342.63 → 900.75 | 279.40 → 256.59 |
| 1 | 1 × 1 | BAAB | +5.2% | 567.65 → 459.76 | -19.0% | 567.08 → 459.08 | 576.62 → 460.33 | 212.72 → 195.35 |
| 4 | 1 × 1 | BAAB | +12.3% | 795.74 → 748.16 | -6.0% | 795.15 → 747.44 | 1305.07 → 1007.36 | 236.50 → 194.45 |
| 4 | 4 × 1 | BAAB | +4.6% | 802.76 → 776.05 | -3.3% | 801.87 → 775.23 | 1375.37 → 1013.72 | 228.67 → 211.14 |
| 4 | 1 × 4 | BAAB | -6.4% | 684.72 → 651.99 | -4.8% | 683.98 → 651.41 | 1116.44 → 988.99 | 307.77 → 257.78 |
| 4 | 4 × 4 | BAAB | +8.4% | 643.20 → 649.53 | +1.0% | 642.64 → 648.92 | 1079.54 → 950.29 | 303.12 → 258.80 |

On B with four CPUs, moving from one to four readers cut first pull by 62–127 ms and raised worker peak by 46–66 MiB. A separate instrumented build timed the synchronous scan channel wait at 14–21 ms across 295 calls with four readers. The larger effect was already present with one reader. The scan wait alone does not explain the additional CPU or latency.

## Testing the runtime explanation

On B we changed only the runtime processor count from one to four on the same four cores. First-repeat elapsed time increased by 74–75% at one worker and 60–64% at four workers. Changing CPU affinity alone, or putting four threads on the same last-level cache, gave mixed results. The worker allocated approximately 97 MB in each profiled action.

We then sampled the Linux scheduler counters of the worker's threads outside the timed calls, with DuckDB held at one thread. For each row below we used two fresh sessions per pass in forward and reverse order. Each cell shows the median milliseconds within the indicated interval in each pass. These diagnostics use B only. Disabling profile-guided optimization (PGO) and disabling tiered compilation were separate, temporary process settings.

| Workers × readers | Runtime CPUs | Mode | First repeat | Repeats 2–5 | Repeats 6–10 | Repeats 11–20 | Repeats 21–30 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 × 1 | 1 | Default | 433 / 431 | 490 / 553 | 550 / 778 | 668 / 662 | 818 / 606 |
| 1 × 1 | 1 | PGO off | 430 / 453 | 418 / 421 | 396 / 396 | 381 / 380 | 367 / 377 |
| 1 × 1 | 1 | Tiering off | 418 / 421 | 423 / 424 | 428 / 446 | 424 / 432 | 430 / 422 |
| 1 × 1 | 4 | Default | 840 / 764 | 544 / 487 | 334 / 327 | 321 / 330 | 320 / 322 |
| 1 × 1 | 4 | PGO off | 414 / 441 | 369 / 383 | 365 / 376 | 371 / 374 | 368 / 372 |
| 1 × 1 | 4 | Tiering off | 431 / 428 | 423 / 421 | 426 / 435 | 430 / 429 | 427 / 428 |
| 4 × 4 | 4 | Default | 636 / 691 | 496 / 489 | 351 / 357 | 291 / 273 | 293 / 271 |
| 4 × 4 | 4 | PGO off | 393 / 366 | 338 / 329 | 332 / 316 | 330 / 309 | 335 / 316 |
| 4 × 4 | 4 | Tiering off | 376 / 367 | 370 / 377 | 370 / 367 | 371 / 370 | 364 / 371 |

With four workers, tiered compilation can add CPU cost during early actions before faster code takes effect. Disabling it shortened the first repeat but slowed the last ten. The first-repeat penalty largely disappeared with PGO disabled. Background CPU can overlap the query, so these experiments cannot assign every millisecond to a specific compilation or method. Report cold latency, first repeat, later repeats and total time separately.

## Reproduce

Follow the [wheel and isolation procedure](resident-dimension-joins.md#reproduce). Use `--scale-factor 0.25 --queries 10 --phase-timings`. Set `--runs 4` for the single-repeat grid or `--runs 2` for 31 actions per session. Run A–B–B–A and B–A–A–B, running the corresponding B-only control before each comparison. Set `DOTNET_PROCESSOR_COUNT`, `--execution-parallelism`, `--parquet-parallelism` and `--duckdb-threads` as described above.

For the longer comparison, use a disposable copy of [the driver](tpch.py). In both `duckdb_query` and `qengine_query` change only `for repeat in range(2)` to `for repeat in range(31)`. Keep the worker parse probe unchanged. Use `tpch-derived-parquet-q10-30-repeats-v1` as the workload identifier in the driver and a scratch copy of [the comparator](../../scripts/compare_tpch.py). For each engine require `runs * 30` samples for the warm series. Check each `warm_` phase against the length of the warm series. Continue to require one setup, cold and worker-probe sample per session. Run every results check. Compare identical generated hashes and settings before calculating totals.

For the runtime diagnostic, keep the DuckDB reference on its original repeat count. Use the 31-action QEngine loop. Run defaults, then set only `DOTNET_TieredPGO=0`, then only `DOTNET_TieredCompilation=0` inside the isolated command. Reverse that order for the second pass. Sample each live child thread's scheduler CPU and run-queue delay immediately before and after each repeat. Time collection separately from reading the counters. These samples can miss threads that exit between snapshots.
