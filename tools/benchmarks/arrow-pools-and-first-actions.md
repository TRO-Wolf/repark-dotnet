# Arrow pool choice across 22 queries and Q21 startup

## All 22 queries

**The system pool lowered the peak working set for every query.** For each query, the higher of its two system measurements was below the lowest of its four mimalloc measurements. The [Q18 mapping study](worker-mappings-and-threads.md#arrow-memory-pools-in-q18) found a similar effect for resident memory after 13 queries. This experiment measured the lifetime high-water mark of each query worker, without per-action memory mapping probes.

Keep the current default. This Linux host showed substantial variation in timing even when the wheel and pool were unchanged. The system pool averaged 4,197 ms for the sum of warm medians. The two groups using mimalloc averaged 5,075 and 3,998 ms. First actions had even greater variation, especially Q19 and Q20 in the final pass. Neither a suite-wide speedup nor an acceptable worst-case latency penalty is established.

### Method

On December 24, 2026 we used the same installed Linux x64 Release wheel in all six passes. A and C both used `mimalloc`. C repeats A without changing any controls. S used `system`. We ran A1, C1, S1, S2, C2, A2 in sequence on CPUs 13, 14, 17 and 21 of a shared Threadripper 3970X. The driver and its workers inherited `ARROW_DEFAULT_MEMORY_POOL`. The driver [checked the actual backend](compare-tpch.md) in every .NET worker after its last profile. A backend difference can also affect the Python driver.

The installed `0.90.0` wheel came from runtime sources at `b1dcc78` with SHA-256 `35483edd0b41cf342a76c40008d93c00725832fe06681026ecb58af56d71b2d2`. We used driver `c27bd26`, .NET 11.0.0, SDK 11.0.100, Python 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and its packaged TPC-H extension. No tiering override was set. The generated SF 0.25 lineitem file had 1,499,579 rows and 46 row groups, SHA-256 `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda`.

All 132 query sessions matched the reference results. The comparator verified ordered rows, queries, input hashes, Arrow schemas and limits across reports. Each session included one first action, three warm actions and a separate profile. We used four execution lanes, four Parquet readers, four DuckDB threads, 8,192-row batches, 256 MiB of tracked state, one million state rows and 1 GiB of spill capacity. Each pass reached 83.51 MiB peak tracked state. No query spilled. All final tracked, reader pool, parent and queue balances were zero.

| Metric | A1 | C1 | S1 | S2 | C2 | A2 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| First pulls, ms | 9,695.8 | 7,486.0 | 7,442.1 | 7,630.8 | 7,407.0 | 13,969.1 |
| First actions, ms | 9,737.4 | 7,527.6 | 7,549.2 | 7,673.9 | 7,444.2 | 14,011.7 |
| Warm pulls, ms | 4,825.7 | 3,919.9 | 4,042.1 | 4,291.1 | 4,024.7 | 5,265.6 |
| Warm actions, ms | 4,858.0 | 3,947.2 | 4,078.2 | 4,315.8 | 4,048.6 | 5,291.2 |
| DuckDB warm actions, ms | 700.7 | 666.6 | 648.3 | 665.7 | 665.4 | 705.8 |
| Profile CPU, ms | 6,865.5 | 6,248.5 | 6,587.7 | 6,122.2 | 6,401.2 | 6,908.4 |
| Managed allocation, MiB | 698.6 | 698.7 | 698.5 | 698.5 | 698.7 | 698.9 |
| GC pause, ms | 446.6 | 429.5 | 402.1 | 442.4 | 400.0 | 485.1 |
| Largest worker peak, MiB | 269.9 | 302.1 | 201.7 | 196.1 | 288.7 | 304.9 |
| Largest tree during QEngine, MiB | 540.8 | 557.4 | 473.9 | 469.0 | 562.2 | 571.5 |
| Largest tree across all phases, MiB | 741.5 | 743.6 | 744.5 | 744.1 | 743.6 | 744.4 |

Times and allocations are sums across queries, taking within-session medians for warm repeats. Full actions include conversion to Python rows. CPU, managed allocation and GC pause come from separate profile executions. The worker peak covers the worker process lifetime through profiling. The process tree includes the driver and was sampled every 100 ms. The smaller .NET worker peaks did not materially lower the maximum across the entire run, which includes input generation and DuckDB.

### Per-query results

Warm actions use means of session medians in A, C and S. The two percentages compare S1 with A1 and S2 with A2. The control column gives the larger absolute percentage change of C1 versus A1 and C2 versus A2. First actions, profiled CPU and worker peaks each show A and S means.

| Query | Warm A / C / S ms | Warm change by order | Control | First A / S ms | CPU A / S ms | Peak A / S MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 151.5 / 137.1 / 136.3 | +6.9% / -23.8% | 25.7% | 331.8 / 349.0 | 295.3 / 325.4 | 197.6 / 121.6 |
| Q2 | 211.8 / 174.5 / 186.7 | -19.5% / -5.3% | 20.9% | 333.4 / 325.3 | 202.5 / 209.8 | 211.9 / 154.0 |
| Q3 | 120.7 / 105.2 / 114.9 | -14.9% / +8.1% | 17.0% | 341.1 / 326.3 | 236.3 / 207.1 | 206.6 / 131.7 |
| Q4 | 104.4 / 129.9 / 129.8 | +71.2% / -16.7% | 60.9% | 265.4 / 271.1 | 214.5 / 208.6 | 183.1 / 115.0 |
| Q5 | 398.9 / 255.6 / 245.6 | -45.6% / -28.3% | 38.4% | 386.4 / 376.1 | 542.6 / 470.7 | 217.2 / 119.0 |
| Q6 | 85.6 / 73.4 / 68.8 | -18.9% / -20.4% | 18.1% | 280.9 / 254.5 | 162.7 / 120.9 | 205.6 / 111.2 |
| Q7 | 159.4 / 147.7 / 136.9 | -24.8% / +1.1% | 20.6% | 363.0 / 329.1 | 239.3 / 241.5 | 209.7 / 127.2 |
| Q8 | 231.8 / 179.0 / 194.5 | -24.8% / -5.9% | 28.3% | 654.1 / 403.8 | 315.3 / 290.9 | 198.1 / 128.3 |
| Q9 | 588.5 / 385.0 / 406.8 | -18.0% / -42.4% | 43.7% | 1017.6 / 451.3 | 576.2 / 662.2 | 286.0 / 190.5 |
| Q10 | 375.7 / 372.8 / 410.1 | -12.6% / +44.5% | 62.8% | 573.7 / 457.4 | 767.9 / 627.1 | 267.5 / 169.0 |
| Q11 | 68.3 / 52.3 / 56.6 | -20.7% / -13.2% | 23.9% | 282.8 / 243.9 | 70.2 / 65.4 | 168.3 / 115.3 |
| Q12 | 133.6 / 132.8 / 126.5 | -31.4% / +30.8% | 13.7% | 313.2 / 292.0 | 213.6 / 204.0 | 185.8 / 112.0 |
| Q13 | 262.8 / 290.0 / 274.1 | -13.0% / +28.9% | 28.5% | 342.1 / 343.5 | 357.8 / 320.3 | 227.0 / 162.0 |
| Q14 | 128.9 / 126.6 / 115.2 | -1.3% / -18.5% | 17.2% | 303.1 / 303.0 | 166.9 / 128.0 | 151.4 / 105.3 |
| Q15 | 63.8 / 69.2 / 69.2 | +2.9% / +14.1% | 14.5% | 246.9 / 258.7 | 106.0 / 115.6 | 200.4 / 121.6 |
| Q16 | 180.2 / 153.4 / 199.0 | -21.5% / +46.4% | 23.0% | 335.2 / 322.4 | 269.8 / 206.6 | 167.3 / 115.8 |
| Q17 | 179.3 / 221.0 / 206.5 | +22.4% / +7.8% | 28.8% | 386.0 / 382.3 | 298.2 / 267.9 | 230.6 / 153.7 |
| Q18 | 379.0 / 247.3 / 283.8 | -28.7% / -21.4% | 39.9% | 532.1 / 432.7 | 551.8 / 521.9 | 277.9 / 164.7 |
| Q19 | 353.1 / 123.2 / 135.0 | +2.0% / -74.6% | 78.7% | 1093.8 / 325.8 | 319.9 / 297.4 | 210.1 / 124.3 |
| Q20 | 452.2 / 217.5 / 234.9 | -2.5% / -62.4% | 71.8% | 2337.8 / 401.6 | 373.3 / 284.9 | 236.6 / 163.5 |
| Q21 | 352.8 / 312.8 / 376.0 | -22.0% / +40.7% | 19.1% | 876.8 / 501.2 | 494.2 / 456.4 | 272.8 / 198.9 |
| Q22 | 92.6 / 91.6 / 89.7 | -3.3% / -2.8% | 11.6% | 277.5 / 260.7 | 112.5 / 122.5 | 172.8 / 107.2 |

Q15 and Q17 were slower than A on both passes. Neither increase exceeded its control variation in both orders. Q6 was the only warm improvement larger than that variation in both orders. Against C, the system pool was slower on both passes for Q3, Q8, Q11, Q16 and Q18. The longer check below revisits the Q6 improvement, Q15 and Q17 slowdowns and the original Q18 and Q21 workloads.

## Longer repeat in reverse order

We ran S3, C3, A3, A4, C4, S4 on the same SF 0.25 input with nine warm actions and two separate profiles per session. The five queries matched the original rows, SQL, file hashes and schemas in all 30 sessions. Every profile showed zero spill and final tracked balances. The highest tracked state was 49.90 MiB. The table shows means for each group of two runs. The CPU column averages both profiles per worker. The peak column uses the larger of the worker's two lifetime peaks.

| Query | Warm A / C / S ms | S vs A by order | Control | CPU A / C / S ms | Peak A / C / S MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q6 | 59.4 / 70.5 / 75.6 | +15.2% / +41.8% | 31.8% | 124.1 / 126.6 / 141.9 | 214.7 / 222.7 / 119.0 |
| Q15 | 70.5 / 70.6 / 78.8 | +3.3% / +20.0% | 6.1% | 120.8 / 115.8 / 129.9 | 210.4 / 216.9 / 132.9 |
| Q17 | 212.5 / 197.6 / 257.3 | −0.5% / +45.2% | 9.0% | 446.6 / 319.5 / 422.4 | 295.5 / 277.0 / 172.8 |
| Q18 | 297.6 / 296.7 / 322.9 | −14.9% / +41.1% | 25.3% | 379.1 / 417.6 / 533.7 | 305.0 / 314.4 / 171.2 |
| Q21 | 348.6 / 337.1 / 392.6 | +36.2% / −3.6% | 25.4% | 545.1 / 647.6 / 635.3 | 327.7 / 307.6 / 231.9 |

The sum of warm medians averaged 988.6 / 972.6 / 1,127.2 ms for A / C / S. The largest worker peaks averaged 331.6 / 314.4 / 231.9 MiB. The largest sampled tree during QEngine averaged 589.7 / 575.0 / 489.3 MiB. Mean profile allocations summed to 228.6 MiB for all three groups, with 90.0 / 92.4 / 92.6 ms of GC pauses. The sums of first pulls were 1,836 / 1,940 / 1,888 ms and first actions were 1,842 / 1,946 / 1,895 ms.

**Keep mimalloc as the default on this installation.** The smaller worker peaks were consistent even when we reversed the order. Q6's timing advantage reversed and Q15 was slower than A in all four comparisons across both studies. On the five-query repeat, system was slower in aggregate in each order. S4 had unusually high profiled CPU (2,144 ms compared with 1,583 ms on S3), so a dedicated-host repeat is needed to quantify the penalty. Investigate Q15 and the pressure case before changing any default.

## Adjacent Q21 controls

The [earlier Q21 repeat](worker-mappings-and-threads.md#repeat-on-the-updated-wheel) showed slower first actions with the exact count filter enabled. We moved the on and off sessions next to each other so that a load change between benchmark invocations would have less influence. We retained the default setting and made no changes to reducer semantics.

This run used driver `e1a3e4c` and the [updated wheel](iceberg-remote-cache.md#reducing-allocations-during-recovery) at `032f4a3`. The SF 1 input and reference matched the earlier study, including 6,001,215 lineitem rows. All 48 workers returned the expected 100 ordered rows and matching Arrow schema on both actions. None left spill files. The largest sampled process-tree RSS was 933.2 MiB.

Eight runs each included three [session modes](tpch-cold-actions.md), each with its own pair of workers. Every worker ran a first and a second query. The first session in each pair used filtering on, off, off and on over each block of four runs. The second session used the opposite setting. The order of modes reversed on alternate runs. There were eight adjacent pairs per mode.

| Mode | Action | First pull ms | Full action ms | Process CPU ms | Pairs faster with filter | Paired elapsed range ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Fresh | First | 1,939 / 1,939 | 1,944 / 1,943 | 2,528 / 2,604 | 3 | −391 to +697 |
| Fresh | Second | 2,204 / 2,201 | 2,208 / 2,205 | 3,360 / 3,341 | 3 | −735 to +389 |
| Parse probes | First | 2,005 / 1,974 | 2,009 / 1,978 | 2,765 / 2,714 | 4 | −297 to +331 |
| Parse probes | Second | 2,241 / 2,142 | 2,245 / 2,146 | 3,333 / 3,316 | 3 | −327 to +666 |
| Parse and runtime probes | First | 1,840 / 1,894 | 1,845 / 1,898 | 2,493 / 2,600 | 6 | −310 to +285 |
| Parse and runtime probes | Second | 1,976 / 2,066 | 1,980 / 2,070 | 3,191 / 3,290 | 5 | −982 to +718 |

Times are means with the filter on / off. Paired elapsed differences subtract the disabled time from the enabled time. In fresh sessions the first action averaged 219 ms faster when the filtered session went first and 221 ms slower when it went second. The near-zero overall difference hides those swings. The parse-only setup was 31 ms slower on average with filtering, and the runtime-probed setup was 53 ms faster. We found no stable first-action latency effect shared by the three modes.

| Runtime observation | First on / off | Second on / off |
| --- | ---: | ---: |
| Worker managed allocation, MiB | 380.62 / 437.28 | 379.69 / 436.31 |
| GC pause, ms | 61.96 / 66.94 | 67.54 / 66.69 |
| JIT compilation, ms | 153.50 / 155.02 | 629.95 / 738.32 |
| Compiled methods, mean count | 253 / 237 | 849 / 959 |

**The filter saved about 56.6 MiB per action.** Each observation spans one action in a separate runtime-probed worker, including the diagnostic boundaries and any concurrent activity. The JIT time increased on the second action in all 16 instrumented sessions. Compilation may overlap execution. Do not subtract it from elapsed time. On first actions across all 32 prestarted workers, the 158 newly identified thread lifetimes accounted for 18.00 of 84.57 process CPU seconds. Runnable-wait accounting remained disabled.

### Where the allocation went

We ran two additional SF 1 profiles on separate workers with the same inputs and resource limits, once per setting. These checks overlapped the test suites. We used them for plan and resource verification only. Both paths consumed 9,794,511 typed distinct-count inputs, counted 9,792,800 unique pairs and produced the expected 100 final rows. Each reached 36.68 MiB of tracked state and about 19.21 MiB live spill, wrote about 21.85 MiB of spill, and ended with no live state, spill or Parquet buffers.

With filtering disabled, the two `distinctCount` operators emitted 1,500,000 and 1,375,365 groups before downstream filters. With filtering enabled, the two `filteredDistinctCount` operators rejected 1,251,908 groups and emitted 1,285,803 and 337,654. That preserved exact counting while avoiding downstream rows. The two general count operators and their filters accounted for 142.35 MiB in operator self-allocation, compared with 85.49 MiB for the fused pair. These counters cover only the driving thread. Separate whole-worker measurements were 436.69 and 380.13 MiB respectively.

### Q21 tiered compilation check

We isolated compilation policy on eight more disposable prestarted workers. All used the default count filter. Each ran two parse probes and the priming and baseline observations from `prestarted_runtime` before its first query. All three actions per worker used the same SF 1 files, SQL, CPU set and limits as the adjacent Q21 study. For one worker at a time we left the runtime default (D) or set `DOTNET_TieredCompilation=0` (O). Run order was D O O D O D D O. Only the diagnostic process and its children saw these settings.

| Action | Elapsed D / O ms | First pull D / O ms | CPU D / O ms | JIT D / O ms | GC pause D / O ms | Managed D / O MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| First | 2,078 / 1,755 | 2,074 / 1,750 | 2,748 / 2,248 | 260 / 39 | 70 / 63 | 380.64 / 380.61 |
| Second | 2,280 / 1,756 | 2,276 / 1,752 | 3,458 / 2,185 | 708 / 0 | 71 / 70 | 379.70 / 379.72 |
| Third | 2,045 / 1,586 | 2,041 / 1,583 | 3,118 / 2,083 | 710 / 0 | 75 / 65 | 379.67 / 379.70 |

The mean sum of three action times fell **20.4%**, from 6,403 to 5,097 ms. The four paired reductions were 1,276, 1,459, 870 and 1,616 ms. The first action alone improved by 47–565 ms across the pairs. Including both parse probes, intervening validation and observation time, the mean interval from the first parse to the end of action three was 6,521 versus 5,221 ms. Peak sampled tree RSS was 933.3 MiB across the experiment. All 24 actions returned the same 100 rows with the same schema, with no spill files left behind.

This is evidence for a short-session trial. We did not measure fully warmed throughput here. The default worker can continue compiling and optimizing beyond three calls. Repeat on longer sessions with unchanged controls and a mix of queries, including fresh workers without probes. Leave the runtime defaults in place.

## Reproduce

Use the [supervised setup](reader-pool-and-scheduling.md#reproduce-the-comparison) through the definition of `suite`. That defines `out`, `observe`, `suite` and `TMPDIR`. Set `cores` to four distinct physical cores, `A` to the original installed interpreter and `B` to the installation with the cache change. Run each pass to completion before starting the next. Both allocators must be available in the workers. The `env` command sets the pool **inside** the isolated environment. The check flag verifies it. The new worker memory probe runs after all timed actions and profiles without releasing pages.

```bash
set -euo pipefail
pool_pass() {
  local id=$1 repeats=$2 profiles=$3 backend=mimalloc
  shift 3
  if [[ $id == s* ]]; then backend=system; fi
  observe "$id" env ARROW_DEFAULT_MEMORY_POOL="$backend" "$A" -I tools/benchmarks/tpch.py \
    --expect-arrow-pool "$backend" --scale-factor 0.25 --runs 1 \
    --warm-repeats "$repeats" --profile-repeats "$profiles" \
    --phase-timings --schema-timings --memory-phases \
    --execution-parallelism 4 --parquet-parallelism 4 --duckdb-threads 4 "$@"
  python3 -m tools.benchmarks.tpch_memory "$out/$id.json" "$out/$id.resources.json" \
    > "$out/$id.memory.json"
}
for id in a1 c1 s1 s2 c2 a2; do pool_pass "$id" 3 1; done
for id in s3 c3 a3 a4 c4 s4; do pool_pass "$id" 9 2 --queries 6,15,17,18,21; done
for id in c1 s1 s2 c2 a2 c3 s3 s4 c4 a4; do
  baseline=a1
  if [[ $id == *[34] ]]; then baseline=a3; fi
  python3 -m tools.benchmarks.compare_tpch "$out/$baseline.json" "$out/$id.json" \
    --allow-control arrow_pool --output "$out/$id.comparison.json"
done
```

For Q21, use `observe` alone with the updated interpreter, without an allocator override.

```bash
observe pairs21 "$B" -m tools.benchmarks.tpch_cold_actions \
  --query 21 --scale-factor 1 --execution-parallelism 4 --parquet-parallelism 4 \
  --runs 8 --warm-repeats 1 --worker-totals --worker-runtime-deltas \
  --thread-scheduler --pair-filter-distinct-count
```

The experiment uses disposable generated Parquet files, loopback isolation and the installed wheel. No live services or production tables are required. Keep raw reports outside version control.

For the tiering check, reuse the [cold action driver](tpch_cold_actions.py) helpers in the same offline environment. Call `tpch.generate` once at SF 1 and `oracle` once with the Q21 reference SQL. Use the parameters above with `warm_repeats=2`, pairing disabled and all three `no_*_distinct_count` flags false. For each leg set or remove `DOTNET_TieredCompilation` before calling `session_sample` with `prestarted=True` and `runtime_deltas=True`. Record `tpch.dotnet_tiering()` per worker. Pass the returned schema to the next invocation and check the process identities and action boundaries in each sample.

## Verification

The Release engine suite passed 2,715 tests and the Iceberg suite passed 1,321. The new installed wheel passed 552 selected Python tests covering the benchmark tools, Iceberg cache and Spark SQL parity, migration, worker, predicate and Parquet checks. Ruff and both mypy checks passed. The minimum observed effective available memory and disk space in the supervised runs were 81.4 and 201.7 GiB respectively, against reserves of 18 and 20 GiB. All measurements used disposable inputs and loopback-only networking.
