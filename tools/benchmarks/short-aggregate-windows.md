# Short windows in grouped decimal sums

**Decision.** Keep direct shard updates for small windows and the [follow-up for sorted distinct counts](#avoiding-repeated-keys-in-q16) together. The first measurements compare main (A) with the window change (B). The final section tests the combined build (C). Only the isolated short-window gains were consistent across all pairings.

The [Q15 scan study](filtered-parquet-reads.md) left the cost of the two supplier aggregations open. With four workers at SF 0.1, both aggregations together processed 45,660 rows. The original reducer routed 43,982 of them through parallel loops. Each aggregation received 74 batches with an average of 309 surviving rows.

For fewer than 512 rows the [new reducer](../../src/QEngine/Operators/Aggregates/ParallelAggregate.cs) reads each integer key once and visits its existing shard directly. This removes the per-shard row lists and task scheduling for that window. Each shard still receives its keys in source order. Misses have the same positions in the ordered spill stream. A small window can follow a parallel one or precede it. Admission, maximum state rows and the reserved scratch buffer are unchanged.

## Isolating the supplier sum

[The benchmark](supplier_revenue.py) generates the same 600,572 line items as Q15. It compares one filtered Parquet aggregation with the same sum on prefiltered Arrow input. DuckDB selects 22,830 rows for staging before the timer starts. Only the batch boundaries change between the Arrow cases. Each timed action collects an Arrow table. The benchmark then checks 1,000 supplier keys and exact decimal sums against DuckDB, allowing arbitrary output order. The profile verifies the Arrow batch and row counts.

The table shows pooled warm medians in milliseconds. Each comparison uses four alternating pairs. The first series used 15 samples per invocation, the repeat and unchanged A/A control used 21, and the final series used 25 on a second set of cores. The first series used DuckDB's DB-API export during setup. Later series used its relation export to avoid an extra setup copy. Both give the same checked supplier totals.

| Input | First A → B | Repeat A → B | Control A → A | Final A → B |
| --- | --- | --- | --- | --- |
| filtered-parquet | 39.02 → 36.07 (-7.6%) | 37.67 → 36.29 (-3.7%) | 35.88 → 36.30 (+1.2%) | 33.64 → 31.45 (-6.5%) |
| arrow-255 | 10.08 → 9.49 (-5.9%) | 9.86 → 9.69 (-1.6%) | 9.77 → 9.94 (+1.7%) | 9.68 → 8.61 (-11.1%) |
| arrow-320 | 13.31 → 9.47 (-28.9%) | 12.78 → 9.69 (-24.2%) | 12.54 → 12.43 (-0.9%) | 10.10 → 8.78 (-13.1%) |
| arrow-511 | 11.15 → 9.26 (-16.9%) | 11.40 → 9.29 (-18.5%) | 10.89 → 11.02 (+1.2%) | 9.51 → 8.44 (-11.2%) |
| arrow-512 | 11.60 → 11.45 (-1.4%) | 11.40 → 11.13 (-2.4%) | 11.07 → 11.22 (+1.4%) | 9.53 → 9.00 (-5.6%) |
| arrow-1024 | 10.67 → 11.06 (+3.7%) | 10.35 → 11.14 (+7.7%) | 10.21 → 10.80 (+5.8%) | 9.12 → 8.42 (-7.7%) |

**Keep the direct updates below 512 rows.** All twelve matched pairs improved at both 320 and 511 rows. The gain at 320 was 13.1–28.9% across series and worker allocations fell by about 140 KB per action in the final profiles. At 1,024 rows the first two series slowed down, the same wheel varied by 5.8%, and the direction reversed on other cores. The 1,024 case has 22 full windows and a 302-row tail. Only the tail crosses the new cutoff. Keep larger windows as regression controls.

| Final series | CPU ms | Allocated MB | GC pause ms | Worker peak MiB | Rows in parallel windows |
| --- | --- | --- | --- | --- | --- |
| filtered-parquet | 48.76 → 51.48 | 2.32 → 2.19 | 4.47 → 5.04 | 202.38 → 197.22 | 21,991 → 0 |
| arrow-255 | 14.71 → 11.52 | 1.09 → 1.09 | 1.24 → 1.19 | 75.30 → 74.17 | 0 → 0 |
| arrow-320 | 16.43 → 11.47 | 1.18 → 1.04 | 1.36 → 1.10 | 74.92 → 73.94 | 22,720 → 0 |
| arrow-511 | 14.98 → 13.99 | 1.05 → 0.96 | 1.19 → 1.01 | 74.55 → 74.18 | 22,830 → 0 |
| arrow-512 | 15.59 → 15.16 | 1.05 → 1.05 | 1.25 → 1.17 | 74.53 → 74.49 | 22,830 → 22,528 |
| arrow-1024 | 14.03 → 14.46 | 0.95 → 0.95 | 1.22 → 1.06 | 74.15 → 74.06 | 22,830 → 22,528 |

Each invocation recorded one untimed profile per case. The table reports medians across four invocations per build. CPU, allocations and GC pauses cover the worker. Peak working set includes native memory and setup. Tracked operator reservations peaked at 16.55 MiB for these cases and returned to zero. The spill budget remained unused.

## Full Q15

The full query also joins the suppliers, finds the maximum and converts the answer to Python rows. Each run uses a new session and times one cold action followed by one warm action. Times are pooled medians in milliseconds. The pair columns compare warm medians in the two opposite run orders.

| Case | SF | Runs per invocation | Warm ms | Change | Pair 1 | Pair 2 | Cold ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A/A | 0.1 | 5 | 49.81 → 48.76 | -2.1% | -18.0% | +16.5% | 224.60 → 226.07 |
| Four workers | 0.1 | 9 | 46.08 → 43.53 | -5.5% | -4.5% | -9.9% | 227.80 → 216.91 |
| Reversed | 0.1 | 8 | 45.97 → 42.19 | -8.2% | -15.5% | +19.0% | 214.23 → 220.03 |
| Four workers | 0.25 | 7 | 94.32 → 91.62 | -2.9% | -10.1% | +4.4% | 267.85 → 260.83 |
| One worker | 0.1 | 6 | 50.55 → 50.55 | +0.0% | -0.7% | +2.3% | 211.24 → 214.00 |

The first four-worker comparison reduced median time to the first Arrow batch from 45.66 to 43.17 ms. Median Python conversion was 0.08 ms on both builds. Worker allocation dropped from 5.17 to 4.89 MB, tracked peak stayed at 18.08 MiB, and worker peak rose from 164.68 to 166.54 MiB. At SF 0.25 worker allocation fell from 12.72 to 12.04 MB and peak working set fell from 191.44 to 180.54 MiB. Changing the scheduling did not remove either aggregation. The variability of the unchanged control limits what can be inferred about end-to-end latency.

## Regression checks

All 22 generated queries matched DuckDB with spill enabled. The first pass overlapped other verification on separate cores and included large timing swings. The follow-up repeated the cases slower in both orders alongside Q11, Q13, Q15 and Q19 after local tests ended. These results are diagnostics on a shared machine.

| Query | First warm ms | Change | Repeat warm ms | Change | Pair 1 | Pair 2 |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | 167.54 → 178.74 | +6.7% | — | — | — | — |
| Q2 | 86.33 → 72.93 | -15.5% | — | — | — | — |
| Q3 | 87.73 → 117.55 | +34.0% | 95.78 → 82.41 | -14.0% | -6.3% | -53.3% |
| Q4 | 63.29 → 43.98 | -30.5% | — | — | — | — |
| Q5 | 109.95 → 96.66 | -12.1% | — | — | — | — |
| Q6 | 66.45 → 36.84 | -44.6% | — | — | — | — |
| Q7 | 81.86 → 80.57 | -1.6% | — | — | — | — |
| Q8 | 87.38 → 89.98 | +3.0% | — | — | — | — |
| Q9 | 280.08 → 205.21 | -26.7% | — | — | — | — |
| Q10 | 196.86 → 175.54 | -10.8% | — | — | — | — |
| Q11 | 42.66 → 38.43 | -9.9% | 44.43 → 41.24 | -7.2% | -3.7% | -21.7% |
| Q12 | 51.98 → 51.85 | -0.2% | — | — | — | — |
| Q13 | 83.42 → 79.46 | -4.7% | 94.61 → 77.23 | -18.4% | -4.1% | -28.3% |
| Q14 | 76.98 → 94.02 | +22.1% | 80.88 → 81.56 | +0.8% | -6.7% | +8.0% |
| Q15 | 75.58 → 47.06 | -37.7% | 49.19 → 43.01 | -12.6% | -13.4% | -12.7% |
| Q16 | 74.99 → 85.81 | +14.4% | 76.43 → 80.74 | +5.6% | +7.3% | +3.3% |
| Q17 | 185.72 → 181.79 | -2.1% | — | — | — | — |
| Q18 | 169.55 → 145.31 | -14.3% | — | — | — | — |
| Q19 | 80.75 → 58.98 | -27.0% | 62.92 → 62.39 | -0.8% | 0.0% | +7.8% |
| Q20 | 106.55 → 101.35 | -4.9% | — | — | — | — |
| Q21 | 170.33 → 179.71 | +5.5% | 189.52 → 186.93 | -1.4% | -11.9% | +2.7% |
| Q22 | 49.22 → 57.72 | +17.3% | 48.62 → 47.28 | -2.8% | -14.7% | +11.0% |

Only Q11, Q13 and Q15 changed their parallel aggregate row counts in this pass. The sum of the 22 warm medians fell from 2,395.20 to 2,219.51 ms. The largest slowdown was Q3 at 34.0%, which reversed on the follow-up. The busiest sibling of a selected core reached 43.8% utilization in the follow-up. Treat these totals as a correctness and regression check. The isolated supplier sums give stronger evidence for the change.

Q16 was slower in both orders of both passes. It uses a three-column distinct aggregation outside the changed single-key path. The slowdown repeated on two other sets of cores in isolation.

| Q16 | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Busiest SMT sibling |
| --- | --- | --- | --- | --- | --- | --- |
| First set, A/A | 75.81 → 73.93 | -2.5% | -2.5% | -2.1% | 228.31 → 236.39 | 28.3% |
| First set, A/B | 73.05 → 76.55 | +4.8% | +4.9% | +4.6% | 229.03 → 237.85 | 19.4% |
| Second set, A/B | 73.16 → 76.78 | +5.0% | +4.3% | +5.3% | 224.42 → 227.99 | 6.5% |
| Second set, A/A | 73.25 → 74.09 | +1.1% | +1.7% | -0.6% | 233.72 → 227.08 | 4.5% |
| Second set, B/B | 77.82 → 79.80 | +2.5% | +3.0% | -0.4% | 238.91 → 246.64 | 4.5% |

On the second set, the median exclusive time for the distinct aggregation rose from 42.10 to 44.25 ms across two profiles per build. Join time rose from 12.97 to 14.86 ms. CPU time rose from 74.05 to 80.89 ms. No rows entered resident or parallel aggregation. These profiles locate costs without establishing why the builds differ. With ReadyToRun disabled for both wheels on the second core set, Q16 warm medians were 284.21 → 283.65 ms (−0.2%). The two orders differed by −3.4% and +3.4%. Cold times were 1,247.22 → 1,228.95 ms. This diagnostic changes startup and runtime compilation substantially. It cannot establish the cause of the slowdown on the shipped wheels. Use the normal ReadyToRun configuration for the follow-up.

## Avoiding repeated keys in Q16

The sorted distinct reducer originally constructed a managed group key for every input row and copied the completed output even when there was only one metric. Build C compares adjacent keys inside an Arrow page and constructs a managed key at a page or group boundary. A single count can pass its finished batch to the consumer. Multiple aliases still need output projection. The [spill tests](../../tests/QEngine.Tests/CountDistinctAggregateTests.cs) compare against hash aggregation, including nulls, Unicode, multiple aliases and the lifetime of output retained after the iterator is closed.

| Builds | SF | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A/C | 0.1 | Q16 | 76.27 → 74.17 | -2.8% | -1.8% | -1.1% | 238.85 → 240.64 |
| A/C | 0.1 | Q15 | 45.43 → 46.03 | +1.3% | +0.7% | +10.8% | 233.20 → 233.41 |
| B/C | 0.1 | Q16 | 81.38 → 73.36 | -9.9% | -6.5% | -15.4% | 263.52 → 231.89 |
| B/C | 0.1 | Q15 | 52.51 → 48.04 | -8.5% | +7.8% | -26.5% | 238.75 → 218.57 |
| A/C alone | 0.1 | Q16 | 75.27 → 74.78 | -0.7% | +0.1% | -0.3% | 236.24 → 237.42 |
| A/C | 0.25 | Q16 | 219.35 → 216.79 | -1.2% | -9.1% | +4.7% | 374.33 → 367.65 |
| A/C | 0.25 | Q15 | 111.20 → 111.82 | +0.6% | -21.8% | +2.0% | 309.81 → 285.02 |

On Q16 alone at SF 0.1, median worker allocation fell from 13.27 to 10.95 MB. Tracked peak remained 5.00 MiB and worker peak rose from 126.65 to 133.87 MiB. Exclusive aggregate time fell from 42.61 to 37.32 ms while final sort time rose from 6.29 to 11.36 ms. CPU time was 79.62 → 78.83 ms and GC pause time was 6.08 → 8.21 ms. At SF 0.25 the combined build allocated 26.91 MB against 32.64 MB for A. These are medians of two untimed profiles per build.

C removed the observed Q16 median slowdown against A in these comparisons. The remaining differences are small and individual orders vary. In particular the second order at SF 0.25 was slower. The initial release-wheel regression remains unexplained. Profile the final sort on a dedicated host before making a broader throughput claim. Full Q15 medians against A were within 1.3% in these two-query tests.

In the final isolated supplier check, the 320-row case fell from 10.50 to 8.99 ms (−14.4%) and 511 rows fell from 9.80 to 8.81 ms (−10.1%). Both improved in all four pairings. The other windows changed by −5.4% at 255, −2.2% at 512 and +4.7% at 1,024. The filtered Parquet case rose 1.6%, from 31.26 to 31.75 ms. Both slower cases changed direction with order. At 320 rows worker allocation fell from 1.18 to 1.04 MB, CPU from 19.11 to 12.31 ms and peak working set from 74.37 to 73.85 MiB. Tracked peak remained 16.55 MiB.

For the first two comparisons run Q16 followed by Q15 on cores 23,21,13,30 in ABBA order, replacing the first and second build with the indicated pair. Use seven runs per invocation. Use BAAB for Q16 alone on 2,10,4,3 with eight runs, then for both queries at SF 0.25 on 23,21,13,30 with five. Some comparisons overlapped local verification on other cores. The final isolated supplier comparison uses the same order and CPUs as the preceding final series with 21 runs. All 22 queries also matched DuckDB on C at SF 0.1 with four workers in separate checks with and without spill.

## Verification

An independent build reproduced the candidate wheel and CycloneDX inventory byte for byte. Build B passed 3,006 .NET tests. C passed 3,008 .NET and 2,187 installed Python tests. The initial B wheel passed 2,186 Python tests. A focused rerun passed 20 tests, including a subsequent test that alternates short windows with a parallel window while decimal sums exceed 128 bits. [The regression tests](../../tests/engine/test_parallel_execution.py) also exercise nullable keys, forced spill and a 511-row or 512-row tail. The [benchmark oracle test](../../tests/benchmarks/test_supplier_revenue_benchmark.py) rejects lost or repeated groups, wrong types and changed totals. Ruff, formatting and mypy passed. Tests used generated data, disposable directories and loopback-only network namespaces.

## Reproduce

Use the [installed-wheel procedure](filtered-parquet-reads.md#reproduce) with the following builds. All three identify as QEngine 0.88.0.

| Build | Source | Linux wheel SHA-256 |
| --- | --- | --- |
| A | `daaad1498d16aa59a38225e0dba3e73a7ce5812f` | `44e9211b09793ecb2e3b322869d0b00470c232d952136aef531f4774cc5f6b11` |
| B | `d07ea42c30848a4a3a10063a2501cacafee62778` | `da85156bee9ec5e4d945875048fb494459487173f529fb6bdd930a19d438a054` |
| C | `247ad08d9684d1edea0784a723015de10c68dcc6` | `980f284a2bee7f4af795bbb4b2a584ad83ad0acfae0bf48a66b55772c321dc62` |

The baseline wheel comes from the integration branch whose Git tree matches the squash commit. The host ran Linux on a Threadripper 3970X with .NET 11.0.0, Python 3.12.3, PyArrow 26.0.1 and DuckDB and its TPC-H extension at 2.0.0. State limits were 256 MiB and 1,000,000 rows with 1 GiB for spill. The SF 0.1 line item Parquet file had SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`. The supplier result digest was `e804fa5a0736bab5e18eba8c6925233d3b70c02180676fd3081b324441cf8b18`.

From the candidate checkout set `A` and `B` to absolute paths of the respective Python executables. Each command below runs one invocation. Choose available physical cores on the host. Keep the order and affinity the same for the matched runs.

```bash
set -eu
out=$(mktemp -d)
run_window() {
  local name=$1 py=$2 cpu=$3 width=$4
  shift 4
  DOTNET_PROCESSOR_COUNT="$width" python3 scripts/ci/watch_resources.py \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 --report "$out/$name-guard.json" -- \
    scripts/iceberg/offline.sh env DOTNET_ROOT="$DOTNET_ROOT" \
    ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 taskset -c "$cpu" "$py" "$@" > "$out/$name.json"
}
run_window staged-a1 "$A" 4,22,8,19 4 -m tools.benchmarks.supplier_revenue --runs 21
run_window query-a1 "$A" 5,12,10,14 4 -I tools/benchmarks/tpch.py --scale-factor 0.1 \
  --queries 15 --runs 9 --phase-timings --duckdb-threads 4 \
  --execution-parallelism 4 --parquet-parallelism 4
```

For the staged cases run ABBA then BAAB for the first series. Reverse those blocks for the repeat, unchanged control and final series. Use A in both positions for the control. The final series and the nine-query follow-up used cores 27,22,11,25. For Q15 use ABBA for the first run, larger input, unchanged control and one worker. Use BAAB for the repeat. Set all parallelism controls and the process count to one on core 5 for the serial run. Run all queries in ABBA order with two samples per invocation, then 3,11,13,14,15,16,19,21,22 in BAAB order with four. For Q16 alone use cores 2,10,4,3 in BAAB order with eight runs, first A/A and then A/B. Repeat on 23,21,13,30 in ABBA order with ten runs for A/B, A/A and B/B. For the compilation diagnostic repeat Q16 on the second set with five runs in ABBA order and add `DOTNET_ReadyToRun=0` to the `env` command inside the namespace. Use [the comparison tool](compare-tpch.md) on matched reports.
