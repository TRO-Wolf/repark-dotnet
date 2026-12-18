# Q1 filtered decimal groups

**Decision for the 0.89 work** — retain the optimized C# path for eligible in-memory aggregates. On generated SF 0.1 data the warm Q1 median fell from 198.5 to 158.7 ms. The candidate saved 37.7–40.6 ms in each of four pairs across both run orders. The range of 0.88 run medians was 7.6 ms. All 22 results matched the DuckDB reference in all eight runs. The suite totals moved much less. Across 22 queries the sum of warm medians fell 0.6% (1,753.1 to 1,742.9 ms) and the cold sum rose 1.0% (5,254.0 to 5,305.7 ms).

## What changed

The 0.88 profile showed 591,856 of 600,572 lineitem rows passing Q1. Filtering allocated about 44 MB on the driving thread and decimal argument projection another 19 MB. The goal was to beat baseline variation in both orders while preserving exact results and the state budget.

The [reducer](../../src/QEngine/Operators/Aggregates/FilteredStringGroups.cs) keeps source positions on dense noncontiguous selections and reads the original Arrow buffers. The first prototype saved allocations but its 207.8 ms warm median failed the speed criterion. The retained version also [binds string buffers once per batch](../../src/QEngine/Operators/Aggregates/CompactStringGroupCache.cs) and lets SUM and AVG of one column share state. Computed decimal arguments still use temporary arrays. See the [dispatch and fallback rules](../../docs/architecture.md#filtered-scans).

| Q1 measure | 0.88 | Candidate |
| --- | ---: | ---: |
| Warm range across 12 samples, ms | 194.1–206.3 | 156.6–172.5 |
| Warm sample standard deviation, ms | 3.6 | 4.5 |
| Median warm first pull, ms | 198.16 | 158.28 |
| Median warm through Arrow, ms | 198.39 | 158.52 |
| Median warm conversion to Python rows, ms | 0.129 | 0.134 |
| Median cold first pull, ms | 358.33 | 300.94 |
| Cold range across 12 samples, ms | 344.3–368.4 | 288.1–318.3 |
| Root inclusive driving-thread allocations, MB | 63.64–63.65 | 20.05 |
| Peak tracked state, bytes | 7,936 | 37,336 |
| Whole-worker managed allocation per input row | unavailable | 33.42 bytes |
| Peak sampled process-tree RSS across full runs, MiB | 562.9 | 563.5 |

The candidate's four Q1 profiles each measured 20,072,328 managed bytes across the worker and 11 collections in each generation. GC pauses ranged from 5.45 to 9.34 ms. The difference between observed large-object heap snapshots was zero. A separate three-pair Q1 control with fusion disabled measured 63,675,040 worker bytes (106.02 per row), 11/11/10 collections, 5.20 ms paused and 173.2 ms warm. This control uses the same candidate wheel. The old release lacks [whole-worker counters](../../docs/operations.md#find-expensive-aggregate-stages). Lower allocation did not establish lower pauses or lower peak RSS. Every profiled query released tracked state and spill. DuckDB's warm Q1 median was 31.3 ms during the candidate runs.

## All 22 queries

Values are medians in milliseconds of 12 cold and 12 warm samples per wheel. Deltas use unrounded times. A positive delta means the candidate took longer. Suite sums do not represent one timed session.

| Query | Warm A | Warm B | Change | Cold A | Cold B | Change |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 198.5 | 158.7 | -20.1% | 359.3 | 301.5 | -16.1% |
| 2 | 27.1 | 27.3 | +0.6% | 183.0 | 189.0 | +3.3% |
| 3 | 61.7 | 62.3 | +0.9% | 229.6 | 237.2 | +3.3% |
| 4 | 29.1 | 29.1 | -0.1% | 179.0 | 182.9 | +2.2% |
| 5 | 64.8 | 64.8 | 0.0% | 231.3 | 236.2 | +2.1% |
| 6 | 34.8 | 35.2 | +1.1% | 178.1 | 182.3 | +2.4% |
| 7 | 59.2 | 60.1 | +1.6% | 230.4 | 236.2 | +2.5% |
| 8 | 73.7 | 75.8 | +2.9% | 245.8 | 252.6 | +2.8% |
| 9 | 146.9 | 148.5 | +1.1% | 293.6 | 302.8 | +3.1% |
| 10 | 114.3 | 117.7 | +2.9% | 279.3 | 284.7 | +1.9% |
| 11 | 31.9 | 32.3 | +1.4% | 194.3 | 200.9 | +3.4% |
| 12 | 71.0 | 72.9 | +2.6% | 228.1 | 233.3 | +2.3% |
| 13 | 103.2 | 107.7 | +4.3% | 242.1 | 248.6 | +2.7% |
| 14 | 46.6 | 47.1 | +1.0% | 199.6 | 203.1 | +1.7% |
| 15 | 39.5 | 40.2 | +1.6% | 204.6 | 210.4 | +2.8% |
| 16 | 44.7 | 45.6 | +1.9% | 200.2 | 206.3 | +3.0% |
| 17 | 99.1 | 100.3 | +1.2% | 253.8 | 259.2 | +2.1% |
| 18 | 80.9 | 81.2 | +0.4% | 248.2 | 260.8 | +5.1% |
| 19 | 82.1 | 82.4 | +0.3% | 242.1 | 245.0 | +1.2% |
| 20 | 138.8 | 148.6 | +7.0% | 316.0 | 316.0 | 0.0% |
| 21 | 166.2 | 165.1 | -0.6% | 326.0 | 325.6 | -0.1% |
| 22 | 38.9 | 40.4 | +3.8% | 189.9 | 191.1 | +0.6% |

## Regression checks

Only Q1 used the new dense selection in the 22-query runs. Q3, Q8, Q10, Q12 and Q22 slowed in all four warm pairs. Q20 had the largest pooled warm increase. A separate A–B–B–A block using `--queries 3,8,10,12,20,22 --runs 5` gave these warm medians across ten samples per wheel.

| Query | A, ms | B, ms |
| ---: | ---: | ---: |
| 3 | 60.8 | 61.8 |
| 8 | 74.0 | 74.0 |
| 10 | 113.7 | 113.1 |
| 12 | 72.0 | 72.3 |
| 20 | 145.4 | 136.3 |
| 22 | 40.3 | 39.6 |

Q20 changed direction. Its largest profiled stage was still the scan pipeline emitting 54,539 rows. Q3 stayed slightly slower in both follow-up pairs. It has no fused aggregate or string cache hits, touches 3,321 decimal projection rows and allocates 24 more driving-thread bytes in the candidate profiles. The two main scan times overlapped. The cause of the remaining latency difference is unresolved. Q12 had mixed pair directions on the repeat. Track Q3 and the higher cold total in the next startup and scan measurements. These measurements do not establish a general speedup at larger scales, with spill or under concurrency.

## Reproduce the comparison

Use Linux x86-64, the pinned .NET 11 SDK, C# 15, CPython 3.12.3, PyArrow 26.0.1, DuckDB and its packaged TPC-H extension 2.0.0. Build in separate directories with [the wheel builder](../../scripts/build_wheel.py). Both wheels report 0.88.0 because the candidate is a development build. Use a separate clean environment for each, verify its digest and do not set `QENGINE_CLI`.

| Wheel | Git revision | SHA-256 |
| --- | --- | --- |
| A, 0.88 | `26815752565ee7bbc7517e89d2c8c379104cf591` | `df1a10b6fccb90b30cdb30f07220721ef2e5c5bfb79eb9e6c9bac5f2ad72ede3` |
| B, candidate | `c1ddde69476d98469b7625cd3421f9550e810471` | `be22e4f1d8d213841a9a8f79e79e4eaee95b05b8e85b56a986bdbf7955d56a25` |

The host was an AMD Ryzen Threadripper 3970X. Each run used one logical CPU, one worker thread per engine, no spill, a 256 MiB tracked QEngine state budget, one million state rows and DuckDB's 512 MB limit. The [harness](tpch.py) generated Snappy Parquet files at SF 0.1 with 32,768 rows per group. The 19-group lineitem file had SHA-256 `2b2ca1bc7f9992a2aeb732e8c8e62f2f7af62c0ed459bba3fd94ff9551664447`. File hashes and query controls matched. Timings include result conversion. Operator profiles use separate executions. The OS cache was left warm between runs.

Set `A` and `B` to absolute paths to the installed Python interpreters and `CPU` to an available logical CPU. Run from the repository root. Use the [comparison guide](compare-tpch.md) to inspect individual reports.

```bash
set -eu
out=$(mktemp -d)
echo "$out"
export DOTNET_PROCESSOR_COUNT=1
for run in a1 b1 b2 a2 b3 a3 a4 b4; do
  py=$A
  if [[ $run == b* ]]; then py=$B; fi
  python3 scripts/ci/watch_resources.py --report "$out/resources-$run.json" \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 -- scripts/iceberg/offline.sh \
    env OMP_NUM_THREADS=1 ARROW_IO_THREADS=1 taskset -c "$CPU" "$py" -I \
    tools/benchmarks/tpch.py --scale-factor 0.1 --runs 3 --parquet-parallelism 1 \
    --execution-parallelism 1 --duckdb-threads 1 --no-spill --phase-timings \
    --output "$out/$run.json" >"$out/$run.log"
done
for i in 1 2 3 4; do
  python3 tools/benchmarks/compare_tpch.py "$out/a$i.json" "$out/b$i.json" \
    --output "$out/pair-$i.json" >/dev/null
done
```

For a separate control on B, add `--queries 1 --no-fuse-filtered-aggregate` to the same benchmark command and use new output paths. This retains the new string key reader. The [focused tests](../../tests/QEngine.Tests/CompactStringGroupingTests.cs) compare schemas and values with fusion disabled on null-bearing, sparse, dense, fully selected and empty batches. They check rejected and selected overflow, tight memory and group-limit cleanup.
