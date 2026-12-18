# Bounded join staging and replay

**Decision.** Keep direct Arrow staging for eligible oversized inner joins and count matches when the build has only an integer key. With one worker under the tighter limits, Q9 took 14.0% less time and Q21 took 20.6% less time at SF 0.1. Both wrote slightly more bytes to disk. Four workers were slower than one on both queries, even with the changes.

## Why these changes

In the [earlier study](integer-join-partitions.md), reading partition keys from Arrow reduced boxing after a join had started spilling. The next question was how much of the initial row buffer and the replay index could also stay in columns. The aim was to reduce time and worker allocations in both run orders without increasing the state limits, losing a duplicate or changing the spill decision on the measured queries.

- **A** is the [previous draft](repeated-sums-and-sort.md).
- **B** lets the [buffered join](../../src/QEngine/Operators/Joins/BufferedJoin.cs) inspect a large build with one date or decimal payload even when metadata reports more rows than the limit. The engine must still check null keys, batch sizes, row count and memory. Q9 previously copied the first 32,768 supply costs and their keys into managed rows. Its final orders join already staged directly from Arrow. Q21 serves as a control for B.
- **C** extends the staging proof to key-only builds and [counts duplicates during replay](../../docs/join-planning.md#compact-spill-replay). No build columns appear in the output, so every match produces another copy of the same probe row. A count per key preserves multiplicity. The planner still needs a uniqueness proof to use the separate membership set.

## End-to-end measurements

The tight setting was 64 MiB of tracked state and 32,768 rows with 1 GiB for spill. Times are medians in milliseconds. Warm and cold columns pool samples by build. Each pair compares warm medians in opposite execution orders. A/A runs the same wheel twice in each position. The sibling column reports maximum activity on a hardware thread sharing a selected core.

| Builds | Workers | SF | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Sibling |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A/A | 1 | 0.1 | 9 | 295.26 → 294.34 | -0.3% | -0.5% | -0.3% | 468.77 → 468.13 | 3.0% |
| A/A | 1 | 0.1 | 21 | 292.92 → 292.84 | -0.0% | +0.7% | -1.1% | 464.32 → 460.29 | 3.0% |
| A/A | 4 | 0.1 | 9 | 433.83 → 397.93 | -8.3% | -6.7% | -17.3% | 485.48 → 484.25 | 9.8% |
| A/A | 4 | 0.1 | 21 | 379.16 → 363.38 | -4.2% | -5.5% | -2.9% | 472.89 → 484.13 | 9.8% |
| A/B | 1 | 0.1 | 9 | 294.65 → 250.92 | -14.8% | -14.1% | -15.8% | 464.81 → 416.29 | 9.1% |
| A/B | 1 | 0.1 | 21 | 291.44 → 291.53 | +0.0% | -0.7% | +1.0% | 459.34 → 456.74 | 9.1% |
| A/B | 4 | 0.1 | 9 | 511.87 → 337.55 | -34.1% | -25.1% | -37.9% | 483.12 → 430.12 | 19.4% |
| A/B | 4 | 0.1 | 21 | 395.09 → 367.67 | -6.9% | -5.6% | -5.1% | 474.71 → 478.97 | 19.4% |
| A/C | 1 | 0.1 | 9 | 295.54 → 254.26 | -14.0% | -14.7% | -11.2% | 465.99 → 420.84 | 2.9% |
| A/C | 1 | 0.1 | 21 | 294.08 → 233.40 | -20.6% | -21.0% | -19.8% | 461.79 → 398.75 | 2.9% |
| A/C | 4 | 0.1 | 9 | 387.92 → 286.98 | -26.0% | -25.0% | -26.9% | 475.72 → 427.89 | 7.1% |
| A/C | 4 | 0.1 | 21 | 385.24 → 295.65 | -23.3% | -28.9% | -20.0% | 472.77 → 410.13 | 7.1% |
| A/C | 1 | 0.25 | 9 | 922.05 → 883.87 | -4.1% | -4.5% | -3.2% | 1,085.56 → 1,043.14 | 4.3% |
| A/C | 1 | 0.25 | 21 | 726.18 → 564.01 | -22.3% | -22.4% | -22.2% | 911.95 → 740.51 | 4.3% |

The one-worker A/C comparison provides the clearest signal. Its busiest sibling reached 2.9% utilization. Four-worker elapsed times varied more, including the unchanged control. The four-worker B comparison overlapped another build on separate cores. Use the direct A/C comparison for the final result. In the one-worker C invocations, DuckDB took 48.12 ms on Q9 and 51.80 ms on Q21. With four workers its corresponding times were 28.53 and 30.28 ms. Both engines read the same generated Parquet files and materialized Python results. The reference engine has different memory and execution policies.

### Work and resource use

The harness profiles a separate execution. Allocation and GC cover the managed worker. Peak working set also includes native buffers, runtime state and other memory outside the query account. The highest sampled RSS for the whole benchmark process tree, including the reference engine and generation, was 562.4 MiB with one worker and 565.2 MiB with four in the focused SF 0.1 A/C runs.

| Workers | Query | First pull ms | Python ms | CPU ms | Allocated MB | GC pause ms | Tracked peak MiB | Worker peak MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | Q9 | 294.88 → 253.62 | 0.34 → 0.35 | 295.68 → 252.32 | 61.13 → 50.09 | 25.85 → 17.02 | 10.64 → 3.55 | 146.58 → 138.58 |
| 1 | Q21 | 293.66 → 233.01 | 0.08 → 0.07 | 297.55 → 232.81 | 100.76 → 72.94 | 29.58 → 8.89 | 6.78 → 2.54 | 124.89 → 120.65 |
| 4 | Q9 | 387.17 → 286.11 | 0.38 → 0.41 | 761.01 → 427.47 | 61.14 → 50.25 | 36.78 → 24.66 | 10.64 → 3.57 | 197.55 → 205.59 |
| 4 | Q21 | 384.72 → 295.14 | 0.08 → 0.09 | 538.13 → 395.14 | 101.00 → 73.17 | 35.56 → 14.32 | 6.78 → 2.54 | 171.36 → 161.22 |

At SF 0.1, the one-worker profiles show where work changed.

- **Q9.** Exclusive join chain time fell from 211.24 to 170.10 ms. Direct integer partitioning increased from 261,552 to 294,320 rows. The fixed-width replay indexes still covered all 230,000 build rows. Spill volume went from 10,609,568 to 10,609,828 bytes across 32 runs.
- **Q21.** Exclusive join chain time fell from 138.72 to 76.16 ms. The two distinct counts together took 104.45 and 105.09 ms. Direct integer partitioning rose from 220,144 to 252,912 rows. The new dictionary represented 72,884 rows, while the two proven-unique builds still replayed 162,314 keys. Spill volume went from 10,565,720 to 10,571,992 bytes across 52 runs. The distinct counts now cost more than the joins on this input.

At SF 0.25 the build grew faster than the per-partition row allowance. Q9 still indexed 200,000 supply costs, but its 375,000 order rows spread across eight partitions required bounded block replay. Direct staging reduced warm time by only 4.1%. Worker allocation fell from 185.40 to 174.25 MB, tracked peak from 10.64 to 7.12 MiB and GC pauses from 124.25 to 116.85 ms. Worker peak rose from 154.75 to 160.38 MiB. Both builds wrote about 26.34 MB across 32 runs.

On the same larger input Q21 counted 182,261 build rows. Join chain time fell from 344.44 to 181.60 ms while the distinct counts took 256.32 and 253.83 ms. Worker allocation fell from 230.57 to 172.57 MB, tracked peak from 9.92 to 4.70 MiB, worker peak from 131.09 to 121.27 MiB and GC pauses from 81.59 to 27.70 ms. Both builds wrote about 26.63 MB across 56 runs.

The join profile includes partitioning, writing, reading and probing. It cannot attribute an exact duration to each phase. The next comparison separates the effect of counting from the staging change.

## Probe selectivity and skew

[The focused benchmark](join_key_counts.py) builds 65,536 rows on 16,384 keys, four copies each, and probes 8,192 rows. Either 512 or all 8,192 probes match. Runtime filters are disabled to keep the number of probe rows fixed. Multiplying every key by eight sends all rows to one partition without changing match counts. The ordinary replay limit then forces block replay. DuckDB checks the output count and sum of probe positions against an independent arithmetic expectation.

| Layout | Match rate | A → C warm ms | Change | Pairs | Allocated MB | Tracked peak MiB | C replay off → on ms | Change | Pairs |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Uniform | 6.25% | 63.66 → 10.04 | −84.2% | −84.3% / −84.2% | 19.54 → 3.16 | 6.50 → 1.51 | 54.73 → 10.23 | −81.3% | −81.3% / −81.6% |
| Uniform | 100% | 64.43 → 13.00 | −79.8% | −79.5% / −80.2% | 20.65 → 4.26 | 6.50 → 2.96 | 54.52 → 13.35 | −75.5% | −77.0% / −74.3% |
| One partition | 6.25% | 29.92 → 15.00 | −49.9% | −49.5% / −50.2% | 8.93 → 3.57 | 6.50 → 4.18 | 15.54 → 15.01 | −3.4% | −4.2% / −2.6% |
| One partition | 100% | 39.54 → 23.11 | −41.6% | −39.5% / −42.3% | 11.08 → 5.82 | 6.50 → 4.95 | 23.29 → 23.56 | +1.2% | +1.4% / +0.9% |

Uniform cases wrote 16 runs and counted all 65,536 build rows on C. Skewed cases wrote two runs, counted zero rows and still benefited from direct Arrow staging. The toggle left the skewed path unchanged. The ±3.4% spread there illustrates timing variation. Both layouts wrote about 0.37 MB. These small generated joins isolate a specific case and have a larger speedup than the full analytical queries.

## Regression checks

All 22 queries matched DuckDB under both settings at SF 0.1. The sum of the one-worker warm medians was 2,673.53 → 2,543.91 ms (-4.8%) with tight limits and 2,196.41 → 2,217.00 ms (+0.9%) with default limits (256 MiB and 1,000,000 rows). Only Q21 used counted replay in the tight suite. No query used it at the default limits. The initial comparisons used two runs per invocation. Local verification and other experiments ran on different cores of the same machine. Use these times as regression diagnostics.

| Query | Tight A → C ms | Change | Pairs | Default A → C ms | Change | Pairs |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 179.50 → 175.72 | -2.1% | -4.5% / +2.8% | 172.82 → 171.85 | -0.6% | -3.2% / -0.6% |
| 2 | 68.31 → 64.22 | -6.0% | -2.8% / -7.5% | 72.22 → 69.12 | -4.3% | -4.4% / -2.4% |
| 3 | 95.30 → 92.91 | -2.5% | +3.2% / -4.7% | 93.37 → 93.86 | +0.5% | -4.5% / +3.4% |
| 4 | 100.26 → 101.11 | +0.8% | +4.6% / -0.7% | 44.52 → 44.20 | -0.7% | +3.3% / -3.8% |
| 5 | 105.07 → 107.53 | +2.3% | +1.8% / +3.0% | 106.00 → 108.04 | +1.9% | -0.3% / +3.8% |
| 6 | 35.00 → 35.63 | +1.8% | +0.2% / +1.5% | 35.17 → 35.30 | +0.4% | +2.2% / -1.7% |
| 7 | 88.91 → 91.29 | +2.7% | +0.5% / +3.2% | 90.15 → 90.58 | +0.5% | +3.2% / -4.3% |
| 8 | 92.52 → 95.89 | +3.6% | -0.0% / +5.6% | 94.25 → 88.36 | -6.2% | -7.2% / -4.4% |
| 9 | 299.42 → 252.11 | -15.8% | -16.9% / -15.2% | 210.02 → 213.35 | +1.6% | +1.6% / +1.4% |
| 10 | 221.31 → 217.07 | -1.9% | -6.7% / -0.8% | 203.07 → 198.84 | -2.1% | -5.9% / +1.3% |
| 11 | 42.38 → 41.91 | -1.1% | +0.5% / -9.0% | 39.61 → 40.34 | +1.9% | +0.8% / +2.5% |
| 12 | 62.25 → 61.44 | -1.3% | -2.3% / -1.0% | 60.65 → 61.98 | +2.2% | -3.4% / +4.3% |
| 13 | 199.25 → 204.37 | +2.6% | +1.8% / +5.8% | 80.41 → 84.20 | +4.7% | -2.5% / +9.5% |
| 14 | 81.77 → 80.78 | -1.2% | -0.4% / -1.8% | 80.54 → 83.04 | +3.1% | +0.3% / +5.3% |
| 15 | 44.53 → 46.84 | +5.2% | +5.2% / +6.3% | 45.22 → 45.86 | +1.4% | -0.2% / +4.8% |
| 16 | 62.77 → 61.77 | -1.6% | -1.8% / -2.4% | 62.07 → 62.38 | +0.5% | -2.0% / +2.9% |
| 17 | 158.42 → 160.09 | +1.1% | -0.1% / +2.6% | 157.69 → 163.90 | +3.9% | -0.5% / +4.3% |
| 18 | 170.21 → 166.85 | -2.0% | -2.8% / -1.0% | 154.59 → 157.60 | +2.0% | +6.5% / -1.7% |
| 19 | 83.63 → 83.73 | +0.1% | -2.8% / +0.4% | 82.94 → 85.59 | +3.2% | +4.6% / +0.9% |
| 20 | 124.88 → 123.54 | -1.1% | -5.3% / +2.2% | 102.29 → 104.42 | +2.1% | +0.9% / +1.6% |
| 21 | 315.84 → 234.36 | -25.8% | -24.7% / -31.1% | 165.31 → 170.69 | +3.3% | +5.5% / +0.8% |
| 22 | 42.00 → 44.74 | +6.5% | +6.5% / +2.7% | 43.50 → 43.49 | -0.0% | +3.3% / -4.3% |

The largest increases were Q22 at tight limits (+6.5%) and Q13 at the defaults (+4.7%). We repeated queries slower in both orders and selected other increases on a separate core after the local test suites ended.

| Query | Tight repeat ms | Change | Pairs | Default repeat ms | Change | Pairs |
| --- | --- | --- | --- | --- | --- | --- |
| 5 | 106.43 → 104.72 | -1.6% | -0.2% / -4.0% | — | — | — |
| 6 | 34.98 → 35.08 | +0.3% | +0.4% / -0.1% | — | — | — |
| 7 | 85.99 → 87.64 | +1.9% | +0.7% / +1.6% | — | — | — |
| 8 | 97.01 → 89.73 | -7.5% | -12.9% / -1.3% | — | — | — |
| 9 | — | — | — | 208.15 → 212.30 | +2.0% | +3.2% / +1.0% |
| 11 | — | — | — | 40.08 → 39.80 | -0.7% | -0.5% / -1.2% |
| 13 | 197.84 → 201.08 | +1.6% | +1.8% / +1.1% | 81.85 → 83.03 | +1.4% | +3.6% / -0.3% |
| 14 | — | — | — | 80.31 → 80.21 | -0.1% | -0.2% / +0.1% |
| 15 | 45.06 → 44.68 | -0.8% | +0.4% / -1.9% | — | — | — |
| 17 | — | — | — | 159.21 → 160.01 | +0.5% | +1.1% / -0.7% |
| 19 | — | — | — | 82.78 → 83.41 | +0.8% | +5.2% / +0.3% |
| 20 | — | — | — | 101.98 → 104.78 | +2.7% | +4.4% / +0.3% |
| 21 | — | — | — | 163.53 → 171.10 | +4.6% | +2.3% / +3.7% |
| 22 | 41.85 → 42.14 | +0.7% | +1.5% / +3.2% | — | — | — |

On the tight repeat, Q15 reversed direction and Q22's increase narrowed to 0.7%. Q7 and Q13 remained slower in both orders by 1.9% and 1.6% overall. At default limits Q9, Q19, Q20 and Q21 stayed slower in both orders. Q21 had the largest increase in the repeat at 4.6%. Neither Q9 nor Q21 spilled at the defaults. In the default repeat Q21's two distinct counts took 75.66 → 89.71 ms and its join chain took 40.41 → 42.08 ms. These are separate profiles with two observations per build.

We then isolated Q9 and Q21 at the default limits on the repeat core. The A/A control changed by −0.1% for Q9 and −0.3% for Q21. In A/C, Q9 rose from 208.21 to 211.87 ms (+1.8%, with orders −0.9% and +4.1%). Q21 rose from 163.50 to 168.14 ms (+2.8%, with orders +3.5% and +2.6%). Q21's warm regression repeated across all three default comparisons. Its tracked peak stayed at 30.40 MiB and worker allocation stayed near 99.8 MB. In the isolated profiles its join chain took less time (41.26 → 37.96 ms), while distinct counts took more (75.54 → 78.38 ms). Neither query entered spill replay. These profiles leave the cause open. Prioritize the default Q21 distinct-count path before making a general performance claim.

## Verification and reproduction

The Release suites passed 3,019 .NET tests and 2,212 installed Python tests. Ruff, formatting, mypy, the revenue example and the ordered merge recovery drill passed. Independent builds reproduced the candidate wheel and CycloneDX inventory byte for byte. The [native tests](../../tests/QEngine.Tests/BufferedInnerJoinTests.cs) exercise cancellation, early disposal, quota refusal and ownership of the gathered output. The installed Python tests cover [null keys, small pages and exact metadata](../../tests/joins/test_buffered_inner_join.py) and [duplicate order, missing keys and skew](../../tests/joins/test_join_replay.py). All data came from generated inputs in loopback-only network namespaces.

Use the [installed-wheel procedure](filtered-parquet-reads.md#reproduce) on Linux x86-64. All three builds report QEngine 0.88.0. The host was a shared Threadripper 3970X with .NET 11, Python 3.12, PyArrow 26.0.1, DuckDB and duckdb-extension-tpch 2.0.0. Timings are elapsed time through result conversion. The benchmark checks all answers against DuckDB and profiles outside the timed loop. Each invocation regenerates the inputs. For each matched pair check hashes, query text, configuration and results with [the report comparison tool](compare-tpch.md).

| Build | Source revision | Linux wheel SHA-256 |
| --- | --- | --- |
| A | `b0b29bfb697562555717b09eadaf26962ca01a76` | `9d29f437c203a0f567ecc62a79ee68b61a38e4713905ac7311637b9f9e9a69f5` |
| B | `764e483a5f57c10a81c19eabaad842cbd44d9187` | `20942c9b5e49ae1768d3422b48383b7ed02946e9e5dc71c4375eba0b94264533` |
| C | `76b1e8b42cb0973400de4961877e5c7b51cc068a` | `6266ee60edc76d1e78f3237304370900daec5921d82b83113effb9d698a11f07` |

Use absolute paths to the installed Python executables for `A`, `B` and `C`. Run the scripts from C. The example shows one invocation of the tight comparison and one of the isolated benchmark. Use a new label per invocation. Adjust the physical cores for your host and keep them fixed within each comparison.

```bash
set -eu
out=$(mktemp -d)
run_join_check() {
  local label=$1 py=$2 cores=$3 width=$4
  shift 4
  DOTNET_PROCESSOR_COUNT="$width" python3 scripts/ci/watch_resources.py \
    --disk-path . --disk-path /tmp --min-free-ram-bytes 17179869184 \
    --min-free-disk-bytes 21474836480 --report "$out/$label-guard.json" -- \
    scripts/iceberg/offline.sh env DOTNET_ROOT="$DOTNET_ROOT" \
    ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 taskset -c "$cores" "$py" -I "$@" \
    > "$out/$label.log"
}
run_join_check c1 "$C" 26 1 tools/benchmarks/tpch.py --scale-factor 0.1 \
  --queries 9,21 --runs 5 --phase-timings --duckdb-threads 1 \
  --execution-parallelism 1 --parquet-parallelism 1 \
  --max-memory-bytes 67108864 --max-state-rows 32768 --output "$out/c1.json"
run_join_check keys-a1 "$A" 8 1 tools/benchmarks/join_key_counts.py --runs 7
```

- For one worker use core 26. For four use 26,18,21,10, set the worker count to four and set all three thread or parallelism flags to four. For each execution order the outer pair uses the first listed wheel and the inner pair uses the other. A/A used three runs per invocation. A/B used five in ABBA order on one worker and BAAB on four. A/C used five in CAAC order on one and ACCA on four. The SF 0.25 comparison used three runs on one worker in ACCA order.
- For the 22-query suites omit `--queries`. Use two runs per invocation with one worker in ACCA order for tight limits, then CAAC without the two limit flags. On core 8 repeat the tighter comparison in CAAC order with `--queries 5,6,7,8,13,15,22 --runs 5`. Repeat at default limits in ACCA order with `--queries 9,11,13,14,17,19,20,21 --runs 4`.
- For the isolated benchmark, use one worker on core 8 with seven measured Arrow collections after one separately reported first action. Run ACCA first. Then use C throughout, disabling compact replay with `--no-compact-replay` only for the middle two invocations. Compare the input hashes, match counts and probe sums across all reports.
- For the final default-limit check use core 8 with `--queries 9,21 --runs 5`. Run CAAC with A substituted for C, then CAAC with the actual candidate. The busiest sibling reached 2.9% and 1.2% respectively.
