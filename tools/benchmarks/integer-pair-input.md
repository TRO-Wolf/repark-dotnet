# Reading integer pairs from Arrow

**Q21 took 134.54 ms instead of 171.24 ms with one worker at default limits.** The 21.4% reduction held in both orders on an installed Release wheel at SF 0.1. Managed allocation fell by 12.57 MB. A separate comparison against the build before the [join changes](bounded-join-replay.md) measured a 21.3% reduction. All inputs were generated locally. These are elapsed times for this workload on a shared host.

## Where the time went

Q21 counts distinct suppliers for each order, once across all 600,572 line items and again for the 379,809 late items. Both builds processed 980,381 pairs in four disjoint ranges and counted 978,720 unique tuples. Both returned 47 result rows. The target was to recover the previous 2.8% warm slowdown in both orders, improve the two distinct counts and preserve the bounded spill path.

The [sorter](../../src/QEngine/Operators/Distinct/IntegerPairSort.cs) used to fetch two Arrow columns, choose their widths and read nullable values for every row. The [new loop](../../src/QEngine/Operators/Distinct/IntegerPairInput.cs) chooses widths once per contiguous window and reads typed spans. The window ends when the current batch or the charged buffer runs out. The last group can survive a spill. Its last key is compared with the first new key, including when the next window starts in the middle of an Arrow slice. The engine keeps every pair until the ordering check finishes or a sorted run owns it.

Two adjacent validity flags allow the managed pair to occupy 24 bytes on this runtime, down from 32. No signed value acts as a null marker. Generation buffers, retained arrays, parallel scratch and merge arrays use the runtime element size. [Arrow frame accounting](../../docs/architecture.md#ordering-two-integer-columns) remains independent. A 4 MiB scratch test that previously had to sort serially can now use two workers. With 3 MiB available it still [falls back safely](../../tests/QEngine.Tests/ParallelIntegerPairSortTests.cs).

## Paired measurements

P precedes the join work, A is the previous draft, B changes input dispatch alone and C includes compact pairs and the independent merge output check. A/A runs the same installed wheel under both labels. Each comparison used four invocations. Pair 1 compares the first two invocations and pair 2 the last two, always reporting the second build relative to the first. The warm and cold columns pool samples per build before taking medians. Negative changes mean shorter elapsed times.

Default limits were 256 MiB of tracked memory and 1,000,000 state rows. Tight limits were 64 MiB and 32,768 rows. Both allowed 1 GiB of spill. The default SF 0.1 runs wrote no spills. Each timed sample includes result conversion to Python. Cold starts a new worker. Warm repeats on that worker. Profiling, input generation and answer checks were separate. Sibling load is the maximum average busy percentage of a sibling hardware thread in any invocation.

| Builds | Limits | SF | Workers | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Sibling load |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A/A | Default | 0.1 | 1 | Q21 | 168.88 → 168.73 | -0.1% | +0.9% | -1.0% | 346.95 → 343.36 | 4.5% |
| P/A | Default | 0.1 | 1 | Q21 | 165.82 → 169.46 | +2.2% | +1.9% | +2.5% | 345.52 → 343.36 | 5.6% |
| A/B | Default | 0.1 | 1 | Q21 | 168.72 → 129.77 | -23.1% | -23.4% | -22.8% | 343.49 → 308.98 | 3.8% |
| A/C | Default | 0.1 | 1 | Q21 | 171.24 → 134.54 | -21.4% | -21.6% | -21.8% | 357.33 → 317.41 | 7.6% |
| P/C | Default | 0.1 | 1 | Q21 | 176.56 → 138.91 | -21.3% | -24.1% | -20.6% | 369.94 → 331.00 | 4.8% |
| A/C | Default | 0.1 | 4 | Q9 | 292.88 → 270.87 | -7.5% | -12.3% | +18.4% | 390.01 → 393.32 | 8.9% |
| A/C | Default | 0.1 | 4 | Q21 | 199.82 → 155.60 | -22.1% | -19.9% | -22.8% | 372.19 → 335.40 | 8.9% |
| A/C | Tight | 0.1 | 1 | Q9 | 273.19 → 278.65 | +2.0% | +0.2% | +3.8% | 452.61 → 468.70 | 8.6% |
| A/C | Tight | 0.1 | 1 | Q21 | 249.42 → 212.32 | -14.9% | -14.2% | -17.0% | 434.23 → 392.28 | 8.6% |
| A/C | Tight | 0.1 | 4 | Q9 | 306.89 → 355.89 | +16.0% | +6.6% | +20.5% | 464.95 → 459.04 | 18.0% |
| A/C | Tight | 0.1 | 4 | Q21 | 292.36 → 248.09 | -15.1% | -15.6% | -11.0% | 434.72 → 422.98 | 18.0% |
| A/C | Default | 0.25 | 1 | Q21 | 637.72 → 511.95 | -19.7% | -20.7% | -17.7% | 814.77 → 717.02 | 9.4% |

The P/A repeat reproduced a 2.2% loss against a 0.1% change in the A/A control. The difference does not identify the cause of the old slowdown. B recovered more than that difference without a reduction in allocations. C preserved the time gain and reduced allocation. Four workers still took longer than one on Q21 under both budgets.

## Operator costs and memory

Profile medians use two observations per build, separate from the timed executions. First pull and Python conversion come from warm timing samples. The worker allocation and GC readings cover the managed process. Peak working set includes native memory and runtime state. Tracked memory covers the query account. A GC pause can increase even when managed allocation falls.

| Q21 comparison | First pull ms | Python ms | Worker CPU ms | Allocated MB | GC pause ms | Tracked peak MiB | Worker peak MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A/B default, 1 worker | 168.24 → 129.32 | 0.07 → 0.07 | 170.75 → 143.76 | 99.81 → 99.78 | 8.55 → 9.52 | 30.40 → 30.40 | 157.66 → 190.72 |
| A/C default, 1 worker | 170.73 → 134.04 | 0.07 → 0.07 | 179.06 → 130.80 | 99.79 → 87.22 | 8.23 → 9.27 | 30.40 → 29.24 | 159.50 → 150.20 |
| A/C default, 4 workers | 199.40 → 155.11 | 0.09 → 0.09 | 294.99 → 209.01 | 99.95 → 87.40 | 11.43 → 12.54 | 30.40 → 29.24 | 211.94 → 209.36 |
| A/C tight, 1 worker | 249.01 → 211.87 | 0.07 → 0.07 | 245.98 → 230.80 | 72.94 → 70.91 | 14.77 → 17.14 | 2.54 → 2.54 | 119.17 → 120.07 |
| A/C tight, 4 workers | 291.74 → 247.62 | 0.09 → 0.08 | 369.48 → 319.27 | 73.16 → 71.12 | 16.71 → 16.40 | 2.54 → 2.54 | 155.29 → 163.90 |
| A/C default, 1 worker, SF 0.25 | 637.24 → 511.42 | 0.09 → 0.09 | 659.96 → 525.70 | 265.93 → 241.17 | 101.08 → 82.85 | 83.96 → 83.96 | 254.64 → 224.26 |

At SF 0.25 the one-worker query read 1,499,579 line items. Sorting covered 2,448,042 pairs and produced 2,446,366 unique tuples. Neither wheel spilled. Exclusive time fell from 210.48 to 113.04 ms in the two distinct counts. The join chain still cost 308.64 ms on C. Peak sampled RSS across the whole benchmark process tree, including data generation and DuckDB, reached 640 MiB in that comparison.

At default limits the two distinct counts together went from 92.53 to 43.58 ms of exclusive time with one worker. The join chain took 44.55 and 46.86 ms. With four workers the distinct counts fell from 146.05 to 56.85 ms. Profiles cannot isolate how much time went to validity checks, order comparisons or array growth. The B comparison measures changing the input loop as a whole.

With tight limits the two counts went from 107.97 to 83.65 ms on one worker and from 138.42 to 89.61 ms on four. All four configurations replayed 980,381 sorted pairs and counted 72,884 join build rows. Each wrote 10,571,992 bytes in 52 runs. The worker peak rose by 8.61 MiB with four workers even though the tracked peak was unchanged.

For context, DuckDB took 52.53 ms on one worker and 31.76 ms on four in C's default SF 0.1 invocations. Both engines materialized Python results using the same Parquet inputs. Their memory policies differ. Q21 still has a substantial gap to close.

## Ordering and ranking controls

[The operator benchmark](operator_profiles.py) checks the full sorted output or row numbers for 131,072 generated rows, with 4,096 possible keys. It includes a forced spill at 8,192 state rows. These timings end at Arrow collection. The first action is excluded. Each cell uses ten warm samples per build. Both spill comparisons used less tracked memory and showed a small increase in worker peak.

| Keys | Operation | Warm ms | Change | Pair 1 | Pair 2 | Allocated MB | Tracked peak MiB | Worker peak MiB |
| --- | --- | ---: | ---: | ---: | ---: | --- | --- | --- |
| uniform | sort | 44.70 → 39.65 | -11.3% | -7.7% | -13.3% | 9.55 → 7.46 | 6.00 → 4.50 | 82.07 → 79.32 |
| uniform | window | 52.86 → 49.25 | -6.8% | -7.5% | -4.7% | 10.12 → 8.03 | 6.00 → 4.50 | 82.54 → 79.73 |
| uniform | spill | 77.28 → 69.55 | -10.0% | -9.6% | -9.9% | 12.15 → 9.98 | 2.51 → 2.45 | 69.80 → 70.60 |
| skewed | sort | 42.66 → 39.56 | -7.3% | -9.6% | -5.4% | 9.55 → 7.46 | 6.00 → 4.50 | 84.25 → 79.32 |
| skewed | window | 51.07 → 49.83 | -2.4% | -2.7% | -3.5% | 10.12 → 8.03 | 6.00 → 4.50 | 82.84 → 79.52 |
| skewed | spill | 72.94 → 67.29 | -7.7% | -6.4% | -8.5% | 12.15 → 9.98 | 2.51 → 2.45 | 69.50 → 70.51 |

## Rechecking Q9

Q9 used no integer pair sort in these profiles. With tight limits the initial comparison was slower by 2.0% on one worker and 16.0% on four. The rerun used a fresh core selection for each width. Each unchanged A/A control immediately preceded its A/C comparison.

| Builds | Workers | Q9 warm ms | Change | Pair 1 | Pair 2 | Cold ms | Sibling load |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A/A | 1 | 258.62 → 257.71 | -0.4% | -0.2% | +0.0% | 432.42 → 435.51 | 7.4% |
| A/C | 1 | 255.43 → 257.61 | +0.9% | +2.2% | +2.2% | 419.74 → 432.94 | 5.0% |
| A/A | 4 | 333.40 → 327.64 | -1.7% | +21.7% | +11.9% | 434.85 → 450.05 | 11.0% |
| A/C | 4 | 280.04 → 296.03 | +5.7% | +11.7% | -1.8% | 429.28 → 427.23 | 6.4% |

The second one-worker comparison still showed a small slowdown in both orders (+0.9% pooled). A/C worker CPU rose from 254.47 to 257.50 ms with allocation unchanged at 50.18 MB. The four-worker repeat rose 5.7% with opposite signs by order. The unchanged four-worker control had large swings. Pooled medians can even move in the opposite direction from both individual comparisons because the pooled median is computed from all samples. Keep Q9 on the regression list. The higher-priority work there is to understand the cost of oversized build partitions and four-worker scheduling.

## All 22 queries

All 22 generated queries matched DuckDB in every invocation at SF 0.1. The [report comparator](compare-tpch.md) also checked inputs, settings and answers between invocations. Each suite column shows pooled warm milliseconds for A → C, with **↑** when both individual comparisons were slower. Each build contributes four warm observations per query per suite.

The first default comparison overlapped local verification on separate cores. The repeat used a different core and reversed the order after the other local jobs finished. The host was still shared. Treat the changes in unaffected queries as regression checks and keep timing thresholds out of hosted CI.

| Query | Default | Default repeat | Tight | Spill disabled |
| --- | --- | --- | --- | --- |
| Q1 | 180.39 → 183.36 (+1.6%) | 170.80 → 174.18 (+2.0%) | 176.19 → 184.94 (+5.0%) **↑** | 106.31 → 107.13 (+0.8%) |
| Q2 | 70.57 → 77.42 (+9.7%) **↑** | 69.10 → 70.87 (+2.6%) **↑** | 66.79 → 69.86 (+4.6%) **↑** | 27.99 → 26.14 (-6.6%) |
| Q3 | 98.93 → 104.39 (+5.5%) **↑** | 90.82 → 89.70 (-1.2%) | 94.16 → 99.75 (+5.9%) **↑** | 65.47 → 65.99 (+0.8%) |
| Q4 | 46.75 → 48.51 (+3.8%) **↑** | 44.39 → 44.15 (-0.5%) | 99.53 → 100.29 (+0.8%) | 30.61 → 30.59 (-0.1%) |
| Q5 | 108.17 → 119.02 (+10.0%) **↑** | 106.32 → 104.44 (-1.8%) | 107.83 → 114.87 (+6.5%) **↑** | 70.30 → 68.98 (-1.9%) |
| Q6 | 36.69 → 38.98 (+6.2%) **↑** | 34.94 → 35.14 (+0.6%) | 36.90 → 36.84 (-0.2%) | 37.10 → 37.36 (+0.7%) **↑** |
| Q7 | 93.95 → 94.01 (+0.1%) | 88.18 → 87.84 (-0.4%) | 89.65 → 99.70 (+11.2%) **↑** | 65.15 → 65.49 (+0.5%) |
| Q8 | 98.13 → 100.79 (+2.7%) **↑** | 90.79 → 90.89 (+0.1%) | 96.76 → 96.73 (-0.0%) | 77.56 → 80.31 (+3.5%) **↑** |
| Q9 | 215.58 → 240.62 (+11.6%) **↑** | 211.52 → 207.70 (-1.8%) | 259.78 → 262.98 (+1.2%) | 149.43 → 154.71 (+3.5%) **↑** |
| Q10 | 207.17 → 218.54 (+5.5%) **↑** | 190.29 → 199.07 (+4.6%) **↑** | 224.10 → 217.30 (-3.0%) | 128.32 → 126.33 (-1.6%) |
| Q11 | 41.98 → 42.59 (+1.4%) | 39.94 → 40.39 (+1.1%) | 41.63 → 42.68 (+2.5%) **↑** | 34.23 → 33.95 (-0.8%) |
| Q12 | 63.44 → 65.80 (+3.7%) | 60.94 → 60.14 (-1.3%) | 62.82 → 61.47 (-2.2%) | 71.89 → 73.11 (+1.7%) |
| Q13 | 87.33 → 97.10 (+11.2%) **↑** | 81.01 → 81.75 (+0.9%) **↑** | 204.70 → 207.44 (+1.3%) | 95.00 → 96.49 (+1.6%) |
| Q14 | 84.22 → 88.49 (+5.1%) **↑** | 79.95 → 80.64 (+0.9%) | 81.79 → 83.14 (+1.6%) | 50.86 → 50.59 (-0.5%) |
| Q15 | 47.89 → 48.63 (+1.5%) | 44.63 → 44.45 (-0.4%) | 45.83 → 44.24 (-3.5%) | 41.31 → 43.39 (+5.0%) |
| Q16 | 62.99 → 66.84 (+6.1%) **↑** | 60.87 → 62.46 (+2.6%) **↑** | 61.67 → 62.14 (+0.8%) | 35.44 → 34.84 (-1.7%) |
| Q17 | 167.01 → 189.08 (+13.2%) **↑** | 162.39 → 165.68 (+2.0%) **↑** | 167.80 → 164.21 (-2.1%) **↑** | 102.92 → 104.06 (+1.1%) **↑** |
| Q18 | 152.85 → 165.67 (+8.4%) **↑** | 151.90 → 153.39 (+1.0%) **↑** | 179.78 → 168.20 (-6.4%) | 72.98 → 73.88 (+1.2%) |
| Q19 | 86.97 → 89.36 (+2.7%) **↑** | 82.90 → 84.45 (+1.9%) **↑** | 84.77 → 87.11 (+2.8%) | 85.54 → 87.96 (+2.8%) **↑** |
| Q20 | 110.37 → 107.68 (-2.4%) | 103.59 → 101.62 (-1.9%) | 134.20 → 121.25 (-9.7%) | 81.15 → 78.92 (-2.8%) |
| Q21 | 178.05 → 136.60 (-23.3%) | 168.32 → 133.25 (-20.8%) | 244.03 → 197.18 (-19.2%) | 151.56 → 160.65 (+6.0%) **↑** |
| Q22 | 45.07 → 45.83 (+1.7%) **↑** | 43.78 → 42.17 (-3.7%) | 45.07 → 43.18 (-4.2%) | 43.76 → 45.24 (+3.4%) **↑** |
| **Sum of warm medians** | **2,284.52 → 2,369.29 (+3.7%)** | **2,177.36 → 2,154.38 (−1.1%)** | **2,605.78 → 2,565.51 (−1.5%)** | **1,624.92 → 1,646.10 (+1.3%)** |

The default repeat had 1.6% maximum sibling load, down from 5.5%. Q21 was 20.8% faster in the repeat. Q2, Q10, Q13, Q16, Q17, Q18 and Q19 were slower in both orders of both default comparisons. Q10 had the largest remaining increase in that set at 8.78 ms (+4.6%). Only Q13 (37 rows) and Q21 (980,381 rows) used the pair sorter at these default limits. The aggregate direction changed with the host conditions and comparison order. There is no consistent suite-wide speedup.

With spill disabled Q21 uses a separate hash reducer. An isolated repeat of Q9 and Q21 changed Q21 from 146.19 to 145.31 ms (−0.6%) and Q9 from 133.40 to 135.82 ms (+1.8%). Keep Q9 and the repeated default regressions under review. The case for this change rests on the Q21, ordering and ranking results and reduced managed allocation.

## Reproduce

Build an installed Linux Release wheel for each revision using the [wheel procedure](filtered-parquet-reads.md#reproduce). Each reports QEngine 0.88.0. These measurements used Linux x86-64 on a shared AMD Ryzen Threadripper 3970X, .NET SDK 11.0.100, CPython 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and duckdb-extension-tpch 2.0.0. The ordering benchmark also used pandas 3.1.1 and Polars 2.2.0. An independent build reproduced C's wheel and CycloneDX inventory byte for byte.

| Build | Git revision | Wheel SHA-256 |
| --- | --- | --- |
| P | `b0b29bfb697562555717b09eadaf26962ca01a76` | `9d29f437c203a0f567ecc62a79ee68b61a38e4713905ac7311637b9f9e9a69f5` |
| A | `6a20727357e2dc7b0966a3fd2b6326887f1d7ccb` | `6266ee60edc76d1e78f3237304370900daec5921d82b83113effb9d698a11f07` |
| B | `84e0d1e74ef41b9b2c7abf16cc79661e7d5ee88a` | `c3676d15d1abe30626aa2f77906972c90aef852ddace282279a2321636557456` |
| C | `c3535431da17d86470ad0c07766516b64cbbadcc` | `c383b3f6652394b4755c9a8241538a538c6222bee17de0782f8ef86cd9d3c689` |

Use the drivers from C. Set P, A, B and C to absolute paths to the installed interpreters. The following reproduces the default A/C comparison. Choose equivalent idle physical cores on another machine and use an empty directory per comparison. The labels follow the two sides of each comparison even when the later build runs first.

```bash
set -eu
out=$(mktemp -d)
for run in a1 b1 b2 a2; do
    py=$A
    if [[ $run == b* ]]; then py=$C; fi
    python3 scripts/ci/watch_resources.py --disk-path . --disk-path /tmp \
        --min-free-ram-bytes 17179869184 --min-free-disk-bytes 21474836480 \
        --report "$out/resources-$run.json" -- scripts/iceberg/offline.sh \
        env DOTNET_PROCESSOR_COUNT=1 ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
        taskset -c 8 "$py" -I tools/benchmarks/tpch.py --scale-factor 0.1 --queries 21 \
        --runs 8 --phase-timings --execution-parallelism 1 --parquet-parallelism 1 \
        --duckdb-threads 1 --output "$out/$run.json"
done
for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$1.json" "$out/$2.json" --output "$out/$1-$2.json"
done
```

For tight limits add `--max-memory-bytes 67108864 --max-state-rows 32768`. For four workers set the processor count and all three thread or parallelism flags to four. The table gives the order, cores and cold/warm pairs per invocation. In A/A controls use A throughout.

| Comparison | Order | Core selection | Runs |
| --- | --- | --- | ---: |
| Q21 default A/A | ABBA | 8 | 6 |
| Q21 default P/A | APPA | 8 | 7 |
| Q21 default A/B | ABBA | 8 | 8 |
| Q21 default A/C | ACCA | 8 | 8 |
| Q21 default P/C | CPPC | 24 | 6 |
| Q9,21 default A/C | ACCA | 26,18,21,10 | 5 |
| Q9,21 tight A/C | ACCA | 24 | 4 |
| Q9,21 tight A/C | CAAC | 26,18,21,10 | 4 |
| Q21 default SF 0.25 A/C | ACCA | 24 | 4 |
| Q9 tight A/A then A/C | ABBA then CAAC | 6 then separately 18,26,23,21 | 5 then 6 |
| Q9,21 spill disabled A/C | CAAC | 18 | 5 |
| All queries default A/C | ACCA then CAAC | 27 then 1 | 2 |
| All queries tight A/C | CAAC | 27 | 2 |
| All queries spill disabled A/C | CAAC | 25 | 2 |

For the suites omit `--queries`. Use `--no-spill` for the memory-only runs. For the ordering controls use ACCA on core 7, replacing the timed command with `tools/benchmarks/operator_profiles.py --rows 131072 --runs 5 --output "$out/$run.json"` and setting `POLARS_MAX_THREADS=1 OPENBLAS_NUM_THREADS=1` as well.

The resource supervisor enforced 16 GiB available RAM and 20 GiB free disk. Data tests ran with loopback-only networking on disposable inputs. Other local work used separate physical cores during some comparisons. One preliminary SF 0.25 run overlapped a memory-only run on the same core. Both complete comparisons were discarded and rerun on separate cores. All reported profiles ended with zero tracked memory and spill bytes.
