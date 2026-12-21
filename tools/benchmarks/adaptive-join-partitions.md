# Adaptive partitioning for spilled inner joins

**Warm time for Q9 at scale factor (SF) 0.25 fell 27.5% with one worker and 22.5% with four.** The one-worker comparison took 987.35 → 715.49 ms on a warm worker with 64 MiB of tracked memory and a 32,768-row state limit. The engine allocated 47.79 MB less managed memory and wrote about 171 KB more to disk. A second one-worker comparison on a different core reduced warm time by 28.4%. Four workers remained slower than one.

## Why the partition count matters

In the [bounded join comparison](bounded-join-replay.md), Q9 at SF 0.25 indexed 200,000 supply costs. The other build had 375,000 orders. The eight partitions held 46,875 rows each, so the engine had to replay them against bounded blocks of probe rows. Simply masking four or five low hash bits still sends those generated orders to eight buckets. A preliminary experiment using sixteen partitions with a multiplicative hash helped at SF 0.25 but made both Q9 and Q21 slower at SF 0.1.

The goal was to make the larger Q9 faster in both orders, shrink the working state and keep the existing layout for smaller builds. The [C# selector](../../src/QEngine/Operators/Joins/JoinPartitionLayout.cs) uses a known build count even when the preceding join chain has lost its probe estimate. It can expand a qualifying build only after seeing enough actual input to prove a spill. It checks the row interval, index size, available memory and a 512-key sample. A concentration of more than 64 sample keys in one bucket keeps the eight-way layout. The [planner guide](../../docs/join-planning.md#choosing-the-spill-partition-count) lists all conditions.

The layout is a performance decision. The engine still reads both inputs once, checks the row count and memory of each actual partition and uses block replay for an oversized partition. The [native tests](../../tests/QEngine.Tests/BufferedInnerJoinTests.cs) include both overestimates and underestimates, a missing probe estimate, memory pressure, cancellation and disk quota failure. The [Python tests](../../tests/joins/test_adaptive_join_partitions.py) cover signed extrema, nulls, duplicate matches, strided keys, early concentration and late skew. The public Python API is unchanged. Read `spillPartitions` within each `spillJoinDecisions` entry from `profile()` to inspect the result.

## Paired measurements

A is the previous draft and B is the adaptive build. A/A uses the same A wheel twice. All four invocations per comparison used identical generated Parquet inputs and settings. Cold includes worker startup. Warm repeats the query on the same worker. Both timers end after collection as Python rows. The table gives medians pooled by build, then the change in the first two invocations and the change in the last two. Negative percentages indicate faster execution. Sibling load is the highest average utilization of an SMT sibling during one invocation.

Tight limits mean 64 MiB of tracked memory and 32,768 state rows. Default limits mean 256 MiB and 1,000,000 state rows. Both allow 1 GiB of spill. Unless marked otherwise, the controls also use tight limits. Q9 returned 175 rows at both scales. SF 0.1 used 600,572 line items and SF 0.25 used 1,499,579.

| Builds | Workers | SF | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Sibling load |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A/A | 1 | 0.25 | Q9 | 894.07 → 900.35 | +0.7% | +0.8% | +0.6% | 1,055.14 → 1,055.66 | 2.8% |
| A/B | 1 | 0.25 | Q9 | 987.35 → 715.49 | -27.5% | -27.3% | -28.2% | 1,150.95 → 914.21 | 9.2% |
| A/B repeat | 1 | 0.25 | Q9 | 976.39 → 698.81 | -28.4% | -29.0% | -28.1% | 1,137.15 → 865.07 | 3.3% |
| A/B | 4 | 0.25 | Q9 | 1,125.17 → 872.29 | -22.5% | -33.1% | -9.1% | 1,593.82 → 1,185.18 | 19.0% |
| A/B default | 1 | 0.25 | Q9 | 495.39 → 495.15 | <0.1% drop | +3.1% | -0.3% | 653.47 → 663.44 | 2.0% |
| A/A | 1 | 0.1 | Q9 | 253.64 → 260.68 | +2.8% | +1.4% | +20.2% | 423.57 → 430.87 | 12.8% |
| A/A | 1 | 0.1 | Q21 | 197.05 → 199.43 | +1.2% | -0.1% | +2.7% | 364.71 → 364.87 | 12.8% |
| A/B | 1 | 0.1 | Q9 | 280.05 → 278.56 | -0.5% | +0.7% | -0.8% | 461.21 → 460.51 | 11.5% |
| A/B | 1 | 0.1 | Q21 | 212.49 → 211.89 | -0.3% | +1.0% | -0.8% | 399.57 → 390.50 | 11.5% |
| A/B repeat | 1 | 0.1 | Q9 | 267.22 → 261.13 | -2.3% | -4.4% | -0.3% | 440.26 → 431.69 | 2.2% |
| A/B repeat | 1 | 0.1 | Q21 | 204.87 → 203.83 | -0.5% | -0.1% | -2.7% | 374.39 → 369.96 | 2.2% |
| A/A | 4 | 0.1 | Q9 | 349.48 → 311.20 | -11.0% | -23.9% | +6.4% | 457.90 → 460.45 | 29.4% |
| A/A | 4 | 0.1 | Q21 | 245.94 → 264.07 | +7.4% | +11.0% | +2.3% | 406.81 → 403.95 | 29.4% |
| A/B | 4 | 0.1 | Q9 | 291.30 → 349.51 | +20.0% | -0.1% | +39.7% | 457.95 → 446.56 | 21.8% |
| A/B | 4 | 0.1 | Q21 | 235.80 → 238.32 | +1.1% | +5.9% | -4.7% | 393.81 → 399.68 | 21.8% |
| A/B repeat | 4 | 0.1 | Q9 | 346.97 → 351.58 | +1.3% | +3.2% | -4.8% | 449.13 → 448.23 | 18.3% |
| A/B repeat | 4 | 0.1 | Q21 | 231.41 → 227.29 | -1.8% | +6.5% | -3.4% | 392.58 → 384.74 | 18.3% |

At default limits the larger Q9 stayed in memory on both builds. Warm execution was essentially flat. Peak worker memory rose 23.39 MiB despite identical managed allocation and tracked state in those profiles.

At SF 0.1 the engine kept eight partitions per spilled join. Q9 still indexed 230,000 rows and wrote 32 runs. Q21 counted 72,884 build rows during replay and wrote 10,571,992 bytes in 52 runs. With four workers the first Q9 comparison slowed by 20.0%. Nearly the entire difference came from one pair. The repeat on different cores slowed by 1.3% with opposite signs in the two pairs. The unchanged control varied by 11.0%. These shared-host results leave the effect on smaller four-worker queries unresolved.

## Cost of replay

The profiles ran separately from the timed samples. First pull and Python conversion use the warm samples. CPU, managed allocation and GC pauses cover the worker. Peak working set includes native buffers and runtime memory. The tracked peak covers the engine's query account. Peak sampled process-tree RSS including input generation and DuckDB reached 636.4 MiB for the large one-worker comparison and 640.4 MiB with four workers.

| Q9 at SF 0.25 | First pull ms | Python ms | Worker CPU ms | Allocated MB | GC pause ms | Tracked peak MiB | Worker peak MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 worker | 986.64 → 714.79 | 0.37 → 0.40 | 986.30 → 706.50 | 174.40 → 126.61 | 144.19 → 59.42 | 7.12 → 5.16 | 147.26 → 144.38 |
| 4 workers | 1,124.33 → 871.58 | 0.51 → 0.37 | 1,714.15 → 1,235.92 | 174.79 → 126.84 | 163.99 → 72.88 | 7.12 → 5.13 | 242.77 → 227.80 |
| 1 worker repeat | 975.75 → 698.15 | 0.34 → 0.35 | 972.33 → 693.82 | 174.39 → 126.43 | 138.75 → 55.94 | 7.12 → 5.12 | 152.09 → 134.20 |
| 1 worker default | 485.25 → 494.41 | 0.38 → 0.34 | 478.93 → 489.40 | 74.79 → 74.79 | 10.61 → 11.52 | 83.51 → 83.51 | 178.49 → 201.88 |

Under tight limits the 375,000-row orders build used sixteen partitions while the 200,000 supply costs kept eight. Both builds still staged 734,264 integer-key rows through Arrow. Indexed payload rows rose from 200,000 to 575,000. With one worker, exclusive join chain time fell from 764.01 to 514.64 ms. With four it fell from 1,060.40 to 703.32 ms. These numbers include writing and replaying partitions.

Under these limits the large query wrote 32 → 48 runs. Writes were 26,342,828 → 26,514,008 bytes on one worker and 26,342,844 → 26,514,056 bytes on four. These are medians of separate profiles. Extra IPC frames have a real cost. A workload already near its disk limit may need more space or it can fail with a spill quota error.

DuckDB took 123.65 ms with one thread and 52.64 ms with four in the large B invocations. Both engines collected Python results from the same Parquet inputs. Their resource policies differ. Q9 still has a substantial gap, particularly on four cores.

## All 22 queries

Every SF 0.1 comparison used one worker and verified the answers against DuckDB. No join selected sixteen partitions at this scale. The sum of the warm medians across the suite moved as follows.

| Limits | A ms | B ms | Change |
| --- | ---: | ---: | ---: |
| Tight | 2,782.93 | 2,690.79 | −3.3% |
| Default | 2,234.21 | 2,282.39 | +2.2% |
| Default repeat | 2,154.15 | 2,139.57 | −0.7% |
| Spill disabled | 1,637.33 | 1,660.58 | +1.4% |

Reversing the order on a different core changed the direction of the default total. Q13 and Q18 were slower in both orders in both default comparisons. They added 1.48 and 3.38 ms respectively in the repeat. The new partitioning did not run in either case. Keep both queries under review alongside the [earlier default checks](integer-pair-input.md#all-22-queries). The controls do not establish a suite-wide speedup.

Each cell shows warm median milliseconds for A → B and the percentage change. **↑** marks a slowdown in both orders, including small differences. The suites used two cold and warm pairs per invocation.

| Query | Tight | Default | Default repeat | Spill disabled |
| --- | --- | --- | --- | --- |

| Q1 | 183.79 → 185.50 (+0.9%) | 179.45 → 181.98 (+1.4%) | 168.40 → 174.34 (+3.5%) **↑** | 107.24 → 107.90 (+0.6%) |
| Q2 | 73.24 → 71.79 (-2.0%) | 72.62 → 72.92 (+0.4%) **↑** | 69.72 → 69.32 (-0.6%) | 26.57 → 27.95 (+5.2%) **↑** |
| Q3 | 104.86 → 102.78 (-2.0%) | 99.55 → 97.74 (-1.8%) | 94.40 → 89.02 (-5.7%) | 66.18 → 65.56 (-0.9%) |
| Q4 | 103.88 → 104.82 (+0.9%) | 47.08 → 46.74 (-0.7%) | 44.01 → 43.86 (-0.3%) | 31.27 → 30.68 (-1.9%) |
| Q5 | 120.76 → 116.72 (-3.3%) | 109.77 → 112.90 (+2.9%) **↑** | 107.13 → 105.57 (-1.5%) | 70.10 → 73.01 (+4.1%) **↑** |
| Q6 | 37.48 → 37.82 (+0.9%) **↑** | 36.62 → 37.30 (+1.8%) **↑** | 35.53 → 35.26 (-0.8%) | 36.33 → 43.11 (+18.7%) **↑** |
| Q7 | 96.58 → 93.78 (-2.9%) | 92.91 → 91.40 (-1.6%) | 90.72 → 87.17 (-3.9%) | 64.66 → 66.32 (+2.6%) |
| Q8 | 99.19 → 98.99 (-0.2%) | 94.94 → 100.50 (+5.9%) | 92.24 → 87.47 (-5.2%) | 78.73 → 81.02 (+2.9%) **↑** |
| Q9 | 284.12 → 273.98 (-3.6%) | 218.51 → 229.67 (+5.1%) | 208.40 → 211.28 (+1.4%) | 148.16 → 154.06 (+4.0%) **↑** |
| Q10 | 244.11 → 240.61 (-1.4%) | 212.50 → 205.80 (-3.2%) | 200.51 → 193.92 (-3.3%) | 128.35 → 128.59 (+0.2%) |
| Q11 | 44.62 → 43.94 (-1.5%) | 40.70 → 42.66 (+4.8%) **↑** | 41.53 → 40.53 (-2.4%) | 33.51 → 33.92 (+1.2%) |
| Q12 | 64.45 → 64.03 (-0.6%) | 63.55 → 65.08 (+2.4%) **↑** | 63.76 → 60.91 (-4.5%) | 72.90 → 72.81 (-0.1%) |
| Q13 | 255.99 → 225.58 (-11.9%) | 85.79 → 91.57 (+6.7%) **↑** | 80.52 → 82.00 (+1.8%) **↑** | 95.58 → 101.25 (+5.9%) **↑** |
| Q14 | 90.95 → 88.71 (-2.5%) | 84.89 → 87.76 (+3.4%) **↑** | 80.65 → 79.99 (-0.8%) | 49.47 → 54.96 (+11.1%) **↑** |
| Q15 | 51.38 → 48.52 (-5.6%) | 45.99 → 49.37 (+7.4%) **↑** | 44.64 → 45.47 (+1.9%) | 41.26 → 41.68 (+1.0%) |
| Q16 | 66.87 → 64.40 (-3.7%) | 64.08 → 64.45 (+0.6%) | 62.51 → 62.29 (-0.4%) | 34.61 → 34.93 (+0.9%) |
| Q17 | 194.36 → 176.93 (-9.0%) | 166.60 → 179.54 (+7.8%) **↑** | 163.78 → 160.34 (-2.1%) | 105.43 → 108.16 (+2.6%) **↑** |
| Q18 | 177.86 → 178.14 (+0.2%) | 149.64 → 156.29 (+4.4%) **↑** | 151.09 → 154.47 (+2.2%) **↑** | 74.25 → 72.42 (-2.5%) |
| Q19 | 90.46 → 86.47 (-4.4%) | 84.26 → 88.03 (+4.5%) **↑** | 83.24 → 81.89 (-1.6%) | 88.23 → 88.16 (-0.1%) |
| Q20 | 128.81 → 131.54 (+2.1%) | 106.50 → 107.28 (+0.7%) | 100.63 → 103.74 (+3.1%) **↑** | 82.41 → 78.10 (-5.2%) |
| Q21 | 212.47 → 209.82 (-1.2%) | 133.03 → 127.08 (-4.5%) | 126.61 → 129.09 (+2.0%) **↑** | 156.74 → 152.30 (-2.8%) |
| Q22 | 56.68 → 45.90 (-19.0%) | 45.21 → 46.34 (+2.5%) **↑** | 44.14 → 41.65 (-5.6%) | 45.34 → 43.69 (-3.6%) |

### Checking queries with spill disabled

We repeated the eight queries that were slower in both orders with spill disabled. Only Q2 stayed slower in both orders. The last two rows isolate Q2 on a different core.

| Builds | Workers | SF | Query | Warm ms | Change | Pair 1 | Pair 2 | Cold ms | Sibling load |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A/B | 1 | 0.1 | Q2 | 26.20 → 26.86 | +2.5% | +0.9% | +3.4% | 202.34 → 197.36 | 1.9% |
| A/B | 1 | 0.1 | Q5 | 69.32 → 68.14 | -1.7% | -5.6% | +2.4% | 254.11 → 250.62 | 1.9% |
| A/B | 1 | 0.1 | Q6 | 36.52 → 35.87 | -1.8% | +1.3% | -3.9% | 189.70 → 186.15 | 1.9% |
| A/B | 1 | 0.1 | Q8 | 80.10 → 76.93 | -4.0% | -3.8% | -1.8% | 266.65 → 260.14 | 1.9% |
| A/B | 1 | 0.1 | Q9 | 148.05 → 145.03 | -2.0% | -1.8% | -1.6% | 324.13 → 312.42 | 1.9% |
| A/B | 1 | 0.1 | Q13 | 97.41 → 89.83 | -7.8% | -12.4% | +0.7% | 208.25 → 203.60 | 1.9% |
| A/B | 1 | 0.1 | Q14 | 49.81 → 49.08 | -1.5% | -2.9% | -0.5% | 217.38 → 215.23 | 1.9% |
| A/B | 1 | 0.1 | Q17 | 108.07 → 103.55 | -4.2% | -5.8% | -4.4% | 280.22 → 267.26 | 1.9% |
| A/A | 1 | 0.1 | Q2 | 25.24 → 25.87 | +2.5% | +4.3% | +0.1% | 188.00 → 187.26 | 3.5% |
| A/B | 1 | 0.1 | Q2 | 25.74 → 25.18 | -2.2% | -5.1% | +2.5% | 188.29 → 188.16 | 1.8% |

The Q2 result changed direction when isolated. With 16 warm samples per build the difference was −0.56 ms, compared with +0.63 ms in the unchanged control. Keep Q2 on the [regression list](../../docs/roadmap.md#analytical-execution-after-milestone-098) until it can be checked on a dedicated host.

## Reproduce

Build an installed Linux Release wheel for each revision using the [wheel procedure](filtered-parquet-reads.md#reproduce). Each reports QEngine 0.88.0. These measurements used Linux x86-64 on a shared AMD Ryzen Threadripper 3970X, .NET SDK 11.0.100, CPython 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 and duckdb-extension-tpch 2.0.0. An independent build reproduced B's wheel and CycloneDX inventory byte for byte.

| Build | Git revision | Wheel SHA-256 |
| --- | --- | --- |
| A | `9a3fadf5648554cd307a20aafaf2893592dde933` | `c383b3f6652394b4755c9a8241538a538c6222bee17de0782f8ef86cd9d3c689` |
| B | `07199c5ac7cf115c024b67f7f36f5fc44f962381` | `ca77a5570b6f2f13137e44ef0e94d69d05306aeec0cbe197ba9ab83683821b87` |

Use the drivers from B. Set A and B to absolute paths to the installed Python interpreters. Choose corresponding idle physical cores and use a new output directory for each comparison. The following commands measure Q9 at SF 0.25 under tight limits with one worker.

```bash
set -eu
out=$(mktemp -d)
for run in a1 b1 b2 a2; do
    py=$A
    if [[ $run == b* ]]; then py=$B; fi
    python3 scripts/ci/watch_resources.py --disk-path . --disk-path /tmp \
        --min-free-ram-bytes 17179869184 --min-free-disk-bytes 21474836480 \
        --report "$out/resources-$run.json" -- scripts/iceberg/offline.sh \
        env DOTNET_PROCESSOR_COUNT=1 ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
        taskset -c 24 "$py" -I tools/benchmarks/tpch.py --scale-factor 0.25 --queries 9 \
        --max-memory-bytes 67108864 --max-state-rows 32768 \
        --runs 4 --phase-timings --execution-parallelism 1 --parquet-parallelism 1 \
        --duckdb-threads 1 --output "$out/$run.json"
done
for pair in 'a1 b1' 'a2 b2' 'a1 a2' 'b1 b2'; do
    set -- $pair
    python3 tools/benchmarks/compare_tpch.py "$out/$1.json" "$out/$2.json" --output "$out/$1-$2.json"
done
```

For BAAB use `b1 a1 a2 b2`. For an unchanged control set B to A. A run is one cold and warm pair per invocation. Match `--scale-factor`, `--queries` and `--runs` to the table. For the suites omit `--queries`. For four workers change the processor count and all three parallelism and thread flags to four. For default limits omit both limit flags. For spill disabled also add `--no-spill`.

| Query and limits | SF | Builds | Order | CPU IDs | Runs |
| --- | --- | --- | --- | --- | ---: |
| Q9 tight | 0.25 | A/A | ABBA | 24 | 3 |
| Q9 tight | 0.25 | A/B | ABBA | 24 | 4 |
| Q9 tight repeat | 0.25 | A/B | BAAB | 26 | 3 |
| Q9 tight | 0.25 | A/B | BAAB | 21,6,7,23 | 4 |
| Q9 default | 0.25 | A/B | BAAB | 27 | 3 |
| Q9,21 tight | 0.1 | A/A | BAAB | 24 | 4 |
| Q9,21 tight | 0.1 | A/B | BAAB | 24 | 5 |
| Q9,21 tight repeat | 0.1 | A/B | ABBA | 26 | 4 |
| Q9,21 tight | 0.1 | A/A | ABBA | 24,22,19,5 | 3 |
| Q9,21 tight | 0.1 | A/B | ABBA | 21,6,7,23 | 4 |
| Q9,21 tight repeat | 0.1 | A/B | BAAB | 24,22,19,5 | 5 |
| All queries tight | 0.1 | A/B | BAAB | 25 | 2 |
| All queries default | 0.1 | A/B | ABBA | 25 | 2 |
| All queries default repeat | 0.1 | A/B | BAAB | 14 | 2 |
| All queries spill disabled | 0.1 | A/B | ABBA | 27 | 2 |
| Q2,5,6,8,9,13,14,17 spill disabled | 0.1 | A/B | BAAB | 27 | 4 |
| Q2 spill disabled | 0.1 | A/A | ABBA | 17 | 8 |
| Q2 spill disabled | 0.1 | A/B | BAAB | 17 | 8 |

The resource supervisor required 16 GiB of available RAM and 20 GiB of free disk. All data tests ran on disposable inputs with loopback-only networking. Some comparisons ran concurrently on separate physical cores of a shared host. Every reported profile finished with zero tracked memory and spill bytes. We did not measure peak open descriptors or sustained throughput with concurrent clients.
