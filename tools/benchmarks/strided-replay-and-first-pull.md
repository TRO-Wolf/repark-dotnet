# Integer spill replay and time to first batch

Retain the [verified stride lookup](../../src/RePark/Operators/Joins/StridedJoinProbe.cs) for allocation savings. On generated Q9 at scale factor (SF) 0.1, the worker allocated about 0.58 MiB less per call in both execution orders. This also held across 96 warm actions. Prestarted CPU on calls 25–48 still split by order. The [new startup timings](tpch-cold-actions.md) put most of the Q21 and serial Q3 delay between opening the Arrow stream and receiving the first batch.

## What the engine skipped

The [previous study](overnight-workers.md#q9-at-sf-01) identified elevated Q9 CPU in established workers. Reusing a partition's storage still leaves the cost of rebuilding its entries. A separate diagnostic build of A timed each build and probe enumerator advance with a monotonic clock, including EOF. Subtract the build reads from the time spent resetting storage and reading the payload to estimate copying and index construction together. These elapsed times include scheduling. They are estimates from two profiles, separate from the timed wheels.

| SF | Partitions | Build / probe batches | Build reads ms | Copy and index ms | Probe reads ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0.1 | 8 | 64 / 70 | 0.84–1.05 | 1.25–1.60 | 2.68–3.58 |
| 0.5 | 24 | 312 / 336 | 3.49–3.56 | 7.91–7.92 | 13.19–13.64 |

At SF 0.1, each partition contained 18,750 unique keys increasing by 32. The first partition filled its payload buffer from eight batches. The next seven partitions reused the buffer for 56 more batches. B verified the sequence while copying the payload and mapped probes directly to positions for all 150,000 rows. At SF 0.5 all 750,000 rows used ordinary indexing. The [fallback](../../docs/join-planning.md) restores the prefix on a late mismatch without reading the spill file twice. No plan names, query numbers or benchmark-specific constants enter the decision.

## Focused comparisons

A / B pairs. Warm is the mean of four session medians, MAD the mean within-session median absolute deviation, cold the mean first action. CPU, GC and allocation are medians of separate whole-worker profiles. Elapsed and CPU are in ms, sizes in MiB. RSS, tracked memory, live spill and process-tree samples are peaks. Tree covers both sides of the command.

| Q9 SF | Warm | MAD | Cold | CPU | Allocated | Pause | Gen2 | RSS | Tree |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | 102.85 / 110.06 | 15.98 / 14.90 | 255.23 / 253.61 | 196.08 / 195.31 | 12.59 / 12.01 | 15.77 / 17.50 | 8.5 / 9 | 250.16 / 256.99 | 634 |
| 0.5 | 581.69 / 576.26 | 45.22 / 12.39 | 623.88 / 623.96 | 1083.49 / 1114.34 | 55.88 / 56.34 | 49.24 / 50.03 | 51.5 / 52.5 | 294.95 / 325.57 | 874 |

At SF 0.1 allocation fell 4.52% and 4.59% against unchanged-wheel movements of −0.03% and +0.01%. Warm changes were +19.9% and −3.7% against +9.3% and +4.3%. Schema time averaged 90.16 / 94.31 ms, the following interval to first batch 163.98 / 158.09 ms and Python conversion 0.32 / 0.39 ms. Tracked memory peaked at 3.451 / 3.450 MiB and both wrote 5,171,232 bytes in 16 runs.

At SF 0.5 the warm changes were +2.4% and −4.1%. Both peaked at 7.60 MiB tracked and wrote 25,816,000 bytes in 48 runs. The higher peak RSS and CPU on fallback warrant another comparison under fixed load. The evidence supports reduced allocation on matching inputs only.

## One worker for 96 warm actions

Use fresh and prestarted workers as defined in the [worker protocol study](overnight-workers.md). For each window average the per-session medians across four sessions per side. The last row for each mode averages session sums in seconds. CPU comes from whole-process counters with 10 ms resolution. F / R are the forward and reverse CPU changes. The final column measures the same changes with two installations of A.

| Mode | Calls | Elapsed A / B | CPU A / B | CPU F / R | Control F / R |
| --- | --- | --- | --- | --- | --- |
| Fresh | 1–24 | 126.43 / 124.37 | 192.50 / 198.75 | +2.6% / +3.9% | −7.6% / +1.3% |
| Fresh | 25–48 | 115.80 / 106.08 | 193.75 / 176.25 | −13.0% / −5.1% | +9.9% / −3.8% |
| Fresh | 49–96 | 82.99 / 82.15 | 146.25 / 143.75 | +3.5% / −6.7% | +6.7% / +13.0% |
| Fresh | 1–96 s | 9.87 / 9.67 | 17.10 / 16.62 | −3.0% / −2.7% | +0.9% / +0.8% |
| Prestarted | 1–24 | 128.39 / 122.63 | 198.75 / 192.50 | −9.6% / +3.9% | −12.2% / 0.0% |
| Prestarted | 25–48 | 108.48 / 107.23 | 178.75 / 181.25 | −5.6% / +8.3% | +1.3% / 0.0% |
| Prestarted | 49–96 | 82.37 / 78.82 | 147.50 / 142.50 | −5.2% / −1.7% | +7.1% / +1.6% |
| Prestarted | 1–96 s | 9.76 / 9.57 | 16.81 / 16.66 | −3.4% / +1.5% | +0.4% / +2.9% |

Fresh total elapsed fell 1.5% and 2.5% against 0.5% and 0.1% movement. Prestarted elapsed fell 3.3% and 0.7% against 0.3% and 6.0%. In separate instrumented sessions worker allocation fell from 12.85 to 12.27 MiB per call, down 4.5% in both orders. Gen2 counts averaged 9.75 / 10 and GC pauses 12.70 / 12.77 ms. Fresh peak RSS was 333.1 / 337.9 MiB and prestarted RSS 341.0 / 325.7 MiB. All 4,656 actions matched the reference. Continue investigating probe reads and output work before attributing broad improvements to index construction.

## Startup boundaries

Use 16 independent first actions per side and mode on each CPU placement, with two warm calls after each. All 1,152 actions passed, including controls. The columns are mean client times in ms. Schema includes the call to `session.sql`, which averaged under 0.02 ms in each group. The interval to first pull starts after the schema. The last two columns compare whole first actions.

| Query and cores | Worker | Schema A / B | Schema to pull | Whole action | F / R | Same F / R |
| --- | --- | --- | --- | --- | --- | --- |
| Q21, 8–11 | Fresh | 74.98 / 77.68 | 189.83 / 191.96 | 265.81 / 270.59 | +5.0% / −1.2% | −0.6% / +3.0% |
| Q21, 8–11 | Prestarted | 33.91 / 35.72 | 189.45 / 199.11 | 223.98 / 235.49 | +0.6% / +9.8% | +1.3% / −0.3% |
| Q21, 20–23 | Fresh | 73.45 / 74.54 | 182.66 / 187.54 | 257.07 / 263.08 | −1.1% / +5.9% | +0.1% / +2.0% |
| Q21, 20–23 | Prestarted | 33.50 / 33.14 | 191.21 / 185.49 | 225.34 / 219.25 | −5.4% / +0.2% | −0.1% / −0.5% |
| Serial Q3, 12 | Fresh | 88.63 / 86.66 | 119.61 / 121.12 | 209.70 / 209.23 | +3.3% / −3.6% | −0.5% / +0.9% |
| Serial Q3, 12 | Prestarted | 42.34 / 42.87 | 123.80 / 122.11 | 167.18 / 166.06 | +2.0% / −3.3% | −0.1% / +1.8% |

Prestarting moved about 40–45 ms out of the timed action. It includes separate parse requests before the timer starts. Q21's schema times rose in both orders on the first placement but split on the second. The post-schema interval includes worker execution, IPC and scheduling. Instrument the two filtered distinct counts on their first execution and the serial Q3 scan before changing the default worker lifecycle.

## All 22 queries

Run both orders at SF 0.1. Sum per-query means for first actions and warm session medians. Sum profile medians for worker CPU, allocation, GC and bytes written. Neither mode provides a release speed claim on this shared host. The only query using the new lookup was bounded Q9.

| Mode | Warm ms | Cold ms | CPU ms | Allocated MiB | Pause ms | Gen2 | RSS MiB | Tree MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Serial | 977.92 / 976.87 | 4520.42 / 4553.95 | 964.03 / 973.75 | 186.19 / 186.18 | 66.52 / 67.84 | 94 / 91 | 163.48 / 181.52 | 643 |
| Bounded | 1142.00 / 1143.85 | 4594.84 / 4564.09 | 1868.12 / 1961.88 | 152.84 / 152.08 | 142.56 / 137.48 | 105 / 102.5 | 229.41 / 236.00 | 631 |

Bounded profiled CPU rose 5.0%. Tracked peaks stayed at 58.46 MiB serial and 8.45 MiB bounded. Serial had no spill. Both bounded sides peaked at 4.93 MiB live spill, wrote 19.52 MiB and peaked at 3.25 MiB queued. All 352 query comparisons passed, including output schema checks. Each profile returned tracked memory, spill and Parquet buffers to zero.

### Regression checks

The short runs lost warm time in both orders on serial Q1, Q2, Q5 and Q22 and on bounded Q1, Q6, Q10, Q17, Q20 and Q21. Repeat those plus serial Q3 and bounded Q8 with 12 warm calls and three profiles. Control is the signed change using two installations of A.

| Mode | Q | Warm ms A / B | MAD ms | F / R | Control F / R | CPU ms | Allocated MiB |
| --- | ---: | --- | --- | --- | --- | --- | --- |
| Serial | 1 | 63.12 / 66.01 | 0.63 / 0.93 | +1.9% / +7.3% | +0.7% / -3.1% | 66.42 / 67.46 | 0.46 / 0.46 |
| Serial | 2 | 17.65 / 17.42 | 1.10 / 1.06 | -0.6% / -2.0% | -7.2% / +3.8% | 18.11 / 17.71 | 6.09 / 6.09 |
| Serial | 3 | 38.14 / 39.21 | 0.76 / 0.69 | +9.7% / -3.7% | -4.5% / +3.6% | 41.78 / 42.58 | 15.15 / 15.15 |
| Serial | 5 | 37.64 / 37.10 | 1.01 / 0.96 | -2.5% / -0.3% | -1.0% / +0.5% | 39.89 / 39.65 | 3.58 / 3.58 |
| Serial | 22 | 32.20 / 32.06 | 0.43 / 0.46 | -1.1% / +0.2% | -0.3% / -3.9% | 33.42 / 33.12 | 6.80 / 6.80 |
| Bounded | 1 | 51.56 / 54.17 | 4.40 / 6.48 | +7.4% / +2.9% | -12.3% / -15.4% | 107.72 / 125.06 | 0.53 / 0.54 |
| Bounded | 6 | 22.02 / 21.95 | 1.47 / 1.69 | -4.6% / +4.3% | +5.1% / +18.8% | 38.12 / 39.72 | 0.28 / 0.28 |
| Bounded | 8 | 37.23 / 37.39 | 2.20 / 2.64 | -7.6% / +9.5% | -13.2% / -0.5% | 70.34 / 70.20 | 4.39 / 4.39 |
| Bounded | 10 | 115.53 / 109.80 | 14.63 / 22.24 | -3.6% / -6.3% | +24.9% / -26.8% | 202.30 / 216.91 | 11.23 / 11.23 |
| Bounded | 17 | 44.34 / 50.00 | 1.78 / 4.67 | +14.0% / +11.6% | -0.6% / +1.3% | 104.45 / 93.61 | 2.39 / 2.39 |
| Bounded | 20 | 46.25 / 44.48 | 5.47 / 3.69 | +5.6% / -12.2% | +0.5% / +29.4% | 88.37 / 93.94 | 9.13 / 9.12 |
| Bounded | 21 | 83.27 / 84.37 | 4.56 / 5.22 | +2.9% / -0.2% | +2.3% / +14.1% | 148.95 / 153.59 | 17.02 / 17.02 |

Serial Q1 and bounded Q17 were slower beyond both control changes. Repeat each alone on a second placement with 20 warm calls and two profiles. Serial Q1 moved from 61.68 to 61.74 ms (−0.2% / +0.4%, controls −0.6% / −0.7%). Bounded Q17 moved from 48.42 to 47.62 ms (−4.9% / +1.6%, controls +4.5% / +6.2%). Neither reproduced the two-order loss. Q6 and Q8 changed direction across orders in the longer group. The Q10 warm reduction stayed within control variation.

### Larger inputs

| Query | SF | Warm ms A / B | F / R | CPU ms | Worker MiB | RSS MiB | Spill runs | Written bytes |
| --- | ---: | --- | --- | --- | --- | --- | ---: | ---: |
| Q8 | 0.25 | 74.82 / 75.70 | +2.4% / −0.04% | 147.28 / 154.11 | 10.12 / 9.90 | 238.13 / 240.44 | 0 | 0 |
| Q17 | 0.25 | 211.12 / 212.77 | +1.0% / +0.6% | 434.05 / 399.33 | 40.27 / 40.27 | 234.45 / 231.97 | 37 | 9,879,792 |
| Q21 | 0.25 | 307.45 / 290.24 | −6.5% / −4.6% | 544.43 / 482.33 | 57.00 / 57.31 | 215.47 / 217.21 | 56 | 25,806,688 |
| Q17 | 0.5 | 456.58 / 449.11 | +0.1% / −3.3% | 1093.98 / 887.42 | 85.63 / 85.54 | 241.05 / 229.21 | 115 | 34,026,272 |

Both sides had identical spill runs and bytes. Q17 kept zero spill at SF 0.1 and peaked at 3,700,680 and 8,170,488 bytes of live spill at the larger scales. The larger runs lack same-wheel controls. The higher Q17 elapsed time at SF 0.25 deserves a quiet repeat. No decoder, spill writer or worker lifecycle settings changed.

## Five-engine check

One million generated rows, filter the upper half, group by 128 integer keys, then collect counts and sums. The [driver](engines.py) rotates engine order and checks all rows using an independent formula. Each cell gives first action / warm median in ms, averaged over two runs with ten warm calls each. All 220 collections passed. Only RePark .NET toggled its page reuse. All five used the same file with SHA-256 `e6ca566bbeb33320c9caabf56d7fb776907ce1045190c6470b74bda9f1dbeef9`.

| Engine | Page reuse enabled for .NET | Page reuse disabled for .NET |
| --- | --- | --- |
| RePark .NET 0.100.0 | 137.33 / 4.60 | 124.59 / 11.35 |
| DuckDB 2.0.0 | 12.01 / 8.03 | 12.27 / 7.87 |
| Polars 2.2.0 | 12.71 / 6.48 | 12.90 / 6.84 |
| Repark 1.5.12 | 19.93 / 14.36 | 19.32 / 14.82 |
| PySpark 4.3.0 | 1523.45 / 196.15 | 1510.89 / 199.78 |

RePark .NET led the repeated query with reusable pages. Polars and DuckDB were faster on the first action and on warm calls with that cache disabled. Session setup and file generation are outside the timer. Engines differ in how much initialization is deferred. This single filter and aggregate says little about joins, spill or multi-user workloads.

## Verification and reproduction

Use the [RAM-backed setup](ram-backed-analytical-checks.md) and [offline wrapper](overnight-reader-widths.md#reproduce) with the repository SDK 11.0.100, locked Release wheels, Python 3.12, PyArrow 26.0.1 and DuckDB 2.0.0 with its matching TPC-H extension. The two installations of A have the same wheel digest. Run the drivers at `e38fc32`. The engine sources in the candidate wheel match `0c24eaf`. No hosted benchmark was dispatched.

| Wheel | Revision | SHA-256 |
| --- | --- | --- |
| A, AA | `f40db52` | `e73d0cd914d8ef037e781bc71da1d45799c60a6e4092f72e9e3c0551f763a2a1` |
| B | `0c24eaf` | `f6e766dbf98f53fe2442729c656ecb517dee824cf711109693d823cc3650b199` |

For each matrix run A B B A, swap the interpreter arguments for B A A B and reverse any explicit multi-query list. Preserve the default 22-query order in both full suites. Repeat the specified controls with AA in place of B. Use the [original SF 0.1 files](overnight-shift.md) with 600,572 line items. At SF 0.25 and 0.5 the generated lineitem counts were 1,499,579 and 2,999,671, with SHA-256 `ad3483b1ec93995a035ab93aceae16cd460f7b940671093fc7a9cd2a46009eda` and `886f1a2bb9cfcc6e312afa2c30cb96f63828970dedabfde8ae46e192a1f2fd62`. Each paired study checked input identity, reference rows and Arrow schemas.

```bash
run_checked "$tag" python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline "$A" --candidate "$B" --mode parallel-spill --spill bounded \
  --cpus 16 17 18 19 --duckdb-threads 1 --scale-factor 0.1 --runs 1 \
  --warm-repeats 8 --profile-repeats 2 --schema-timings --queries 9,21,3 \
  --output-dir "$scratch/$tag"
```

Serial uses `--mode serial` without a spill override, one lane and reader, 256 MiB memory and one million state rows. Bounded uses four lanes and readers, 64 MiB memory, 32,768 state rows and 1 GiB spill. Both use 8,192-row batches. Independent jobs overlapped on disjoint physical cores of a shared Linux host. Controls capture only some of the resulting variation.

| Study | SF | CPUs | Warm / profiles | Queries | Control |
| --- | --- | --- | --- | --- | --- |
| Focus | 0.1 | 16–19 | 8 / 2 | 9,21,3 | yes |
| Fallback | 0.5 | 16–19 | 3 / 2 | 9 | no |
| All queries | 0.1 | 14 serial, 28–31 bounded | 3 / 1 | default | no |
| Serial repeats | 0.1 | 14 | 12 / 3 | 1,2,3,5,22 | yes |
| Bounded repeats | 0.1 | 28–31 | 12 / 3 | 1,6,8,10,17,20,21 | yes |
| Individual repeats | 0.1 | 12 serial, 20–23 bounded | 20 / 2 | 1 serial, 17 bounded | yes |
| Larger | 0.25 | 16–19 | 4 / 2 | 17,8,21 | no |
| Spill | 0.5 | 16–19 | 4 / 2 | 17 | no |

For worker tests, use the same eight-leg order with fresh workers on each leg, once against AA and once against B. Use the same timing flags for both wheels. Keep the runtime observer separate from the ordinary Q9 sessions.

```bash
limits=(--batch-size 8192 --max-memory-bytes 67108864 --max-state-rows 32768
        --max-spill-bytes 1073741824 --execution-parallelism 4 --parquet-parallelism 4)
run_checked "$tag" taskset -c 24-27 "$py" -m tools.benchmarks.tpch_cold_actions \
  --query 9 --scale-factor 0.1 --runs 1 --warm-repeats 96 "${limits[@]}" \
  --worker-totals --worker-residency --worker-runtime-deltas --thread-scheduler \
  --output "$scratch/$tag.json"
run_checked "$start" taskset -c 8-11 "$py" -m tools.benchmarks.tpch_cold_actions \
  --query 21 --scale-factor 0.1 --runs 4 --warm-repeats 2 "${limits[@]}" \
  --worker-totals --worker-residency --schema-timings --output "$scratch/$start.json"
```

Repeat Q21 on cores 20–23. For Q3 use CPU 12 and replace the limits with `--batch-size 8192 --max-memory-bytes 268435456 --max-state-rows 1000000 --no-spill`. For the five-engine test run `tools/benchmarks/engines.py --rows 1000000 --workers 4 --runs 10 --output "$file"` on CPUs 16–19 with a separate peer environment. Use default, `--no-reuse-parquet-pages`, disabled again, then default.

Release verification passed 4,491 .NET tests, 2,785 Python tests against the installed wheel and the native Iceberg installation check. After adding the optional timing fields, all 501 tests in the benchmark subset passed, including four new timing cases. Ruff and both mypy targets passed. A separate check compared 96 generated single-key joins with batching off and on and an independent multiset of probe IDs and values. The 786,432 indexed build rows included 225,280 strided rows. Vary signed integer width, batch size (256 or 1,024), step (8, 16, 24, 32, 128 or 1,024) and ordered, duplicate, disordered or nullable payload cases.

The [local Iceberg qualification](../../docs/iceberg-production-qualification.md) repeated 32 restart epochs, interrupted creation and append, and 30 retention cycles verifying 90 snapshots and 90 unique files. The [MERGE drill](../../scripts/iceberg/qualify_merge_recovery.py) verified replay after interruption during spill and Parquet staging and after a lost publication response. All used generated inputs and disposable tables under loopback isolation. Live catalog and multi-host recovery remain unverified here.

The resource supervisor sampled every 250 ms with 60 GiB of available RAM and 32 GiB free per volume as floors. Completed reports showed minima of 97.35 GiB available RAM, 57.89 GiB free on tmpfs and 660.49 GiB on the checkout volume. An interrupted reverse Q17 matrix at SF 0.5 lost its supervisor. Its partial results were discarded and the full reverse order reran under supervision. The host swap-out counter did not advance.
