# Why we kept the existing left join

**The engine still uses its original left join replay.** On Q13, indexing spilled orders reduced warm time by 45.5–56.0% across eight single-worker comparisons. Both implementations also slowed Q9, Q2 and Q5 in independent checks. The first experiment lowered total time across the 22 queries under tight limits. The individual regressions ruled out both implementations.

| Build | What changed | Decision |
| --- | --- | --- |
| A | Installed baseline at `4342653`, same engine as `d594ef0` | Retained |
| B | Enabled the shared Arrow payload index for eligible left joins | Rejected after [the full suite and isolated checks](left-replay-controls.md#all-22-queries) |
| C | Combined match and miss output in one loop and moved the join shape check outside replay | Rejected in the [nine-case comparison](#testing-a-smaller-change) |

All data came from generated Parquet files. At scale factor (SF) 0.1, Q13 stayed in memory at defaults. The speedup required a spill with partitions small enough for ordinary replay. With the same tight limits at SF 0.25 the partitions were too large. These results do not establish a general improvement in left joins.

## What took time

Q13 groups customers by their number of qualifying orders. The query has to count every matching order and keep customers with zero matches. With 15,000 customers and 150,000 orders at SF 0.1, reducing the memory budget from 256 to 64 MiB alone caused no spill. Lowering the row cap from 1,000,000 to 32,768 caused replay at either memory budget. The baseline went from about 80 ms to 202 ms in the paired budget sweep.

A separate diagnostic build timed the joins at both memory budgets under the lower row cap. Recreating scalar build rows and indexing them took 78–80 ms and allocated 31.52 MB on the driving thread. Build and probe page reads together took about 2.3 ms. Writing Arrow pages took 3.5–3.8 ms. The cost of constructing the in-memory representation justified reusing the existing [Arrow payload index](../../src/QEngine/Operators/Joins/IndexedJoinReplay.cs). The diagnostic build contributes no timings to the performance comparisons below.

The [existing index](../../docs/join-planning.md#indexed-payload-replay) supports inner joins. The first experiment extended it to left joins with one Int32 or Int64 key and one Int32 or Int64 payload. It used the existing [partition limits](../../src/QEngine/Operators/Joins/JoinSpill.cs), stored duplicates in build order and read every probe key. Each null or unmatched key emitted one missing position. The output writer gathered a null for that position and charged the selection and output buffers. Partitions that exceeded the row cap still used block replay.

## Single-worker comparisons

A is the installed engine from `4342653`, with the same engine sources at `d594ef0`. B adds the left replay change to that base. A/A ran the same wheel on both sides before the corresponding A/B comparison. Each row uses a separate quartet of invocations. Each invocation used five fresh sessions at SF 0.1 and four at SF 0.15, with one cold action and one repeat per session. Times include Python collection. Negative changes mean less time.

The warm median reduction had to exceed the absolute change in the matched A/A comparison on both physical cores and in both orders at each scale. All eight cleared that threshold. Both invocation pairs in every quartet improved. The separate cold and first-output comparisons also improved.

| SF | Core | Order | A/A | Warm ms A → B | Change | Pair 1 | Pair 2 | Cold ms | First pull ms | Python ms | Sibling load |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | I | ABBA | -1.5% | 217.36 → 111.94 | -48.5% | -46.5% | -50.4% | 375.40 → 264.72 | 216.86 → 111.52 | 0.07 → 0.07 | 26.7% |
| 0.1 | II | BAAB | +2.9% | 203.41 → 110.91 | -45.5% | -45.6% | -45.4% | 355.00 → 258.76 | 202.97 → 110.49 | 0.07 → 0.06 | 6.2% |
| 0.15 | I | BAAB | -9.0% | 363.88 → 160.06 | -56.0% | -55.3% | -56.7% | 517.24 → 311.27 | 363.39 → 159.60 | 0.07 → 0.07 | 24.0% |
| 0.15 | II | ABBA | +1.5% | 306.57 → 158.40 | -48.3% | -48.3% | -48.4% | 468.29 → 303.72 | 306.14 → 157.94 | 0.07 → 0.06 | 44.0% |
| 0.1 | I | BAAB | -0.3% | 204.34 → 111.33 | -45.5% | -46.0% | -46.2% | 352.94 → 258.18 | 203.93 → 110.89 | 0.06 → 0.07 | 11.6% |
| 0.1 | II | ABBA | +0.6% | 207.45 → 112.59 | -45.7% | -44.0% | -48.1% | 361.71 → 265.15 | 207.00 → 112.18 | 0.06 → 0.06 | 7.7% |
| 0.15 | I | ABBA | +3.1% | 323.94 → 157.23 | -51.5% | -54.3% | -49.2% | 473.20 → 298.91 | 323.43 → 156.80 | 0.06 → 0.06 | 13.9% |
| 0.15 | II | BAAB | -0.4% | 330.03 → 172.56 | -47.7% | -46.8% | -51.8% | 495.63 → 326.05 | 329.55 → 172.05 | 0.06 → 0.07 | 12.7% |

The two wheels returned the same customer distributions as DuckDB on every action. At SF 0.1 the distribution included 5,000 customers without a qualifying order and accounted for 148,318 qualifying orders across 15,000 customers. At SF 0.15 the corresponding totals were 7,500 customers without qualifying orders and 222,466 qualifying orders across 22,500 customers. Summing the frequencies verified customer counts, and weighting each frequency by the order count verified multiplicity.

## Resource use

Worker CPU, managed allocation and GC pause come from a separate profiling action per invocation. Allocation here spans the worker. The diagnostic allocation above covers the driving thread only. Tracked peak is the engine's budgeted state. Worker peak is the process working set. The sampled process-tree peak includes generation, Python and DuckDB and can miss short peaks. Peak disk matched bytes written on these runs. Neither spill volume nor run count changed.

| SF | Core | Order | CPU ms | GC pause ms | Allocated MB | Tracked MiB | Worker peak MiB | Tree peak MiB | Spill MiB | Runs |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0.1 | I | ABBA | 220.23 → 109.16 | 27.68 → 7.23 | 59.42 → 26.27 | 9.71 → 7.80 | 132.71 → 127.88 | 498.86 → 555.32 | 2.41 | 16 |
| 0.1 | II | BAAB | 204.10 → 106.87 | 25.79 → 7.13 | 59.42 → 26.27 | 9.71 → 7.80 | 132.59 → 115.63 | 562.11 → 562.44 | 2.41 | 16 |
| 0.15 | I | BAAB | 357.74 → 153.09 | 51.85 → 8.10 | 84.47 → 35.53 | 12.67 → 9.82 | 152.13 → 143.29 | 552.75 → 554.75 | 3.61 | 16 |
| 0.15 | II | ABBA | 314.96 → 152.77 | 45.73 → 7.95 | 84.44 → 35.53 | 12.67 → 9.82 | 153.05 → 143.33 | 572.28 → 559.71 | 3.61 | 16 |
| 0.1 | I | BAAB | 207.54 → 109.71 | 26.86 → 7.38 | 59.42 → 26.27 | 9.71 → 7.80 | 120.24 → 124.74 | 562.11 → 560.79 | 2.41 | 16 |
| 0.1 | II | ABBA | 203.67 → 109.73 | 26.55 → 7.48 | 59.42 → 26.27 | 9.71 → 7.80 | 122.49 → 121.77 | 561.11 → 559.58 | 2.41 | 16 |
| 0.15 | I | ABBA | 351.66 → 148.09 | 56.12 → 7.51 | 84.44 → 35.53 | 12.67 → 9.82 | 157.43 → 142.69 | 554.84 → 561.27 | 3.61 | 16 |
| 0.15 | II | BAAB | 338.05 → 158.94 | 52.33 → 8.47 | 84.44 → 35.53 | 12.67 → 9.82 | 153.60 → 142.64 | 558.17 → 558.43 | 3.61 | 16 |

Seven worker peaks fell. In the remaining SF 0.1 comparison the worker peak rose by 4.5 MiB. Tracked peak and worker allocation fell in every comparison. A lower reservation does not guarantee a lower process peak.

## Parallel and fallback checks

The four-worker test used four Parquet readers and four runtime processors under the tight limits. The other checks used one worker and one reader. At SF 0.1, raising both limits to the defaults, disabling spill, or disabling batch join probes bypassed the new path. The SF 0.25 tight case exceeded the replay row cap per partition. The block algorithm handled it. All comparisons verified the selected path using `indexedJoinBuildRows`.

| Case | Order | A/A | Warm ms A → B | Change | Pair 1 | Pair 2 | First pull ms | Worker peak MiB | Spill MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Four workers | ABBA | +5.1% | 388.28 → 113.70 | -70.7% | -70.7% | -66.6% | 387.80 → 113.12 | 150.22 → 168.01 | 2.41 → 2.41 |
| Four workers | BAAB | -12.5% | 305.75 → 105.63 | -65.5% | -63.9% | -67.7% | 305.08 → 105.01 | 184.57 → 180.58 | 2.41 → 2.41 |
| Defaults | ABBA | +2.7% | 83.20 → 80.80 | -2.9% | -0.6% | -4.9% | 82.72 → 80.35 | 125.75 → 124.84 | 0.00 → 0.00 |
| Defaults | BAAB | -3.8% | 93.45 → 84.38 | -9.7% | -0.5% | -15.2% | 92.96 → 83.94 | 119.60 → 130.05 | 0.00 → 0.00 |
| Spill off | ABBA | -0.4% | 79.97 → 81.58 | +2.0% | +7.9% | -0.0% | 79.74 → 81.26 | 126.16 → 136.24 | 0.00 → 0.00 |
| Spill off | BAAB | +4.6% | 82.73 → 86.12 | +4.1% | +3.6% | +4.6% | 82.42 → 85.82 | 127.26 → 128.21 | 0.00 → 0.00 |
| Batch probes off | ABBA | -2.5% | 203.36 → 204.02 | +0.3% | +0.8% | -0.0% | 202.91 → 203.56 | 130.44 → 132.41 | 2.41 → 2.41 |
| Batch probes off | BAAB | +0.3% | 211.29 → 212.87 | +0.7% | -4.1% | +4.1% | 210.85 → 212.43 | 120.32 → 128.34 | 2.41 → 2.41 |
| SF 0.25 blocks | ABBA | +2.9% | 1318.21 → 1299.80 | -1.4% | -2.2% | -1.6% | 1317.81 → 1299.39 | 121.98 → 129.25 | 26.01 → 26.01 |
| SF 0.25 blocks | BAAB | -0.1% | 1368.80 → 1319.30 | -3.6% | -4.0% | -3.6% | 1368.23 → 1318.70 | 121.73 → 129.91 | 26.01 → 26.01 |

The initial spill-off comparisons were both slower. Worker peaks for block replay rose by 7–8 MiB in both orders. To check for a repeatable cost, we ran each bypass separately on a different core using eight sessions per invocation at SF 0.1 and three at SF 0.25.

| Case | Order | A/A | Warm ms A → B | Change | Pair 1 | Pair 2 | First pull ms | Worker peak MiB | Tracked MiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Spill off | BAAB | +4.00% | 78.37 → 77.26 | -1.42% | -2.52% | +0.09% | 78.08 → 76.97 | 132.36 → 136.03 | 13.28 → 13.28 |
| Spill off | ABBA | -3.02% | 79.60 → 80.69 | +1.37% | +0.45% | +0.71% | 79.30 → 80.46 | 134.87 → 135.08 | 13.28 → 13.28 |
| Batch probes off | BAAB | +1.52% | 212.05 → 205.56 | -3.06% | +0.85% | -5.27% | 211.59 → 205.13 | 132.62 → 122.19 | 9.71 → 9.71 |
| Batch probes off | ABBA | +0.10% | 208.17 → 202.44 | -2.75% | -0.78% | -25.23% | 207.62 → 202.02 | 132.43 → 132.33 | 9.71 → 9.71 |
| SF 0.25 blocks | BAAB | -1.49% | 1325.54 → 1311.94 | -1.03% | +12.99% | -1.83% | 1325.11 → 1311.55 | 129.91 → 126.00 | 8.16 → 8.16 |
| SF 0.25 blocks | ABBA | +0.64% | 1334.69 → 1307.92 | -2.01% | -2.76% | -0.20% | 1334.27 → 1307.53 | 130.64 → 129.95 | 8.16 → 8.16 |

Both spill-off warm changes were inside the corresponding control movement and the block worker peaks fell slightly. The individual pairs include a 13% slowdown on blocks and a 25% reduction with batch probes off. These controls do not support a claim of faster fallback execution.

## Testing a smaller change

The first candidate slowed Q9 in both isolated orders under tight limits. Q9 used the same payload iterator for 230,000 indexed build rows. Its first pull and full collection both took about 11 ms longer. Worker peaks rose by 11 and 23 MiB. This made the shared iterator a priority for investigation.

A second implementation, C, checked the allowed join shape once before replay. It used the same emission loop for matches and misses. A missing position served as both first and last position, so the loop stopped before following a link. The writer charged a payload only for a real position. The index size estimate, row cap and spill policy stayed unchanged.

We compared C to the original A using a different pinned core and six sessions per invocation. The screen covered Q4, Q9 and Q13 under tight limits, Q2 at both default and tight limits and Q16 with spill off. We included the other cases where all four isolated pairs were slower and both median losses exceeded their controls. Each cell reports ABBA / BAAB order.

| Limit | Query | A/A | A/C | Warm ms A → C | First pull ms A → C | Slower pairs |
| --- | --- | --- | --- | --- | --- | --- |
| Tight | Q4 | -0.50% / -0.18% | -0.56% / +5.80% | 99.13 → 98.58 / 98.47 → 104.19 | 98.76 → 98.18 / 98.11 → 103.84 | 2 |
| Tight | Q9 | +0.15% / -0.61% | +2.47% / +3.96% | 248.82 → 254.96 / 248.62 → 258.47 | 248.18 → 254.30 / 247.94 → 257.81 | 4 |
| Tight | Q13 | -0.17% / +0.24% | -45.54% / -46.30% | 201.03 → 109.48 / 203.71 → 109.40 | 200.67 → 109.08 / 203.29 → 108.99 | 0 |
| Default | Q2 | +0.49% / +0.07% | +0.54% / +1.46% | 66.70 → 67.06 / 66.97 → 67.95 | 66.15 → 66.49 / 66.39 → 67.41 | 4 |
| Tight | Q2 | +0.93% / +0.34% | +1.02% / +1.85% | 63.05 → 63.70 / 62.37 → 63.52 | 62.47 → 63.14 / 61.78 → 62.93 | 4 |
| Spill off | Q16 | -0.66% / -0.02% | +1.10% / -0.53% | 32.81 → 33.17 / 33.25 → 33.08 | 31.41 → 31.81 / 31.86 → 31.73 | 1 |
| Default | Q5 | -0.14% / -0.06% | +0.68% / +1.07% | 89.31 → 89.93 / 89.23 → 90.18 | 88.83 → 89.52 / 88.80 → 89.73 | 4 |
| Tight | Q5 | -0.43% / +0.14% | +1.17% / +0.87% | 89.43 → 90.48 / 89.36 → 90.14 | 88.96 → 90.04 / 88.90 → 89.68 | 4 |
| Tight | Q8 | -0.24% / -0.19% | +0.35% / +0.50% | 78.41 → 78.69 / 78.29 → 78.67 | 78.00 → 78.27 / 77.88 → 78.26 | 4 |

C kept the Q13 gain at SF 0.1. Tight Q9 took 6.14 and 9.85 ms longer. The increases of 2.47% and 3.96% exceeded the matched control changes of +0.15% and −0.61%. All four invocation pairs slowed. Cold Q9 rose by 1.97% and 2.44%. Q2 and Q5 also slowed in all four pairs at both limits, as did Q8 under tight limits. Q4 was mixed. Its second order included a 25.3% slower pair and a maximum sibling load of 25.3%. We retained that outlier.

We stopped C at this screen. Only B went through the two-scale, two-core Q13 comparison and full suite. Both experiments passed the same 78 targeted native tests and 32 installed Python tests. A separate Python oracle checked 28 generated cases, including mixed and absent partitions, nulls, misses, duplicates, quota refusal and early disposal. We retained [native regression tests](../../tests/QEngine.Tests/LeftJoinReplayTests.cs) against scalar spill and [Python checks](../../tests/joins/test_join_replay.py) for nullable output.

The [next implementation](isolated-left-replay.md) kept left replay separate from the inner join probe loop and its writer. Tight Q9 recovered, but Q5 remained slower in short sessions. The [Q4 compilation controls](left-replay-controls.md#checking-precompiled-code) show why a query that bypasses the new index also belongs in that first comparison.

## Reproduce

Use the [installed Release wheel procedure](resident-dimension-joins.md#reproduce) with the driver at `d594ef0`. That study's B is the baseline A here. The two rejected wheels were local experiments on the same sources. Their identifiers distinguish the measurements. A checkout of this revision reproduces the baseline only.

| Wheel | SHA-256 |
| --- | --- |
| A | `6e113469931a4b4b3eb63af0cac7dff78deae2895b4dde3998c9a14662ab90fd` |
| B | `eb3502ad82addb87ac9a7fd4e4b880ed5ac63c68db9725950b131b8c044847bc` |
| C | `560aa133a7d88c7d4db19a5b536fc8b29818bf09bedbc2478adecd1abb16780a` |

Use the same Linux x86-64 environment, SDK 11.0.100, CPython 3.12, PyArrow 26.0.1, DuckDB 2.0.0 and matching TPC-H extension. Set `PY` to the absolute path of an installed interpreter and `CORE` to a quiet physical core. The example runs one invocation. The supervisor enforces 16 GiB free RAM and 20 GiB free disk, and the isolation script clears credentials and enables only loopback.

```bash
set -eu
out=$(mktemp -d)
python3 scripts/ci/watch_resources.py --disk-path . --disk-path /tmp \
    --min-free-ram-bytes 17179869184 --min-free-disk-bytes 21474836480 \
    --report "$out/resources.json" -- scripts/iceberg/offline.sh \
    env DOTNET_PROCESSOR_COUNT=1 ARROW_IO_THREADS=1 OMP_NUM_THREADS=1 \
    taskset -c "$CORE" "$PY" -I tools/benchmarks/tpch.py --queries 13 \
    --scale-factor 0.1 --runs 5 --phase-timings --execution-parallelism 1 \
    --parquet-parallelism 1 --duckdb-threads 1 --max-memory-bytes 67108864 \
    --max-state-rows 32768 --max-spill-bytes 1073741824 --output "$out/q13.json"
```

Run a matched A/A quartet with the baseline throughout before each comparison. Use A–B–B–A and B–A–A–B on each of two physical cores. Collect four [comparisons](compare-tpch.md) per quartet, pairing the first and second invocation of each side with the corresponding invocation on the other side and checking each side against itself. Verify input hashes, limits, schemas, normalized rows, path counters and zero remaining tracked memory and spill. Pool the timed samples from both invocations per side for the headline medians. Report each invocation pair separately to expose variability.

- Use four sessions per invocation for SF 0.15 and the original parallel and fallback checks, except three at SF 0.25. For four workers set the processor count, both parallelism flags and DuckDB threads to four and pin to four cores.
- Defaults allow 256 MiB and 1,000,000 rows. Tight limits are shown above. Use `--no-spill` at defaults or `--no-batch-join-probe` at tight limits for the bypass cases. The spill allowance when enabled was 1 GiB.
- For the suite omit `--queries` and use `--runs 2`. For individual confirmations and C use six sessions per invocation and the limits in each table. For the Q4 runtime checks use the [31-action procedure](q10-session-length.md#reproduce) with a Q4 workload identifier, two sessions, one worker and tight limits. Set `DOTNET_TieredCompilation=0` inside the isolated command for the no-tiering comparison. Set `DOTNET_ReadyToRunExcludeList=QEngine` as well for the engine-only exclusion. Keep method tracing separate from timing.
