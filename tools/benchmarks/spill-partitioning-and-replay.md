# Spill Partitioning, Flat Replay and Composite Admission

This study measures the analytical cycle targeting the largest measured SF 1 operator costs on package `0.100.0` (Q9 `joinChain`, Q10 `aggregate` and `joinChain`, Q13 `join` and `aggregate`, Q18 compact semi-join probe, and Q21 `joinChain`).

## Changes evaluated

1. **Reusable fixed-width partition staging buffers (`JoinPartitionBuffers.cs`, `JoinPartitions.cs`, `JoinProbePacking.cs`)**: Fixed-width Arrow spill schemas accumulate rows across batches in bounded reusable per-partition buffers (capped at `min(4 MiB, available / 16)` and respecting the existing `pageTarget` frame bound), cutting Arrow IPC page count by 2.5–6× and eliminating per-batch `ArrowValues.Gather` allocations; general schemas reuse partition selection lists.
2. **Buffered spill I/O (`SpillWorkspace.cs`, `QuotaWriteStream.cs`, `StatefulExternalSort.cs`)**: Coalesce Arrow IPC spill writes (`16 KiB` `FileStream` buffer) and reads (`32 KiB` sequential read-ahead) while preserving `QuotaWriteStream` pre-write byte reservation and POSIX `EFBIG` (`ArgumentOutOfRangeException`) wrapping on both `Write` and `Flush`.
3. **Zero-clear lazy-validity replay and flat left-join replay (`IndexedJoinReplay.cs`, `LeftJoinReplay.cs`, `JoinProbe.cs`, `StatefulJoin.cs`)**: Remove unconditional `Array.Clear(Data)` and `Array.Clear(Valid)` in `PayloadReplayBuffers.Reset` with lazy null-bitmap initialization; replace retained `RecordBatch` pages and `RowRef` chasing in `LeftReplayIndex` with flat contiguous payload buffers, typed pre-sized `Dictionary<int/long, int>` and `AppendIndexed`; precompute constant fixed-payload sizes in `JoinProbeOutput`; and replace dynamic `StringArray.Builder` resizing in `GatherJoinStrings` with cached-source two-pass exact-sized buffers.
4. **Direct batch membership probing (`JoinBatchProbe.cs`, `JoinChainFilter.cs`, `CompactJoinKeySet.cs`, `CompactKeyJoin.cs`)**: Eliminate per-row delegate calls in `JoinChainFilter` (6.0M rows in Q9) via `PrimitiveJoinBatchProbe.SelectMatches`, and hoist type/bitmap/hash dispatch in `CompactJoinKeySet.ProbeMatches` (1.5M rows in Q18).
5. **Wide composite aggregate admission and non-negative `COUNT` partial fallback (`AdaptiveAggregate.cs`, `OrderedPartialRuns.cs`, `StatefulOrderedAggregate.cs`, `PartialAggregate.cs`)**: Raise `CanGroupAdjacent` composite admission to `min(65536, MaxStateRows / 16)` with `min(48 MiB, available / 4)` when `available >= 64 MiB` (preserving tight-memory and `MaxStateRows / 16` headroom); route disordered non-negative `COUNT` partial runs to `IntegerPairSort`; and align single-`COUNT` partial page limits (`2048`) with single decimal `SUM`.

### Dropped experiment

An additional leading-integer-key fast-probe dictionary (`Dictionary<long, (GroupKey, Accumulator[])>`) in `AdaptiveAggregate` for wide composite keys was prototyped and measured on wheel `99b7ed34c335...` against the same baseline. Because `CompositeRunEnd` already collapses adjacent rows sharing a customer key within each order, the extra dictionary increased Q10 worker allocation by `+1.6 MiB` (`176.7 → 178.3 MiB`) without a reproducible latency advantage and was dropped.

## Builds and setup

- **Host:** Linux x86_64 (`Johns-Linux-Mint`), shared host (background activity observed on several sibling cores during later runs; noted below).
- **Runtime:** `.NET 11.0.0` (`11.0.0-rtm.26529.118`), `pyarrow 27.0.0`, `duckdb 2.0.0` (`duckdb-extension-tpch 2.0.0`, SHA-256 `2e6bdf1a41b9...`).
- **Baseline wheel (A):** `qengine 0.100.0`, revision `85b2e49` (equivalent C# engine at `83513de`), SHA-256 `9172e35d00...` (built from `main` after PR #80).
- **Candidate wheel (B):** `qengine 0.100.0`, revision `52f015d` (`perf/analytical-q9-q21-q18-cycle`), SHA-256 `77d2049589a861c6f33c3cdffe53a5f56ad06638228813b7213386d4d3a6929e` (a subsequent error-handling fix translating POSIX `EFBIG` on `SpillWorkspace.RunWriter.Complete`/`Dispose` produces wheel `b2733ba4a74a63dc56de43e66136b53a79d4be21141440b8ae411d3dbea6d3e1` with no hot-path changes).
- **Controls:** `parallel-spill`, `--execution-parallelism 4 --parquet-parallelism 4 --runs 1 --warm-repeats 3`, default limits (`256 MiB` memory, `1,000,000` state rows, `1 GiB` spill), alternating `A1 → B1 → B2 → A2` via `scripts/iceberg/offline.sh python3 -m tools.benchmarks.run_tpch_matrix`.

```bash
scripts/iceberg/offline.sh python3 -m tools.benchmarks.run_tpch_matrix \
  --baseline <venv-a>/bin/python --candidate <venv-b>/bin/python \
  --mode parallel-spill --execution-parallelism 4 --parquet-parallelism 4 \
  --scale-factor 1 --queries 9,10,13,18,21,2,5,12,20 \
  --runs 1 --warm-repeats 3 --cpus 32 33 34 35 36 37 38 39 --output-dir <out>
```

## Paired SF 1 results (targets + resident controls)

All 36 SF 1 query executions across `A1/B1/B2/A2` matched DuckDB results and exact Arrow schemas.

| Query | A1 warm (ms) | B1 warm (ms) | Δ1 | A2 warm (ms) | B2 warm (ms) | Δ2 | A→B cold avg (ms) | A→B alloc (MiB) | A→B spill (MiB) | A→B RSS (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q9 | 1,804.8 | 1,646.9 | −8.7% | 2,025.8 | 1,834.6 | −9.4% | 2,720.0 → 2,822.2 | 374.6 → 302.5 (−19.2%) | 100.6 → 100.4 | 361 → 328 |
| Q10 | 1,295.8 | 854.0 | −34.1% | 1,099.3 | 898.7 | −18.2% | 2,421.5 → 1,360.9 | 333.3 → 176.7 (−47.0%) | 0.0 → 0.0 | 468 → 469 |
| Q13 | 1,491.6 | 775.6 | −48.0% | 1,209.0 | 788.1 | −34.8% | 1,388.0 → 902.3 | 239.9 → 222.4 (−7.3%) | 24.1 → 23.9 | 334 → 315 |
| Q18 | 1,107.9 | 874.9 | −21.0% | 925.1 | 949.5 | +2.6% | 1,377.1 → 1,284.0 | 61.4 → 61.4 | 34.4 → 34.4 | 343 → 321 |
| Q21 | 1,802.1 | 1,465.9 | −18.7% | 2,145.4 | 1,673.5 | −22.0% | 1,905.1 → 1,750.0 | 379.5 → 332.9 (−12.3%) | 21.8 → 21.6 | 274 → 281 |
| Q2 (ctrl) | 717.9 | 474.5 | −33.9% | 474.9 | 527.1 | +11.0% | 986.6 → 807.1 | 158.6 → 158.1 | 0.0 → 0.0 | 386 → 350 |
| Q5 (ctrl) | 732.6 | 721.4 | −1.5% | 937.5 | 671.9 | −28.3% | 1,160.5 → 894.2 | 65.4 → 65.6 | 0.0 → 0.0 | 304 → 295 |
| Q12 (ctrl) | 476.8 | 395.7 | −17.0% | 395.9 | 386.6 | −2.4% | 490.5 → 455.4 | 12.0 → 11.8 | 0.0 → 0.0 | 239 → 219 |
| Q20 (ctrl) | 1,252.6 | 1,082.9 | −13.5% | 1,289.4 | 1,175.3 | −8.8% | 1,394.6 → 1,115.0 | 268.7 → 246.7 (−8.2%) | 30.2 → 30.1 | 391 → 432 |
| **Total** | **10,682.1** | **8,291.9** | **−22.4%** | **10,502.3** | **8,905.3** | **−15.2%** | — | **1,893.4 → 1,578.1 (−16.7%)** | — | — |

### Operator highlights (profiled separately from timed runs, driving-thread allocations)

- **Q9:** `joinChain` self allocation fell `332.7 → 260.7 MiB` (`−72.0 MiB`), worker CPU fell `2,880.5 → 2,329.6 ms` (`−19.1%`), GC pause fell `121.2 → 103.1 ms`, and RSS fell `361 → 328 MiB`.
- **Q10:** All `37,967` composite groups stayed resident (`aggregateOverflowRows: 78,049 → 0`), cutting `aggregate` self time/alloc from `485.0 ms / 183.6 MiB` to `206.3 ms / 61.5 MiB`, `joinChain` self time/alloc (`GatherJoinStrings`) from `449.9 ms / 86.8 MiB` to `338.9 ms / 52.6 MiB`, GC pause from `188.7 → 73.3 ms` (`−61.2%`), and cold latency by `−43.8%` with flat RSS (`468 → 469 MiB`).
- **Q13:** `OrderPartialRuns` routed all `145,904` disordered `COUNT` partials through parallel `IntegerPairSort` (`integerPairSortRows: 42 → 145,946`, `parallelSortRows: 0 → 145,904`), and flat `LeftReplayIndex` removed retained page chasing, cutting warm latency `−48.0% / −34.8%` and RSS `334 → 315 MiB`.
- **Q18:** `CompactJoinKeySet.ProbeMatches` cut the 1.5M-row semi-join `join` operator self time from `132.3 ms` to `22.9 ms` (`5.8×`), worker CPU from `2,072.1 → 1,822.6 ms`, and RSS `343 → 321 MiB`.
- **Q21:** `joinChain` self allocation fell `162.9 → 116.4 MiB` (`−46.5 MiB`) and warm time fell `−18.7% / −22.0%`.

## Full 22-query SF 0.25 check and shared-host caveats

A full 22-query alternating `A1/B1/B2/A2` matrix at SF 0.25 (`88/88` verified queries, zero schema/row mismatches, `0.0 MiB` spill across all 22 queries) confirmed exact equivalence and consistent allocation/latency wins on Q9 (`−21.2% / −4.4%`, CPU `1,023 → 714 ms`) and Q10 (`−23.9% / −11.7%`, alloc `56.7 → 48.3 MiB`, CPU `794 → 534 ms`), with total managed allocation across all 22 queries falling `698.5 → 684.5 MiB`. Heavy concurrent sibling-core load on the host during the SF 0.25 run introduced large bidirectional jitter on untouched resident queries (for example Q5 `+40.8% / −35.6%`, Q16 `−3.9% / +76.9%`, Q18 `−18.4% / +85.0%`, warm sum `−8.1% / +11.1%`).

### Unmeasured effects

- Single-thread (`--execution-parallelism 1`), tight-memory (`64 MiB` / `32,768` rows) `bounded` sweeps, and dedicated-host quiet-core repeats of all 22 queries remain unmeasured in this run.
- Peak RSS on Q20 rose `391 → 432 MiB` in the SF 1 profile (`+41 MiB`, within the `446 MiB` baseline peak seen in the repeat run) and should be tracked in quiet-host concurrent checks.
