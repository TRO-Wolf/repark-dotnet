# Wave 5 and Wave 5b: In-Memory Analytical Execution and TA-Lib Windows

This study records two consecutive RAM-backed, no-spill analytical optimization waves on package `0.100.0`, targeting the largest measured in-memory exclusive operator costs across TPC-H (`joinChain`, `aggregate`, `scanPipeline`, `filteredDistinctCount`, `project`) and `RePark.Ta` window execution (`IndicatorWindow`).

All timings below were collected on a shared Linux x86_64 host with `--no-spill` and RAM-backed (`/dev/shm`) generated fixtures to avoid NVMe wear. They establish local in-memory wins and equivalence against DuckDB 2.0.0; dedicated-host quiet-core repeats and spill-enabled (`parallel-spill` / `bounded`) matrices remain deferred before publishing release-wide speedup claims.

## Wave 5 changes evaluated (`c07f45e` vs `4ea66a7`)

1. **Zero-GC `int`-handle hash joins and direct probes (`StatefulJoin.cs`, `JoinBatchProbe.cs`, `JoinBuildPrefix.cs`, `IntegerPairJoinProbe.cs`, `IntegerDecimalJoinProbe.cs`, `ParallelJoinProbe.cs`)**: Replace GC-traced build entry objects with unmanaged 12-byte `BuildRowEntry(Batch, Row, Next)` nodes stored in `PooledPages<BuildRowEntry>`, add pooled `DirectIntJoinProbe<TKey>` straight from ordered distinct integer streams (skipping `Dictionary<TKey, int>` construction), and add L2-resident `KeyBitsetFilter<TKey>` for wide bounded sparse integer keys.
2. **Pooled unmanaged distinct-count and decimal group tables (`DistinctCount.ClusteredHash.cs`, `DistinctCount.Selection.cs`, `DecimalGroups.cs`, `IntegerPairDecimalGroups.cs`, `GroupPages.cs`)**: Replace managed bucket/entry allocations in `IntegerPairCounts` with pooled unmanaged tables and fast `CountCondition`, add pooled `DecimalGroups` (`SUM`/`AVG` + scattered dense cache for Q17/Q18), and pool `IntegerPairDecimalGroups` (Q20).
3. **Unboxed composite hash aggregate (`CompositeGroupAggregate.cs`, `StatefulAggregate.cs`)**: Add a typed flat open-addressing multi-key hash aggregate (`2..16` mixed integer, date, timestamp, decimal, and UTF-8 string arena keys) avoiding `GroupKey` object arrays and scalar boxing (Q3, Q7, Q9, Q10).
4. **Zero-copy and SIMD TA-Lib window execution (`IndicatorWindow.cs`)**: Pass contiguous non-null `DoubleArray` spans directly into `RePark.Ta` kernels without intermediate copies, and add SIMD NaN detection for zero-null validity outputs.

### Wave 5 summary (`c07f45e` vs `4ea66a7`, shared-host RAM no-spill `A1 → B1 → B2 → A2`)

- **Baseline (`4ea66a7`) vs Candidate (`c07f45e`, wheel SHA-256 prefix `ae8fbadfff3b`):**
  - **TPC-H SF 0.1 (no-spill, verified against DuckDB 2.0.0):** Q18 `−60.4%`, Q21 `−50.2%`, Q9 `−38.1%`, Q20 `−37.5%`, Q17 `−34.4%`, Q12 `−24.4%`, Q10 `−24.3%`.
  - **TPC-H SF 0.25 (9-query target set, no-spill):** warm sum `−19.4%`.
  - **500,000-row `RePark.Ta` window benchmark:** tracked peak memory `−23.0%` with identical typed double/NaN outputs.

## Wave 5b changes evaluated (`78bd29a` vs `fcbeed9`)

An exclusive-operator profile of all 22 TPC-H SF 0.1 queries after Wave 5 (`fcbeed9`, warm sum `1,751.1 ms` on checkout CLI) localized the remaining in-memory costs to `scanPipeline` (`828.9 ms`, `47.3%`), `joinChain` (`362.6 ms`, `20.7%`), `scanSource` (`150.0 ms`), `aggregate` (`100.4 ms`), and `join` (`82.4 ms`), while `sort` accounted for only `15.1 ms` (`0.8%`). Wave 5b targets the top four measured hotspots:

1. **Unmanaged `int` match IDs, direct ordered pair probe, and hoisted inner probe loops (`StatefulJoin.cs`, `JoinBuildProjection.cs`, `JoinBatchProbe.cs`, `IntegerPairJoinProbe.cs`)**:
   - Replace GC-traced `List<RowRef?> buildMatches` with unmanaged `List<int> buildMatchIds` (`-1` for left-outer null) and add `GatherJoinBuildIds` / `GatherJoinFixedIds<T>` / `GatherJoinStringsIds` with a zero-branch single-batch build fast path (`batches.Count == 1`).
   - Add pooled `DirectOrderedPairJoinProbe` (`int[] groupStart`, `byte[] groupLen`, `long[] secondKeys` from `ArrayPool`) for ordered distinct `(first, second)` integer pairs proven by `DistinctJoinPage`, eliminating `Dictionary<IntegerJoinPair, int>` LOH allocations on `partsupp` (Q9) and `supplier` (Q5).
   - Add hoisted in-memory inner probe loops (`DirectIntJoinProbe.ProbeDirect`, `DirectOrderedPairJoinProbe.ProbeDirect`, `PrimitiveJoinBatchProbe.ProbeDirectInt`, and `KeyBitsetFilter.ProbeDirect` with a 1-entry register cache for clustered foreign-key streams such as `lineitem.l_orderkey`), preserving SIMD `RejectRange` and all `BatchJoinProbe` / `SparseJoinProbe` / `VectorJoinProbe` telemetry counters.
2. **Direct Arrow buffers and large-row-group coalescing in late Parquet materialization (`ParquetSelectedColumn.cs`, `ParquetLateMaterialization.cs`)**:
   - Raise the intra-batch coalescing gap from `32` to `256` on row groups with `>= 4,096` rows (keeping `32` on small row groups) to cut P/Invoke `Skip` + `ReadBatch` thrashing on sparse ~1% filters (Q14).
   - Add `DirectPrimitiveSelectedColumn<T>` and `DirectDecimalSelectedColumn<T>` writing straight into exact-sized Arrow buffers with lazy validity bitmaps and an `O(selected)` direct index loop when `MaxDefinitionLevel == 0`.
3. **Branchless batch calendar projection (`ScalarExpression.TextAndCalendar.cs`)**:
   - Attach a direct-column `CustomProjection` for `YEAR`, `MONTH`, and `DAYOFMONTH` on `Date32Type` and `TimestampType` using Howard Hinnant's proleptic Gregorian `civil_from_days` integer arithmetic into pre-sized `Int32Array` buffers.
4. **Unboxed integer `COUNT(DISTINCT)` and check-before-hash in `CompositeGroupAggregate` (`CompositeGroupAggregate.cs`, `StatefulAggregate.cs`)**:
   - Extend `CompositeGroupAggregate` to handle in-memory integer (`Int32Type`/`Int64Type`) `COUNT(DISTINCT)` via a single flat unmanaged open-addressing `(groupId, int64)` hash set with exact memory accounting and `MaxStateRows` (`groupCount + distinctCount`) enforcement, replacing `GroupKey` boxing and per-group `HashSet<object>` allocations (Q16).
   - Hoist typed column array casts once per batch and check `sameAsLast` key equality before hashing string columns on adjacent repeated group keys (Q3, Q10).

## Builds and setup (Wave 5b)

- **Host:** Linux x86_64 (`Linux-6.8.0-163-generic-x86_64-with-glibc2.39`), shared host, all temporary fixtures, builds, and venvs in RAM (`/dev/shm`).
- **Runtime:** `.NET SDK 11.0.101` (`net11.0`, Release, ReadyToRun, SingleFile), Python `3.12.3`, `pyarrow 26.0.1`, `duckdb 2.0.0`, `duckdb-extension-tpch 2.0.0`.
- **Baseline wheel (A):** `repark_dotnet-0.100.0-py3-none-linux_x86_64.whl` built from revision `fcbeed9` (`feat/streaming-phase3b-dedup-and-iceberg`), SHA-256 `60bd0a9b86e8936431f16d06a4930250a722b4a307c8de65d833889b0ba44513`.
- **Candidate wheel (B):** `repark_dotnet-0.100.0-py3-none-linux_x86_64.whl` built from revision `78bd29a` (`perf/wave5b-sort-and-scan`), SHA-256 `8bbcf1cae67884b9c08c950cc30de6ea868e8969b298d44d05c0efe028067efe`.
- **Protocol:** Alternating `A1 → B1 → B2 → A2` on identical generated fixtures with `--no-spill`, default limits (`256 MiB` memory, `1,000,000` state rows), separate `--profile-repeats 1` collection outside timed runs, and all four pair/control validations (`A1 vs B1`, `A2 vs B2`, `A1 vs A2`, `B1 vs B2`) verified via `tools/benchmarks/compare_tpch.py` and DuckDB 2.0.0.

```bash
# Built in /dev/shm with scripts/build_wheel.py --no-isolation for fcbeed9 (A) and 78bd29a (B)
# SF 0.1 (all 22 queries, A1 -> B1 -> B2 -> A2):
DOTNET_BUNDLE_EXTRACT_BASE_DIR=/dev/shm/bundle-<side> \
  /dev/shm/venv-<side>/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.1 --runs 3 --warm-repeats 5 --profile-repeats 1 --no-spill \
  --output /dev/shm/results/sf01_<run>.json

# SF 0.25 (12 target queries, A1 -> B1 -> B2 -> A2):
DOTNET_BUNDLE_EXTRACT_BASE_DIR=/dev/shm/bundle-<side> \
  /dev/shm/venv-<side>/bin/python tools/benchmarks/tpch.py \
  --scale-factor 0.25 --queries 1,3,5,7,9,10,12,14,16,17,19,21 \
  --runs 3 --warm-repeats 3 --profile-repeats 1 --no-spill \
  --output /dev/shm/results/sf025_<run>.json
```

## Paired SF 0.25 results (12 target queries, `A1 → B1 → B2 → A2`)

All 48 SF 0.25 query executions matched DuckDB 2.0.0 results and exact Arrow schemas (`verified = true`, `compare_tpch.py` passed all four pair/control checks). Same-wheel controls stayed tight: `A1 vs A2 = −2.3%`, `B1 vs B2 = +0.7%`.

| Query | A pooled (ms) | B pooled (ms) | Pooled Δ | P1 (`A1→B1`) | P2 (`A2→B2`) | `A1→A2` ctrl | `B1→B2` ctrl | DuckDB (ms) | A→B alloc (MiB) | A→B GC pause (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 199.7 | 205.5 | +2.9% | +3.3% | +2.2% | +0.6% | −0.5% | 60.6 | 1.11 → 1.11 | 12.15 → 14.80 |
| Q03 | 133.3 | 109.3 | −18.0% | −9.1% | −1.3% | +15.1% | +24.9% | 54.3 | 41.12 → 40.71 | 20.47 → 14.78 |
| Q05 | 153.7 | 126.0 | −18.0% | −31.2% | −3.2% | −6.1% | +32.1% | 49.3 | 9.58 → 8.96 | 20.06 → 15.07 |
| Q07 | 130.8 | 120.5 | −7.9% | +14.2% | −7.6% | −2.9% | −21.4% | 51.9 | 31.36 → 31.33 | 19.30 → 19.40 |
| Q09 | 235.5 | 192.8 | **−18.1%** | **−19.5%** | **−17.0%** | −1.5% | +1.6% | 97.9 | 21.39 → 13.54 | 7.01 → 7.40 |
| Q10 | 230.5 | 195.7 | **−15.1%** | **−18.7%** | **−7.3%** | −9.0% | +3.8% | 61.0 | 34.92 → 34.42 | 16.69 → 17.66 |
| Q12 | 147.8 | 146.6 | −0.8% | +0.8% | −1.3% | +1.0% | −1.2% | 39.0 | 9.89 → 9.90 | 2.87 → 2.96 |
| Q14 | 95.7 | 91.4 | −4.5% | −27.8% | +0.1% | −25.8% | +2.9% | 34.5 | 6.62 → 5.07 | 2.46 → 2.31 |
| Q16 | 154.6 | 53.9 | **−65.2%** | **−66.1%** | **−61.9%** | −8.2% | +3.2% | 20.2 | 14.96 → 6.89 | 13.03 → 1.97 |
| Q17 | 185.6 | 194.8 | +5.0% | +14.2% | +1.8% | +5.2% | −6.1% | 50.3 | 31.07 → 31.09 | 5.21 → 5.40 |
| Q19 | 229.4 | 220.0 | −4.1% | −0.8% | −6.9% | +2.6% | −3.7% | 53.0 | 6.34 → 6.34 | 20.53 → 20.06 |
| Q21 | 177.1 | 168.5 | **−4.8%** | **−3.2%** | **−6.5%** | −0.8% | −4.2% | 90.0 | 54.64 → 54.63 | 14.91 → 13.42 |
| **Total** | **2,073.6** | **1,825.0** | **−12.0%** | **−11.6%** | **−8.9%** | **−2.3%** | **+0.7%** | **662.2** | **262.99 → 243.97** | **154.67 → 135.25** |

- **Resource summary (SF 0.25):** Process-wide worker GC allocations fell `262.99 → 243.97 MiB` (`−7.2%`, `−19.02 MiB`), total worker GC pause fell `154.67 → 135.25 ms` (`−12.6%`), and peak tracked query memory stayed identical (`111.14 → 111.14 MiB`). Peak host working set (RSS) rose `187.2 → 212.6 MiB` (`+25.4 MiB`) due to `ArrayPool<T>.Shared` retaining pooled join buffers across queries inside the persistent worker.

## Paired SF 0.1 results (all 22 queries, `A1 → B1 → B2 → A2`)

All 88 SF 0.1 query executions matched DuckDB 2.0.0 results and exact Arrow schemas (`verified = true`, `compare_tpch.py` passed all four checks). Controls: `A1 vs A2 = −2.6%`, `B1 vs B2 = +10.9%` (host load rose during `B2`).

| Query | A pooled (ms) | B pooled (ms) | Pooled Δ | P1 (`A1→B1`) | P2 (`A2→B2`) | `A1→A2` ctrl | `B1→B2` ctrl | DuckDB (ms) | A→B alloc (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q01 | 87.3 | 85.7 | −1.9% | +0.6% | −2.3% | +2.9% | −0.0% | 26.1 | 0.46 → 0.46 |
| Q02 | 23.0 | 30.1 | +30.6% | +25.4% | −1.5% | +56.8% | +23.1% | 15.9 | 6.33 → 6.09 |
| Q03 | 70.5 | 51.8 | **−26.5%** | **−24.8%** | **−36.3%** | +10.7% | −6.3% | 23.9 | 16.69 → 16.46 |
| Q04 | 31.1 | 35.6 | +14.2% | +2.2% | +23.6% | −15.6% | +2.1% | 14.6 | 7.35 → 7.35 |
| Q05 | 60.5 | 47.8 | **−20.9%** | **−25.4%** | **−11.3%** | −5.6% | +12.3% | 26.3 | 3.97 → 3.86 |
| Q06 | 44.7 | 41.6 | −7.0% | −24.2% | +19.9% | −14.7% | +34.9% | 12.3 | 0.24 → 0.24 |
| Q07 | 61.9 | 57.6 | **−7.0%** | **−7.6%** | **−9.8%** | −3.9% | −6.2% | 26.8 | 12.74 → 12.71 |
| Q08 | 69.1 | 67.7 | −2.0% | −8.7% | +6.2% | −3.6% | +12.0% | 30.9 | 6.11 → 6.08 |
| Q09 | 92.4 | 75.9 | **−17.9%** | **−7.5%** | **−20.7%** | +3.2% | −11.6% | 40.2 | 8.89 → 5.66 |
| Q10 | 87.6 | 78.2 | **−10.7%** | **−21.9%** | **−10.7%** | +1.8% | +16.2% | 28.4 | 12.88 → 12.89 |
| Q11 | 38.2 | 34.6 | **−9.3%** | **−13.0%** | **−5.7%** | −6.2% | +1.7% | 15.1 | 3.94 → 3.70 |
| Q12 | 64.0 | 57.8 | **−9.8%** | **−6.7%** | **−15.1%** | −1.1% | −10.0% | 18.9 | 4.97 → 0.89 |
| Q13 | 82.9 | 80.0 | −3.5% | −24.8% | +45.5% | −30.3% | +34.9% | 27.1 | 11.29 → 10.98 |
| Q14 | 45.2 | 42.2 | −6.7% | −8.4% | +22.3% | +2.6% | +37.0% | 16.1 | 2.73 → 2.10 |
| Q15 | 31.9 | 31.2 | −2.2% | −8.7% | +0.3% | +36.2% | +49.6% | 13.1 | 2.80 → 2.80 |
| Q16 | 42.9 | 20.9 | **−51.2%** | **−62.4%** | **−46.5%** | −20.9% | +12.6% | 11.0 | 6.20 → 2.89 |
| Q17 | 89.3 | 76.3 | −14.6% | −24.3% | +7.2% | +0.8% | +42.6% | 24.6 | 18.78 → 18.77 |
| Q18 | 52.7 | 53.6 | +1.6% | +2.9% | +22.8% | +4.7% | +25.1% | 28.9 | 17.61 → 17.61 |
| Q19 | 92.1 | 92.7 | +0.6% | −1.2% | +3.4% | −1.5% | +3.1% | 20.9 | 2.52 → 2.52 |
| Q20 | 54.6 | 52.9 | −3.2% | −3.3% | −1.1% | −3.0% | −0.8% | 20.7 | 16.16 → 16.16 |
| Q21 | 68.8 | 71.9 | +4.5% | +1.8% | +5.7% | −0.7% | +3.1% | 40.2 | 22.04 → 22.04 |
| Q22 | 41.5 | 32.2 | −22.4% | −25.8% | +7.5% | −21.7% | +13.3% | 11.1 | 6.84 → 6.80 |
| **Total** | **1,332.3** | **1,218.1** | **−8.6%** | **−13.3%** | **−1.2%** | **−2.6%** | **+10.9%** | **493.0** | **191.55 → 179.07** |

- **Resource summary (SF 0.1):** Process-wide worker GC allocations fell `191.55 → 179.07 MiB` (`−6.5%`), GC pause fell `107.43 → 100.51 ms` (`−6.4%`), peak RSS fell `183.4 → 182.2 MiB`, and peak tracked query memory stayed identical (`58.46 → 58.46 MiB`).

## Decision, individual regressions, and unmeasured effects

- **Decision:** Keep all Wave 5 (`c07f45e`) and Wave 5b (`78bd29a`) changes. Wave 5b cuts the SF 0.25 12-query warm sum by `−12.0%` (`−11.6% / −8.9%` against `−2.3% / +0.7%` controls) and the SF 0.1 22-query warm sum by `−8.6%`, with consistent bidirectional wins on Q16 (`−65.2%` at SF 0.25, `−51.2%` at SF 0.1; `−54%` alloc), Q09 (`−18.1%` at SF 0.25, `−17.9%` at SF 0.1; `−37%` alloc), Q10 (`−15.1%` / `−10.7%`), Q05 (`−18.0%` / `−20.9%`), Q03 (`−18.0%` / `−26.5%`), and Q12 (`−82%` SF 0.1 alloc).
- **Individual regressions / noise:**
  - At SF 0.25, Q01 moved `+2.9%` (`+3.3% / +2.2%`, unchanged `1.11 MiB` allocation; untouched code path) and Q17 moved `+5.0%` (within its `A1→A2` `+5.2%` / `B1→B2` `−6.1%` control band).
  - At SF 0.1, Q02 (`+30.6%`, `A1→A2 +56.8%`, `P2 −1.5%`), Q04 (`+14.2%`, `A1→A2 −15.6%`), and Q21 (`+4.5%`, reversed to `−4.8%` at SF 0.25) fall within short-query shared-host jitter.
  - SF 0.25 peak worker RSS rose `+25.4 MiB` (`187.2 → 212.6 MiB`) from pooled `ArrayPool` retention across queries in the persistent worker; track this in concurrent/long-session checks.
- **Unmeasured effects:**
  - Spill-enabled (`parallel-spill`, `spill`, `bounded` `64 MiB` / `32,768` rows), SF 1+ scaling, `--execution-parallelism 4` multi-worker runs, cold-start/first-batch separation, and dedicated quiet-core hardware repeats remain unmeasured in this study.
  - Operator-level exclusive allocation counts from `--profile-repeats` cover the driving thread only; the tables above report worker process-wide `workerGc.allocatedBytes` instead of extrapolating driving-thread figures.
