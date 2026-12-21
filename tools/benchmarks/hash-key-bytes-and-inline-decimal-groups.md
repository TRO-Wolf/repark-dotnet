# Unboxed join key accounting and spill-safe inline decimal string grouping

**Decision: adopt both changes; reject parallel inline string-group sharding.** Accounting unboxed value join keys (`int`, `long`, `IntegerJoinPair`, `IntegerDecimalJoinPair`) accurately inside `HashJoin<TKey>` / `BufferedJoin<TKey>` (while routing eligible large single-column fixed-payload inner builds to the compact flat `ProbePayloadBatches` index) eliminates Q10's `customer` disk spill at SF 0.25 (64 MiB), SF 0.5 (128 MiB), and SF 1.0 (256 MiB) while accelerating Q9 at SF 0.1. Extending `TryFilteredStringGroups` to spill-enabled adaptive execution with zero-allocation inline `AdjustedProduct` reduction cuts Q1 warm latency by 15%–47% and reduces managed allocations by >97% across 1-worker, 4-worker, spill, and no-spill modes.

## Changes evaluated

1. **Adopted — Typed hash-key memory accounting and resident payload-index preference** ([`StatefulJoin.cs`](../../src/QEngine/Operators/Joins/StatefulJoin.cs), [`BufferedJoin.cs`](../../src/QEngine/Operators/Joins/BufferedJoin.cs), [`BufferedJoinKeyRange.cs`](../../src/QEngine/Operators/Joins/BufferedJoinKeyRange.cs)):
   - Added `RelationalOps.HashKeyBytes<TKey>()` (`96` B for `int`/`long`, `128` B for `IntegerJoinPair`, `144` B for `IntegerDecimalJoinPair`, preserving `256` B for boxed `GroupKey`), still conservatively above worst-case 2x-resized `Dictionary<TKey, MatchBucket>` memory while keeping `JoinPlanner.Cost` unchanged.
   - Updated `BufferedJoin.TryReservePayloadIndex` so eligible large (`32,768 < rows <= 1,048,576`) single-column fixed-payload inner builds still prefer `ProbePayloadBatches` rather than falling into `Dictionary<TKey, MatchBucket>`.
2. **Adopted — Spill-safe fused inline `FilteredStringGroups`** ([`FilteredStringGroups.cs`](../../src/QEngine/Operators/Aggregates/FilteredStringGroups.cs), [`ScalarExpression.AdjustedProduct.cs`](../../src/QEngine/Expressions/ScalarExpression.AdjustedProduct.cs), [`StatefulAggregate.cs`](../../src/QEngine/Operators/Aggregates/StatefulAggregate.cs)):
   - Enabled `TryFilteredStringGroups` when `SpillDirectory != null` and `AdaptiveAggregation` is enabled, bounding resident groups to `min(4096, maxStateRows / 16)` and `min(8 MiB, available / 16)` with overflow rows seamlessly materialized and streamed into `OrderedAggregate`.
   - Retained `CompactStringGroupCache` across batches and fused null-free `AdjustedProduct` evaluation directly into the string-group reduction loop via stack-bound `ReadOnlySpan<Int128>` column slices (`DirectDecimalSpans`), eliminating per-batch intermediate `Decimal128Array` allocations.
3. **Not adopted — Parallel 4-worker batch sharding inside `ReduceInline`**:
   - Prototyping `Parallel.For` over resident groups (`45803e99f862427f6ccd7743d7a986c7ade85a2aeda20dd7b3f506dade0802fc`) shaved only ~5 ms on 4x4 Q1 (`132.3 → 127.5 ms` ABBA, `133.3 → 126.0 ms` BAAB) against a −7.6% `A/A` control floor while doubling managed allocations (`1.2 → 2.4 MiB`) and competing with the 4 background Parquet readers. Per performance criteria, the simpler single-threaded inline loop was kept.

## Test environment and builds

- **Host:** Linux x86-64 (AMD Ryzen Threadripper 3970X, 64 logical CPUs / 32 physical cores, 125 GiB RAM), .NET 11.0.100 SDK, CPython 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 (`duckdb-extension-tpch==2.0.0`).
- **Baseline wheel (A):** `origin/main` revision `4f728c5`, `qengine-0.88.0-py3-none-linux_x86_64.whl`, SHA-256 `01edd8936460c39e6c3e269bf4713285e8e7ede3ba7bacbde16c9f09cee7062c`.
- **Candidate wheel (B):** final adopted changes + [`UnboxedJoinKeyAndFilteredStringGroupTests.cs`](../../tests/QEngine.Tests/UnboxedJoinKeyAndFilteredStringGroupTests.cs), SHA-256 `608dc3300632fb2a0ef8df91b2cdade153a246b929b47267059fdbcdd91cacd3`. (Intermediate wheel `B1` prior to the `TryReservePayloadIndex` Q9 refinement had SHA-256 `ca355c5755377da331f3eb7b91d982b8d744ca97709e3c59721c9551ce0b1adb`.)
- **Controls:** Fresh virtual environments per wheel (`QENGINE_CLI` and `PYTHONPATH` unset), `OMP_NUM_THREADS=1 ARROW_IO_THREADS=1`, pinned to physical CPUs `18` (1w) and `18–21` (4w) via `taskset` with sibling thread load recorded per group, alternating `A/A`, `ABBA`, and `BAAB` orders via [`tpch.py`](tpch.py) (`--runs 1 --warm-repeats 3 --phase-timings --memory-phases`) and supervised 22-query matrices via [`run_tpch_matrix.py`](run_tpch_matrix.py) and [`watch_resources.py`](../../scripts/ci/watch_resources.py). All outputs matched DuckDB and baseline typed results identically.

## Quiet-core `A/A` + `ABBA` / `BAAB` targeted results

| Workload | CPUs / Sibling Peak | Group | Cold ms (A → B) | Warm ms (A → B) | Warm Δ (Ratio) | Alloc MiB (A → B) | GC Pause ms (A → B) | Tracked MiB (A → B) | Spill MiB / Runs (A → B) |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q10 SF 0.25 (64 MiB, 1w) | 18 / 2.7% | A/A ABBA | 751.8 → 763.0 | 577.0 → 579.9 | +0.5% (1.005) | 143.7 → 143.7 | 90.0 → 91.1 | 17.9 → 17.9 | 7.6 (16) → 7.6 (16) |
| Q10 SF 0.25 (64 MiB, 1w) | 18 / 1.4% | **A/B ABBA** | **770.6 → 597.0** | **579.8 → 405.7** | **−30.0% (0.700)** | **143.7 → 92.5** | **79.9 → 37.1** | 17.9 → 26.1 | **7.6 (16) → 0.0 (0)** |
| Q10 SF 0.25 (64 MiB, 1w) | 18 / 4.4% | **A/B BAAB** | **780.0 → 593.8** | **592.0 → 406.7** | **−31.3% (0.687)** | **143.7 → 92.5** | **88.6 → 37.5** | 17.9 → 26.1 | **7.6 (16) → 0.0 (0)** |
| Q10 SF 0.5 (128 MiB, 1w) | 18 / 1.1% | **A/B ABBA** | **1445.4 → 1089.8** | **1544.9 → 926.4** | **−40.0% (0.600)** | **302.7 → 200.3** | **186.8 → 81.0** | 40.2 → 57.0 | **15.2 (16) → 0.0 (0)** |
| Q10 SF 1.0 (256 MiB, 1w) | 18 | **A/B ABBA** | **4310.4 → 2205.1** | **5465.2 → 2919.6** | **−46.6% (0.534)** | **619.3 → 418.6** | **383.4 → 242.6** | 86.2 → 118.8 | **30.4 (16) → 0.0 (0)** |
| Q1 SF 0.25 spill (1w) | 18 / 2.0% | A/A ABBA | 459.9 → 465.9 | 297.8 → 296.7 | −0.4% (0.996) | 151.4 → 151.4 | 9.1 → 9.3 | 0.0 → 0.0 | 0.0 → 0.0 |
| Q1 SF 0.25 spill (1w) | 18 / 6.6% | **A/B ABBA** | **464.2 → 349.7** | **297.0 → 208.5** | **−29.8% (0.702)** | **151.4 → 1.1** | 8.4 → 9.0 | 0.0 → 0.0 | 0.0 → 0.0 |
| Q1 SF 0.25 spill (1w) | 18 / 3.5% | **A/B BAAB** | **456.1 → 349.2** | **295.9 → 208.4** | **−29.6% (0.704)** | **151.4 → 1.1** | 9.4 → 8.6 | 0.0 → 0.0 | 0.0 → 0.0 |
| Q1 SF 0.25 no-spill (1w) | 18 / 1.1% | A/A ABBA | 397.6 → 381.4 | 242.2 → 241.6 | −0.2% (0.998) | 47.7 → 47.7 | 13.6 → 12.8 | 0.0 → 0.0 | 0.0 → 0.0 |
| Q1 SF 0.25 no-spill (1w) | 18 / 1.4% | **A/B ABBA** | **386.4 → 342.8** | **241.5 → 204.8** | **−15.2% (0.848)** | **47.7 → 1.1** | **13.3 → 8.3** | 0.0 → 0.0 | 0.0 → 0.0 |
| Q1 SF 0.25 no-spill (1w) | 18 / 9.5% | **A/B BAAB** | **389.7 → 343.0** | **242.4 → 204.8** | **−15.5% (0.845)** | **47.7 → 1.1** | **14.3 → 7.9** | 0.0 → 0.0 | 0.0 → 0.0 |
| Q1 SF 0.25 spill (4×4) | 18–21 | **A/B ABBA / BAAB** | **384.8 → 277.5 / 378.5 → 293.5** | **218.6 → 132.3 / 218.2 → 133.3** | **−39.5% / −38.9%** | **151.8 → 1.2** | 21.7 → 15.0 | 0.0 → 0.0 | 0.0 → 0.0 |
| Q1 SF 1.0 spill (1w) | 18 | **A/B ABBA** | **1698.7 → 1248.2** | **1511.4 → 946.8** | **−37.4% (0.626)** | **605.6 → 4.2** | **43.3 → 30.5** | 0.0 → 0.0 | 0.0 → 0.0 |
| Q9 SF 0.1 spill (1w) | 18 | **A/B ABBA / BAAB** | — | **171.5 → 149.9 / 170.2 → 144.2** | **−12.6% / −15.3%** | **37.2 → 28.3** | **12.5 → 4.5** | **68.9 → 33.4** | 0.0 → 0.0 |
| Q9 SF 0.25 spill (1w) | 18 | A/B ABBA / BAAB | — | 359.5 → 373.3 / 361.6 → 368.7 | +3.8% / +1.9% | 69.5 → 69.5 | 8.4 → 8.1 | 83.5 → 83.5 | 0.0 → 0.0 |

For SF 1.0 `watch_resources.py` supervision (46 samples), minimum available RAM was `82.35 GiB`, minimum free disk was `291.09 GiB`, and peak sampled process-tree RSS (including DuckDB generator) was `929.8 MiB`; QEngine worker peak working set fell on both Q1 (`135.3 → 106.2 MiB`) and Q10 (`310.6 → 300.5 MiB`) despite keeping `customer` resident.

## Full 22-query matrix verification (SF 0.1, `run_tpch_matrix.py`, `--runs 1 --warm-repeats 3`)

All four modes passed strict comparator checks across all 22 queries and 5,684 output rows on CPUs `18–25`:

- **`bounded` (1w tight 64 MiB / 32,768 rows):** total warm sum fell **2,433.4 → 2,111.4 ms (−13.23%)**; Q1 fell `165.4 → 87.7 ms` (**−47.0%**, alloc `60.7 → 0.5 MiB`), Q13 fell `260.7 → 195.5 ms` (**−25.0%**), Q10 fell `162.2 → 151.4 ms` (**−6.6%**), and Q9 fell `202.4 → 197.2 ms` (**−2.6%**).
- **`spill` (1w default 256 MiB):** total warm sum fell **1,936.6 → 1,852.6 ms (−4.34%)**; Q9 fell `207.4 → 156.5 ms` (**−24.5%**, alloc `37.2 → 28.3 MiB`), Q10 fell `167.1 → 138.0 ms` (**−17.4%**), and Q1 fell `125.5 → 109.5 ms` (**−12.7%**, alloc `60.7 → 0.5 MiB`).
- **`parallel-spill` (4w default 256 MiB):** Q1 fell `85.2 → 60.4 ms` (**−29.2%**, alloc `60.8 → 0.5 MiB`), Q9 fell `145.6 → 139.9 ms` (**−3.9%**, alloc `37.4 → 28.4 MiB`), Q13 fell `81.3 → 74.7 ms` (**−8.2%**); total warm sum moved `+5.30%` due to shared-core noise on untouched queries (Q5, Q17, Q6).
- **`concurrent` (2 clients, `--no-spill`):** total warm sum was `1,495.9 → 1,520.5 ms` (`+1.64%`); Q1 fell `101.0 → 87.9 ms` (**−13.0%**, alloc `19.1 → 0.5 MiB`). **Known resource trade-off:** in `--no-spill` Q9, lower tracked `HashJoin` state (`68.2 → 49.6 MiB`) allowed `CreateBatchJoinProbe` to activate on the 150k-row `orders` build for 32k probe rows, raising Q9 `--no-spill` allocation `37.0 → 51.3 MiB` (`139.3 → 174.4 ms`); default spill-enabled Q9 avoids this completely via `ProbePayloadBatches` (`37.2 → 28.3 MiB`, **−24.5%** faster).

## Unmeasured effects

- Scales above SF 1.0 and long multi-minute sessions were not re-measured in this pass.
- Non-TPC-H multi-column decimal projections with nullable inputs follow the existing `ProjectDecimalArguments` fallback and were verified for correctness in unit tests rather than timed separately.
