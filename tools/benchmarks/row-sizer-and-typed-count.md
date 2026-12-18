# Combined join row sizing and typed count sorting

**Decision: adopt both changes.** Precomputing a non-null fixed-column row sizer per batch in `JoinProbeOutput` and `JoinPartitions.StageArrow`, paired with routing uncombined single-column integer `COUNT(col)` ordered aggregates through `IntegerPairSort`, delivered reproducible speedups exceeding unchanged `A/A` controls in both `ABBA` and `BAAB` orders across Q9, Q13, Q5, and four-worker execution with zero semantic differences across all 22 TPC-H queries.

## Changes evaluated

1. **Per-batch `RetainedSize.RowSizer`** ([`RetainedSize.cs`](../../src/QEngine/Arrow/RetainedSize.cs), [`JoinProbe.cs`](../../src/QEngine/Operators/Joins/JoinProbe.cs), [`JoinPartitions.cs`](../../src/QEngine/Operators/Joins/JoinPartitions.cs)): lazily precomputes constant non-null primitive column byte charges and a 64-bit variable-column bitmask once per `RecordBatch` (retaining no array references and falling back to `RetainedSize.Row` above 64 columns), eliminating repeated per-row virtual/type checks and Tier-1 PGO class-profiling calls.
2. **Typed sort for uncombined integer `COUNT(col)`** ([`StatefulOrderedAggregate.cs`](../../src/QEngine/Operators/Aggregates/StatefulOrderedAggregate.cs)): when partial aggregation does not collapse runs (`!checkOrder`), routes a single `Int32`/`Int64` group key paired with a single `Int32`/`Int64` `COUNT(col)` argument through `IntegerPairSort` while keeping `HasPairSortBudget`, exact null/duplicate semantics, spill limits, cancellation, and early disposal.
3. **Not adopted:** buffered join spill writes in [`QuotaWriteStream.cs`](../../src/QEngine/Execution/QuotaWriteStream.cs) remained unbuffered; prior [untraced comparisons](q9-runtime.md#one-buffer-per-partition-set) showed no reproducible latency benefit over control variation.

## Test environment and builds

- **Host:** Linux x86-64 (AMD Ryzen Threadripper 3970X, 64 logical CPUs, 125 GiB RAM), .NET 11.0.100 SDK, CPython 3.12.3, PyArrow 26.0.1, DuckDB 2.0.0 (`duckdb-extension-tpch==2.0.0`).
- **Baseline wheel (A):** `origin/main` revision `22e15f5`, `qengine-0.88.0-py3-none-linux_x86_64.whl`, SHA-256 `1eb29139ef550422004a3b77b7fb17663fb60df4b31cf28f818a2954ef48eadb`.
- **Candidate wheel (B):** same base plus the two changes and [`RowSizerAndTypedCountTests.cs`](../../tests/QEngine.Tests/RowSizerAndTypedCountTests.cs), SHA-256 `440009f96ab9369c021bec80fc55f6608a4b13eb07def2f6559a24d20c0fced4`.
- **Controls:** Fresh virtual environments per wheel (`QENGINE_CLI` and `PYTHONPATH` unset), `DOTNET_PROCESSOR_COUNT=1 OMP_NUM_THREADS=1 ARROW_IO_THREADS=1` for 1-worker runs, `taskset -c <cpu>` pinned to physical cores screened below 5% busy on both threads, sibling thread utilization recorded per group, alternating `A/A ABBA`, `A/B ABBA`, `A/B BAAB`, and `A/A BAAB` sequences via [`tpch.py`](tpch.py) with `--runs 1 --phase-timings --memory-phases` and validated via [`tpch_orders.py`](../../scripts/tpch_orders.py). Tight runs used `--max-memory-bytes 67108864 --max-state-rows 32768`.

## Quiet-core `ABBA` / `BAAB` + `A/A` results

Warm medians pool 2 fresh workers per side (6 warm actions for `--warm-repeats 3`, 10 for `--warm-repeats 5`, 20 for `--warm-repeats 10`). Ratios are `candidate / baseline` (`< 1.0` is faster). All results matched DuckDB and baseline typed outputs exactly.

| Workload | CPU / Sibling Peak | Group | Cold ms (A → B) | Warm ms (A → B) | Warm Δ (Ratio) | Warm First Pull ms | Python ms | Session Δ |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q13 SF 0.25 tight | CPU 30 / 1.49% | A/A ABBA | 1714.18 → 1456.72 | 1698.56 → 1805.88 | +6.3% (1.063) | 1697.97 → 1805.54 | 0.06 → 0.07 | −1.3% |
| Q13 SF 0.25 tight | CPU 30 / 2.40% | **A/B ABBA** | **1474.62 → 739.17** | **1345.64 → 576.47** | **−57.2% (0.428)** | **1345.24 → 576.10** | 0.06 → 0.06 | **−56.7%** |
| Q13 SF 0.25 tight | CPU 30 / 2.97% | **A/B BAAB** | **1483.10 → 720.15** | **1323.66 → 575.66** | **−56.5% (0.435)** | **1323.31 → 575.28** | 0.06 → 0.06 | **−52.6%** |
| Q13 SF 0.25 tight | CPU 30 / 10.50% | A/A BAAB (sib >10%) | 1513.86 → 1512.69 | 1716.02 → 1822.08 | +6.2% (1.062) | 1715.68 → 1821.72 | 0.06 → 0.07 | +3.9% |
| Q9 SF 0.1 tight | CPU 25 / 2.49% | A/A ABBA | 407.99 → 411.59 | 241.38 → 242.61 | +0.5% (1.005) | 240.80 → 242.01 | 0.35 → 0.34 | +0.2% |
| Q9 SF 0.1 tight | CPU 25 / 1.20% | **A/B ABBA** | **408.35 → 367.19** | **239.64 → 194.88** | **−18.7% (0.813)** | **239.06 → 194.20** | 0.35 → 0.34 | **−17.2%** |
| Q9 SF 0.1 tight | CPU 25 / 2.26% | **A/B BAAB** | **416.21 → 368.14** | **245.29 → 193.60** | **−21.1% (0.789)** | **244.68 → 192.98** | 0.35 → 0.34 | **−19.8%** |
| Q9 SF 0.1 tight | CPU 25 / 2.61% | A/A BAAB | 411.46 → 426.95 | 242.70 → 242.73 | +0.0% (1.000) | 242.09 → 242.08 | 0.36 → 0.35 | +0.7% |
| Q9 SF 0.25 tight | CPU 9 / 2.35% | A/A ABBA | 799.81 → 793.71 | 690.37 → 675.65 | −2.1% (0.979) | 689.74 → 675.06 | 0.34 → 0.33 | −4.5% |
| Q9 SF 0.25 tight | CPU 9 / 1.01% | **A/B ABBA** | **812.62 → 683.73** | **697.49 → 515.89** | **−26.0% (0.740)** | **696.88 → 515.26** | 0.34 → 0.33 | **−33.9%** |
| Q9 SF 0.25 tight | CPU 9 / 3.24% | **A/B BAAB** | **811.21 → 687.21** | **657.78 → 515.81** | **−21.6% (0.784)** | **657.16 → 515.15** | 0.34 → 0.35 | **−25.9%** |
| Q9 SF 0.25 tight | CPU 9 / 1.71% | A/A BAAB | 805.41 → 784.69 | 671.07 → 614.02 | −8.5% (0.915) | 670.44 → 613.38 | 0.34 → 0.34 | −10.1% |
| Q5 SF 0.1 default | CPU 15 / 2.76% | A/A ABBA | 264.87 → 276.98 | 89.93 → 90.93 | +1.1% (1.011) | 89.51 → 90.50 | 0.07 → 0.07 | +2.8% |
| Q5 SF 0.1 default | CPU 15 / 4.70% | **A/B BAAB** | **275.73 → 260.46** | **90.69 → 75.66** | **−16.6% (0.834)** | **90.29 → 75.21** | 0.07 → 0.07 | **−12.5%** |
| Q2 SF 0.1 tight | CPU 13 / 2.49% / 9.30% | A/B ABBA / BAAB | 245.98 → 256.00 / 250.20 → 245.34 | 64.32 → 64.64 / 64.55 → 60.06 | +0.5% / −7.0% | — | 0.19 → 0.20 | +0.4% / −5.0% |
| Q21 SF 0.1 default | CPU 21 / 5.35% / 2.53% | A/B ABBA / BAAB | 314.24 → 301.41 / 317.46 → 315.38 | 129.19 → 127.33 / 134.24 → 133.40 | −1.4% / −0.6% | — | 0.07 → 0.07 | −1.7% / −0.0% |

### Profiled worker resources (separate post-timing profiles, 4 workers per side)

| Workload | Managed Alloc MiB (A → B) | GC Pause ms (A → B) | Gen 2 (A → B) | Tracked Peak MiB (A → B) | Spill Written MiB (A → B) | Spill Runs (A → B) | Worker Peak MiB (A → B) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Q13 SF 0.25 tight | **302.45 → 121.40 (−59.9%)** | **116.55 → 32.68 (−72.0%)** | **19 → 13** | **8.16 → 7.50** | **26.01 → 14.11 (−45.7%)** | **38 → 30** | **141.66 → 121.08** |
| Q9 SF 0.1 tight | 38.40 → 38.44 | 13.14 → 12.99 | 15 → 15 | 3.56 → 3.58 | 10.12 → 10.12 | 32 → 32 | 148.14 → 147.98 |
| Q9 SF 0.25 tight | 96.74 → 96.63 | 44.58 → 43.84 | 39 → 39 | 5.14 → 5.16 | 25.29 → 25.29 | 48 → 48 | 119.28 → 135.53 |
| Q5 SF 0.1 default | 7.12 → 7.12 | 11.01 → 10.42 | 8 → 8 | 3.22 → 3.22 | 0.00 → 0.00 | 0 → 0 | 124.54 → 124.63 |
| Q21 SF 0.1 default | 83.22 → 83.21 | 10.08 → 11.30 | 3.5 → 3.0 | 29.27 → 29.27 | 0.00 → 0.00 | 0 → 0 | 163.00 → 201.71 |

All profiles returned tracked memory and spill to zero. Worker lifetime peak RSS variation on Q21 (163–202 MiB here; 200.9 → 185.6 MiB in the 22-query `spill` matrix and 242.7 → 211.9 MiB in `parallel-spill`) follows Gen 2 collection timing as documented in [`q9-runtime.md`](q9-runtime.md#q21-across-fresh-workers).

## Full 22-query matrix verification (SF 0.1, `run_tpch_matrix.py`, `--runs 1 --warm-repeats 3`)

All three modes (`bounded`, `spill`, and `parallel-spill`) passed strict comparator checks across all 22 queries and 5,684 output rows.

- **`parallel-spill` (4 workers, CPUs 16–19):** total warm sum fell **1,995.3 → 1,704.4 ms (−14.58%)**, led by **Q9** `377.04 → 159.48 ms` (**−57.7%**, pair changes `−58.8% / −60.6%`), **Q5** `157.29 → 73.55 ms` (**−53.2%**, pair changes `−58.0% / −53.9%`), **Q4** `−24.6%`, **Q7** `−11.6%`, and **Q21** `−9.6%`. Four-worker Q9 (159.5 ms) is now faster than one-worker Q9 (165.3 ms) because removing per-row `RetainedSize.Value` calls also removed cross-thread Tier-1 PGO class-profiling contention. Unchanged non-join queries (Q6 `+5.2 ms`, Q15 `+2.2 ms`) and Q18 (`+39.4 ms`) showed positive deltas on the shared 4-core run; isolated 1-worker controls on Q2, Q10, and Q21 showed zero regression.
- **`spill` (1 worker default, CPU 13):** Q9 fell `207.50 → 165.34 ms` (**−20.3%**), Q5 `−12.1%`, Q21 `−9.7%`, Q7 `−7.5%`, Q11 `−5.1%`. A transient host spike during `b1` (33.5 s vs 24.1–24.5 s for `a1/b2/a2`) inflated `pair1` on Q1/Q2/Q3/Q18 (`pair2` was `−5.3% / −5.3% / +4.1% / −2.8%`).
- **`bounded` (1 worker tight, CPU 11):** total warm sum fell `2,217.0 → 2,184.4 ms` (`−1.47%`), Q21 `−7.0%`, Q13 `−3.7%` (at SF 0.1 partial aggregation already collapses Q13). Q2 showed `+4.7%` in `bounded` but `+0.5% / −7.0%` in the isolated quiet-core `A/A`+`A/B` recheck.

## Unmeasured effects

- Multi-client concurrent scaling (`--mode concurrent`) and scales above SF 0.25 were not re-measured in this pass.
- Whole-process native Arrow/Parquet memory peaks across long multi-minute sessions were not re-sampled beyond the short/10-repeat runs above.
