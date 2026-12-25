# Native execution and the next ten waves

The starting point is 0.44.0. On this host the million-row grouped benchmark took 79.3 ms at the warm median. RePark took 22.2 ms on the same input. A separate diagnostic run charged about 24 MB of managed allocations to the driving thread in the fused scan pipeline. Only nine of sixteen Parquet groups were read. Pruning alone cannot remove the per-row work.

## Execution design

```text
Python SQL or DataFrame
  -> reusable worker and validated request
  -> logical binding, column pruning and footer predicates
  -> ordered Arrow batches with explicit ownership
  -> predicate selection over Arrow buffers
  -> typed integer key lookup and checked reductions
  -> bounded output batches in first-seen order
  -> Arrow IPC and Python collection
```

The optimizer must prove eligibility from the bound schema, metric kinds and execution options. Expressions, unproven types, spill plans and unsupported shapes keep their existing operators. Never restart a consumed scan. Treat a dense lookup as a hint into ordered group state, with a safe path for sparse keys, nulls and range changes. Use validity bitmaps and array offsets. Preserve checked prefix overflow, cancellation and per-query accounting. Selection buffers belong to a batch and must be returned even on failure. Reuse immutable plans or storage only when the identity and ownership rules permit it. Never cache query answers.

## Work sequence

| Wave | Change | Acceptance check |
| --- | --- | --- |
| 45 | Specialize resident integer grouped counts and sums | Compare with generic execution on nullable, sparse, dense and out-of-order inputs and enforce budgets. |
| 46 | Fuse single-filter selection into the grouped kernel | Confirm identical results with fusion disabled and no allocation per selected row. |
| 47 | Reduce predicate cost using contiguous Arrow spans and SIMD where profitable | Compare boundaries, tails, validity and offsets with the scalar implementation. |
| 48 | Reduce Arrow and Parquet decode overhead | Keep ownership explicit. Exercise empty, projected and concurrent scans, early disposal and errors. |
| 49 | Investigate Q2 joins and repeated scans | Compare 0.44 and candidate timings, join decisions, allocations and exact reference answers. |
| 50 | Reduce repeated query overhead in the Python and worker path | Separate cold startup from warm transport, execution and result collection. Recheck isolation and cancellation. |
| 51 | Harden the enabled paths under memory pressure | Check exact quota boundaries, spill fallback, fingerprints and cleanup. |
| 52 | Check SQL and DataFrame interoperability | Compare supported cases on Spark, including nulls, duplicates and signed integer boundaries. |
| 53 | Qualify file-backed and distributed execution | Exercise Iceberg deletes and evolution, generated fixtures and worker recovery. |
| 54 | Rebuild and compare installed wheels | Compare all 22 analytical answers with DuckDB, repeat regressions, rerun five engines, check hashes, typing and CI. |

These are work packages. Ship the validated changes together to conserve CI minutes. For each timing, keep input bytes, worker limits, collection and verification identical. Record the first action separately. Use the original 18-query set to measure progress against 0.34.0. Repeat Q2 with seven warm samples per version. The grouped target is a lower warm median than RePark in the same five-engine run. Do not change data generation, selectivity or timing boundaries to meet it.

## 0.46 execution paths

### Filtered integer groups

The planner can enlarge native reads for direct parallel Parquet scans feeding a single-key aggregate with one filter, both fusion options enabled and spilling disabled. Only one to three projected Int32 or Int64 columns qualify. The channel still holds one native batch per reader. For logical batches of 4,096 to 65,535 rows, a read can cover up to eight batches, capped at 65,536 rows and 2 MiB of projected values and validity data. The estimate includes a full byte of validity per value. The queued payload plus one active batch must fit within 1/32 of the available operator budget at scan startup. This is a sizing check for scan buffers. Native decoder scratch and process RSS still need separate supervision.

The consumer slices each native batch back to the requested size. Slices retain the parent until their last release, including when iteration stops early. Reading in file order preserves the first occurrence of every group and the order of checked additions. Single-reader scans, snapshots, Iceberg files and variable-width projections retain their existing read sizes.

For simple integer comparisons, the grouped reducer checks non-null Arrow spans against the bound literal in chunks of up to 8,192 rows. When every row matches it can skip the selection array. A failed proof uses the normal predicate mask. The low-memory scalar path is unchanged. For dense non-null keys and a single non-null sum, a tight loop consumes the prefix covered by the lookup table. At the first miss, reduction resumes at that exact row with ordinary lookup. No span survives a possible resize. Group state keeps compact counts and sums inline, with separate arrays only for other metric combinations.

### Decimal ordering

Resident sorts over a Decimal128 column and an Int32 or Int64 column can compare the unscaled 128-bit coefficients directly when the decimal is the first sort key. The integer may be the secondary key. Each copied row retains null flags and the original ordinal for stable ties. Array growth accounts for both allocations during a resize. Output buffers use the original Arrow types and the configured batch size. Spill-enabled plans continue to use external sorting.

### Verification

Use the [paired comparison](../tools/benchmarks/README.md#paired-repark-net-wheels) for the grouped workload. Repeat Q11 at scale factor 0.1 with identical reader and execution limits, then compare the verified reports with `tools/benchmarks/compare_tpch.py`. Check sort self time and allocated bytes separately from end-to-end medians. A faster operator can coexist with a slower query on a busy host.

## 0.47 repeated file scans

An eligible sequential worker keeps one small file image and one sequence of unfiltered projected Arrow pages. Every action binds the current schema, opens the current path and compares all file bytes to the image. Larger comparisons split disjoint byte ranges across at most the requested Parquet reader count. On a miss, the footer and all independent readers consume the same private copy. File names, modification times and file sizes alone cannot establish identity.

The scan evaluates footer pruning again. Replaying pages requires the same projected physical columns, ordered list of row groups with their row counts, logical batch size and byte-identical file. A new predicate can reuse these pages when it selects the same groups. Each page owns compact values and normalized validity bits. The worker records integer extrema for non-null columns during capture. If a later comparison covers the entire range, the reducer can skip building positions. Other predicates use the normal selection path. The worker always computes counts and checked sums anew.

A partial read, cancellation, failed admission or failed decode leaves no partial entry. Replays get independent Arrow wrappers over immutable storage. Returned batches may outlive eviction. The [worker memory and opt-out controls](operations.md) describe the limits. The [Polars comparison](../tools/benchmarks/README.md#paired-polars-comparison) reports the cost of first use, repeated scans and disabling page reuse separately.

## 0.48 execution changes

### Filtered reductions and scan scheduling

A filtered integer aggregate that consumes its entire input can take ownership of each native Arrow batch directly. The scan still checks projection width, available memory and reader count before enlarging a read. Ordinary consumers retain their configured batch size. Iceberg, snapshot and single-reader scans keep their original boundaries. Null-free integer comparisons use signed vector comparisons, with a scalar tail and cancellation between chunks. Binding validates the expression once. The low-memory evaluator is compiled on first use.

Large batches of compact integer counts and sums can split into contiguous ranges. Workers read immutable Arrow columns and write private, bounded tables. The driver stages each key in encounter order. For each range it multiplies a conservative upper bound on the magnitude of a value by the number of contributions to that key. Both endpoints around the incoming sum must fit in Int64. This proves that every serial prefix fits, even when positive and negative values cancel. A failed proof, a late sparse key, nulls, or insufficient quota triggers serial evaluation before any partial result is committed. Scratch is charged to the query and returned before the next input batch. When a direct scan already has at least as many parallel readers as execution workers, the driver reduces fresh batches serially. Replayed pages can still use parallel reduction because they do not occupy those readers.

### Joins, ordering and windows

An aggregate over a filtered inner join of two direct Parquet files first validates the full join schema. For a total predicate it then reads just the join keys, predicate inputs and aggregate inputs. An entire predicate that belongs to one side can exclude row groups on that side. Mixed predicates retain their residual checks. The planner keeps the original estimates to preserve build orientation. Spill plans and outer joins retain their existing paths.

Fixed-width build payloads use exactly sized Arrow buffers and create a validity bitmap on the first null. Integer top-K comparisons read live keys directly from their Arrow arrays. The heap owns each winning row and uses the input ordinal to resolve ties. Windows that need only row numbers or offsets skip comparisons and retention of peer keys. Rank and dense rank still track ties across batch boundaries.

### Python host

The wheel includes ReadyToRun code for the target runtime. This reduces compilation during the first action and increases wheel size. Imports, catalog setup and operating system caches affect different timings. The [opt-in comparisons](../tools/benchmarks/README.md#larger-parquet-iceberg-and-concurrent-worker-checks) keep first actions, repeated queries, page reuse and concurrent worker pressure separate.
