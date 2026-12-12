# QEngine 0.12 performance plan

## Objective and baseline

Target a median below 50 ms for a repeated million-row Parquet semi-join on the reference Linux machine. QEngine 0.11 measured 92.7 ms with a reusable worker, one reader and five timed actions after the first query. Separate the effects of reader concurrency, worker startup and Arrow result transfer. Keep the serial path as the default.

Use [the shared fixture](../benchmarks/existence.py). It writes 84 fact row groups, a nullable key, duplicate build keys and an unused build payload. Every run must produce 333,334 matches and a sum of 166,667,166,667. Match file digests, row count, workload, run count, machine and engine before comparing to an earlier release. Time whole actions through Python collection. Report the first action separately. Use native profiles for diagnosis only.

## Implementation sequence

| Stage | Change | Evidence required |
| --- | --- | --- |
| 1. Discover dependencies | Trace projection, grouping, metric arguments, ordering arguments and filters through a semi/anti join to its probe file. Add the keys at scan time. Drop probe-only fields at selection. | Check exact physical chunk counts, names, types, empty builds and duplicate keys. A predicate before a join must still raise checked errors even on rows excluded by the join. |
| 2. Decode Parquet | Reuse a native reader across bounded groups for eligible full scans. For opt-in parallel reads, give each consumer of the file an independent position on one open handle. Schedule a bounded window of groups, then emit them in file order. | Compare one, two, four and eight readers. Exercise pruning, a short final group, zero-column counts, small batches, cancellation, early disposal and replacement of a file path. Check scan counters and that no producer survives disposal. |
| 3. Probe keys | Use signed integer word indexes and bit masks. Charge sparse state before growth. Compact only when both representations fit during the copy. Keep the general path for composite and non-integer keys. | Cover negative and extreme integers, duplicates, nulls, Arrow offsets, state limits, sparse domains, skew and spill. Compare with an independent membership oracle. |
| 4. Reduce columns | Use SIMD on bounded integer blocks for compatible sums and averages. Account for the incoming accumulator and validity offset. Replay unsafe blocks in input order. | Compare with scalar evaluation including intermediate overflow followed by cancellation, all-null blocks, large integers near the double precision boundary, offsets and disabled hardware intrinsics. |
| 5. Transfer Arrow results | Read short ranges directly from their frame. Fill an independently owned buffer when an IPC message crosses frames. Retain the existing protocol and separate query acknowledgement. | Hold a table across later actions and session shutdown. Exercise malformed frames, late failures and multiple batch sizes. Measure a full table separately from the two-scalar join result. |
| 6. Qualify and roll out | Build twice, compare hashes and test the installed wheel. Run Spark, Connect, Iceberg, generated order comparisons and recovery locally. Push verified changes together. | Require matching results, clean Ruff and mypy checks, passing .NET and Python suites, resource logs and a green release workflow. Keep time thresholds off shared CI runners. |

## Operational controls

Use `Session(parquet_parallelism=4)` for a four-reader trial. The Python client accepts integers from 1 through 8. C# callers set `EngineOptions.ParquetParallelism`. The protocol v3 option is `parquetParallelism`. The limit applies separately to each eligible scan. A metadata-only count can report zero readers. Single-group files and all Iceberg scans retain the serial path. Each active parallel reader queues at most one batch. Other scans can use fewer readers than requested when pruning leaves little work.

Check `frame.explain()` for the configured limit and `frame.profile()` for `maxParquetReadersPerScan`, row groups and projected chunks. The reader counter measures the largest data-reader window within one scan. It excludes footer inspection and does not measure CPU utilization. Parallel reads can start groups beyond an early limit. Reduce the reader count or batch size if RSS grows. Input batches and native decoder buffers sit outside the retained operator budget. Measure process-tree RSS, file descriptors, free disk and spill bytes during sustained operation.

## Measurement and rollback

Run the [benchmark commands](../benchmarks/README.md#reader-scaling-and-arrow-transfer) with competing workloads stopped. Repeat each reader setting in fresh sessions. Report variation and keep the single-reader result beside the other engines. Record parallel results separately. Treat the 50 ms threshold as workload-specific.

Return to one reader to disable parallel prefetch. Use `reuse_worker=False` for process isolation. If a correctness issue affects the default execution path, restore the previously verified wheel and restart workers. Compare the same immutable inputs before resuming scheduled jobs.
