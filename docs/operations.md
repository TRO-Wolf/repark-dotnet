# Operating RePark .NET on Linux

Run trusted batch jobs under a dedicated service account on Linux x86-64. A coordinator can also send partitioned aggregations and equijoins to explicitly configured reducer hosts. Give that account read access to its inputs and write access to its output, temporary and spill directories. Each action starts a native process that inherits the caller's filesystem permissions. A service accepting queries from other principals needs authentication, restricted source resolution and separate execution identities.

## Install and promote an artifact

The reference run used Linux Mint 22.2 x86-64 with glibc 2.39. The release check runs on Linux x86-64 with CPython 3.12, JDK 21, uv and the SDK in `global.json`. Run `scripts/verify_release.sh` from a clean checkout. It restores locked C# packages, builds and tests the solution, checks advisory reports, builds the wheel twice and compares hashes, installs the wheel in a fresh environment, and runs the Python suite against its bundled host and a real Spark JVM. The script places the release under `dist/` and writes test and dependency reports under `artifacts/verification/`.

Promote the verified wheel, its CycloneDX inventory and the two-file checksum manifest together through your artifact store. Verify the manifest against a copy obtained from your trusted release channel. The inventory lists the resolved .NET runtime pack and NuGet package archives, their hashes and declared licenses. It lists PyArrow as a separately installed requirement. The audited reference deployment pins its Linux wheel in `scripts/runtime-linux-py312.lock`. Native libraries compiled into upstream packages share their parent component's inventory entry.

```bash
(cd dist && sha256sum --check repark_dotnet-0.100.0-py3-none-linux_x86_64.sha256)
uv venv --python 3.12 /opt/repark/releases/0.100.0
uv pip install --python /opt/repark/releases/0.100.0/bin/python --require-hashes -r scripts/runtime-linux-py312.lock
uv pip install --python /opt/repark/releases/0.100.0/bin/python --no-deps dist/repark_dotnet-0.100.0-py3-none-linux_x86_64.whl
/opt/repark/releases/0.100.0/bin/python -c 'from repark_dotnet import Session; s=Session(); assert s.createDataFrame({"k":[7]}).count()==1; s.close()'
```

Keep the previous validated environment and point the job launcher at a versioned Python interpreter. For rollback, drain active work. Follow the [0.86 writer compatibility procedure](iceberg-recovery.md#upgrade-or-roll-back-local-writers) before changing any Iceberg client. Re-run the smoke query and check a representative output against the last accepted result. Treat persisted table formats and resumable job checkpoints as versioned inputs when rolling back. Record the source revision, wheel digest, runtime wheel digest, job configuration and input snapshot for each deployment.

## Capacity and time limits

Set `max_memory_bytes` to bound simultaneously retained operator state, `max_spill_bytes` for live query spill, and `timeout_seconds` for each action. Put spill on a volume with sufficient free space and apply an OS-level memory limit to the job process group. Input pages, native Parquet decoding, output batches, CLR overhead and the Python consumer contribute to RSS. Concurrent actions each receive their own budgets. Size host capacity using representative queries and concurrency. `profile()` returns process peak working set, CPU time during bind/execution, estimated retained-state high-water marks, spill traffic and Parquet work. It is a separate execution. `tools/benchmarks/concurrency.py` runs concurrent native queries and checks results and cleanup at the configured load.

For example, eight 256 MiB query reservations and eight 1 GiB disk allowances can claim up to 2 GiB of tracked state and 8 GiB of live spill. Measure the additional working set and filesystem headroom on the intended host. A large result consumed with `collect()` also needs memory in Python. Use `with frame.iter_batches() as batches` to stream results and release a partially consumed query.

Clustered distinct-count runs with two physical Int32 columns and decimal group runs can [reuse Arrow IPC read buffers](../tools/benchmarks/spill-replay-and-reader-width.md#q21-in-one-worker). The reservation covers pool rounding. A reader keeps its page until the reducer advances or closes. Returning the page releases the query charge, while the shared pool may keep idle storage. Track worker RSS alongside pause time and the query profile.

For memory-sensitive Linux jobs, compare the [Arrow allocators](../tools/benchmarks/left-count-and-resident-joins.md#q21-worker-memory) in separate disposable processes. Set `ARROW_DEFAULT_MEMORY_POOL=system` in the test environment before starting Python and use `--expect-arrow-pool system` with `tools.benchmarks.tpch_cold_actions`. The flag verifies the worker after the final timed action. It leaves the pool unchanged. Check tail latency alongside RSS before adopting a job-specific override.

### Find expensive aggregate stages

`leftJoinCount` reports a [left join and grouped count](../tools/benchmarks/left-count-and-resident-joins.md#serial-q13) together. With spill enabled, the [bounded count](../tools/benchmarks/serial-scans-and-bounded-reductions.md#bounded-q20-and-q13) can stream right matches into a small table of left keys. Above that limit, [verified consecutive integer keys](../tools/benchmarks/oversized-counts-and-partial-pages.md#oversized-q13) can use up to four ranges. The first stays in memory and each later range spills only matching offsets with non-null payloads. A child `join` indicates the ordinary fallback. Inspect `spillRuns` and `spillBytesWritten` alongside the plan, since the range path can also write spill files.

Look for `filtered-group-keys` in `joinOrders` when a small dimension filters a [completed grouped build](../tools/benchmarks/left-count-and-resident-joins.md#parallel-q20). Compare `buildRows` and `buildStateBytes` on the corresponding entry in `joinDecisions`.

For a [bounded dimension join](join-planning.md#filtering-an-oversized-dimension), compare `joinFilterProbeRows`, `joinFilterRejectedRows` and `bufferedInnerJoinRows` with the build decision. A smaller build can eliminate spill runs while increasing the time to first output. For single-key decimal MIN or MAX, compare `partialAggregationInputRows` with `finalPartialRows` and check `partialOrderFallbacks` for late disorder. See the [bounded comparison](../tools/benchmarks/bounded-dimensions-and-decimal-scans.md#bounded-q2-and-q10).

Call `profile()` on a representative frame in a disposable environment. It executes the query again. Rank operators by exclusive time to find the work each operator performed itself.

```python
report = frame.profile()
for op in sorted(report["operators"], key=lambda item: -item["selfMilliseconds"]):
    print(op["id"], op["name"], op["rows"], op["selfMilliseconds"], op["selfAllocatedBytes"])
```

In 0.87 an aggregate can report source reads (`scanSource`), filter output (`scanFilter`) and expression evaluation (`aggregateArguments`) inside `scanPipeline`. Inspect the row counts to see how many rows reach the reducer. A fully fused operation or a reader serving cached data can bypass intermediate stages. Range reads contribute to the corresponding source operator. Operator IDs identify a specific bound plan and can change between releases.

Use `inclusiveMilliseconds` for time including inputs. Adding inclusive times across operators double-counts nested reads. Each operator reports managed allocations on the thread pulling its batches. The [benchmark timing guide](../tools/benchmarks/tpch.md#separating-startup-scanning-and-materialization) also measures first result latency and conversion to Python rows.

For ordinary aggregate projections and filtered string groups, `adjustedProductRows` counts rows evaluated by the decimal product loop. `reusedDecimalRows` counts the subset that read an earlier argument in the same batch. Two products on the same rows count twice toward `batchDecimalRows`. For example, a sum of discounted prices followed by a sum of those prices with tax can produce two product evaluations and one reuse per row.

Set `batch_decimal_expressions=False` to compare scalar execution. Setting `fuse_filtered_aggregate=False` alone can still select the product loop in the ordinary projection. A filtered scalar aggregate can use a separate fused evaluator with zero product rows. See the [ordinary projection measurements](../tools/benchmarks/decimal-arguments.md) and the [filtered group study](../tools/benchmarks/q1-q21-followup.md).

For an in-memory SUM of a decimal grouped by two integer columns, `pairDecimalGroupRows` counts input rows consumed by the [typed reducer](architecture.md#integer-pair-decimal-sums). It is zero on generic or ordered fallback. Compare with `Session(batch_decimal_expressions=False)` on the same input. This switch also disables other batch decimal optimizations. Both Python DataFrame interfaces expose `profile()`, which executes a separate action.

The native Python `DataFrame.profile()` response also contains `workerGc`. Embedded C# callers can set `EngineOptions.ProfileOperators` and read `QueryMetrics.WorkerGc` in the completion callback. Ordinary queries skip these samples. Older workers can omit the object.

| Field | Scope |
| --- | --- |
| `allocatedBytes` | Managed bytes allocated across all .NET threads during enumeration, including parallel kernels. The runtime samples precise totals twice. |
| `gen0Collections`, `gen1Collections`, `gen2Collections` | Changes in the runtime's generation counters. One collection can affect more than one counter. |
| `pauseMilliseconds` | Change in total GC pause time for the process. |
| `largeObjectHeapChangeBytes` | Signed difference between the latest completed GC snapshots available at entry and exit. Null when either snapshot is missing or the same snapshot covers both boundaries. |

The interval starts when enumeration begins and ends after iterator cleanup. It includes other work in the process and time between pulls. It excludes request parsing, plan binding and response serialization. No collection is forced. Heap snapshots may include changes since an earlier query. Keep native buffers, RSS, state quotas and spill separate. Never add operator bytes to the worker total.

For a single fully consumed scan, divide `allocatedBytes` by the input rows reported by `scanSource` to compare bytes per row. Record the denominator explicitly for plans with multiple scans, reuse or early termination. See the [Q1 comparison](../tools/benchmarks/q1-filtered-groups.md).

### Inspect worker compilation

Use `profile["workerJit"]` in Python or `QueryMetrics.WorkerJit` in C# alongside the GC sample. These counters use the same profiled enumeration boundaries. The fields `compiledMethods`, `compiledILBytes` and `compilationMilliseconds` are changes in the .NET runtime's process-wide compilation counters. IL bytes describe input to the compiler. Other threads can compile code concurrently. Do not subtract compilation time from wall time, add it to operator self time, or infer which method changed from a count alone. A zero delta can coincide with a change in the code already running.

A profile executes the plan again. To examine a reused worker, keep timing separate from the [repeated profiles](../tools/benchmarks/tpch.md#profile-a-reused-worker). Compare CPU and exclusive operator time in early and late windows. Check row counts, GC pause and spill before attributing a change to compilation. Older workers may omit `workerJit`.

### Session staging

Use `Session(max_staged_bytes=1 << 30)` or `SparkSession.builder.config("repark.maxStagedBytes", 1 << 30).create()` (legacy `qengine.maxStagedBytes` accepted as fallback) to limit live, session-owned Arrow IPC. The cap is optional. It applies independently of native memory and spill budgets. It excludes Python input objects, external files, durable checkpoints and Iceberg publication scratch.

Inspect `session.staging_metrics` or `spark.staging_metrics` for live `files`, `bytes`, their `peak_files` and `peak_bytes`, and the configured `max_bytes`. Replacing a view can temporarily require both inputs. A frame, captured SQL view or active result stream retains the inputs it still needs. Discard unused references and close streams explicitly. Source release follows Python object lifetime. Session close reclaims all remaining owned files. External input files are never removed by this mechanism.

## Manage local worker lifetime

Use a context manager or call `Session.close()`. The bundled CLI and a matching checkout reuse one worker per session by default. An overlapping action runs in its own temporary process so an open batch iterator cannot block another action. A host selected via `REPARK_CLI` (legacy `QENGINE_CLI` accepted as fallback) or PATH defaults to one process per action. Set `reuse_worker=True` only for a host that implements [worker framing](architecture.md#shared-wire-and-operator-contracts). Set it to `False` for strict process isolation. Create a new session after a fork.

A normal query error with a matching ID can leave the worker reusable. Early stream closure, lost framing and watchdog termination retire the worker. RePark .NET never automatically replays a failed request. A later action can start a fresh process. Profile counters reset on each request. For reused workers, `workerPid` identifies the process and `hostPeakWorkingSetScope` is `process_lifetime`. Budget for retained runtime memory while sessions are idle.

Each reused worker can retain one expanded logical plan between actions. Requests over 32 KiB bypass reuse. The serialized key is limited to 32 KiB and the expanded plan to 128 KiB. These are serialization limits, so allow additional memory for JSON metadata. The key includes the SQL or input plan, view bindings and the names of Parquet sources. Every action revalidates its options and binds current files and schemas. A profile reports `workerPlanReused` when the logical tree was reused. The cache holds no result batches. Close the session to release the worker and its cached plan, which may contain literals.

With the default `reuse_parquet_pages=True`, a reusable worker may also retain one source image of up to 8 MiB, including unprojected file bytes, and decoded pages for one projection. This applies to the [narrow grouped Parquet path](native-performance.md#filtered-integer-groups) with enlarged native reads and up to 1,024 row groups. The worker compares the entire file on each reuse. Budget separately for the persistent entry, capped at the smaller of 32 MiB and one eighth of `max_memory_bytes`, with at most `max_state_rows` decoded rows. Temporary comparison buffers use up to 128 KiB per participating reader. Process RSS also includes runtime and native allocations. Set `reuse_parquet_pages=False` to disable page reuse or close the session to discard all worker state.

The profile exposes `workerParquetCacheBytes` for the retained entry and `workerParquetReusedRows` and `workerParquetReusedGroups` for the current request. Replayed groups do not count as newly decoded row groups or column chunks. The query's `currentMemoryBytes` tracks operator state separately.

### Measure Parquet pulls and waits

Use `frame.profile()` to inspect work done by the native Parquet data readers. In C#, enable `ProfileOperators`. The following values are zero when operator profiling is off.

| Profile field | Interpretation |
| --- | --- |
| `parquetDecoderCalls` | Completed decoder pulls, including end-of-stream responses. A pair reader counts one pull per assembled batch and one completion check per exhausted group. Early close can leave a reader short of its final pull. |
| `parquetDecoderBatches` | Non-null batches returned by those pulls, before slicing for the consumer. |
| `parquetDecoderRows`, `maxParquetDecoderBatchRows` | Total physical rows and the largest physical batch. Repeated scans and read-ahead can include rows the consumer never sees. |
| `parquetDecimalRows` | Physical rows decoded by the [fixed-width decimal reader](../src/RePark/Storage/Parquet/ParquetFixedWidthRead.cs) before predicates. A batch with multiple decimal columns contributes its row count once. |
| `parquetPairRows` | Physical rows before predicates from the [parallel integer pair reader](../tools/benchmarks/parallel-parquet-pairs.md) or the [serial key and two dates reader](../tools/benchmarks/oversized-counts-and-partial-pages.md#serial-scans). Each row counts once per scan. A sparse membership key alone is excluded. |
| `parquetDecoderMilliseconds` | Sum of elapsed time inside the pulls, including I/O. Pair pulls include physical reads, null expansion and Arrow buffer construction. Concurrent readers can overlap. |
| `parquetReaderWaitMilliseconds` | Time the driver spent waiting on incomplete parallel reader channels. Serial reads have no channel wait. |

These counters exclude footer setup, replay of already decoded pages, low-level selective payload gathers and separate Iceberg delete-file reads. A late-materialized scan counts the Arrow predicate batches. The driver collects parallel job totals after joining the readers, including work completed before cancellation. A row group can require many pulls and a single pull can span several groups. Compare batch counts and rows with `parquetColumnChunksRead` and `maxParquetReadersPerScan`. Adding reader wait to pull time would double-count overlapping work.

An exhaustive pinned scan can pull several logical batches together. The [sizing rule](../src/RePark/Storage/Parquet/ParquetParallelScan.cs) requires parallel readers, no predicate or prefix verification, one to three fixed-width integer, date or Decimal128 fields and a logical size between 4,096 and 16,384 rows. It caps one pull at eight logical batches, 65,536 rows and an estimated 2 MiB. Estimated payload for the reader slots and driver together must fit one thirty-second of available state memory. Consumers still receive logical slices. The estimate excludes native decoder workspace and retained downstream views. Compare worker and process-tree RSS alongside tracked state when changing reader counts.

On little-endian hosts, a local parallel scan can decode flat projections of two to six Int32, Int64, Date32 or Decimal128 columns into pooled Arrow buffers. This path requires at least one decimal and all decimals must use physical Int64 storage. The reader expands optional values from the end, clears null slots and sign-extends unscaled amounts in place. It preserves precision and scale. AVX2 hosts expand four unscaled amounts per step and handle the remaining values individually. Other supported hosts use the scalar loop. The Arrow arrays own their buffers, so a returned slice survives the next rental. Coalesced reads, enlarged batches, Iceberg scans, sparse probes, verified prefixes and incompatible schemas keep their existing readers.

The [mixed reader](../tools/benchmarks/bounded-dimensions-and-decimal-scans.md#serial-cpu-and-variability) accepts up to seven columns, with one or two strings, at least two Int64-backed decimals and at least one integer or date. It keeps strings in native Arrow batches and advances the numeric readers by the actual length of each text batch. Both serial and parallel scans count these rows once in `parquetDecimalRows`. Serial scans can also decode two integer keys and one decimal directly. Check `parquetLateDecodedValues` separately for sparse probes.

This path supports 1,024 to 8,192 rows per batch. All reader scratch together must fit one sixteenth of available query memory. At the maximum batch size each reader reserves 146 KiB. Four idle builders can retain up to 512 KiB of payload per worker after the readers finish. The ordinary Arrow pool and scan queues are separate. See the [first-batch and GC results](../tools/benchmarks/decimal-readers-and-first-actions.md#parquet-reads).

When replaying a filter mask on two Int64 columns, the [selection code](../src/RePark/Arrow/SelectionOutput.cs) can reserve one builder per enumeration. At 1,024–8,192 rows the builder needs at most 64 KiB and must fit one sixty-fourth of available state memory. Contiguous selections keep their shared slices. For other selections, each null-free column gets its own reference-counted Arrow buffer. A column with nulls uses the usual gather. See the [Q21 worker measurements](../tools/benchmarks/bounded-counts-and-replay.md#q21-long-sessions).

For short wide local filters with at least two row groups per requested reader, the engine can [reduce the reader count](../tools/benchmarks/spill-replay-and-reader-width.md#q6-reader-scheduling) to fit an extra batch per reader within one thirty-second of available state memory. Each extra slot is capped at 1 MiB. If fewer than two readers fit, the scan stays serial. Check `maxParquetReadersPerScan`, `peakParquetQueuedBytes` and worker CPU when raising the configured maximum.

For enlarged local parallel pulls, try `Session(buffer_parquet_input=True)` in Python or `EngineOptions.BufferParquetInput` in C#. The wire option is `options.bufferParquetInput`. It enables a 64 KiB native input buffer to read compressed data incrementally. The default is off. Serial scans, ordinary pulls, captured worker images and remote streams keep their existing behavior.

Check `maxParquetInputBufferBytes` in the profile. Zero means no reader used the option during that action. A value of 65,536 gives the largest configured buffer size on any reader. Native page reads can exceed that size. Each reader may open several streams, so measure total worker memory and CPU before enabling this option.

### Attribute Parquet memory in a profile

Use `frame.profile()` on the same plan and inputs as the timed action. A profile executes the plan again. Its additional bookkeeping can change allocation and timing. Use ordinary actions to compare latency.

| Scope | Fields | How to read them |
| --- | --- | --- |
| Local input | `parquetInputProfiledReaders`, `parquetInputReadCalls`, `parquetInputReadBytes` | Readers opened, completed reads and bytes returned, including metadata on those readers and repeated ranges. Reader reuse across key ranges counts each reader once. |
| Largest input reads | `maxParquetInputReadRequestBytes`, `maxParquetInputReadBytes` | Largest requested length and largest returned length, which can differ after short reads. |
| Native reader pool | `parquetReaderPoolAllocations`, `parquetReaderPoolAllocatedBytes` | Count and cumulative bytes through one query-local ParquetSharp proxy pool. The total includes allocations already freed. |
| Live native allocations | `peakParquetReaderPoolBytes`, `currentParquetReaderPoolBytes` | Simultaneous high-water mark and outstanding bytes after the readers close, before the proxy is disposed. |
| Parallel scan queues | `parquetQueuedBatches`, `parquetQueuedBytes` | Cumulative successful publications and their Arrow buffer lengths across all parallel scan channels. Includes ordinary and enlarged batches, children and dictionaries. Shared buffers can count more than once. |
| Queue occupancy | `peakParquetQueuedBatches`, `peakParquetQueuedBytes`, `currentParquetQueuedBatches`, `currentParquetQueuedBytes` | Independent maxima and final occupancy from publication until driver dequeue or cleanup. Excludes decoder-local and already returned batches. |
| Arrow parents | `parquetSlicedParents`, `peakParquetSlicedParents` | Physical parallel batches split by the driver, and the maximum number concurrently owned by the driver or its slices. |
| Parent payload | `peakParquetSlicedParentBytes`, `currentParquetSlicedParentBytes` | Sum of exposed buffer lengths across live parents at peak and at the final snapshot. Each parent counts once even when several slices retain it. A returned slice may outlive the snapshot. |

Input and native pool counters cover enlarged parallel local reads through the pinned file handle. They exclude planning reads, cached worker images, remote streams and ordinary pulls. Zero profiled readers means no eligible reader opened. Stream bytes can come from the OS page cache. The pool sees only allocations made through its reader properties. Arrow parent counters start when the driver takes a batch for slicing and exclude the producer queues.

Queue measurement synchronizes publication and dequeue only in profiles. A final zero can coexist with a live returned slice. Check the [queue and residency study](../tools/benchmarks/reader-queue-and-retention.md) for an example of the difference between cumulative transfer and simultaneous occupancy.

Keep these measurements separate. A native allocation and an Arrow view can describe overlapping memory. Compare them with process RSS and the independent operator state budget. None of these counters changes memory admission or spill policy.

## Correlate and recover a failed action

The Python logger `repark_dotnet.query` (legacy `qengine.query` in earlier builds) emits one INFO record when an action ends. Route its `query_id`, `query_action`, `query_status` and `elapsed_ms` fields to your structured log collector. It omits query text, source paths, literal values and output data. Exceptions can include field names and filesystem paths. `QueryError.query_id`, a live batch iterator's `query_id` and the profile response's `queryId` identify their respective actions. Each new action receives a fresh ID.

| Outcome | Operator action |
| --- | --- |
| `resource_limit` | Check which row, state or disk limit the exception identifies. Examine spill and RSS on comparable input. Change the plan, partitioning or job allocation before retrying. |
| `deadline_exceeded` or `cancelled` | Discard partially consumed outputs. The Python watchdog can kill a child blocked in native code or output I/O. The parent removes its private action spill directory when the stream closes. |
| `division_by_zero`, `numeric_overflow` or `invalid_query` | Inspect the schema and checked expression. Replaying the same query on the same input reproduces a deterministic error. |
| `io_error` or `host_failed` | Check disk capacity, permissions, filesystem health and the OS job log. Confirm that the input version is still available before replaying a read-only action. |
| `invalid_response` | Check the deployed host and client against the approved wheel digest. Discard the partial IPC stream. |

Before publishing a file, the client verifies the Arrow end marker, absence of trailing payload and either a matching worker acknowledgement or a successful standalone host exit. Single-file writers flush and sync output before publication and sync the parent directory on POSIX. A directory sync error after rename or link has an uncertain durability outcome. Inspect the published path before retrying. Each action's spill directory sits below the caller's spill root. On abrupt loss of the Python supervisor or the host machine, drain that job's workers before reclaiming its abandoned temporary directories. Assign a distinct root per supervised job so other jobs can continue uninterrupted.

## Operate remote reducers

Install the same wheel on the coordinator and every worker. Configure a private scratch root and a worker identity per host. Protect the coordinator checkpoint on a POSIX filesystem with enough capacity for immutable maps, exchanges and outputs across both sides of a join. The worker and coordinator authenticate using mutual TLS. Resource limits apply per attempt. Size total capacity for all concurrent attempts and the durable checkpoint separately. The worker startup probe exercises native Arrow execution, including UTF-8 and decimals. Minimal Ubuntu images require ICU.

After a worker interruption, restart its service and rerun the same job against the original checkpoint. The coordinator verifies winners and checksums before scheduling outstanding work. Check each reducer's input rows and bytes for skew. Compare their sum with the source row counts for each input side. The [deployment contract](remote-reducers.md) and [two-host drill](cluster-drill.md) describe certificates, bounded transfers and the failure/restart procedure.

## Promotion scope

The release evidence applies to trusted, single-tenant Linux batch jobs using durable local coordinator storage and explicitly provisioned workers. Suitable first consumers include nightly reconciliations and versioned Parquet transformations where the result can be checked against the existing production query. Set an explicit input snapshot, deadline, spill allowance, output-file cap and retention policy. Before routing the schedule to a new release, run the same business inputs through both implementations, compare schemas and decimal totals, interrupt a staging job and confirm a successful replay. Measure peak working set, simultaneous disk use and completion time on the intended storage.

Replicated coordinator failover, multi-tenant services and stateful event-time processors have separate acceptance requirements. Site operators own identity, filesystem encryption and backup, artifact signing and deployment approval. A lost acknowledgement after an ordinary snapshot commit can be resolved through a fixed expected version and a caller-supplied commit ID. Pipeline transactions and job winners carry their own replay identities.

### Selective Parquet reads

For a single safe filter on an eligible local Parquet scan, RePark .NET can read predicate columns first and skip spans of unwanted payload values. The cost check currently requires at most 1/64 estimated matches in a row group. Estimates only select the reader. Every retained row still passes the full predicate. Unsupported types, insufficient scratch memory and less selective groups use ordinary Arrow decoding. Iceberg delete application keeps its existing reader.

An eligible [parallel inner join](join-planning.md#selecting-parquet-payloads-with-an-inner-join) can also read a fact key first and select payloads with a completed bitset. The join still checks every returned row. Use `Session(late_parquet_materialization=False)` for a control run. Independent footer pruning can also use a supported necessary conjunct when the entire predicate is safe to evaluate.

| Profile counter | Meaning |
| --- | --- |
| `parquetLatePredicateRows` | Input rows processed by a selective predicate or join key reader. Groups that switch back to the ordinary projection contribute zero. |
| `parquetLateMaterializedValues` | Selected payload positions across columns, including nulls. |
| `parquetLateDecodedValues` | Positions returned by native payload reads, including nulls and gaps between nearby matches. |
| `parquetLateSkippedValues` | Payload positions skipped explicitly or left in an unread suffix. |
| `parquetLateReadCalls` | Successful native payload `ReadBatch` calls. |
| `parquetLateSkipCalls` | Successful native payload `Skip` calls. Unread suffixes require no call. |

The ordinary Arrow decoder timer includes key batches and any dense retries. It excludes the separate native payload calls. Compare end-to-end time and process CPU when switching paths. Native readers may decompress pages while skipping values, so these counters cannot tell you how many bytes came from storage.
