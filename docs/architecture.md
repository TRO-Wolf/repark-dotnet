# RePark .NET architecture

RePark .NET is a C# analytical engine with a lazy Python DataFrame API. The reference workload is filtering, joining and aggregating typed tables from a notebook or batch job. Interactive actions use a local native process. A checkpointed batch job can distribute grouped aggregations and equijoins to explicit reducer hosts. Append-only snapshot pipelines advance through immutable versions. PySpark 4.3 is the comparison surface. Compatibility applies to individual operations, types and observable semantics.

## Source map

Start at [Session](../python/repark_dotnet/session.py) for input handling and [QueryEngine](../src/RePark/QueryEngine.cs) for native execution. C# files share the `RePark` namespace so internal folder moves leave caller imports unchanged.

| Area | Ownership |
| --- | --- |
| [Python API](../python/repark_dotnet/) | Lazy DataFrame, Polars-style entry points, safe SQL parameter binding, host transport, sessions, and the PySpark façade |
| [Iceberg](../src/RePark.Iceberg/) | Iceberg v2/v3 catalogs (SQLite, REST, AWS Glue RPC/REST, AWS S3 Tables + Control Plane), SigV4/S3 FileIO, Puffin DVs, manifests, planning, evolution, refs/WAP, metadata tables, maintenance inventories, and recovery. Zero PyIceberg dependency. |
| [Technical Analysis (`RePark.Ta`)](../src/RePark.Ta/) | Pure-C# zero-dependency TA-Lib 0.4/0.6 engine (`TaRegistry`, 100 indicators + 61 `CDL*` candlestick patterns) consumed by `IndicatorWindow` in `src/RePark/Operators/Windows/` and exposed via `repark_dotnet.ta`, `Column.ta`, `spark.sql.functions.ta_*`, and Spark SQL `OVER (...)`. |
| [Native engine](../src/RePark/) | `Sql` and `Expressions` bind plans (including branchless batch calendar projection, binary `length`/`octet_length`, and `CAST(struct AS STRING)`). `Sql/Statements` parses Spark SQL statements for the CLI host and Spark Connect. `Arrow` owns batch access. `Operators/{Aggregates,Distinct,Joins,Sort,Windows,Common}` implements relational operators (including unboxed `int`-handle hash joins with direct ordered integer/pair probes and unmanaged match IDs, pooled `DecimalGroups`/`IntegerPairCounts`, unboxed `CompositeGroupAggregate` with integer `COUNT(DISTINCT)`, and zero-copy/SIMD `IndicatorWindow`). `Streaming` executes native single-pass `streamingStateStep` aggregate and deduplication micro-batch state transitions. `Execution` manages quotas, cancellation, and spill. |
| [Storage](../src/RePark/Storage/) | Parquet/Avro scanning, direct-buffer late materialization, and pruning (null, prefix, `Float32` cast, and `FixedSizeBinary`), Iceberg v2/v3 readers and MoR/CoW writers, snapshot manifests, and pipeline planning |
| [Distributed plans](distributed-plans.md) | Python schedules and checkpoints stages. [Native shuffle](../src/RePark/Shuffle/) partitions input by key. |
| [CLI](../src/RePark.Cli/) and [Connect](../src/RePark.Connect/) | Bundled native host and Spark Connect 4.3 gRPC service (`--listen`, TLS, fail-closed `--token-policy` RBAC, bounded `ReattachExecute`/`ReleaseUntil`, `WriteOperationV2` with predicate `overwrite`, CTAS, `ALTER TABLE` DDL, `TRUNCATE`, `SHOW TBLPROPERTIES`, `MERGE` source aliases). [`Statements`](../src/RePark.Cli/Statements/) resolves catalog tables and executes SQL statements |
| [Tests](../tests/) and [integration scripts](../scripts/) | Correctness, parity, installed-wheel checks, AWS/Java V3 interop verifiers, endurance soaks, and resource monitoring |

Import `Catalog` from `repark_dotnet.iceberg` and `drain_appends` from `repark_dotnet.iceberg.pipeline`. The earlier `repark_dotnet.iceberg_pipeline` path remains available. The public `Catalog` and `NativeCatalog` names refer to the same class.

Run [Python quality checks](../scripts/check_python.sh) from the repository root with `scripts/check_python.sh`. Use [release verification](../scripts/verify_release.sh) for core changes and the [integration matrix](../scripts/spark/README.md) for changes crossing an adapter boundary.

## From API call to result

```mermaid
flowchart TD
    accTitle: RePark .NET analytical query execution
    accDescr: DataFrames and SQL bind to native Arrow operators. Hash maps write durable bucket files. Local or remote C# reducers commit results independently and the coordinator resumes unfinished work.
    API[Python DataFrames or SQL] --> BIND[C# binding and physical planning]
    SRC[Arrow IPC or projected Parquet scan] --> EXEC[Arrow batch execution]
    BIND --> EXEC
    EXEC <--> SPILL[Quota-controlled spill]
    EXEC --> OUT[Arrow result stream]
    OUT --> SNAP[Parquet snapshot commit]
    SNAP -. next append epoch .-> API
    subgraph batch[Trusted batch coordinator]
      JOB[Immutable input partitions + job fingerprint] --> MAP[Local native hash maps]
      JOB --> GENERAL[Partition SQL maps and ordered IPC exchange]
      GENERAL --> GLOBAL[One global C# reducer]
      MAP --> EX[Durable Arrow exchange per bucket and input side]
      EX --> LOCAL[Local C# reducers]
      EX --> TLS[Bounded transfers over mutual TLS]
    end
    TLS --> REMOTE[C# aggregate or equijoin on each reducer host]
    LOCAL --> WIN[Validated per-bucket winners]
    REMOTE --> WIN
    WIN --> DONE[Complete job manifest]
    GLOBAL --> DONE
    EX -. reuse committed partitions on restart .-> WIN
```

A Python transformation builds an immutable plan. An action submits one plan with its referenced sources to a C# host. SQL resolves session table names into the same plan operators. Analysis walks from the leaves, binds each expression against its input schema, resolves aggregate return types, and rejects ambiguity or unsupported operations before publishing result bytes. Physical operators expose a schema even when the result has zero rows. A driver can consume the stream incrementally or explicitly collect it.

### Runtime and data contracts

* Toolchain is .NET SDK 11.0.100, net11.0 and C# 15. Apache.Arrow for .NET is pinned to 23.0.0. PyArrow interoperates through the Arrow IPC stream format.
* A Python session can reuse one private CLI process over stdin and stdout. Each request describes the entire query and its sources. Execution returns one Arrow IPC stream, explain returns text, and profile returns JSON after draining the result. Local paths and requests belong to a trusted caller. The worker can reuse decoded Parquet pages. The client supplies its session bindings for each request.
* Each Python session owns private temporary files for registered in-memory tables. Sources are Arrow IPC streams or local Parquet files with unique field names. ParquetSharp decodes selected Parquet columns into Arrow batches inside the host. The Python writer encodes Parquet outputs with PyArrow. The C# engine owns relational execution. Closing a session releases its staging files. The CLI can also query caller-owned IPC streams directly.
* Operators consume Apache.Arrow.RecordBatch objects and hand ownership of each output batch to their consumer. Batches flow on demand. Projection, filtering and limits can pipeline. A limit can stop an upstream scan early. Grouping retains state per group, an inner hash join can build either input, and in-memory sorting buffers its input. Operators share a retained-state byte budget. A spill directory enables external sort and ordered limits, adaptive grouping with stable sorted overflow, and partitioned hash joins with bounded replay of oversized partitions.
* Supported Arrow types include null, int32, int64, float32, double, bool, UTF-8, binary, decimal128, date32, timestamps, lists, maps, and structs (including `Float32`, `BinaryType`, and supported `StructType` values as comparison, grouping, join, and sort keys). Column names are case sensitive. Null predicates never pass a filter, null equi-join keys never match, grouping coalesces null keys, and COUNT(*) counts every row. Counts and integer sums use Int64. MIN_BY and MAX_BY retain the payload of the first row at the best non-null ordering value. Their state tracks both the order and payload, including a winning null payload. Empty ungrouped aggregates emit one row. Ascending sort puts nulls first, descending puts them last, and NaN sorts above finite numbers. Equal sort keys have unspecified relative order.

### An example execution

For the top five teams by sales, the scan yields batches of team and amount columns. A filter on an integer column can compare whole SIMD lanes for batches without nulls. The hash aggregate keeps one accumulator per qualifying team, then emits team totals. The ordered limit keeps five rows in a heap and releases its input batches. Python receives the output schema followed by the result batches. A memory-only query exceeding its group cap fails with `resource_limit`, even when its final result is five rows. The upstream aggregation and downstream heap have different memory requirements.

In the local implementation, pass-through projections and contiguous filter results share Arrow buffers and retain their batch owners. Sparse filters gather selected rows into new arrays. Arrow IPC crosses a process boundary and incurs serialization and I/O. Each action reevaluates its plan. A session normally reuses its private worker. With `reuse_worker=False`, each action starts a fresh host. Repeated actions on a staged Python input reuse its IPC file.

## Shared wire and operator contracts

The bundled CLI and the checkout support `--worker`. Each request starts with a signed little-endian 32-bit length (1 through 4 MiB), followed by a UTF-8 protocol v3 envelope with a UUID. Response lengths use the same integer encoding. Positive lengths carry up to 64 KiB of payload each. Zero ends a successful response and precedes the 36 ASCII bytes of its hyphenated query UUID. A negative length gives the byte count by magnitude of a terminal JSON error (up to 64 KiB) with `queryId`, `code` and `message`. Errors can follow partial data. Arrow consumers check the IPC end marker, absence of extra payload and matching success ID. Closing stdin at a request boundary shuts the worker down.

The standalone CLI still accepts one JSON request terminated by EOF, returns unframed output and reports failures on stderr. The 0.24 Python client sends protocol version 3 and a UUID per action. The host also accepts version 1 and 2 clients. A query envelope includes `version: 3`, `queryId`, `action: "execute" | "explain" | "profile" | "analyze" | "parseSql" | "sqlStatement" | "streamingStateStep"`, `sources: {name: absoluteIpcStreamPath}`, and exactly one of `plan` or `sql`. A source may also be described by `{"format":"parquet","path":"/absolute/file"}` for direct SQL. Optional `options` include positive `batchSize`, `maxStateRows`, `maxMemoryBytes`, `maxSpillBytes`, a per-action `timeoutMilliseconds` and an existing absolute `spillDirectory`. Omit the directory to use memory-only sort. The optional `executionParallelism` (1–8, default 1) controls [eligible grouping and sort operations](adaptive-aggregation.md#parallel-grouping-and-sorting). The `batchPredicates` flag (default true) enables typed date, decimal and string filter masks. Two independent options, `joinPredicatePushdown` and `batchJoinProbe`, default to true for [eligible inner joins](join-planning.md#filtering-inputs-before-an-inner-join). The optional `bindings` object maps request-local IDs to plans. A `ref` node refers to an ID and a `sql` node can capture named views through these references. This preserves a session snapshot while serializing shared subplans once. The reader limits request size to 4 MiB and bounds plan expansion. A nonzero exit writes a JSON error with `queryId`, `code` and `message` on stderr. Consumers discard partial results on failed actions. Streaming consumers can observe a failure after earlier batches.

### Inspect a worker after execution

The optional version 3 `workerRuntime` action takes a UUID and ordinary request timeout. Only a persistent worker accepts it. The JSON result includes `workerPid`, `scope` set to `process_lifetime`, `workerGc` and `workerJit`. The [first-action diagnostic](../tools/benchmarks/tpch-cold-actions.md#worker-runtime-totals) can request totals after the final action or use separate [per-action observations](../tools/benchmarks/tpch-cold-actions.md#per-action-runtime-changes) on a prestarted worker. It runs no plan. This request reports cumulative process counters through observer dispatch. Normal queries need no extra request. The independent [Parquet profile counters](operations.md#measure-parquet-pulls-and-waits) describe a single action.

The version 3 `workerMemory` diagnostic uses the same persistent-worker envelope. A `process_snapshot` response carries the PID, current and peak process working set, a managed estimate without a forced collection, the most recent GC's heap and commit counts in bytes, and the default ParquetSharp pool backend and allocation counters. The fields are sampled in sequence. The default pool can serve several readers and other consumers. It excludes memory obtained outside that pool.

Omit `releaseUnused` or set it to `false` for observation only. An explicit boolean `true` requests one best-effort `ReleaseUnused()` on that process's default pool before sampling. The response records the request and call duration. This can affect subsequent allocations across the worker. The [Q18 diagnostic](../tools/benchmarks/reader-queue-and-retention.md#worker-residency) uses disposable workers. Ordinary requests and profiles never request this operation.

### SQL statements

`SparkSession.sql` sends Spark SQL text to the native host with the session context: registered catalogs and their write grants, the current catalog and namespace, captured temporary views, the WAP branch and the partition overwrite mode. Python keeps no SQL grammar. It routes by the first keyword only, so that a query in a session without catalogs stays lazy and sends no request.

A `sqlStatement` request runs in phases.

* `plan` runs in the session worker's environment, in the worker when one is running. It only reads: any request that could change a catalog is refused there. A query returns its bound plan. Catalog tables are pinned, and placeholders mark the views and Iceberg sources that the client materializes as session-owned sources. A read-only statement such as SHOW, DESCRIBE or USE runs there and returns an Arrow result plus the session changes to apply. A catalog registered with its own host environment is never read in the plan: the reply names it, and the client plans the query, or runs the statement, in that catalog's host. A query that needs catalogs from two environments is rejected. For a write, the plan either names the catalog whose environment must host it, resolved by the same rules as the target table, or prepares it. INSERT, DELETE, UPDATE, MERGE, ALTER and CTAS without a write order do every read in the warm worker and return their one guarded commit request.
* `execute` runs a whole write in a dedicated host started with the catalog's environment. `commit` submits a prepared commit there after checking that it targets the statement's table under the statement's operation ID.
* `fence` runs after a host failure. The plan marks a statement `reconcilable` when it commits under the statement's operation IDs: table writes, ALTER and the committing CALL procedures (`rewrite_data_files`, `rollback_to_snapshot`, `set_current_snapshot`, `rollback_to_timestamp`, `cherrypick_snapshot` and `fast_forward`). For those, the fence phase fences every operation ID the statement could have used on a local catalog, and the client raises `CommitUnknown`. It does the same when a reconcilable statement's reply is malformed. Any other statement reports the host failure itself. After a commit, a failure to invalidate the worker's cached table head is ignored, so an acknowledged write never reports an error that a retry would apply twice.

Each catalog step is the request the earlier Python catalog API sent, dispatched in-process to the same handler. Receipts are validated with the same rules before they are trusted. The first commit uses the client's operation ID, so a MERGE `commit_id` keeps its retry identity. Later commits derive stable IDs. Statement errors carry codes that the client maps to `ValueError`, `NotImplementedError`, `KeyError`, `PermissionError` and `TypeError`.

The CLI advertises additional actions through `--identity`. For a native Iceberg range scan, the client sends `parquetGroups` with pinned local footer paths and predicates. C# returns one list of safely excluded row groups per file. Execution checks those decisions again before consuming the staged column chunks. [Native scan details](iceberg-native.md)

| Plan operator | JSON fields in addition to op |
| --- | --- |
| scan | name of IPC source, or catalog source with declared format |
| parquet | name of a local Parquet source |
| snapshot | name of an immutable version manifest, with optional digest and first fragment index |
| project | input, columns (ordered list of {name, expr}) |
| withColumn | input, name, expr. Replace in place or append a new field |
| drop | input, columns (names to remove) |
| distinct | input (group by every field) |
| filter | input, predicate |
| limit | input, count |
| aggregate | input, keys (column name strings), metrics (list of {name, fn, column? or expr?, orderBy? or orderExpr?}). fn is count, sum, avg, min, max, min_by or max_by. Omit column/expr for count(*). Only min_by/max_by require a second argument, given by orderBy (source column name) or orderExpr (scalar expression). Never supply both forms of an argument |
| maskedAggregate | Internal local operator. Fields include input, key, mask, labels, labelColumn, metrics, optional subsetMask and flag. Mask bits select overlapping groups. A metric can filter on flagValue and subsetValue. Metric arguments must be source columns |
| sort | input, keys (list of {column, descending}) |
| join | left, right, keys (shared column name strings), how (inner, left, left_semi or left_anti). Inner and left append right non-key fields and reject duplicate output names. Semi and anti return shared keys then remaining left fields |
| union | left, right (union all by position, same types) |
| sql | text, optional views (map of names to captured plans) |
| ref | id (look up a plan in the envelope bindings) |

Expressions use {col: name}, {lit: scalar}, or {op, left, right}. Binary ops are eq, ne, lt, le, gt, ge, add, sub, mul, and, or. Unary ops including negate, isnull, isnotnull, not, length, trim, upper, lower, year, month and dayofmonth use {op, arg}. A conditional uses `{"op":"if","arg":condition,"left":value,"right":fallback}`. Both result branches bind to a common type. Each row evaluates only its selected branch. SQL lowers its supported grammar to these shapes. Python never sends executable code. Unknown versions fail before operator dispatch. New optional features require explicit capabilities or a new protocol version before independent clients depend on them.

The C# core exposes `Relation(Schema Schema, Func<CancellationToken, IEnumerable<RecordBatch>> Read)`, `EngineOptions` (batch size, row cap, memory cap, optional spill directory and disk cap), and `QueryEngine.Bind(JsonElement plan, IReadOnlyDictionary<string,string> sources, EngineOptions options)` returning a Relation. Stateless planning dispatches blocking and binary operations to `RelationalOps.Bind(JsonElement node, Func<JsonElement, Relation> bind, EngineOptions options)`. The CLI owns request validation, view expansion, adjacent-limit folding, cancellation and result serialization. The core library exposes the SQL parser for embedding. By default a sort immediately under a limit uses a bounded Top-K heap when the limit fits the row cap. With spilling enabled, the ordered-limit executor can truncate sorted runs and merges to the best K rows.

The masked aggregate consumes ascending, non-null Int32 or Date32 keys and up to 31 distinct group labels. Membership and subset columns are non-null Int32 and the optional flag is non-null Boolean. Subset bits must also be membership bits. A row with no membership contributes to no groups. Labels share accumulators until their update histories diverge. The retained-state budget covers both active accumulators and completed groups waiting for an output batch. With variable-width payloads, the next group and buffered results can together reach the limit even when each group fits individually.

The native `shuffle` action accepts key names and a reducer count and writes one Arrow IPC stream per bucket under the attempt root. Its versioned partition hash uses typed values, including decimal scale, nulls, NaNs and signed zero. Both sides of a distributed equijoin use the same hash and reducer count. [Hash contract](shuffle-hash.md)

### Local resource accounting, spill and Parquet

Each enumeration creates its own query accounts. Nested operators reserve from the same memory and disk allowances. The C# embedding API accepts an optional `Action<QueryMetrics>` in `QueryEngine.Bind`. It receives final counters on exhaustion or disposal after execution starts. The CLI profile action adds output rows, batches and elapsed execution time. Its `arrowScans`, `arrowBatchesRead` and `arrowRowsRead` counters track IPC stream scans and physical input before logical batch slicing.

Memory estimates include retained Arrow buffers and their parent batches, row indexes, hash table and accumulator state, variable-width key payloads and ordered candidates. Native codec buffers, transient expression allocations, input and caller-owned result batches and CLR overhead are outside this budget. A complete process-level memory admission controller remains future work.

The [general external sorter](../src/RePark/Operators/Sort/StatefulExternalSort.cs) checks buffers of at least 64 rows before sorting. It compares adjacent rows in the requested order, including null placement, secondary keys and the original position for ties. The first inversion triggers a full sort of that buffer. An ordered buffer still goes through the same output, spill and merge steps. The profile counter `presortedRunRows` counts rows in buffers that passed the check. A top-k query can retain and check the same row more than once.

For materialized string keys, the [scalar comparator](../src/RePark/Arrow/ArrowValues.cs) skips the shared UTF-16 prefix. If the first differing code unit is a surrogate on either side, it compares Unicode scalar values from the start to handle pairs that cross the prefix boundary. This preserves UTF-8 byte order, including supplementary characters.

The external sorter creates private Arrow IPC runs, then merges two at a time. It keeps at most one pending run per merge level and bounds merge-reader frames. Writes reserve disk bytes including IPC headers and padding. Committing a successor run permits deleting its input files and releasing their reservations. Success, cancellation, I/O failure and early disposal release operator-owned files. Python owns an additional private per-action directory that it reaps after a killed worker. Operators embedding the CLI directly should reclaim orphaned action directories after abrupt process or machine loss.

The C# scan uses the Parquet footer to map top-level logical fields to physical column ordinals. Projection and aggregate pushdown include the columns required by residual filters. Only complete, supported signed-integer comparison predicates with usable statistics can eliminate a row group. Checked expressions and later filters retain their original evaluation order. Constant projections and plain `COUNT(*)` can obtain row counts directly from metadata. Single-file and versioned table scans use the same native Parquet reader. Tables pin a manifest and validate fragment schemas. The [Iceberg adapter](iceberg-native.md) pins v2 snapshot inputs before native Parquet execution. [ParquetSharp Arrow reader](https://g-research.github.io/ParquetSharp/guides/Arrow.html)

The [aggregation path](adaptive-aggregation.md) bounds resident groups and can combine repeated keys before sending overflow rows to the ordered reducer. For common decimal expressions, batch evaluation resolves typed Arrow buffers once for the projection. Short string groups can reuse cached accumulator references. A grouped COUNT(*) over DISTINCT can use one ordered reduction with a compact integer-pair sorter.

The [join planner](join-planning.md) orders eligible inner joins, propagates intermediate row bounds and chooses build sides for both resident and spill-capable inner joins. Range predictions from Parquet statistics and lookup predictions for intermediate results guide spill costs. The engine checks actual memory, disk and row limits during execution. An eligible downstream resident join can filter dimension rows before an earlier join. Spilled inner and semi joins can reject definite misses with a bounded Bloom filter before writing probe partitions. Estimates come from local Parquet footers and private IPC staging counters. The execution profile records the chosen side and measured hash state.

The [0.12 execution plan](history/performance-0.12.md) describes projected semi/anti joins, integer membership, checked SIMD reductions and bounded local Parquet readers. The optimizer keeps join keys through the probe and gathers only columns still needed by filters and the consumer. Parallel scans use a shared open file handle, independent decoders and bounded queues. The iterator drains each group in order and joins producers before releasing readers. The iterator thread alone updates query accounts.

### Durable batch jobs and incremental processing

The local job coordinator launches a bounded number of native SQL workers and publishes immutable Arrow IPC outputs per partition. A global worker can reduce the ordered exchange. Query, input and runtime fingerprints govern replay. The Parquet snapshot format stores immutable fragments and version manifests. A pipeline can atomically commit the transformed rows from one append epoch together with its checkpoint. [Partition jobs](jobs.md), [Snapshot commits and pipelines](snapshots.md)

A partitioned job runs one native hash map per input on the coordinator host. The coordinator assembles immutable, checksummed bucket streams in input order and submits each bucket to an independent reducer. A join has a stream per input side. Local reducers open those files directly. Remote reducers receive bounded TLS uploads, execute the supported C# operator and return an Arrow stream. Each stage records its winning attempt on the coordinator filesystem. Restart with the same inputs, runtime and checkpoint to resume. Losing the coordinator disk requires restoring the checkpoint or rebuilding it from the inputs. [Grouped shuffle](grouped-shuffle.md) · [Partitioned joins](partitioned-join.md) · [Remote execution](remote-reducers.md) · [Recovery drill](cluster-drill.md)

## Filtered scans

With `batch_predicates` enabled, [literal string searches](../src/RePark/Expressions/FilterKernel.StringSearch.cs) can use the Arrow validity bitmap, offsets and UTF-8 bytes directly. The input must be a string column and the pattern a string literal of at most 1,024 UTF-16 code units. A literal U+FFFD stays on the decoding path to preserve the treatment of malformed input. The scalar binder still checks operand types and escape syntax before the kernel is selected.

For `LIKE`, every run between percent signs is literal. The kernel first consumes the anchored prefix, reserves the suffix from the remainder and then searches for interior runs from left to right. Choosing the earliest occurrence leaves the most room for later matches. This prevents overlapping matches such as `'aaa' LIKE 'aa%aa'`. Explicit ESCAPE, backslashes, underscores, dynamic patterns and more than eight percent signs keep the scalar matcher. `contains`, `startsWith` and `endsWith` treat all characters literally. Null rows set neither truth bit, including under `NOT`. See the [scalar comparisons](../tests/RePark.Tests/SqlStringPredicateTests.cs) and [load study](../tools/benchmarks/utf8-search.md).

For a typed `AND` with a string equality or inequality against a literal on the right, the [mask evaluator](../src/RePark/Expressions/FilterKernel.String.cs) can skip individual comparisons where the left side is false. A completely false block skips the right side. Unknown rows still require the comparison because `UNKNOWN AND FALSE` is false, which matters under `NOT`. The scalar fallback preserves short-circuit behavior for expressions that can throw.

For `s = 'MAIL' OR s = 'SHIP'`, the [UTF-8 mask](../src/RePark/Expressions/FilterKernel.String.cs) checks the length in the Arrow offsets before reading a value. Two literals of up to eight UTF-8 bytes each fit in two unsigned integers. The mask compares each literal’s own length and bytes so a trailing zero remains significant, even when the two widths differ. Only valid rows contribute to the true and false masks. The general membership path still checks the full bytes when prefixes collide on longer strings.

The [one-key](../src/RePark/Operators/Aggregates/DecimalGroups.cs) (`SUM`/`AVG`/`MIN`/`MAX`) and [two-key](../src/RePark/Operators/Aggregates/IntegerPairDecimalGroups.cs) (`SUM`) integer reducers share [pooled unmanaged pages](../src/RePark/Operators/Aggregates/GroupPages.cs) with clustered distinct counts, while mixed multi-key resident aggregates use [CompositeGroupAggregate](../src/RePark/Operators/Aggregates/CompositeGroupAggregate.cs) to hash raw columnar buffers without per-row UTF-8 decoding or boxing. Slots preserve first-seen order across batches and dictionary promotion. After a key arrives out of order, the one-key reducer indexes non-null integers directly, tracks the null slot separately, and can activate a pooled dense direct-index cache for bounded integer domains. The two-key reducer stores two full-width integers and a single validity mask. This keeps a missing key distinct from zero and both signed extremes. New groups still reserve their existing state budget before insertion. Pages are independent of output batch size. A null-free short run on the serial one-key path adds the bound coefficients directly to the wide accumulator. Long runs keep the vector reduction, and nullable batches keep validity checks.

The [scan planner](../src/RePark/Execution/ScanPipeline.cs) walks from a projection or aggregate back to its Parquet, snapshot or staged Arrow IPC source. Each filter still evaluates in the original order. The Parquet reader requests columns used anywhere in the pipeline. IPC sources retain their original read schema. Three independent session controls default to true.

| Python option | Request field | Effect |
| --- | --- | --- |
| `narrow_filter_output` | `narrowFilterOutput` | Remove fields after the last predicate that needs them. A sparse selection gathers just the remaining fields. A contiguous selection shares Arrow buffers with its owner. |
| `fuse_filtered_aggregate` | `fuseFilteredAggregate` | Use selected positions in eligible exact reductions, integer groups and decimal aggregates with string keys. |
| `vectorized_join_probe` | `vectorizedJoinProbe` | Check eligible dense integer probe blocks for out-of-range keys with SIMD. Requires batched probes and hardware support. |

For a nonempty filtered batch, `filterColumnsDropped` counts the fields removed at that step. `filterValuesSkipped` counts the values a sparse gather would otherwise have copied. Contiguous slices contribute zero skipped copies. These metrics describe work after decoding. Use `parquetColumnChunksRead` to inspect file reads.

The global filtered reducer returns zero for COUNT and null for SUM when no rows qualify. A grouped reduction emits no groups on empty input. Both evaluate only selected rows in argument order and widen decimal totals before finalizing. `fusedAggregateInputRows` and `fusedAggregateSelectedRows` count rows entering and passing a fused filter.

The [filtered string reducer](../src/RePark/Operators/Aggregates/FilteredStringGroups.cs) handles one filter, one or two UTF-8 keys, decimal SUM/AVG and COUNT with at least one supported decimal arithmetic expression. It requires in-memory execution, compact string groups, batch decimal expressions and multi-aggregate fusion. Spill-enabled plans retain the ordered reducer.

- Contiguous selections share a slice. Sparse selections gather. A noncontiguous majority can keep pooled positions when the query can cover that vector and a conservative bound on group state. Otherwise the reducer gathers and releases the vector before updating groups.
- `denseSelectionRows` counts selected rows processed by position. Source values stay in Arrow buffers. Computed arguments occupy source-aligned temporary arrays, and only selected slots are evaluated and read. No partial array escapes into a result.
- A [decimal product](../src/RePark/Expressions/ScalarExpression.AdjustedProduct.cs) of the form `amount * (integer + rate)` or `amount * (integer - rate)` can use a bound loop when both columns are Decimal128, the rate has scale at most 18 and neither operation needs scale reduction. The amount can also be the exact serialized expression of a previously computed decimal argument. The loop reads its rounded value from that batch at the same selected position. The right side still checks precision when the left side is null. Wide operands use the ordinary decimal arithmetic. The [ordinary aggregate projection](../src/RePark/Execution/ColumnProjection.cs) can use the same loop with spill enabled when every computed argument qualifies. Named inputs need no projection. Mixed lists and forward references keep the general projection. Both paths build arguments in definition order and discard the batch if a later argument fails. Reuse never crosses a batch or a worker request.
- SUM and AVG of the same input column share an exact total and non-null count. Output precision, scale and rounding are applied independently. The [comparison](../tools/benchmarks/q1-filtered-groups.md) includes the memory cost and fallback checks.

The existing `batch_predicates` control now includes Date32 column comparisons and eligible same-column date ranges. The hardware-independent path preserves SQL unknown values for nulls and checks signed date bounds. See the [join guide](join-planning.md#integer-batch-probes) for probe dispatch.

## Integer pair decimal sums

The [aggregate dispatcher](../src/RePark/Operators/Aggregates/StatefulAggregate.cs) selects the [integer pair reducer](../src/RePark/Operators/Aggregates/IntegerPairDecimalGroups.cs) for two Int32 or Int64 keys and a single decimal SUM when batch decimal expressions are enabled and no spill directory is set. A value-type pair holds both null flags and values. An intrusive slot-chained index (`DecimalPairIndex`) over pooled unmanaged pages (`PooledPages<PairDecimalGroup>`) maps each pair to its stable group slot in first-seen order without a second key copy, and is released before batch emission. The accumulator updates in place and the result builders write the original integer widths and widened Decimal128 sum to Arrow.

The reducer checks cancellation during input and output. It charges the generic group budget, including each non-null key, and uses the same wide sum and precision checks. Spill-enabled plans keep the ordered path. Mixed aggregates keep their normal dispatch. See the [native parity and resource tests](../tests/RePark.Tests/PairDecimalGroupTests.cs).

## Ordering two integer columns

The [sort planner](../src/RePark/Operators/Sort/StatefulSort.cs) can reuse the [integer pair sorter](../src/RePark/Operators/Distinct/IntegerPairSort.cs) for a full ordering when two different keys cover both columns of the input and each is signed Int32 or Int64. Tied rows then have identical payloads. The sorter can omit the stable row ordinal and spill only the two original columns. A repeated key or an extra payload column keeps the general stable ordering path.

Run generation, merge queues, binary searches and parallel merge boundaries share the same comparator, including independent directions and null placement. The clustered shortcut requires natural ascending order with nulls first. `integerPairSortRows` includes ordinary ordering and eligible ranking windows as well as distinct operations. [Window projection](../src/RePark/Operators/Windows/WindowProjection.cs) retains all dependencies before binding ordinals, including payload expressions, partition and order columns. A star keeps every input. A narrower input can qualify for the same two-column sort.

The [input loop](../src/RePark/Operators/Distinct/IntegerPairInput.cs) selects the two Arrow integer widths once per contiguous window that fits the generation buffer. Value spans respect each array's slice offset. Validity checks use logical row indexes. The last key in the buffer participates in the next order check after growth or a [partial spill](adaptive-aggregation.md#reading-clustered-pairs-from-a-single-spill). No Arrow span survives the call. A late decrease still forces a full sort or merge.

The managed pair stores two signed values and two adjacent validity flags. Nulls remain distinct from zero and both signed extrema. The engine charges the runtime size of a pair (24 bytes on .NET 11 x64) for generation, scratch, merge and retained buffers. Arrow pages keep an independent allowance of 1,024 bytes plus 32 bytes per row, including when checking whether a parallel merge has space for output.

Admission uses the query's remaining tracked memory when enumeration starts. With fewer than 64 state rows or less than 1 MiB available, the planner keeps the general path. Without a spill directory, it requires space for two managed arrays at the state row limit plus 1 MiB so the arrays can coexist during growth. The spilling sorter can flush before growing. See the [ordering and admission tests](../tests/aggregates/test_integer_pair_order.py), [window boundary tests](../tests/RePark.Tests/ClusteredDistinctCountTests.cs) and [Q21, ordering and ranking measurements](../tools/benchmarks/integer-pair-input.md).

## Distinct integer pairs

For in-memory `COUNT(*)` grouped by one key after a two-column integer DISTINCT, the [resident reducer](../src/RePark/Operators/Distinct/DistinctCount.ClusteredHash.cs) keeps a chain of values for each key. When a null-free batch starts a new group, the reducer checks up to 16 adjacent rows for duplicates in stack storage. If all new distinct values fit, it reserves their normal budget together. Otherwise it admits one at a time, preserving the order of memory reclamation and limit errors. Links store a number, previous slot and null flag in 16 bytes. Logical charges are unchanged.

A group can recur in another batch or after a key decrease. Earlier values remain accessible for those lookups. The seventeenth distinct value promotes the group to a hash set after charging its old links. Null-bearing batches continue to use the nullable insertion path. See [the parity tests](../tests/aggregates/test_resident_groups.py).

A grouped `COUNT(*)` over `SELECT DISTINCT` can sort and reduce the complete input tuple in one pipeline. A projection between these operators can rename or hide fields. Hidden fields still participate in tuple equality. With spill enabled, a pair of signed 32-bit or 64-bit columns can use the following optimizations.

| Python option | Profile counter | Work measured |
| --- | --- | --- |
| `typed_distinct_count` | `typedDistinctCountRows` | Rows consumed by the typed reducer, including duplicates |
| `clustered_distinct_count` | `clusteredDistinctCountRows` | Resident rows counted within verified runs of a single grouping key |
| `clustered_pair_sort` | `clusteredPairSortRows` | Rows in a buffer whose group keys were already ordered and whose second keys were sorted within each group |
| `narrow_pair_spill` | `narrowedPairSpillRows` | Rows written to initial spill runs with at least one Int64 column stored as Int32 |

The [ordered integer reducer](../src/RePark/Operators/Distinct/DistinctCount.Integer.cs) charges temporary group storage before acquiring it. Each worker process can keep one idle array at each of 1,024, 2,048, 4,096 and 8,192 groups, up to 600 KiB plus array headers. A concurrent reader that finds an empty slot allocates its own array. Other capacities allocate directly. Only completed entries are read and every entry is overwritten before use. The output has independent Arrow buffers. The reducer returns staging storage on flush, cancellation or disposal.

These options default to true. When only the first key of the ordered pair is grouped, a resident direct reducer can count unique secondary values within each key. The operator checks ordering across the entire buffer before emitting results. Small groups use equality checks, longer groups use an in-place secondary sort. A key decrease or grouping by both keys requires the ordinary ordered pipeline. A [verified spill prefix](adaptive-aggregation.md#reading-clustered-pairs-from-a-single-spill) can precede direct reduction of a resident tail.

The reducer retains the previous tuple and current group count across pages. It treats two nulls as equal for grouping and distinctness. The sorter checks each buffer independently. A key that decreases anywhere in that buffer triggers the full sort. Sorted buffers can overlap and still go through the normal merge.

Each initial spill run has an Arrow schema based on the actual range of each column. Nulls retain their validity bits. Every non-null value must fit before the writer narrows a column. The merge accepts different widths across runs and restores the logical schema for consolidation and output. Check `spillBytesWritten` for actual disk traffic. The row counter alone cannot tell how many columns narrowed or how much IPC overhead was incurred.

### Short filtered Parquet scans

For a filtered local file with several row groups, the scan can keep the file reader that opened the footer. This avoids opening extra readers and passing wide batches through worker queues. The choice uses the current footer and projected Arrow schema, including predicate inputs. It does not change the requested batch size or skip row group checks.

The estimate applies to ordinary whole-file scans with a batch size of 4,096 to 16,384. Count 5 bytes per Int32 or Date32, 9 per Int64 and 17 per Decimal128, allowing a byte per value for validity and padding. A logical batch must reach 256 KiB and the full projection must be at most 64 MiB. These estimates guide scheduling only. Missing or nonpositive counts, other types, larger scans, coalesced groups, range readers and Iceberg tasks keep their existing scheduling. The profile reports the actual reader count in `maxParquetReadersPerScan`.

For an eligible scan with at least two physical row groups per requested reader, the engine can instead overlap decoding with consumption using one extra slot per reader. The estimated batch must fit in the smaller of 1 MiB and 1/32 of the current headroom divided among the readers. Otherwise the scan retains its single reader. This exception excludes captured worker snapshots. Each reader checks actual Arrow buffers and waits for the driver to take an oversized batch before decoding more. Reader order, pruning, cancellation and ownership follow the same rules as the normal [parallel scan](../src/RePark/Storage/Parquet/ParquetParallelScan.cs). See the [latency and queue measurements](../tools/benchmarks/compact-merge-and-filtered-scans.md#reader-trials).

### Repeated Parquet filters

For repeated scans of one local Parquet path, the engine can reuse the positions selected by an identical predicate. The first scan evaluates the filter and records one bit per physical row. Later scans decode only their projected columns, even when the two projections differ. A complete selection with no matches skips all data pages on replay. The output still follows file order, including across key ranges and parallel row-group readers.

Eligibility requires a single filter that cannot throw, at least one output column and at least one column used only by the filter. The binder compares the absolute path and serialized predicate. Snapshots, Iceberg inputs, stacked filters and computed predicates without a total filter kernel keep their ordinary scans. A limit, cancellation or row-group pruning that omits input rows prevents an incomplete bitmap from being reused.

Each execution owns up to four open file handles and masks for this optimization. A mask including overhead is limited to 8 MiB and one thirty-second of the available query memory when admitted. A refused reservation leaves the ordinary scan available. Readers use the same open file for both passes, so replacing its path cannot mix row positions from one file with values from another. As with other Parquet scans, avoid modifying the open file in place. A later action opens the current file again.

Set `reuse_parquet_filters=False` to disable this path. `parquetFilterReuseRows` counts input positions reused, including rejected rows. `parquetFilterColumnsSkipped` counts predicate-only columns avoided once per replay. Use `parquetColumnChunksRead` for physical column chunks decoded across row groups.

### Shared Parquet pages

Repeated reads of a local file can retain a bounded prefix of fixed-width Arrow columns. Identical projections share directly when fields, types and nullability match. A projection above the scan can still reorder or rename fields. Filtered reads need the same complete [selection mask](#repeated-parquet-filters). Different projected payloads can still reuse the mask alone. Snapshot fragments and Iceberg files bypass the page cache.

For exactly two unfiltered scans of the same pinned file, one fixed-width projection can also be a strict subset of the other. The first reader saves only the common columns. If the wider scan runs second it decodes just the missing columns for complete cached groups. The [merge](../src/RePark/Storage/Parquet/ParquetProjectionReuse.cs) aligns rows by physical position across different Arrow batch boundaries and restores the requested column order. Readers check group lengths and fail on a mismatch. A narrow second scan can skip those groups entirely. Both paths read the uncovered suffix normally.

The engine copies values and validity bits into owned buffers so replay outlives the producing reader. It publishes the prefix after the first traversal completes. Retention stops before a batch would exceed `max_state_rows` or the smaller of 32 MiB and one twelfth of available query memory at admission. The page budget includes descriptors. A mandatory operator allocation can reclaim idle pages. Readers currently replaying a prefix keep their buffers. Each action starts with an empty cache.

For files larger than 65,536 rows, the default `adaptive_parquet_pages=True` estimates how many rows could fit from the projection widths, row limit and available bytes. It declines prefixes expected to save less than one third of a scan across up to four replays. For a filtered scan it estimates the selection rate after 65,536 input rows and checks again as the sample doubles. Skew may change how much work is saved. Sampling can only discard optional pages. It never determines which rows pass the filter. The complete bitmap remains eligible for reuse. Check `parquetPageCacheBypasses` for these decisions or set `adaptive_parquet_pages=False` to restore fixed prefix retention.

A flat consumer replays the complete physical groups covered by the prefix and resumes the pinned reader at the next group. If only part of a group fits, its rows come from the original file exactly once. A range consumer still obtains its own ordering proof and reads the original groups. Caching trades retained memory and a copy on the first read for fewer decodes later. Set `reuse_parquet_pages=False` to disable it independently of mask reuse. Compare `parquetPageReuseRows` (rows served in whole or in part), `parquetPageReuseGroups` (groups skipped entirely), `parquetColumnChunksRead` and `peakMemoryBytes`.

### Repeated grouped decimal sums

When every consumer of a repeated filtered Parquet scan groups by one Int32 or Int64 key and computes one Decimal128 SUM, the engine can [reuse the output groups](../src/RePark/Storage/Parquet/ParquetAggregateReuse.cs). The path and serialized predicate must match, the projected fields must agree and the serialized grouping keys and metrics must be identical. This includes the argument expression and metric name. Both `reuse_parquet_filters` and `reuse_parquet_pages` must be enabled. Iceberg scans are excluded.

The first consumer streams its usual output. Only after the pinned scan has completed its selection mask can the engine start copying groups into query-owned pages. Each buffer is subject to the same page budget and row limit as a projected prefix. The engine publishes the groups after the entire reduction finishes and releases the idle input prefix. Early disposal, cancellation, overflow or a refused page discards the partial copy. Mandatory allocations can reclaim idle results, and active replays keep their pages until their readers close. Another execution starts with a new cache.

`parquetAggregateReuseRows` counts output groups delivered by replay. For example, [Q15](../tools/benchmarks/repeated-sums-and-sort.md) reuses 1,000 supplier totals at SF 0.1 and skips the second reduction over 22,830 rows. A replay bypasses the scan, so its groups do not increment the input mask or projected page counters.

### Shared integer reductions

Global and in-memory grouped aggregates can compute several metrics in one pass over each eligible Int32 or Int64 column. A shared reduction needs a MIN or MAX plus another metric on that column. COUNT, SUM, AVG, MIN and MAX retain their SQL null and empty-input behavior. The reducer preserves the order of floating-point additions for AVG. A possible signed SUM overflow returns the whole run to the original reducers before any state is committed, preserving which expression fails first.

Decimal128 batches with two or more SUM or AVG reductions on the same input share an exact coefficient total and the count of non-null values. Each output keeps its own scale, precision checks and rounding. Eligible projections can also include COUNT. The decimal path supports global batches and contiguous group runs including adaptive grouping.

Short runs below eight rows, ordered aggregates, mixed unsupported types, more than 128 metrics and insufficient scratch space keep their ordinary reducers. SUM and COUNT alone retain their existing specialized kernels. Set `fuse_multi_aggregate=False` to compare. `multiAggregateRows` counts input rows in fused runs. `multiAggregateMetricUpdates` counts logical row and metric combinations, including null positions.

### Parquet ranges and direct reduction

The typed reducer can process a single local Parquet file as a sequence of smaller sorts. It opens the file at execution and uses the same file handle for the metadata proof and the data reads. For the leading group key, the reader checks the complete sequence of signed integer bounds before returning the first range. Both minima and maxima must be nondecreasing. It can only split where the previous maximum is strictly less than the next minimum. Equal keys may span many row groups and must stay in one sort.

The proof requires signed Int32 or Int64 keys, explicit zero null counts and matching min/max statistics for every nonempty row group. A compact footer check rejects inexact bounds. It falls back to a single sort if the footer exceeds 8 MiB, the query cannot reserve the scratch space, or any group fails validation. This optimization relies on accurate writer statistics, just like row-group pruning.

Rows within a group can be in any order. Every segment goes through a bounded sorter and can spill independently. The scan reuses its readers across segments. A direct projection can rename the key or move its ordinal. A filter that cannot throw can drop rows and unneeded fields. Computed projections and filters that might throw keep the original blocking sort, as do snapshots and Iceberg reads.

`range_distinct_count` controls segmentation. `rangeDistinctSegments` counts the ranges visited for inputs split into two or more parts. `rangeDistinctRows` counts their rows after filtering. With `direct_pair_reduction`, a resident sorted buffer feeds the reducer directly. `directPairReductionRows` counts pairs for which this saved the intermediate Arrow page. The final result still uses Arrow, and a spilling sorter still reads typed Arrow pages. Both controls default to true and require typed distinct counting.

For the subsequent join, see [unique integer keys](join-planning.md#unique-integer-keys).

## Further engine design

**Storage and catalog.** Give tables a catalog ID, snapshot ID, schema with field IDs, partition specification, file list and statistics. Bind against a single snapshot for the duration of a query. Scan providers receive projected fields, filters, partition bounds and target batch sizes. A predicate may be removed above a scan only when the provider guarantees equivalent evaluation. Partition and Parquet row-group statistics may prune files or groups conservatively. Writes stage uniquely named fragments and publish a manifest with a compare-and-swap catalog commit. A failed attempt leaves no committed fragment visible.

**Optimizer and kernels.** Preserve a typed logical plan independent of placement. Start with projection pruning, safe predicate pushdown, constant folding under three-valued logic and limit propagation. Use estimated bytes and available memory to choose join build side, broadcast versus repartition, and sort versus hash aggregation. Protect outer-join null extension and ordering when applying rewrites. Dictionary and nested layouts need explicit kernels or normalization. Develop SIMD kernels for fixed-width filters against scalar correctness oracles. Use late materialization where a selection vector reduces copying. Explain should eventually expose optimized and physical trees with cardinality estimates and observed batch, row and byte counters.

**Future scheduling and exchange.** Extend explicit partitioned jobs to split an arbitrary physical DAG at repartition, broadcast, ordered merge and materialization boundaries. Assign stable query, stage, partition and attempt IDs. The coordinator tracks live workers, partition locations and resource reservations. Use bounded, credit-based Arrow IPC/Flight exchange and versioned hash partitioning. Partition joins and aggregations on identical key semantics. Each worker runs a bounded number of pipelines per memory reservation. A failed task replays a deterministic partition from a source snapshot or committed exchange. Commit at most one winning attempt. Record nondeterministic values once per query or disallow replay.

**Resource control.** Account Arrow allocations, hash tables, selection vectors, codecs and network queues against per-query and per-worker byte budgets. Spill sorted runs or hash partitions incrementally to a private quota-controlled location. Merge spilled runs and recursively repartition oversized hash buckets with skew detection. Throttle stages through backpressure. Propagate cancellation and deadlines to every task and reader, then reap spill files and leases. Before multi-tenant deployment, authenticate clients, authorize table access in the catalog, isolate filesystem roots and UDF workers, encrypt network traffic and persisted spill, and apply quotas per principal.

**Incremental queries.** Bind streaming sources to durable offset ranges. Use micro-batches first. Checkpoint source offsets, plan fingerprint, watermark and versioned keyed state together with a sink commit ID. Recover an interrupted epoch by testing the sink commit before replay. Exactly-once output requires a transactional or idempotent sink. Event-time windows close only under the configured lateness policy. State schema changes require explicit migration. Long-running operators use the same Arrow batch kernels with different state lifetimes.

**Python extensions and ML.** Built-ins remain in C#. Run Arrow-vectorized Python UDFs in isolated reusable interpreters with declared schemas, cancellation, and bounded channels. Treat them as optimization barriers unless deterministic and null-preserving semantics are declared and verified. Pandas conversion is an explicit materialization point. A distributed collection API needs partition functions, serialization contracts and lineage replay. ML estimators and transformers need persisted parameter schemas and distributed partial-fit/reduce contracts. Equivalence for these surfaces needs its own fixtures.

## Delivery and acceptance

| Capability | Current implementation (`0.100.0`) | Next acceptance evidence |
| --- | --- | --- |
| SQL and DataFrames | Native SQL statements, CTEs, joins, correlated filters, aggregates, sorting, nested expressions, windows, `Float32`, `Binary`/`Struct` keys, Spark 4.3 error parity, named/positional SQL parameters, Wave 3 SIMD/pruning/columnar sort/zero-alloc string aggregation, and full 161-function pure-C# TA-Lib (`RePark.Ta`). | Broader Spark SQL coverage and dedicated-host quiet-core performance sweeps. |
| Storage and Python | Lazy local and versioned multi-file Parquet scans, column/row-group pruning, pinned reads, optimistic commits, YAML/TOML session profiles, and a self-contained Linux x64 wheel. | Live non-production external catalog qualification and cross-platform releases. |
| Spark | Classic 4.3 Arrow bridge, local batch façade and [Connect 4.3](spark-connect.md) with `Range`/`LocalRelation`, `spark.catalog.*` RPCs, parameterized SQL, and explicitly writable local Iceberg v2/v3 mounts. | Remote Connect security/TLS, disconnected stream reattachment, and wider expression parity. |
| Iceberg | Pinned v2/v3 Parquet reads, deletes and deletion vectors, conditional commits, journaled REST/Glue/S3 Tables COW+MOR writes and CTAS, vended credentials, recovery, maintenance (`ExpireSnapshotsAsync`/`RemoveOrphanFilesAsync`), offline legacy catalog migration, and Spark 4.1.4 / Iceberg 1.12.0 JDBC interop. | [Qualify live non-production providers, physical failover, and broader format coverage](iceberg-integration-plan.md). |
| Large local queries | Shared state and spill quotas, external sort, partitioned join, skew replay, adaptive grouping and ordered distinct. | Allocation admission for codecs and scans, multi-hour load and host-level memory envelope. |
| Scheduled batch jobs | Durable IPC exchange, global reduction, hash-partitioned grouping and equijoins on local or remote reducers, checksummed winners, coordinator restart, ordered limits and ranking after reduction. | Dynamic placement, replicated coordinator storage, host-loss drills across physical machines and multi-hour load. |
| Incremental and streaming workloads | Checkpointed micro-batch Structured Streaming (`readStream`/`writeStream`), tumbling/sliding event-time windows, WAL-durable watermarks, stateful `update`/`append` eviction, append-only versioned snapshot pipelines, and native Iceberg `MERGE` upsert sinks. | Multi-host streaming failover, distributed streaming state backends, and live cloud streaming qualification. |
| Python execution and ML | Python plan construction and Arrow result streaming. | Isolated Arrow UDFs, partition lineage, pandas semantics fixtures and persisted model round-trip tests. |

Keep a compatibility inventory by Spark version, operation, supported signatures, dtype rules, null behavior, ordering and known differences. Differential runs compare values and Arrow schemas on empty, null-heavy, duplicate, skewed, overflowing and mixed-width inputs. Compare bags of rows unless an ordering is specified. Record engine startup, first-batch latency, scan rows/s, CPU time, peak resident memory, spill bytes and throughput separately. Publish measured speed comparisons only for identical data, queries, correctness checks, caching and hardware. Production release gates include soak tests, cancellation/leak tests, fuzzed plans, reproducible builds, protocol compatibility, recovery drills, metrics/tracing and an operator runbook.

### Milestone dependencies

1. **Larger-than-memory local batch execution.** Version 0.2 delivers retained-state accounting, external sorting, spill cleanup and native Parquet pruning. Version 0.3 extends spill to joins, grouping and distinct. Source/codec allocation budgets and multi-hour capacity tests remain open.
2. **Broader SQL semantics.** Decimal and timestamp kernels ship in 0.3. Extend casts, nested fields, windows and subquery lowering. Run each feature through both public frontends against a pinned Spark oracle. Publish the supported signatures and error differences with each release.
3. **Distributed batch execution.** Version 0.4 adds partitioned aggregation and equijoins over a bounded authenticated exchange. The two-guest drill kills a worker during upload and restarts the coordinator against the same durable storage. Version 0.9 adds checkpointed ordering, limits and partitioned ranking after reduction. Dynamic scheduling and replicated checkpoints remain open.
4. **Incremental execution and extensibility.** Extend the released append-only projection epochs to keyed state and event-time watermarks. Add vectorized Python workers after process isolation and resource accounting. Add persisted ML pipelines and partition functions as independently tested API families.

## References

The release baseline and comparison surface come from the [.NET 11 SDK release](https://dotnet.microsoft.com/en-us/download/dotnet/11.0), [Apache.Arrow NuGet package](https://www.nuget.org/packages/Apache.Arrow/23.0.0), [Arrow columnar and IPC specification](https://arrow.apache.org/docs/format/Columnar.html) and [PySpark API overview](https://spark.apache.org/docs/latest/api/python/).
