# Native Iceberg Parquet reads

The [native catalog](iceberg-dotnet.md) binds every table through .NET. Python sends identifiers, selectors and expressions to the host. It receives a revision pin and Arrow batches. The historical `reader="arrow"` argument is a compatibility alias for the native reader.

Use `Session.read.iceberg(..., reader="native")` to read a pinned Iceberg v2 snapshot with the C# Parquet scanner. The native profile supports authorized local files and bounded S3 staging. Set `max_stage_bytes` to cap the bytes staged from S3, including footers, read-ahead gaps and delete files. Local scans use files in place. The native read session releases staged objects when execution ends. [Catalog setup](spark-iceberg.md#read-and-update-an-isolated-iceberg-table)

For files with several row groups, `Session(parquet_parallelism=4)` requests up to four concurrent readers. The default is one and the maximum is eight. Workers share an open file handle and return groups in order. Files with applicable deletes use the serial reader. This setting controls Parquet decoding independently of the S3 range request limit.

Select top-level primitive fields by name even if an unselected sibling is a struct, list or map. The reader checks field IDs throughout the Parquet tree, resolves the selected fields by ID and includes columns needed for filters and equality deletes. Unresolved or duplicate IDs on data fields fail validation. [Nested reads](iceberg-dotnet.md#work-with-nested-schemas) support structs, lists and maps with supported primitive leaves, preserving parent validity, physical renames, reordering, safe promotions and nulls for missing optional fields. A child moved under a different parent fails validation. Serial, parallel and sparse scans use the same field IDs to select the required Parquet leaves. A whole struct request keeps its entire subtree. When all requested children are absent from an older file, the reader can use one primitive descendant to distinguish a null parent from a present parent with null children. If a parent has only collection descendants, the reader can use the complete collection with the fewest leaves. A whole collection includes every physical leaf in its subtree. The reader checks element, key and value IDs, rebases sliced offsets, and preserves entry order, nulls and empty collections. Map keys must be required. See [Python collection results](iceberg-dotnet.md#read-lists-and-maps) for conversion rules.

```python
from repark_dotnet import functions as F

visible = session.read.iceberg(
    "lab.ns.orders",
    snapshot_id=committed_snapshot_id,
    reader="native",
    columns=["customer_id", "amount"],
    predicate=F.col("customer_id") >= 100,
)
print(visible.profile())
```

## Select fields after expansion

The planner can follow a nested field through aliases, filters, array or map lookups and `explode` or `posexplode`, including their outer variants. For example, this query can skip unrelated fields of each item while keeping null and empty arrays in the result.

```python
entries = orders.select("id", F.posexplode_outer("items").alias("pos", "entry"))
prices = entries.select("id", "pos", F.col("entry").getField("price").alias("price"))
```

The planner validates the original expressions before pruning. It retains map keys, dynamic indices, filters and any computed expressions that still need evaluation. Selecting `entry` itself keeps the complete element. An intermediate `inline` or `inline_outer` can also skip unneeded struct children. The planner maps each output alias to its original field before narrowing the element. With no generated field selected, the generator still has to produce the right number of rows. The same optimization works through a separate window projection and when the final selection contains a window. It keeps the window argument, partition keys and ordering keys. Even an unused window can change row order and must still run. A filter on a rank stays above the window. The planner also handles an intermediate stage that combines one generator and windows. A window can refer to generated positions, map keys or inline fields. If names collide, a window uses the generated column and an ordinary scalar expression uses the source column. Star projections still use the conservative plan.

For a contiguous run of non-null structs, `inline` can return Arrow views of the child arrays. A view keeps its collection alive until disposal. If the collection borrows input buffers, it also keeps the source batch alive. A materialized collection can release the original batch. Other computed columns are released when the reader advances past the input batch or closes. A null struct, an outer placeholder or a gap in the selected entries requires gathering values instead. This preserves nulls even if a masked child contains a physical value.

A nested projection or aggregate can also narrow a scan across `orderBy`. The planner retains every sort key, including a key dropped from the final result. The original sort still runs, with the same null placement and stable ordering of ties. Filters after a sort remain after it. A request for a whole struct or element keeps all of its children.

Consecutive selections that only rename, reorder or repeat columns share one mapping to their input batch. Each stage still checks names and types. A filter, computed expression or profiling wrapper keeps its own execution boundary. The resulting Arrow views retain the underlying input buffers for their lifetime.

Ordinary Parquet scans can reuse the schema obtained from the footer while resolving generated names and selecting columns. Snapshot scans can reuse the verified manifest during the same planning step. No file handle or schema cache is shared across queries. The reader still opens the file at execution and rechecks the schema for a narrowed scan, including unselected siblings.

For remote Iceberg reads, resolving generated names and choosing leaves share the same metadata revision within a bind. Execution opens a fresh authorized context and verifies the pinned metadata before reading data. Changing or revoking access can therefore invalidate an already planned query.

## Legacy Parquet field names

For imported data files without Parquet field IDs, the reader uses the pinned table metadata property `schema.name-mapping.default`. The mapping must identify the original physical names. Set it when importing the files and preserve the historical aliases during schema changes. There is no Python reader option to guess IDs from column positions or current names.

A positive physical field ID takes precedence. Under a struct, the reader resolves each missing ID by exact, case-sensitive name within that parent's mapping. A dot inside a physical name stays part of the name. List and map members use the Iceberg names `element`, `key` and `value`. The reader skips Parquet's collection encoding wrappers. As the Iceberg specification requires, a physical column absent from the mapping is ignored and the field it would have supplied reads as null. A file without field IDs or a mapping, or two physical columns that resolve to one ID, fails validation even if a narrower projection would otherwise skip that field.

The mapping applies to data files. Equality-delete files still need physical field IDs. When a query omits a mapped key needed by a delete, the scanner reads it internally and drops it from the output. The native writer continues to emit field IDs for new files. When a mapping exists, native schema evolution reserves a dropped field’s name and its descendants under their original IDs, including names missing from a partial mapping. Reassigning a legacy alias to a different ID is unsupported. Tables without a mapping stay unmapped. Files from another writer can reuse a physical name when an explicit ID distinguishes the replacement from its predecessor.

## Delete semantics

The .NET manifest planner supplies sequence-qualified delete references. RePark .NET checks partition scope, file size, footer record count and physical field IDs. Each delete row identifies a data file by its exact Iceberg path and an absolute zero-based row position. The scan advances its physical offset over pruned row groups and across record batches. It applies matching deletes before residual filters and before rows reach projection, count, limit or aggregation. [Iceberg scan planning](https://iceberg.apache.org/spec/#scan-planning)

Required delete files are validated before execution yields rows. Position bitmaps reserve their exact compressed size from the query's `max_memory_bytes` budget. Equality indexes count against both `max_memory_bytes` and `max_state_rows`. A scan exceeding either limit raises `resource_limit`. Native projection requires compatible primitive fields with durable IDs. It supports renames, field reordering, required physical fields read through optional logical fields, and narrowing large UTF-8 offsets within each output batch. Use the Arrow reader for supported schemas requiring name mapping, defaults, or type promotion. Both delete indexes reside in memory.

For snapshots with equality deletes, RePark .NET reads v2 manifest entries and applies equality deletes only to older data sequences. Rows inserted in the delete commit survive. Unpartitioned deletes apply globally. Partitioned deletes require matching partition specs and values. Keys use stable field IDs, including keys omitted from the output. Nulls match nulls, NaNs match NaNs and positive and negative zero remain distinct. See the [equality tests](../scripts/iceberg/test_equality_deletes.py).

## Partition evolution and planning reuse

A bound DataFrame keeps its immutable metadata revision. Files written under different partition specs can be read together. The planner projects supported predicates against each writer spec, uses available file bounds and preserves residual filters. Unknown evidence keeps the candidate.

`session.read.plan_iceberg(...)` reports candidate bytes, records, writer spec IDs, distinct delete files and `planning_reused`. The session caches local estimates for matching catalog, revision, schema, snapshot and filter inputs. It caps retention at the smaller of 4 MiB and one thirty-second of the memory budget. A spec-only commit changes the metadata digest and invalidates reuse. Execution still checks its immutable inputs. Remote estimates always reauthorize and replan.

The [partition tests](../scripts/iceberg/test_partition_evolution.py) use independently generated [Java fixtures](../tests/fixtures/iceberg/partition-evolution/) and native metadata commits.

## S3 range reads

For large data files, RePark .NET stages a footer, locates selected Parquet column chunks and asks C# which row groups can be skipped. The scanner checks the pruning decision again before reading the sparse file. Range requests for each object share an ETag condition and use a version ID when available. Small files and delete files are fetched in full. The staging directory must support sparse files.

On Linux, projected objects larger than 64 KiB use bounded parallel reads after footer planning. RePark .NET reserves scratch for all remaining intervals before fetching them, splits requests at `max_range_bytes` and writes each response at its planned offset. A failed identity check, cancellation or disposal stops outstanding work and drains workers before cleanup.

Set `s3_storage(..., max_concurrent_requests=4)` or `spark.sql.catalog.<alias>.s3.max-concurrent-requests`. The limit applies per staged projection and accepts 1 through 32, with 4 as the default. Use 1 for serial fetching. Budget for concurrent response buffers in addition to scratch. Small files and Windows retain full staging.

Compare `s3FetchedBytes` with `s3ObjectBytes` in the profile. `s3GetRequests` shows the request cost. See the [range tests](../scripts/iceberg/test_s3_ranges.py), [position deletes](../scripts/iceberg/test_position_deletes.py), [equality deletes](../scripts/iceberg/test_equality_deletes.py) and [remote policy tests](../tests/iceberg/test_native_iceberg_remote.py).

### Block selection for cached streams

With the optional remote cache enabled, a pinned Parquet stream can serve a narrow projection with smaller aligned reads. The configured size remains the ordinary layout. For blocks of at least 512 KiB and files spanning at least four blocks, the scanner checks manifest column sizes for all required IDs, including equality-delete keys. A strict subset with positive sizes totaling at most one eighth of a block can use 64 KiB blocks. Absent or unusable estimates keep the configured layout. The estimates affect request size only.

A narrow read can reuse a larger block with the same pinned identity and authorization scope. Both layouts count against the same cache budgets. See the [loopback traffic comparison](../tools/benchmarks/iceberg-remote-cache.md#sparse-projections-with-a-2-mib-setting) for pressure limits and revisit costs. A cold cache can still transfer more data than a direct read.

### Concurrent reads of a pinned block

Within one file and read session, the [block coordinator](../src/RePark.Iceberg/IO/Cache/IcebergS3BlockReads.cs) shares a transfer across readers of the same block. A narrow projection may join a wider transfer that covers its offset. A wide reader arriving after a narrow miss still needs the whole configured block. The two requests can then overlap. Both layouts keep the storage scope, location, length, ETag and version in their keys.

Each reader can cancel independently. The last reader to leave an unfinished transfer cancels it and waits for cleanup. All attached readers see validation failures. A later request can retry. Cache lookups and registration serialize per object, including disk lookups. Network transfers run outside that lock and remain subject to the configured request limit. Separate read sessions and separate processes have independent coordinators.

The [coordinated tests](../tests/RePark.Iceberg.Tests/IO/S3/IcebergS3FileIOTests.CacheConcurrency.cs) control request completion, disk misses and cancellation with a local HTTP handler. They cover both projection orders, cancelled readers, retries, request limits and isolation across principals and pinned versions. Provider throughput under contention remains unmeasured.
