# Parallel grouped aggregation

`run_grouped_aggregate` by default hashes raw input rows by one or more keys and gives each bucket to a separate native C# reducer. Every occurrence of a key, including a null key, reaches the same reducer. The result is a set of disjoint Arrow IPC files. A caller can stream these files in bucket order with `iter_batches()`.

```python
from repark_dotnet import functions as F
from repark_dotnet.jobs import Partition
from repark_dotnet.shuffle import run_grouped_aggregate

parts = [
    Partition("west", "/data/west.parquet", "parquet"),
    Partition("east", "/data/east.arrows", "ipc"),
]
job = run_grouped_aggregate(
    parts, "/checkpoints/region-sales",
    keys=["region", "currency"],
    metrics=[F.sum("sales").alias("revenue"), F.count("*").alias("events"),
             F.avg("sales").alias("mean")],
    reducers=4, max_workers=4,
    max_memory_bytes=128 * 1024**2,
    max_output_bytes=2 * 1024**3,
)
for result in job.reducers:
    print(result.bucket, result.worker, result.input_rows, result.rows, result.path)
for batch in job.iter_batches():
    consume(batch)  # Your batch consumer
```

### Optional map-side aggregation

Set `partial_aggregation=True` on `run_grouped_aggregate` or a distributed plan's `run` to combine rows within each input file before exchange. The entire metric list must consist of COUNT(*), COUNT(column), MIN or MAX. Each map applies its filters and projections first. Reducers merge extrema by alias and add non-null Int64 counts with checked arithmetic. A mixed list containing any other metric uses the raw exchange. Inspect eligibility with `plan.explain(partial_aggregation=True)`.

Maps use the same per-task spill and memory settings as reducers. A high-cardinality map can add work with little reduction, so the default keeps raw rows. Compare the map receipts' `inputRows` and `outputRows` with the sum of reducer `input_rows`. Combined exchanges include a versioned merge description in `grouped.json`. Use separate checkpoints for raw and combined runs. A resumed map validates its committed output row count and bucket checksums.

### Raw exchange

The native scan projects grouping keys and referenced metric columns, including order columns for ordered aggregates. A versioned hash distributes those columns into Arrow IPC files. For each bucket, the coordinator assembles the map fragments into a single IPC stream, reading one record batch at a time. It visits the input partitions in the order supplied to the job and preserves row order within each fragment. Native reducers can therefore apply checked integer overflow, decimal precision and floating-point rounding in the same order as a single engine reading the concatenated source. Each reducer executes its own typed grouped aggregate, including empty buckets with a complete result schema.

Supported measures are `sum`, `avg`, `min`, `max`, `count(column)`, `count(*)`, `min_by(value, order)` and `max_by(value, order)` with unique names. Ordered aggregates select the value at the minimum or maximum non-null order, retain that value’s Arrow type (including null values), and return null when all orders are null. Ties select the first row in the supplied partition order and source row order, even when the reducer spills. For example, use `F.min_by("price", "event_timestamp").alias("opening_price")` and `F.max_by("price", "event_timestamp").alias("closing_price")`. Distributed metrics must reference named source columns (not scalar expressions); local DataFrames and SQL can also use expressions. The result schema matches the C# grouped aggregate. Keys retain their field order and nullability. Row order across output groups is unspecified. An empty keyed input produces zero groups. A job requires at least one typed input file. A severely skewed key can still dominate one worker's time.

## Local and remote workers

The default backend starts an isolated local C# process per bucket and records its native PID. With a `RemoteReducerPool`, pass `backend=pool` to the same call. The coordinator runs the map tasks locally and transfers each reducer's own checksummed bucket to an authenticated worker. The native build identities must agree. Input and output are transferred over TLS. Worker hosts use their own scratch storage. Provision the pool according to the [remote reducer operations guide](remote-reducers.md).

`reducers` sets the number of logical buckets (1–256); `max_workers` bounds active tasks within a stage. On its first remote attempt bucket `i` uses endpoint `i % len(endpoints)`. A retry advances to the next endpoint. Processor and memory limits apply per native task. A client can set `spill=True` for grouped state, `max_state_rows`, `batch_size`, `max_memory_bytes`, `max_spill_bytes`, `timeout_seconds` and a cancellation event as for partition jobs. Server policy can tighten a remote attempt's limits.

## Durable layout

| Path inside the checkpoint | Contents |
| --- | --- |
| `grouped.json` | Ordered immutable source hashes, native identity, keys, aggregates, options, fanout and hash version |
| `maps/part-00000000/winner/` | One source's committed map receipt and all its buckets. Each bucket has a row count, size and SHA-256 |
| `exchanges/part-00000000/winner/` | One bucket's concatenated source-ordered stream and integrity receipt |
| `reducers/part-00000000/winner/` | A bucket's grouped result, winning attempt UUID, execution host, input and output row counts and bytes, checksums and elapsed time |
| `complete.json` | The ordered map, exchange and reducer winners after every bucket succeeds |

Rerun the same call to resume. The coordinator verifies hashes, counts, schemas and input fingerprints and reuses valid winners. A local or remote transient worker failure can retry the failed task with a fresh attempt ID. SQL errors, resource limits, corruption and native-version mismatches surface directly. Filesystem rename selects one durable winning attempt even with competing coordinators. The POSIX filesystem and input immutability requirements follow the [partition job contract](jobs.md).

`max_output_bytes` bounds the combined bucket bytes emitted by each map, each assembled bucket file, and each reducer result individually. The checkpoint retains all map files, assembled bucket inputs and reducer outputs. Plan capacity for their sum, active attempts and worker spill. The coordinator validates committed files with sequential reads on recovery. Schema-bearing files for empty buckets and checksums incur a cost proportional to map count times fanout.

See the [versioned hash and wire format](shuffle-hash.md) for cross-process key encoding and stable bucket placement.

Opt into [adaptive grouped reducers](distributed-plans.md#adaptive-grouped-reducers) with `adaptive_reducers=True`. The scheduler coalesces adjacent small hash buckets using verified input bytes and rows, keeps oversized buckets in individual tasks, and persists its decisions for retry. The fixed reducer layout remains the default.
