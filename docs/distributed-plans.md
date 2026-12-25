# Distributed plans

Use `repark_dotnet.distributed` to build a standalone query over an ordered list of immutable Arrow IPC streams and Parquet files. The durable scheduler starts with a grouped aggregation or an inner or left equijoin on shared column names. You can add partitioned ranking and offset windows, global ordering, and global limits to the result.

```python
from datetime import datetime, timezone

from repark_dotnet import functions as F
from repark_dotnet.distributed import current_timestamp, scan
from repark_dotnet.jobs import Partition

orders = scan([
    Partition("jan-01", "/data/orders-01.parquet", "parquet"),
    Partition("jan-02", "/data/orders-02.parquet", "parquet"),
])
clock = datetime(2026, 1, 3, tzinfo=timezone.utc)
revenue = (
    orders.filter(F.col("event_time") < current_timestamp())
    .group_by("region")
    .agg(F.sum("amount").alias("revenue"), F.count().alias("orders"))
)

print(revenue.explain(reducers=4, query_clock=clock))
result = revenue.run("/checkpoints/revenue-jan-03", reducers=4, max_workers=2,
                     query_clock=clock, spill=True)
for batch in result.iter_batches():
    consume(batch)  # Your batch consumer; there is no global output order.
```

`explain()` reads source schemas and sizes but starts no tasks or checkpoint. It describes the native scan/map stages, each coordinator exchange, the reducer placement, hash keys and version, scan and exchange columns, input byte estimates (file sizes, not exchange cardinality), and the output schema and ordering requirements. The plan preserves declared file order and source row order **within each key** entering the reducer; the bucket streams are not globally ordered. Grouping uses native null semantics (nulls group together). Equijoins use native equality and do not match null keys. Duplicate keys retain all matching row pairs.

Filters may use named columns, supported scalar literals, comparisons, `&`, `|`, `~`, `isNull()` and `isNotNull()`. `current_timestamp()` requires an explicit, timezone-aware `query_clock`; the planner substitutes the same UTC literal in all mappers, and resume requires the same instant. Grouped plans exchange only the group and metric inputs. The supported named-column metrics are `count`, `sum`, `avg`, `min`, `max`, `min_by`, and `max_by`. A `min_by`/`max_by` order tie retains the first row in the declared input order. Use `select()` on either join input to prune columns or remove conflicting names; both inputs must retain all join keys, with matching types. Parquet maps push required columns into the file scan and apply eligible leading predicates to row-group pruning before evaluating the complete filter. IPC maps filter and project before exchange, but decode source batches as IPC.

A filter on a join input runs **before** the join. In a left join, filtering the right side retains unmatched left rows with null-extended right fields. Distributed placement rejects post-exchange filters and projections, computed projections and metrics, global distinct, chained joins, and ungrouped aggregates before any partition job starts.

```python
customers = scan([Partition("active", "/data/customers.parquet", "parquet")])
joined = orders.select("customer_id", "amount").join(
    customers.filter(F.col("active")).select("customer_id", "segment"),
    on="customer_id",
    how="left",
)
```

## Combine distributed stages

```python
from repark_dotnet import Window

ranking = Window.partitionBy("segment").orderBy(F.col("amount").desc(), "customer_id")
top = (joined.window("position", F.row_number().over(ranking))
       .order_by("position", "segment", "customer_id")
       .limit(100))

print(top.explain(reducers=4))
result = top.run("/checkpoints/ranked-customers", reducers=4, spill=True)
for batch in result.iter_batches():
    consume(batch)
```

- `window(name, ranking)` adds a named `row_number`, `rank`, `dense_rank`, `lag` or `lead` column over named partition and order keys. A new hash exchange brings every row for a partition into one bucket, including null partition keys. Each bucket runs a native window on the coordinator. The result has no global ordering. Include a unique tie-breaker when `row_number`, `lag` or `lead` must distinguish peers consistently across layouts.
- `order_by(*columns)` accepts names and explicit `.asc()` and `.desc()` column keys. Native tasks sort the upstream buckets. The coordinator merges adjacent runs in a checkpointed tree and publishes a single ordered stream. Ascending puts nulls first and NaN after all numeric values. Descending reverses those rules. Use `.asc_nulls_last()` or `.desc_nulls_first()` to override null placement. The same choice applies to window ordering, local sorts and every merge level. Equal keys preserve upstream partition order and row order within each partition.
- `limit(count)` keeps a global prefix. Without a preceding sort, it takes rows in upstream bucket and stream order. With a preceding sort, the plan places one global limit after the merge. Native sort outputs and all merge levels retain at most `count` rows per run.

For example, `joined.window("previous", F.lag("amount", 1, 0).over(ranking))` uses the same partition exchange as ranking. The coordinator checks offset arguments and runs native schema analysis on an empty table before scheduling tasks. This determines the result type and nullability without reading source rows. The window buffer retains the rows needed for the requested offset in each reducer, subject to its state and memory limits. An offset, default or null-order change requires a new checkpoint.

`explain()` reports the ordered stages, each exchange and its executor, the final distribution and output order, and the output schema. The `backend` option places the initial aggregation or join reducers. Follow-on native tasks and merges run on the coordinator. `result.base` provides the initial shuffle receipts, `result.stages` provides the new stage receipts, and `result.partitions` describes the final streams. Each stage exposes its committed `partitions`. Sort stages expose `intermediate` runs and ranking stages expose `maps` and `exchanges` for byte accounting.

## Resources and recovery

`run()` uses the same [grouped shuffle](grouped-shuffle.md), [partitioned join](partitioned-join.md), and [reducer backend](remote-reducers.md) as the explicit jobs API. Maps and exchange assembly run on the coordinator host; pass a `RemoteReducerPool` as `backend` to place reducers on authenticated remote workers. `max_workers` bounds active attempts and `max_output_bytes` caps durable Arrow outputs; also provision for retained map buckets, exchanges, concurrent attempts, and spill. A single key cannot be split across reducers; ordered spill controls retained state, not the input volume or join cardinality of a hot key. Grouped results expose `maps`, `exchanges`, and `reducers`; joins expose per-side `*_maps` and `*_exchanges`. Sum the `bytes` in each phase separately; for remote network transfer, see the pool's transfer observer.

The ordered merge reads two input batches at a time and bounds the output batch. It fails with `resource_limit` when an input batch exceeds its share of `max_memory_bytes`. Lower `batch_size` to produce smaller batches. Windows and sorting use the native memory and spill limits. Retained checkpoint data includes the merge levels and any additional hash exchanges. Provision disk for those committed streams separately from native `max_spill_bytes`.

Resume by running the same plan with the same checkpoint and input files. Its immutable shuffle specification binds the semantic profile `repark-native-v1` (legacy `qengine-native-v1` in earlier checkpoints), hash version, canonical logical plan digest, lowered mapper plans, continuation stages, UTC query clock, ordered file identities including SHA-256, native build, and result-affecting execution options. A completed winner is reused after validating its identity, checksum, and counts. For filtered maps the receipt records both source and emitted row counts. A retry uses a fresh attempt for the failed tasks and retains committed maps, exchanges, reducers and continuation partitions. The coordinator publishes `complete.json` after the final stage has committed. These checkpoints require the trusted POSIX filesystem guarantees described in [local jobs](jobs.md).

## Run the process-loss qualification

On Linux, after building the native Release host, run the deterministic recovery drill. Its default is four small epochs; specify `--epochs` and `--rows` for a longer run. It retains only one epoch's disk data unless you request `--keep-checkpoints`.

```bash
PYTHONPATH=python python scripts/ci/watch_resources.py \
  --report /tmp/repark-plan-resources.json --interval 0.25 -- \
  python scripts/distributed/qualify_recovery.py \
  --report /tmp/repark-plan-evidence.json --epochs 12 --rows 8192
```

Each epoch commits the maps, exchanges, and first native reducer, then blocks the second real native reducer in a private fault-injection attempt. The drill kills either that process or its active coordinator, verifies that the worker stopped, and resumes with the original plan. It compares complete output row multiplicities against an independent Python reference, checks that exactly one reducer is replaced, and rejects stale clocks, changed logical plans, reordered inputs, and changes to file content at the same size and mtime. This qualifies process loss on one Linux host.

Run `python scripts/distributed/qualify_merge_loss.py` with the installed wheel to exercise two coordinator crashes in one checkpoint. The first child terminates itself with SIGKILL after a native window writes its Arrow output and before publication. Its replacement reuses completed shards, then terminates during an ordered merge. Recovery must preserve committed files, remove both abandoned attempts and return the correct Top-K and partitioned lead values.

## Adaptive grouped reducers

Set `adaptive_reducers=True` on a grouped plan's `run()` or `run_grouped_aggregate()` to choose reducer tasks from committed exchange row and byte counts. The hash fanout still comes from `reducers`; adjacent small hash buckets share one native reducer input. An input exceeding either effective target stays in its own task and starts ahead of smaller groups. `max_workers` continues to bound active tasks, including heavy tasks. A hot key remains intact.

```python
result = revenue.run(
    "/checkpoints/revenue-adaptive", reducers=32, max_workers=2,
    adaptive_reducers=True, reducer_target_rows=65536,
    reducer_target_bytes=8 << 20,
)
for group in result.adaptive.groups:
    print(group.buckets, group.rows, group.bytes, group.heavy)
```

The feature defaults to off and currently supports the initial grouped aggregation, including mapper partial aggregation and later window, sort and limit stages. Joins reject the option. Coalescing preserves the declared input order within every key because equal keys belong to one original hash bucket. This applies to floating sums, checked integer prefixes, ordered aggregate ties, duplicates and null groups.

Targets are explicit upper bounds for combining buckets, rather than estimates of output cardinality. The default targets are 65,536 input rows and 8 MiB of serialized input. The effective row target is capped by `max_state_rows` and a conservative per-row state allowance within one quarter of `max_memory_bytes`. The byte target is capped by `max_output_bytes` and one sixteenth of `max_memory_bytes`. An original bucket above these bounds remains an ordinary native task governed by the existing memory and spill limits. The scheduler neither splits an oversized key nor guarantees that it will fit without spill.

`explain(adaptive_reducers=True)` describes the requested policy without executing tasks. `result.adaptive` exposes effective targets, groups and deterministic task order. `groups[].bytes` sums original stream sizes; `adaptive.exchanges` gives the actual reducer inputs and their sizes. Initial `result.exchanges` remain the original hash buckets. With continuation stages, inspect `result.base.adaptive`. Reducer bucket IDs identify adaptive groups, and the number of result partitions can be smaller than the hash fanout.

The scheduler persists `adaptive.json` before reducer execution, binding every decision to verified exchange identities. Retry and resume reuse that schedule and committed winners; changing targets or enabling the option on a fixed-layout checkpoint requires a new checkpoint. Altered schedules or corrupted coalesced streams are rejected. Coalesced streams add checkpoint bytes and one coordinator copy; provision disk for them alongside maps, original exchanges and reducers. This tradeoff is most useful when small or empty buckets would otherwise start many native processes. Measure your layout with `tools/benchmarks/adaptive_shuffle.py`.
