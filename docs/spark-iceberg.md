# Spark and Iceberg in RePark .NET

The Linux x86-64 wheel contains the C# executor, .NET runtime and native Iceberg catalog. Install the matching PySpark distribution separately for Classic Spark or Spark Connect. The `iceberg` and `glue` extras remain empty compatibility aliases.

```bash
python -m pip install ./dist/repark_dotnet-0.100.0-py3-none-linux_x86_64.whl
```

See the [native .NET guide](iceberg-dotnet.md), [historical audit](iceberg-audit.md) and [roadmap](iceberg-integration-plan.md).

## Choose an execution path

| Entry point | Where work runs | Scope |
| --- | --- | --- |
| `repark_dotnet.spark.sql` | Local .NET process, no JVM | Batch DataFrames, Row, schemas, SQL, temporary views, ranking windows and local files |
| `repark_dotnet.spark.bridge.map_sql` | C# inside Classic Spark tasks | Row-local projections and filters over Arrow, with Spark retaining scheduling, shuffles and sinks |
| `pyspark.sql.SparkSession.builder.remote` | Separate loopback .NET server | Stock 4.3 client with mounted Parquet, temporary views and [Iceberg reads and restricted local SQL writes](spark-connect.md#supported-batch-plans) |
| `repark_dotnet.Session.read.iceberg` | C# catalog resolution, manifest planning and Parquet execution | Iceberg v2/v3 Parquet tables with snapshot, timestamp and named reference selection |

See the [extended batch API](spark-batch.md) for missing values, deduplication, unions and grouped operations. Use the [distributed plan API](distributed-plans.md) to place eligible grouped aggregates and equijoins on standalone workers.

### Run a batch without a Spark installation

```python
from repark_dotnet.spark.sql import SparkSession, functions as F

with SparkSession.builder.appName("sales").create() as spark:
    sales = spark.createDataFrame([("west", 5), ("west", 7), ("east", None)],
                                  "region STRING, amount BIGINT")
    totals = sales.filter(F.col("amount").isNotNull()).groupBy("region").agg(
        F.sum("amount").alias("revenue"))
    assert totals.first().revenue == 12
```

The native profile uses UTC, case-sensitive names and checked arithmetic. Use explicit schemas for empty inputs. Unsupported settings and operations raise errors. Checkpointed micro-batch Structured Streaming (`readStream`/`writeStream`, tumbling/sliding `window`, WAL-durable `withWatermark`, stateful `update`/`append` eviction, and native Iceberg `MERGE` upsert sinks) and the pure-C# 161-function TA-Lib suite (`RePark.Ta`, exposed via `repark_dotnet.ta`, `Column.ta`, `spark.sql.functions.ta_*`, and SQL `OVER (...)`) are included in the native engine. RDDs, general Python UDF execution, arbitrary Spark SQL, and MLlib remain outside this preview.

### Put a C# stage inside an existing Spark job

Install the same wheel on the driver and all executors. Use Spark 4.3.0 with Java 21. Spark 3.5 is no longer tested. Set `PYSPARK_PYTHON` to the executor environment and set the Spark session timezone to UTC when using instant timestamps. The bridge verifies native build identity on each worker.

```python
from pyspark.sql.types import LongType, StructField, StructType
from repark_dotnet.spark.bridge import map_sql

orders = spark.createDataFrame([(1, 2), (1, 3), (2, -1)], "customer BIGINT, amount BIGINT")
schema = StructType([StructField("customer", LongType()), StructField("amount", LongType())])
positive = map_sql(orders, "SELECT customer, amount FROM input WHERE amount > 0",
                   output_schema=schema)
assert positive.groupBy("customer").sum("amount").first()[1] == 5
```

The driver checks types, nullability and required columns before submission. Spark sends the selected columns using `mapInArrow`. Keep global aggregation, joins, ranking, ordering and limits outside the partition SQL. Spark retains the right to retry a task. Keep task logic free of external side effects.

The default stages up to 256 MiB of IPC per partition with a 120 s deadline. Reduce partition size or tune `max_stage_bytes` when a skewed partition hits that limit. Opt into `transport="stream"` for two-way pipes. Its default 64 MiB `max_batch_bytes` bounds each input batch. A result batch can be larger. Use a fresh shared absolute `evidence_dir` for per-attempt receipts, then correlate attempts with the Spark event log before counting successful work.

### Use the stock Connect client

From an environment with `pyspark[connect]==4.3.0`, extract the protocol from the checked Spark jar. Build the separate .NET 11 host from the repository root.

```bash
python scripts/spark/prepare_connect.py
dotnet restore src/RePark.Connect --locked-mode
dotnet build src/RePark.Connect -c Release --no-restore
export REPARK_CONNECT_TOKEN="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
dotnet src/RePark.Connect/bin/Release/net11.0/RePark.Connect.dll --port 15002 --table orders=/absolute/path/orders.parquet
```

Pass the token privately to a separate client process on the same machine. Avoid logging the connection URI.

```python
import os
from pyspark.sql import SparkSession

uri = f"sc://localhost:15002/;token={os.environ['REPARK_CONNECT_TOKEN']}"
spark = SparkSession.builder.remote(uri).getOrCreate()
try:
    print(spark.sql("SELECT customer, SUM(amount) AS total FROM orders GROUP BY customer").collect())
finally:
    spark.stop()
```

The [Connect reference](spark-connect.md) covers DataFrame projections, grouping, equijoins, set operations, `Range`/`LocalRelation`, `spark.catalog.*` RPCs, Iceberg v3 reads/DDL/DML, and limits. The server controls the mounts. Clients can also register session views. Use immutable, trusted Parquet files. To isolate sessions, configure distinct random tokens in `REPARK_CONNECT_TOKENS` (legacy `QENGINE_CONNECT_TOKENS` accepted as fallback) separated by commas instead of setting the single-token variable. Everyone holding a token shares its identity. All identities can query all mounts. The service binds to loopback without TLS. Keep it off shared networks and avoid forwarding the port.

The host admits four concurrent analysis/execution requests and 64 sessions. The query timeout is two minutes. Requests are capped at 4 MiB and serialized Arrow batches at 7 MiB. Unsupported plan shapes fail explicitly. Reattachment, durable replay of responses, remote deployment and general catalog access remain open.

## Read and update an isolated Iceberg table

For local SQL writes and partition replacement, see the [WriterV2 and SQL examples](iceberg-dotnet.md#replace-affected-partitions). Use a new directory for each lab. Keep the catalog database, warehouse and receipts on the same durable local volume with a trusted owner. Create namespaces through the catalog client. RePark .NET writes require an explicit namespace grant.

```python
from tempfile import TemporaryDirectory
from uuid import uuid4
import pyarrow as pa
from repark_dotnet import Session, functions as F
from repark_dotnet.iceberg import Catalog

with TemporaryDirectory() as root, Session() as engine:
    catalog = Catalog.local(root, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    engine.register_catalog("lab", catalog)
    name = "lab.sales.orders"
    schema = pa.schema([("id", pa.int64()), ("amount", pa.int64())])
    first = engine.createDataFrame([(1, 5)], schema).write.iceberg(
        name, mode="create", expected_snapshot_id=None, commit_id=uuid4())
    pinned = engine.table(name)
    change = engine.createDataFrame([(2, 7)], schema)
    options = dict(mode="append", expected_snapshot_id=first.snapshot_id,
                   expected_table_uuid=first.table_uuid, commit_id=uuid4())
    second = change.write.iceberg(name, **options)
    assert change.write.iceberg(name, **options).status == "replayed"
    assert pinned.count() == 1
    assert engine.sql(f"SELECT * FROM {name} VERSION AS OF {first.snapshot_id}").count() == 1
    assert engine.read.iceberg(name, reader="native", columns=["amount"],
                               predicate=F.col("id") == 2).collect() == [{"amount": 7}]
    added = engine.read.iceberg_appends(name, table_uuid=first.table_uuid,
                                       after_snapshot_id=first.snapshot_id,
                                       through_snapshot_id=second.snapshot_id)
    assert added.collect() == [{"id": 2, "amount": 7}]
```

Bind a new DataFrame to observe a newer snapshot. Choose only one selector among `snapshot_id`, `ref` and `as_of_ms` (UTC epoch milliseconds). `catalog.inspect("sales.orders")` exposes UUID, snapshot, schema, spec, refs and history. Incremental ranges exclude the start, include the end and use the schema at binding. They require retained ancestry on the selected reference and reject non-append changes. Consumers must persist their own progress and handle full refreshes.

### Inspect history and plan a read

```python
history = catalog.snapshots("sales.orders")
details = catalog.inspect_snapshot("sales.orders", ref="main")
pin = details["pin"]
plan = engine.read.plan_iceberg(
    name,
    snapshot_id=pin["snapshot_id"],
    columns=["amount"],
    predicate=F.col("id").between(100, 200),
    reader="native",
)
print(plan.snapshot_id, plan.schema_id, plan.data_files, plan.data_bytes)
```

`snapshots` includes every retained snapshot, including branches. Check `is_current_ancestor` and `lineage_complete` before treating the list as an uninterrupted history. Expired parents can leave gaps. Inspection returns normalized schema fields, references and selected numeric summary counts. It omits arbitrary commit properties and file locations.

An implicit current read uses the latest schema, even after a schema-only change. An explicit snapshot ID, reference or timestamp selects the schema of that snapshot. Older snapshots without a recorded schema ID fall back to the current schema. A recorded ID missing from metadata is an error. Inspect `schema_source` and compare `schema` with `current_schema` when diagnosing a rename.

`plan_iceberg` reads metadata and manifests without staging data files or registering a source. It counts candidate data files, records and bytes before row filtering and deletes. It counts a shared delete file once. An estimate does not reserve resources or lock the catalog. For a repeatable read, bind the same immutable snapshot ID and verify the table UUID if replacement is possible.

The .NET planner applies supported file and partition filters conservatively. Execution applies the residual predicate and can use fields omitted from the output. The old `reader="arrow"` spelling selects the same native implementation. See [scan and delete semantics](iceberg-native.md) and [remote catalog configuration](iceberg-dotnet.md#remote-catalogs).

For local SQLite tables, see [nested ALTER TABLE and cross-engine visibility](iceberg-maintenance.md#spark-sql) and [schema evolution and compaction](iceberg-maintenance.md) for conditional changes, replay receipts and restrictions on tables with deletes.

### Publication and recovery

* Use a fresh UUID for every logical operation. Persist it with the base snapshot, table UUID, ordered input and query options before submission. Replays require byte-identical staged Arrow payloads, including batch layout.
* An append or complete replacement uses a single conditional snapshot commit. Pass the expected UUID as well as the expected main snapshot. The writer rejects stale bases, incompatible schemas, sorted tables and replacement of delete-bearing files. SQLite supports isolated creation. REST publication requires a pre-existing table, explicit grants, S3 prefixes, a shared journal and the table UUID. See [publication and restart recovery](iceberg-recovery.md) for the trust model and incremental consumer.
* `changes.write.merge_iceberg(name, keys=["id"], expected_table_uuid=..., expected_snapshot_id=..., commit_id=...)` performs a sorted copy-on-write reconciliation. It rejects null, NaN or duplicate keys. By default it preserves target-only rows. To delete missing rows in an explicit scope, supply a boolean `delete_missing_in` expression. An empty input then deletes every target row in scope. `stamp_columns` are ignored when deciding if business values changed. Unchanged rows retain their stamps.
* Budget for sorting, staged source, target and output, plus a full replacement payload and new data files. The cap applies to each stage individually. The merge currently compares rows in Python. It is designed for bounded sandbox work.
* SQLite records a local receipt atomically with publication. Remote publication uses a separate journal and matching retained snapshot evidence. See [recovery](iceberg-recovery.md).

## Qualification and rollback

Run `scripts/verify_release.sh` for the core package, then follow the [installed-wheel matrix](../scripts/spark/README.md). The matrix records separate results for Classic Spark 4.3, two executor JVMs on one machine, stock Connect, catalog regressions and a shared Spark 4.1 / Iceberg 1.12.0 JDBC catalog with SQLite WAL. The Classic profile exercises six generated order queries. Use a fresh evidence directory on each run.

Use generated fixtures for verification. To roll back, drain outstanding requests, reconcile ambiguous writes, return jobs to their original Spark path and restore the previous wheel or service. A package downgrade does not undo an Iceberg commit.

Separate physical-host failure, long-duration soak, external service qualification and broader Spark API coverage remain open. See the [roadmap](iceberg-integration-plan.md).
