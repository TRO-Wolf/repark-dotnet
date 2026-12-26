# Iceberg through the .NET catalog

The local catalog stores SQLite metadata pointers alongside a warehouse. It opens existing catalogs read-only by default. The base wheel contains the native host. Only PyArrow is required in Python. The embedded .NET path also works without Python, Java or Spark.

See the [December 21 audit](audit-2026-12-21.md) for tested profiles and outstanding write gates. The C# implementation covers v2 and v3 Parquet tables. Operation limits vary by catalog, format version, delete representation and write mode. The [capability matrix](../scripts/iceberg/native-matrix.json) lists individual cases.

## Read a local table from Python

For this example, `/srv/shop/catalog.db` contains an Iceberg catalog named `shop` with the namespace `sales` and table `orders`. Its files are under `/srv/shop/warehouse`.

```python
from repark_dotnet.spark.sql import SparkSession

with (
    SparkSession.builder
    .config("spark.sql.catalog.shop", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.shop.type", "jdbc")
    .config("spark.sql.catalog.shop.uri", "jdbc:sqlite:/srv/shop/catalog.db")
    .config("spark.sql.catalog.shop.warehouse", "file:///srv/shop/warehouse")
    .getOrCreate()
) as spark:
    orders = spark.table("shop.sales.orders")
    print(orders.count())
    print(spark.sql("SELECT COUNT(*) FROM shop.sales.orders").collect())
```

Use `spark.read.format("iceberg").option("snapshot-id", str(snapshot_id)).load("shop.sales.orders")` for a known snapshot. The reader also accepts `as-of-timestamp` in epoch milliseconds, `branch` or `tag`. Choose one selector. Numeric SQL time travel uses `VERSION AS OF`. A relation keeps its metadata revision when another writer advances the catalog. Call `spark.table` again to observe the new head. Replacing metadata bytes in place fails the old pin.

The catalog settings recognize the Spark class name as a convention. The `sqlite` shorthand needs only the type and warehouse. Use `spark.sql.catalog.shop.catalog-name` for a stored catalog name different from the alias. A trusted application can also register the catalog directly.

```python
from repark_dotnet import Session
from repark_dotnet.iceberg import NativeCatalog

with Session() as session:
    session.register_catalog("shop", NativeCatalog.local("/srv/shop", name="shop"))
    print(session.table("shop.sales.orders").count())
```

## Work with nested schemas

A local catalog with write access can create an empty table containing structs, lists and maps. This publishes metadata without a data file or a snapshot. For example, in an existing writable namespace, use a stable operation ID for retries.

```python
import pyarrow as pa

schema = pa.schema([
    ("id", pa.int64()),
    ("details", pa.struct([("customer", pa.struct([("name", pa.string())]))])),
    ("counts", pa.map_(pa.string(), pa.int64())),
    ("tags", pa.list_(pa.string())),
])
catalog.create_table("sales.events", schema=schema, commit_id=operation_id)
```

To append to this empty table, register the writable catalog as `shop`. Assign the append its own durable operation ID and reuse it only for retries of that batch.

```python
data = pa.Table.from_pylist([
    {"id": 1, "details": {"customer": {"name": "Ada"}},
     "counts": {"a": 3, "b": None}, "tags": ["new", None]},
    {"id": 2, "details": None, "counts": {}, "tags": []},
], schema=schema)
frame = spark.createDataFrame(data)
frame.writeTo("shop.sales.events").option("repark.commit-id", append_id).append()
```

Read the complete struct or select a child by its exact name.

```python
from repark_dotnet.spark.sql import functions as F

events = spark.table("shop.sales.events").select("id", "details")
customer = F.col("details").getField("customer")
names = events.select("id", customer.getField("name").alias("name"))
same_names = events.select("id", "details.customer.name")
by_key = events.select("id", events["details"]["customer"]["name"].alias("name"))
rows = events.filter(customer.isNotNull()).take(10)
for row in rows:
    print(row.details.customer.name)
```

Use `session.read.iceberg("shop.sales.events", columns=["id", "details"])` with the native Python API. Spark-style `collect()` returns nested `Row` objects. Use `row.asDict(recursive=True)` for dictionaries, or `toArrow()` for Arrow structs. A null parent masks every descendant. A present struct whose children are all null still counts as present.

In Spark-style projections, quote literal dots with backticks. For example, `` F.col("details.`user.id`") `` and `F.col("details")["user.id"]` address a single child named `user.id`. Double an embedded backtick inside a quoted name. Native `repark_dotnet.functions.col` treats its argument as one literal name.

Direct child projections and aggregate expressions read only the needed Parquet leaves, including fields used by filters and deletes. Asking for a parent keeps all its children. Plain selections of root names can pass this optimization through. Computed intermediate projections and aliases can require the entire root. A lookup followed by a struct field selection can skip unrequested siblings inside a list element or map value. The scan retains map keys, dynamic lookup arguments, offsets and parent validity. Returning the entire collection or element keeps all its fields. The embedded equivalent for metadata creation is `IcebergDataWriter.CreateEmptyAsync`.

When a later projection selects only one nested field, the reader can also skip unrelated children through a sort. For example, this query returns the first item price from each order, with the highest order ID first. The scan retains `id` for ordering even though the result omits it.

```python
from repark_dotnet import functions as F

ordered = orders.select("id", F.col("items").alias("basket")).orderBy(F.col("id").desc())
prices = ordered.select(F.get("basket", 0).getField("price").alias("first_price"))
```

To select the first order per customer, rank the original rows before filtering. The reader can skip unused fields of each item while retaining both keys needed by the window. Here `id` is unique within each customer and `get` uses a zero-based index.

```python
from repark_dotnet import Window, functions as F

by_customer = Window.partitionBy("customer_id").orderBy("id")
ranked = orders.select("id", "items", F.row_number().over(by_customer).alias("n"))
first = ranked.where(F.col("n") == 1).select(
    "id", F.get("items", 0).getField("price").alias("first_price")
)
```


### Read lists and maps

```python
payload = spark.table("shop.sales.events").select("id", "tags", "counts")
print(payload.schema.simpleString())
for event in payload.take(10):
    print(event.id, event.tags, event.counts)
arrow_table = payload.toArrow()
```

The Spark-style schema exposes `ArrayType` and `MapType`. On collection, arrays become lists, maps become dictionaries and nested structs become `Row` objects. A null collection becomes `None`. An empty array or map becomes `[]` or `{}`. Null elements and null map values are preserved. Use `row.asDict(recursive=True)` to convert nested rows to dictionaries.

Use `toArrow()` for ordered map entries. Native `Session` collection uses PyArrow's list of key-value pairs. The Spark-style API rejects duplicate, null or unhashable dictionary keys during conversion. Iceberg map keys must be required. Nested fields can travel alongside primitive sort, join and group keys where the operation carries their values. Whole collections and structs cannot act as keys or scalar operands. The reader supports schema changes made by compatible writers. Use the [lookup functions](#look-up-array-items-and-map-values) to extract individual values. See [count and expand collections](#count-and-expand-collections) for row expansion.

## Write nested values

The local Iceberg v2 writer accepts structs, arrays and maps with primitive keys. For Python rows, provide an explicit nested schema. For example, in a fresh writable namespace use the following declaration.

```python
from repark_dotnet.spark.sql import types as T

item = T.StructType([
    T.StructField("qty", T.LongType(), nullable=False),
    T.StructField("note", T.StringType()),
])
orders = T.StructType([
    T.StructField("region", T.StringType()),
    T.StructField("items", T.ArrayType(item, containsNull=True)),
    T.StructField("counts", T.MapType(T.StringType(), T.LongType())),
])
frame = spark.createDataFrame([
    ("east", [{"qty": 2, "note": "new"}, None], {"a": 1, "b": None}),
    ("west", [], {}),
    ("west", None, None),
], orders)
(frame.writeTo("shop.sales.nested_orders").using("iceberg")
    .partitionedBy("region").option("repark.commit-id", create_id).create())
```

Use a top-level primitive partition source. Struct children bind by exact name and may arrive in another order. Missing optional fields become null. Required children are checked wherever the parent is present. Each map must have unique, non-null keys. Preserve row order, array order and map entry order on retry. Changing batch boundaries is safe. The native `frame.write.iceberg(...)` API also accepts an explicit expected snapshot for conditional writes.

The writer records physical sizes by Parquet leaf ID. Counts and bounds cover eligible scalar leaves outside lists and maps. Repeated leaves omit these statistics because null and empty collections can produce physical placeholders. The partitioned writer combines small nested batches by partition before writing Parquet. It counts the gathered Arrow buffers and their framing against `MaxBufferedBytes` and releases a group from the largest buffered size class under pressure. Within that class the oldest group goes first. At the end of the input it finishes open files before opening files for the remaining keys. This reduces small files when a few partitions contain wide values. The row and logical byte limits still apply. Large groups and chunks that exceed the buffer budget go directly to the writer. The local catalog supports [nested schema changes](iceberg-maintenance.md#change-nested-fields). Partitioning by nested fields remains unsupported.

## Look up array items and map values

The following query uses the orders written above. It returns one row per order, including orders with empty or null collections.

```python
from repark_dotnet.spark.sql import functions as F

orders = spark.table("shop.sales.nested_orders")
selected = orders.select(
    "region",
    F.get("items", 0).getField("qty").alias("first_qty"),
    F.try_element_at("items", F.lit(-1)).getField("note").alias("last_note"),
    F.element_at("counts", "a").alias("count_a"),
)
rows = selected.collect()
```

The east order has a first quantity of 2 and a count of 1. Its last item is null, so the last note is also null. Both west orders produce nulls for all three lookups.

| Expression | Array index | Out of bounds | Map key |
| --- | --- | --- | --- |
| `F.col("items")[0]` or `.getItem(0)` | Zero-based | Error | Literal or column |
| `F.get("items", 0)` | Zero-based | Null | Arrays only |
| `F.element_at("items", -1)` | One-based, negative from end | Error | Literal or column |
| `F.try_element_at("items", F.lit(-1))` | One-based, negative from end | Null | Column or column name |

Both one-based functions reject index zero on a non-null array. A null input, null key, absent map entry or null selected value returns null. Brackets on a struct still require a literal field name. Use an integral array index or a key compatible with the map's primitive key type.

For a key stored in a column named `region`, use `F.col("counts")[F.col("region")]` or `F.try_element_at("counts", "region")`. A plain string in `element_at` is a literal. A plain string in the index argument of `get` names a column. These DataFrame expressions are available through both `repark_dotnet.functions` and `repark_dotnet.spark.sql.functions`. They can feed filters, scalar aggregations and further field or collection lookups. A collection lookup reads the complete collection from Parquet even when returning just one item.

## Count and expand collections

Use `size` or `cardinality` for an array or map, and `array_size` for an array. Null collections return null. Empty collections have size zero. Null elements and null map values still count. `map_keys` and `map_values` return typed arrays in corresponding entry order. Do not assume maps arrive sorted by key.

```python
from repark_dotnet.spark.sql import functions as F

orders = spark.table("shop.sales.nested_orders")
summary = orders.select(
    "region",
    F.size("items").alias("item_count"),
    F.map_keys("counts").alias("names"),
    F.map_values("counts").alias("totals"),
)
lines = orders.select("region", F.explode_outer("items").alias("item"))
quantities = lines.select("region", F.col("item.qty").alias("qty"))
counts = orders.select("region", F.explode("counts").alias("name", "count"))
```

The example produces four quantity rows and two map entries. `explode` emits an array element as `col` or a map entry as `key` and `value`. It skips null and empty collections. `explode_outer` emits one row of nulls for either case. Both keep actual null elements and entries with a null value.

Use one generator per `select`. Expand a second collection in a subsequent `select`. Windows in the same projection run after expansion. For arrays, `withColumn("item", F.explode("items"))` also works. Map expansion needs two output columns. Only include source columns you need, since each is repeated for every generated row. The engine limits output rows per batch and flushes earlier for large repeated payloads. A single row can exceed the estimated byte target. Use `iter_batches()` to consume large results incrementally.

The same functions are available in `repark_dotnet.functions`. They operate on supported Arrow, Parquet and Iceberg collections through the DataFrame API.

## Keep positions and flatten arrays of structs

`posexplode` adds a zero-based integer `pos` before `col` for arrays or before `key` and `value` for maps. A map position describes the stored entry order, which different writers may change. `inline` takes an array of structs and uses its child names by default. Supply one distinct alias per output to rename the fields. Both functions skip empty and null collections. Their outer variants keep a row with all generated fields null.

```python
from repark_dotnet.spark.sql import Window
from repark_dotnet.spark.sql import functions as F

orders = spark.table("shop.sales.nested_orders")
positions = orders.select(
    "region",
    F.posexplode_outer("items").alias("position", "item"),
    F.rank().over(Window.orderBy("region")).alias("region_rank"),
)
details = orders.select("region", F.inline_outer("items").alias("quantity", "note"))
quantities = details.select("region", "quantity")
```

The two east rows have positions 0 and 1. The second item is null. Both west rows have null positions. The rank is 1 for east and 3 for west because the window sees the expanded rows. The first detail row for east has quantity 2 and note `new`. The other three rows have null detail fields.

On supported Parquet and Iceberg inputs, `quantities` can skip the physical note column. The original projection still has to bind. Supply the full list of aliases even when you only use one field. Reading `details` itself still returns both fields.

Window expressions can refer to the generated names. A later selection can narrow a generated struct while keeping the fields needed for partitioning and ordering. This works with explicit aliases and inferred names. Use distinct names to avoid ambiguity. A generated alias takes precedence inside window expressions, while neighboring scalar projections still read input columns. `withColumn` requires exactly one generated field. Use `select` for multiple fields.

For example, rank the expanded rows by position and keep the first item per order. An empty array still contributes one row with a null position. An array whose first item is null has position zero and a null quantity. This example assumes a unique `order_id` and an array of structs named `items`.

```python
ranked = orders.select(
    "order_id",
    F.posexplode_outer("items").alias("pos", "item"),
    F.row_number().over(Window.partitionBy("order_id").orderBy("pos")).alias("n"),
)
first = ranked.where(F.col("n") == 1).select("order_id", "pos", F.col("item.quantity"))
```

## Create a table and publish snapshots

On Linux, grant write access to specific namespaces. This example uses a new directory and a new table. Pass a durable operation UUID from the job scheduler when retries can cross process boundaries.

```python
from tempfile import TemporaryDirectory
from uuid import uuid4

from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession, functions as F

with TemporaryDirectory() as root, SparkSession.builder.create() as spark:
    catalog = NativeCatalog.local(root, name="shop", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    spark.register_catalog("shop", catalog)
    table = "shop.sales.orders"
    spark.range(2).writeTo(table).using("iceberg").create()
    original = spark.table(table)
    operation = uuid4()
    spark.range(2, 4).writeTo(table).option("repark.commit-id", str(operation)).append()
    receipt = catalog.reconcile("sales.orders", operation)
    assert receipt.snapshot_id == catalog.inspect("sales.orders")["snapshot_id"]
    assert original.count() == 2 and spark.table(table).count() == 4
    spark.range(1).writeTo(table).overwrite(F.lit(True))
    assert spark.table(table).count() == 1
    assert len(catalog.snapshots("sales.orders")) == 3
```

Builder configuration also accepts a comma-separated `spark.sql.catalog.shop.write-namespaces`. Relocated exports stay read-only. This example uses an unsorted v2 Parquet table. See the [v3 tests](../tests/iceberg/test_iceberg_v3_and_python_api.py) for version-specific behavior. To create a partitioned table in the same session, declare the partition fields before calling `create()`.

```python
    by_id = "shop.sales.by_id"
    spark.range(100).writeTo(by_id).using("iceberg").partitionedBy(F.bucket(16, "id")).create()
    spark.range(100, 110).writeTo(by_id).append()
    assert spark.table(by_id).count() == 110
```

The partition spec and first snapshot publish together. Use a column name for identity partitioning, or use `F.years`, `F.months`, `F.days`, `F.hours` or `F.bucket` with compatible source types. The same transforms are available under `F.partitioning`. The RePark .NET extension `F.truncate(width, col)` groups numbers by the lower multiple of the width and strings by Unicode code point prefix. For example, `F.truncate(10, "amount")` assigns −4 to −10. Use a positive 32-bit width and at most one calendar transform per source. The native writer still verifies exact retries of older creations with multiple calendar transforms. Append and whole-table overwrite use the current spec. After partition evolution, overwrite removes each old file under its original spec. Overwrite rejects delete-bearing inputs. Unsupported table properties fail explicitly. See [predicate overwrite](#replace-or-delete-matching-rows) for selective replacement.

Partitioned writes now combine rows from successive input batches. By default the writer fills row groups up to 65,536 rows or 8 MiB of logical input, then checks whether the file has reached 128 MiB or 128 groups. Files can exceed the size target by a final group and footer. The writer evicts the least recently used open file when it needs another slot. A later row for that partition starts another file. Existing files are never merged implicitly.

For supported fixed-width, UTF-8 and variable-length binary Arrow columns, the writer gathers interleaved rows directly into per-partition buffers. It tracks string offsets, validity and reserved payload bytes separately. A null string and an empty string have distinct validity bits. Growing a buffer charges both the existing allocation and its replacement until the copy finishes. A single identity field of type boolean, int, long, float, double, date or timestamp uses a compact lookup key. Composite keys, other field types and partition transforms use the general Iceberg encoding. Null keys, NaNs and signed zeros retain their Iceberg semantics. The input digest follows source order regardless of file layout.

Use `pa.binary()` or Spark-style `BinaryType()` for raw payloads. Create, append, projection, scalar comparisons, grouping, joins, distinct keys, sorting, and null tests preserve arbitrary bytes, including empty values and invalid UTF-8. Ordering sorts by unsigned byte values, with a shorter equal prefix first in ascending order. Binary fields can also be keys in local `merge_iceberg`, alone or with other supported keys, and supported `StructType` values can act as comparison/join/grouping/sort keys. Binary partition fields, equality-delete keys, and large binary remain unsupported. Native `merge_iceberg` compares binary payloads byte for byte on supported keys. A null payload differs from an empty payload. As with other types, stamp columns are excluded from change detection and preserved when the row is unchanged.

In C#, `IcebergDataWriteOptions.MaxOpenFiles` defaults to 32. `MaxBufferedBytes` defaults to 64 MiB across pending Arrow buffers. Buffer pressure flushes partial groups. This estimate excludes the current input, temporary synchronous gathers, native Parquet state, metadata and the runtime. The process needs additional memory. In C#, `IcebergDataWriteOptions` bounds partition count, partition key bytes, file count and staged bytes with `MaxPartitions`, `MaxPartitionKeyBytes`, `MaxFiles` and `MaxStageBytes`. Set an explicit staging budget for the host. The default byte limit is `long.MaxValue`.

The .NET writer streams Arrow batches into attempt-owned Parquet files, then writes manifests, a manifest list and table metadata. It syncs files and directories before publishing. SQLite checks the exact base metadata location and records the operation receipt in the same transaction as the new pointer. A conflicting commit fails. If the response is lost, call `reconcile` with the original operation ID before retrying. Reuse of an ID for different input or a different target fails. Retain files whose publication outcome is uncertain.

For local writes through Python, repeating a completed operation revalidates the ordered logical input against its original receipt. It can use different Arrow batch boundaries. The writer still reads and hashes the input, checks the operation fingerprint and verifies the table UUID. It skips Parquet staging and publication. Physical file and staging quotas apply when producing new files. Target schema changes can prevent the original input from binding again. Use `reconcile` first when the original write outcome is unknown.

Embedded .NET callers can opt into this path with the `IcebergLocalCatalog.WriteAsync` overload taking `computeInputDigest`. Use the same input, target schema and validation options as the staging callback. The [phase probe](../scripts/iceberg/MeasureWritePhases.cs) shows both callbacks and the .NET metrics listener. For [REST append and overwrite](iceberg-recovery.md), the equivalent overload is `IcebergRestWriter.WriteAsync` with `computeInputDigest`. The staging-only overloads keep their previous behavior.

Use `catalog.inspect_snapshot("sales.orders", snapshot_id=...)` for a retained schema and lineage. Inspection omits storage paths and nonstandard summary keys. For an append-only interval use `session.read.iceberg_appends` with the table UUID, exclusive starting snapshot and inclusive ending snapshot. A replacement or missing ancestor requires a full refresh. Use `spark.catalog.listTables("shop.sales")`, `getTable`, `tableExists` and `refreshTable` for discovery. Previously created DataFrames keep their pins.

## Replace affected partitions

Use `overwritePartitions()` on a writable local v2 table. In this example, the incoming rows replace all rows for region `east`. Both rows for the new partition survive, and `west` keeps its original file. A temporary warehouse keeps the example isolated.

```python
from tempfile import TemporaryDirectory
from uuid import uuid4

from repark_dotnet.iceberg import Catalog
from repark_dotnet.spark.sql import SparkSession

with TemporaryDirectory() as root, SparkSession.builder.create() as spark:
    catalog = Catalog.local(root, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    spark.register_catalog("shop", catalog)
    name = "shop.sales.orders"
    ddl = "region STRING, id BIGINT"
    initial = spark.createDataFrame([("east", 1), ("west", 2)], ddl)
    initial.writeTo(name).using("iceberg").partitionedBy("region").create()
    before = spark.table(name)
    changes = spark.createDataFrame([("east", 3), ("east", 4)], ddl)
    operation = uuid4()
    changes.writeTo(name).option("repark.commit-id", str(operation)).overwritePartitions()
    assert [row.id for row in spark.table(name).orderBy("id").collect()] == [2, 3, 4]
    assert before.count() == 2
    assert catalog.reconcile("sales.orders", operation).rows == 2
```

Replacement uses the complete transformed partition tuple. For `bucket(16, id)`, supply every row to keep in each touched bucket, including other IDs that hash to it. Null keys participate in matching. Empty input leaves the current snapshot unchanged. A nonempty input replaces the entire contents of an unpartitioned table. Use a new operation ID for each logical batch and reuse it for identical retries.

Only unsorted local v2 Parquet tables with a single live writer spec matching the current spec qualify. Dynamic overwrite rejects delete manifests, unknown specs and live files under an earlier spec. It limits an attempt to 1,024 touched partitions, 16 MiB of retained keys, 10,000 new files, 100,000 source manifests and 1,000,000 live source files. The manifest and data-file path indexes each have a 64 MiB budget. This operation preserves unaffected data files and earlier snapshots. It can rewrite manifests and does not compact data files.

## Merge changes with SQL

Use `SparkSession.sql` for an eager `MERGE INTO`. The source can be a named session view or a registered local Iceberg table. The Python wrapper resolves the two inputs and sends the source plan and SQL clause to the bundled C# host. The host evaluates the clauses and publishes one snapshot for a data change. Local and REST targets have different no-op behavior, described below.

```python
from tempfile import TemporaryDirectory

from repark_dotnet.iceberg import Catalog
from repark_dotnet.spark.sql import SparkSession

with TemporaryDirectory() as root, SparkSession.builder.create() as spark:
    catalog = Catalog.local(root, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    spark.register_catalog("shop", catalog)
    name = "shop.sales.orders"
    orders = spark.createDataFrame([(1, 10), (2, 20)], "id BIGINT, amount BIGINT")
    orders.writeTo(name).using("iceberg").create()
    before = spark.table(name)
    changes = spark.createDataFrame(
        [(1, None, "cancel"), (2, 4, "adjust"), (3, 30, "new")],
        "id BIGINT, amount BIGINT, action STRING",
    )
    changes.createOrReplaceTempView("changes")
    spark.sql("""
        MERGE INTO shop.sales.orders AS t USING changes AS s ON t.id = s.id
        WHEN MATCHED AND s.action = 'cancel' THEN DELETE
        WHEN MATCHED AND s.action = 'adjust' THEN UPDATE SET amount = t.amount + s.amount
        WHEN NOT MATCHED AND s.action = 'new' THEN INSERT (id, amount) VALUES (s.id, s.amount)
    """)
    assert [(r.id, r.amount) for r in spark.table(name).orderBy("id").collect()] == [(2, 24), (3, 30)]
    assert [(r.id, r.amount) for r in before.orderBy("id").collect()] == [(1, 10), (2, 20)]
```

**Matching.** Join one to eight qualified target/source column pairs with `AND`, for example `ON t.tenant = s.tenant AND s.order_id = t.id`. Each pair must have the same INT, BIGINT or STRING type on both sides. Different pairs may use different types. Use each column at most once on its side. Give both inputs distinct aliases. A null in any component prevents a match, including against another null. One source row can update several target rows. If a target matches multiple source rows and the statement has a matched action, the operation fails atomically. Unmatched duplicate source rows are each eligible to insert. A matching key that passes no matched condition is still matched.

**Actions.** The first true condition of the applicable kind wins. False and unknown conditions fall through. Assignment expressions see the original row, and changes to partition fields route through the current spec. Use a complete INSERT column list with matching VALUES or use `INSERT *` and `UPDATE SET *` to bind by name. Target columns must have compatible types and required fields must receive values. The example uses primitive columns on an unsorted v2 Parquet target. [Local SQL cases](../tests/iceberg/test_spark_iceberg_sql_and_df_parity.py) also exercise a `USING (SELECT ...)` source and `WHEN NOT MATCHED BY SOURCE THEN UPDATE`. Keep the match condition to supported equality pairs. Check the selected remote write path separately.

**Memory and spill.** The engine reads the source once. It keeps the ordered rows and lookup index in memory until it reaches the session row limit or one third of the memory budget. By default a source that exceeds either limit fails before publication. To allow larger sources, provide an existing private scratch directory at session creation. This example sets a 100,000-row threshold and a 512 MiB disk cap.

```python
from tempfile import TemporaryDirectory

from repark_dotnet.spark.sql import SparkSession

with TemporaryDirectory() as scratch:
    with (
        SparkSession.builder.config("repark.maxStateRows", 100_000)
        .config("repark.maxMemoryBytes", 256 << 20)
        .config("repark.spillDirectory", scratch)
        .config("repark.maxSpillBytes", 512 << 20)
        .create() as spark
    ):
        assert spark.conf.get("repark.maxStateRows") == "100000"
```

These limits apply to the native session, including other spill-capable query operators. Configure them with `builder.create()` when changing an existing session's limits. During MERGE the C# host migrates the source to a private SQLite index in the configured directory. Its pages share the source plan's spill budget. For repeated target keys the spilled path can reuse checked lookup results within one evaluation window, including definite misses. Mandatory query state takes priority over this optional memory. Exhaustion aborts the write. The index is temporary and may contain sensitive input values. Keep scratch separate from warehouse storage.

**Local file selection and retries.** Up to 64 distinct non-null tuples and 8,192 total string characters use exact tuple predicates for file selection. Larger sets use conservative numeric ranges and string null checks. Uncertain files remain candidates. Insert-only statements never replace target files. Zero changes preserve the head. Each SQL submission creates a fresh operation ID. Native retries check target guards, source pins, ordered typed data and parsed actions. Single-key retries preserve the 0.77 format. Composite key pairs retain their SQL order, so use the original order on retry.

For recoverable jobs, persist the table UUID and a scheduler-assigned operation UUID, then submit `spark.sql(merge_sql, commit_id=operation_id, expected_table_uuid=table_uuid)`. The original identifiers let a replacement driver [inspect promoted files](iceberg-recovery.md#inspect-output-after-promotion) as well as reconcile the receipt or [fence a surviving local MERGE](iceberg-recovery.md#fence-a-surviving-local-merge-after-driver-loss).

If recovery must also cover driver loss before native staging starts, first acknowledge `catalog.reserve_merge(identifier, operation_id, expected_table_uuid=table_uuid)`. A replacement can then fence the operation even when no attempt has registered. [Scheduler procedure and outcomes](iceberg-recovery.md#reserve-a-local-merge-before-dispatch)

After an interrupted local SQL MERGE, preview and reclaim eligible private staging files with `catalog.recover_merge_staging(identifier, operation_id)`. See the [recovery procedure](iceberg-recovery.md#preview-and-reclaim-a-private-attempt) for the write grant, apply flag and limits.

### Merge into an existing REST table

The [selective REST study](history/iceberg-selective-merge.md) exercised a specific [writable REST catalog](iceberg-recovery.md#authorize-a-disposable-rest-target) with a current snapshot, a single unpartitioned or identity spec, unsorted primitive Parquet data and no delete manifests. The following limits and recovery steps describe that profile. For other remote paths, see the [Glue and S3 Tables matrix](aws-glue-s3tables-qualification.md). The writer requires an explicit grant for the target table, a persistent journal and versioned S3 storage using the table's native locations. All target data files must be in the granted table's data directory.

Persist the operation ID, table UUID and input identity before dispatch. The binding captures the current snapshot, schema and spec. Apache Iceberg REST checks the table UUID, main snapshot, schema, partition spec and sort order together when publishing.

```python
spark.sql(merge_sql, commit_id=operation_id, expected_table_uuid=table_uuid)
receipt = catalog.reconcile("sales.orders", operation_id)
```

The C# engine uses the source keys, partition values and file statistics to exclude files that cannot match. Every row of each candidate file is evaluated. Missing or overlapping bounds can make every file a candidate. Insert-only clauses probe for matches while retaining the existing files. An update to an identity partition column routes the changed row to its new tuple, including a null tuple, and writes the remaining rows under their own values. An emptied partition needs no placeholder file.

The full pinned inventory still counts against input limits. The final row limit includes rows in retained files. Publication checks the selected paths and row counts against the live manifests before the first upload. It reuses unaffected manifests and preserves the original snapshot and sequence numbers for surviving file entries. The receipt counts affected rows, including repeated matching target rows. A no-op appends one metadata-only snapshot with the operation proof and leaves all data files in place. This advances the head even when the affected count is zero. For lost acknowledgements and retries after a later commit, see [REST MERGE recovery](iceberg-recovery.md#recover-a-rest-sql-merge).

See the [disposable REST comparison](history/iceberg-selective-merge.md) for read and upload costs and the limits of the qualification.

### Measure a local MERGE

Wrap source creation and the eager SQL call in a diagnostic capture to see how much time each spends in Python and the one-shot .NET process.

```python
from repark_dotnet.diagnostics import capture_merge_phases

with capture_merge_phases() as capture:
    spark.createDataFrame(changes, schema).createOrReplaceTempView("changes")
    spark.sql(merge_sql, commit_id=operation_id, expected_table_uuid=table_uuid)

profile = capture.to_dict()
```

The report contains inclusive durations in milliseconds. Arrow conversion and staging during view creation precede the SQL call. Within the call, the child-process interval includes managed host execution. The residual covers runtime startup, process exit and transport. Use the event parents to interpret nested intervals. Adding all durations would double count work. The bundled host reports spill lookups, matched-row updates and commits alongside native phase totals. A custom host can report `host_profile_available=False`. The capture defaults to 256 Python events and 16 request reports and includes dropped counts if either limit is reached.

## Replace or delete matching rows

Use `overwrite(condition)` to supply a replacement set. The condition selects target rows to remove and must be true for every incoming row. To delete rows without supplying replacements, use `DELETE FROM`. Use `UPDATE … SET` to change values in place logically. Omitting `WHERE` matches every row for either statement.

```python
from tempfile import TemporaryDirectory
from uuid import uuid4

from repark_dotnet.iceberg import Catalog
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as F

with TemporaryDirectory() as root, SparkSession.builder.create() as spark:
    catalog = Catalog.local(root, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    spark.register_catalog("shop", catalog)
    name = "shop.sales.orders"
    ddl = "region STRING, id BIGINT"
    initial = spark.createDataFrame([("east", 1), ("west", 2), (None, 3)], ddl)
    initial.writeTo(name).using("iceberg").create()
    before = spark.table(name)
    replacement = spark.createDataFrame([("east", 4)], ddl)
    operation = uuid4()
    replacement.writeTo(name).option("repark.commit-id", str(operation)).overwrite(F.col("region") == "east")
    assert catalog.reconcile("sales.orders", operation).rows == 1
    spark.sql("DELETE FROM shop.sales.orders WHERE region = 'west'")
    assert [row.id for row in spark.table(name).orderBy("id").collect()] == [3, 4]
    spark.sql("UPDATE shop.sales.orders SET region = 'north', id = id + 1 WHERE id = 4")
    assert [(r.region, r.id) for r in spark.table(name).orderBy("id").collect()] == [(None, 3), ("north", 5)]
    assert before.count() == 3
```

**UPDATE semantics.** All right-hand expressions see the original row, so `SET a = b, b = a` swaps two compatible columns. Only rows where the predicate is true evaluate the assignments. An updated partition key moves the row under the current partition spec. A matching assignment such as `SET id = id` counts as an update. With zero matches RePark .NET keeps the original snapshot. In the Spark 3.5.8 and Iceberg 1.10.0 comparison, Spark published an empty overwrite with unchanged files.

Use up to 128 distinct top-level targets and deterministic scalar expressions. Types must match or widen losslessly. Duplicate names, lossy casts, overflow and nulls in required columns fail the operation. Nested payloads support direct compatible references or a nullable target set to NULL. Local SQL accepts a target alias, including qualified assignments. Joined updates and subqueries are outside this example. The C# parser limits the clause to 65,536 characters and the engine limits the serialized assignment list to 64 KiB.

**Scope and cost.** This example describes a copy-on-write change to an unsorted local v2 Parquet table without delete manifests. The [AWS qualification guide](aws-glue-s3tables-qualification.md) separately covers copy-on-write and merge-on-read cases. For a predicate like `id = 42`, the C# planner can exclude files whose integer bounds or partition values prove there is no match. Those data files keep their paths and original sequence numbers. The engine reads every row group of each remaining file and writes its surviving rows under the current spec. A replacement that selects no files can still add matching input. A zero-match delete or zero-match replacement with empty input leaves the snapshot unchanged.

**When pruning applies.** Use direct integer comparisons, including supported ranges and `IN`. String comparisons use unsigned UTF-8 bounds. Boolean equality and inequality use one-byte bounds. Direct scalar `IS NULL` and `IS NOT NULL` use consistent value and null counts. Supported conditions can be combined with `AND` or `OR`. A column with a promoted type, an unsupported condition such as `id + 1 = 43`, or inconclusive metadata can require a full scan and rewrite. The planner keeps the file whenever the available evidence cannot rule out a match. A selected file can contain no matching rows. Only a no-op on the whole table guarantees all temporary files are discarded without a snapshot.

**Limits.** The default 1 GiB and 10,000 staged file limits apply to survivors of selected files and incoming rows together. The scan tracks selected file identities within the smaller of 64 MiB and one eighth of the engine memory limit. During publication, the live file and replacement indexes are each limited to 64 MiB and one million paths. Exceeding a limit fails the submission before the catalog pointer changes.

**Predicate rules.** Use a deterministic boolean expression on unqualified target columns. Comparisons, null checks and boolean combinations follow the native scalar type rules, including full native `Float32` (`FloatType`) comparisons and arithmetic. False and unknown retain existing rows. Either result on any incoming row rejects the entire replacement. Incoming rows must have the complete target column names and matching types. Column order may differ. Unsupported expressions, subqueries, aliases and extra statements fail before publication.

**Retries.** Supply the same operation UUID, predicate and ordered input to retry a WriterV2 replacement. The journal returns the original receipt even after a later append. A changed intent conflicts. The receipt counts incoming rows for a replacement and matched rows for a delete or update. Native UPDATE retries also require the original ordered assignments. SQL executes eagerly and generates a fresh operation ID on each submission. A repeated SQL statement can affect newer rows. Every publication checks the pinned metadata pointer, including unchanged operations.

**Spark differences.** Prefer a Column for portable code. RePark .NET also accepts a SQL predicate string, which PySpark resolves as a column name. The tested Spark connector rejected partial-file replacements and accepted an incoming row outside the predicate. RePark .NET supports partial-file replacements and enforces the incoming predicate. Native snapshots use the Iceberg operation `overwrite` even when a delete removes every row. Spark used `delete` for that case. Literal `F.lit(True)` and the string `"true"` retain the existing whole-table write path. Remote REST, AWS Glue (RPC & REST), and AWS S3 Tables catalogs also support COW and MOR SQL `DELETE`, `UPDATE`, `MERGE`, and predicate overwrite via journaled conditional publication (see the [AWS qualification runbook](aws-glue-s3tables-qualification.md)).

## Publish from Spark SQL

`SparkSession.sql` accepts a local Iceberg target and a supported native `SELECT ... FROM ...`. With the same session and catalog as above, run the following inside the context manager.

```python
    spark.sql(
        "CREATE TABLE shop.sales.audit USING iceberg PARTITIONED BY (bucket(16, id)) "
        "AS SELECT region, id FROM shop.sales.orders"
    )
    spark.sql("INSERT INTO shop.sales.audit BY NAME SELECT id, region FROM shop.sales.orders")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.sql("INSERT OVERWRITE TABLE shop.sales.orders BY NAME SELECT id, region FROM shop.sales.audit WHERE id = 3")
    assert [row.id for row in spark.table(name).orderBy("id").collect()] == [2, 3, 3]
```

**Partitioned creation** publishes the initial spec and the query result atomically. Use top-level SELECT output names in `PARTITIONED BY`. You can combine identity fields with `years(col)`, `months(col)`, `days(col)`, `hours(col)`, `bucket(n, col)` and `truncate(width, col)`. Generated names such as `id_bucket` and `amount_trunc` must be unique and valid Avro identifiers. An empty query still creates the partitioned table. For explicit schemas, table properties and `CREATE OR REPLACE TABLE` see the [separate SQL DDL examples](../tests/iceberg/test_spark_iceberg_sql_and_df_parity.py).

| INSERT form | Binding rule |
| --- | --- |
| `INSERT INTO t SELECT ...` | Uses SELECT position in target schema order. |
| `INSERT INTO t (id, region) SELECT ...` | Uses the supplied target order. Optional columns outside the list become null. |
| `INSERT INTO t BY NAME SELECT ...` | Matches each SELECT output by exact name. Supply each required target field once. Omitted optional fields use the write default or null. Aliases can rename or reorder outputs. |

These rules also apply to `INSERT OVERWRITE`. The optional `TABLE` keyword precedes the target. A column list and `BY NAME` cannot be combined. The [installed-wheel cases](../tests/iceberg/test_spark_iceberg_sql_and_df_parity.py) also cover `INSERT INTO ... VALUES` and static partition overwrite.

**Static partitions.** From `1e150a8`, assign each static key once, using its current column name. Only top-level identity source columns in the current default spec qualify. Supply exactly the remaining columns in table order, omitting the assigned columns even when their values would agree. For example, given `orders(id BIGINT, region STRING)` partitioned by `region`, use `INSERT INTO orders PARTITION (region='west') SELECT CAST(9 AS BIGINT)`. This also applies to `INSERT OVERWRITE`. Static `NULL` assignments are unsupported. Spark Connect rejects static clauses.

Avoid this syntax on `f14555e`. The [audit](audit-2026-12-21.md#static-partition-inserts) documents silent writes to an unintended partition on that revision. Check the installed build since both wheels report `0.90.0`.

**The SQL default is static.** Without an explicit partition clause, a static overwrite replaces every row, even when the query returns no rows. Set the session option to `dynamic` to replace only partitions present in the result. An empty dynamic overwrite preserves the table.

SQL statements execute eagerly and return an empty result. INSERT checks the table UUID, snapshot, schema and partition spec captured at binding. A change to the target during the write fails the conditional commit. For jobs that retry across process boundaries, use WriterV2 with a durable operation UUID or the explicit `write.iceberg` API. It accepts `mode="overwritePartitions"` locally and optional `expected_schema_id` and `expected_spec_id` guards alongside the table UUID and snapshot. The latter guards also work for REST append and whole-table overwrite. Hosts predating 0.50 reject these guarded requests.

## Estimate a scan and evolve a schema

`session.read.plan_iceberg("shop.sales.orders", columns=["id"])` reads manifest metadata and reports candidate data files, distinct applicable deletes, bytes, record counts and partition spec IDs. Counts precede deletes and residual filters. Missing bounds retain candidate files. The planner does not open Parquet files.

`catalog.create_table("sales.empty", schema=arrow_schema)` creates a table with no snapshot. For an existing table, use a conditional metadata change. All column references in a batch bind to original field IDs. Supply a stable operation UUID on retry.

```python
before = catalog.inspect("sales.orders")
change_id = uuid4()
receipt = catalog.evolve_schema(
    "sales.orders",
    [{"op": "add", "column": "status", "type": "string"}],
    expected_table_uuid=before["uuid"],
    expected_snapshot_id=before["snapshot_id"],
    expected_schema_id=before["schema_id"],
    commit_id=change_id,
)
assert receipt.snapshot_id == before["snapshot_id"]
```

The local profile supports optional primitive and complex additions, required-to-optional changes, renames, reordering, drops and safe primitive promotions at the root and inside structs, list elements and map values. See [nested changes and Spark SQL](iceberg-maintenance.md#change-nested-fields) for paths, map key restrictions and retry behavior. It rejects incompatible changes to identifier, partition and sort fields. Schema changes leave data files, snapshot IDs and snapshot history intact. Explicit snapshot and tag reads use historical schemas. Branch and current reads use the current schema.

## Inspect retained storage

Use [`catalog.retention_inventory("sales.orders")`](iceberg-retained-files.md) for a path-free count of distinct data and delete files and their declared bytes across every retained snapshot of a local table. A shared path counts once, in the first applicable group among current, other named heads and history. All three groups contain referenced files.

Use [`catalog.creation_inventory("sales.orders")`](iceberg-retained-files.md#inspect-pending-table-creation) before a local table exists or after a competing creator wins. It returns the current pointer status and pending creator count across provisional UUIDs. Keep each operation ID for reconciliation.

Use [`catalog.metadata_inventory("sales.orders")`](iceberg-retained-files.md#trace-metadata-and-manifests) for the current and directly logged metadata, manifest lists and distinct data and delete manifests. The inventory includes [registered local readers, compactions and MERGE activity](iceberg-retained-files.md#register-a-local-reader). Pass `pinned_snapshot_ids` for additional known readers and `expected_metadata_sha256` from the data inventory to require the same revision. The [statistics groups](iceberg-retained-files.md#account-for-statistics-files) separate the current revision from previous-only objects. Keep all referenced files protected.

Use [`catalog.write_staging_inventory("sales.orders", operation_id, expected_table_uuid=table_uuid)`](iceberg-retained-files.md#locate-registered-output-for-one-operation) to inspect output for a single operation on an existing local table. Supply the UUID saved before submission. The catalog counts files and bytes only for registered attempts against the current revision. A missing or empty target can still belong to a live writer. Reconcile the operation separately. None of these inventories grants permission to remove files.

## Stream a file inventory

Use `file_pages` to inspect live data, position deletes and equality deletes in manifest order. The host resolves the table once when the stream opens. A later commit cannot change its snapshot. Supply `snapshot_id` to inspect a retained historical snapshot. The following example counts data rows before applying deletes.

```python
from repark_dotnet.iceberg import Catalog

catalog = Catalog.local("/srv/shop", name="shop")
with catalog.file_pages("sales.orders", page_size=256, max_page_bytes=1 << 20) as pages:
    print(pages.table_uuid, pages.snapshot_id, pages.metadata_sha256)
    rows = sum(item["record_count"] for page in pages for item in page if item["content"] == 0)
print(rows)
```

Each Arrow batch contains up to 1,024 files by default and has a conservative 1 MiB row budget. Configure 1–65,536 files and 256 bytes–16 MiB per page. A single entry that cannot fit raises an error. An empty table returns no pages. Use the context manager to release the host on early exit. Only successful exhaustion verifies the complete inventory. A late duplicate, missing manifest or I/O failure can still invalidate a partial result. Restart an interrupted scan with the same retained snapshot and verify the table UUID. The stream does not lease files against cleanup.

The C# equivalent is `IcebergFileInspection.FilePagesAsync(table, options, snapshotId, cancellationToken)`. `IcebergFilePageOptions` also controls the budgets for detecting duplicate file paths (64 MiB) and manifest paths (16 MiB) across pages. Exceeding either budget fails the scan. Python `catalog.files(...)` collects all pages into one tuple and needs memory for the entire result. The old single-response JSON protocol retains its 16 MiB limit.

The same API accepts [REST and Glue catalogs](#remote-catalogs). Each stream loads the catalog pointer once, then reads the selected metadata, manifest list and manifests. Signed S3 ranges use the pinned object identity. The host checks each file location against storage grants before returning it. Relocated exports report their original logical paths. No Parquet object is opened or staged. A successful inventory verifies manifest descriptors and access to metadata. Check data access and row values with a separate scan. Treat the returned paths as sensitive.

## Read a snapshot from C#

Reference the `RePark` and `RePark.Iceberg` projects from a .NET 11 application. The consumer owns the Arrow batches. The query can be enumerated again against the same immutable table revision.

```csharp
using RePark;
using RePark.Iceberg;

var catalog = new IcebergLocalCatalog("/srv/shop", "shop");
var table = await catalog.LoadTableAsync(["sales", "orders"]);
var scan = QueryEngine.BindIceberg(table);
long count = 0;
foreach (var batch in scan.Read(CancellationToken.None))
{
    using (batch) count += batch.Length;
}
Console.WriteLine(count);
```

To exercise the embedded reader against the [independent Java fixture](../tests/fixtures/iceberg/README.md) without a database, replace the catalog and table declarations with the following lines and run from the repository root.

```csharp
var files = new IcebergLocalFileIO("tests/fixtures/iceberg/v2-deletes", "iceberg-fixture://v2-deletes/");
var table = await IcebergTable.LoadAsync(files, "iceberg-fixture://v2-deletes/metadata/v3.metadata.json");
```

Expect six visible rows. Passing `snapshotId: 1001` to `BindIceberg` returns eight. A logical prefix maps a trusted, relocated export into the local warehouse. Position deletes compare the original Iceberg paths. No network requests are made by this provider.

## Scope

The v2 example above handles Parquet data files with physical field IDs or an [explicit legacy name mapping](iceberg-native.md#legacy-parquet-field-names), Avro manifest lists and manifests with null or deflate compression, position and equality deletes, renames, reordering, missing optional fields and integer widening. Projection retains hidden equality keys. Simple integral and date comparisons can skip files, with residual filters retained. The engine verifies required delete files before returning rows and bounds the in-memory indexes. Exceeding a limit fails the scan.

Use a trusted local filesystem with immutable data objects. The reader rejects symlink components, locations outside the root, storage redirection, encrypted files, unsupported formats and unsupported selected types. General type promotion and spilling large delete indexes need further work. `Catalog` and `NativeCatalog` resolve to the same implementation.

## Remote catalogs

Set `max_concurrent_requests` on `s3_storage` to bound [projected range reads](iceberg-native.md#s3-range-reads). The default is four per staged projection.

For remote reads, configure the host with explicit trusted origins and storage grants. A request may narrow those grants. Credentials belong in the host environment and stay out of plans. Use HTTPS in deployments. Plain HTTP is limited to loopback tests.

```python
from repark_dotnet.iceberg import Catalog, s3_storage

storage = s3_storage(
    endpoint="https://s3.us-east-2.amazonaws.com",
    region="us-east-2",
    allowed_locations=["s3://example-lab/warehouse/"],
    scratch_directory="/srv/repark/scratch/reads",
)
remote = Catalog.rest("https://catalog.example.org/", storage=storage, warehouse="analytics")
glue = Catalog.glue(region="us-east-2", catalog_id="123456789012", storage=storage)
```

| Environment setting | Host authorization |
| --- | --- |
| `REPARK_ICEBERG_REST_ORIGIN`, `REPARK_ICEBERG_REST_TOKEN` | Trusted REST origin and optional bearer credential |
| `REPARK_ICEBERG_GLUE_ORIGIN`, `REPARK_ICEBERG_GLUE_CATALOG_ID` | Regional Glue origin and optional expected 12-digit AWS account |
| `REPARK_ICEBERG_S3_ORIGIN`, `REPARK_ICEBERG_S3_ALLOWED_LOCATIONS` | Trusted S3 origin and a JSON array of canonical S3 prefixes ending in a slash |
| `REPARK_ICEBERG_SCRATCH_ROOT`, `REPARK_ICEBERG_SCRATCH_MAX_BYTES` | Existing absolute staging root and byte ceiling, default 4 GiB |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_CREDENTIAL_EXPIRATION` | AWS credentials, optional session token and expiry |
| `REPARK_ICEBERG_LOCAL_WAREHOUSE` | Allowed local root for REST catalogs using `local_storage` |

Legacy `QENGINE_ICEBERG_*` environment variables, `qengine.*` session/config keys, and `qengine.commit-id` options remain accepted as fallbacks.

The preceding example reads metadata. For writes the [native Glue writer](../src/RePark.Iceberg/Catalogs/Glue/IcebergGlueWriter.cs) uses conditional publication. The [offline cases](../tests/iceberg/test_aws_remote_writes.py) exercise Glue RPC, Glue REST and S3 Tables, including denial without host authorization. See the [qualification guide](aws-glue-s3tables-qualification.md) for the tested combinations. The [REST recovery guide](iceberg-recovery.md) explains the additional authorization for an existing writable S3 table. [Range reads](iceberg-native.md) retain identity and byte limits across all requests. Loopback tests exercise the protocol. No live AWS permission or service-level guarantee follows from those tests.

The [Spark JDBC test](../scripts/iceberg/spark_roundtrip.py) checks both directions with Spark 4.1.4, the Java Iceberg 1.12.0 connector and SQLite. Spark reads all three native snapshots and appends a fourth. RePark .NET checks the new head and the earlier pins. Both profiles check the installed environment for forbidden Python Iceberg packages.

See the [capability matrix](../scripts/iceberg/native-matrix.json), [migration roadmap](iceberg-integration-plan.md) and [dependency audit and upgrade guide](iceberg-audit.md).
