# Extended Spark batch operations

These operations are available through `repark_dotnet.spark.sql`. They build native RePark .NET plans and execute in the local .NET host. Operations that resolve columns or types can run schema analysis while building the plan.

## Repark-style SQL

The 0.90+ API exposes two spellings of the same local interface. `repark_dotnet.ReparkSession` is an alias of `repark_dotnet.spark.sql.SparkSession`. Both use the supported Spark SQL subset, one C# planner and the same Arrow transport. A context manager is optional.

For a notebook or short script, just import `repark_dotnet` and run queries directly. The first module-level call creates a shared session that closes its native worker and staging directory automatically at interpreter or Jupyter kernel exit. DataFrames render rich HTML previews in Jupyter (`spark.sql.repl.eagerEval.enabled` supports `auto`, `true`, and `false`, alongside `maxNumRows` and `truncate`). Call `rp.stop()` only if you want to release memory or clear temporary views early.

```python
import repark_dotnet as rp

assert rp.sql("SELECT 5 / 2 AS q").collect()[0].q == 2.5
rp.sql("SELECT 7 AS amount").create_or_replace_temp_view("orders")
rp.sql("SELECT SUM(amount) AS total FROM orders").show()
```

For a job with its own limits or catalogs, keep the session handle (`with` block or `session.stop()`). Open sessions also clean up automatically at interpreter exit. The following block also works inside a function that has no access to the default session.

```python
from repark_dotnet import ReparkSession, sql
from repark_dotnet.spark.sql import functions as F

session = ReparkSession.builder.app_name("research").create()
try:
    orders = session.create_dataframe([("east", 2), ("east", 5)], "team STRING, amount LONG")
    orders.create_or_replace_temp_view("orders")
    grouped = orders.group_by("team").agg(F.sum("amount").alias("total"))
    result = sql("SELECT team, SUM(amount) AS total FROM orders GROUP BY team", session=session)
    assert result.to_arrow().equals(grouped.toArrow())
finally:
    session.stop()
```

### Which session runs a query?

1. `sql(text, session=s)` uses `s` without changing the active or default session. A closed handle raises an error.
2. Otherwise `sql(text)` checks the calling thread's open active session, then the process-wide open default. Only if both are absent does it create an implicit session. The first creation is serialized. Threads using the same session see its views and catalogs.
3. `builder.create()` creates a new active session and sets the default if none exists. `builder.get_or_create()` can reuse an existing session, including an implicit one. Use `session.new_session()` for a separate session with inherited settings. It does not activate the new session. Temporary views and manually registered catalogs stay with their owner. Catalogs configured through inherited settings can resolve to the same storage.
4. `repark_dotnet.stop()` closes only a session created implicitly by module-level helpers (`sql`, `read`, `table`, `range`, `create_dataframe`, `from_dicts`, `scan_parquet`, `register_catalog`), even if another session is now active. It is safe to call twice, and `atexit` automatically closes remaining open sessions on interpreter or Jupyter kernel shutdown. Code that creates a session explicitly can close it early with `session.stop()` or `with`. Finish shared work before closing a session. Frames keep their original session and view bindings. An action on a stopped session fails.

A read builds a lazy plan. The first local action starts the bundled worker. A repeated action can reuse the worker and plan, and reads the inputs again. `profile()` executes a separate action. Supported Iceberg write statements run eagerly through the same catalog checks as `session.sql()`. Use the explicit session method when supplying a MERGE operation ID or expected table UUID. Module-level SQL accepts trusted SQL text and an optional session only.

### Supported spellings and limits

| Repark-style call | Spark-style call |
| --- | --- |
| `builder.config_file`, `to_polars` | `builder.configFile`, `toPolars` |
| `builder.app_name`, `builder.get_or_create` | `builder.appName`, `builder.getOrCreate` |
| `get_active_session`, `get_default_session`, `new_session` | `getActiveSession`, `getDefaultSession`, `newSession` |
| `create_dataframe`, `read_parquet(path)` | `createDataFrame`, `read.parquet(path)` |
| `create_temp_view`, `create_or_replace_temp_view` | `createTempView`, `createOrReplaceTempView` |
| `group_by`, `order_by`, `drop_duplicates`, `union_by_name` | `groupBy`, `orderBy`, `dropDuplicates`, `unionByName` |
| `with_column`, `with_columns`, `with_column_renamed`, `with_columns_renamed` | `withColumn`, `withColumns`, `withColumnRenamed`, `withColumnsRenamed` |
| `to_arrow`, `to_pandas`, `to_local_iterator` | `toArrow`, `toPandas`, `toLocalIterator` |

Aliases preserve the original argument names. Use `frame["profile"]` for a column whose name collides with a method. Both APIs collect Spark-style `Row` objects. The lower-level `repark_dotnet.Session` has separate ownership and returns dictionaries. Its views are outside module-level session lookup.

A `SELECT` without `FROM` binds to one row with zero columns. Regular projection, filtering, aggregates, union and limit still apply. Use explicit output aliases. `SELECT *` requires a source. See the [numeric literal rules](types.md#numeric-literals-in-select) for decimal inference. The Spark façade (`repark_dotnet.spark.sql`) supports named/positional SQL parameters and maps blank SQL/filter errors to `ParseException` and missing tables to `AnalysisException`, while preserving the base `repark_dotnet.Session` error contract. The [session tests](../tests/spark/test_repark_session.py) and [Classic comparisons](../scripts/spark/test_generated_orders.py) define the verified cases.

### Explicit session profiles

Both YAML (`reparkdn.yaml`) and TOML (`repark.toml`) profiles are supported via `config_file` / `configFile`. As a minimal TOML example, save the following as `repark.toml`. Use an absolute path to a disposable local warehouse if you want to try the optional catalog block. The example query needs no catalog.

```toml
[default.session]
memory_limit_gb = 1
batch_size = 8192

[default.conf]
"repark.maxStateRows" = 100000

[research.session]
app_name = "research"
execution_parallelism = 2
parquet_parallelism = 2

[research.catalog.lab]
type = "sqlite"
warehouse = "/tmp/repark-example/warehouse"
```

```python
from repark_dotnet import ReparkSession, sql

session = ReparkSession.builder.config_file("repark.toml", profile="research").create()
try:
    frame = sql("SELECT 42 AS answer", session=session)
    assert frame.to_arrow().column("answer")[0].as_py() == 42
finally:
    session.stop()
```

Python 3.11 and later include the TOML reader. On Python 3.10 install the wheel with the `profiles` extra. Both builders accept `config_file` and `configFile`. The builder reads the specified file immediately. It does not search the working directory, select a profile from the environment or expand variables in values. Passing `None` clears the file selection. The selected profile must exist and defaults to `default`.

Settings apply in increasing priority from engine defaults through the optional `default` table and the selected profile to explicit builder calls. An explicit `.config()` or `.app_name()` wins even if it comes before `.config_file()`. Memory is a positive whole number of GiB. Parallelism ranges from 1 to 8. Use `conf` for other supported builder properties with quoted or dotted keys. Specifying the same property twice in one layer is an error.

A `catalog.lab` table supplies `spark.sql.catalog.lab.*` properties to the existing native Iceberg adapter. Each higher layer that mentions an alias replaces that alias's **entire** configuration. Supply the full block again when changing warehouses. This prevents inherited write permissions from following an alias to a different warehouse. Use trusted files and keep credentials out of TOML.

A builder with a profile can reuse an active or default session via `get_or_create()` only if the file snapshot, profile name, effective settings and application name match. Use `create()` to keep a second configuration independent and pass `session=` explicitly when switching between sessions. Separate sessions can still point at the same warehouse.

Install Polars or pandas separately if needed. `frame.to_polars()` uses `polars.from_arrow(..., rechunk=False)` and `frame.to_pandas()` uses PyArrow's pandas converter. Each call executes the query and collects its full result. To convert twice without rerunning the query, save `frame.to_arrow()` once. See the [conversion measurements](../tools/benchmarks/operator-profiles.md) and [profile tests](../tests/spark/test_repark_profiles.py).

## Verified inputs

For `spark.createDataFrame(rows, schema)`, 0.85 verifies declared Python values before Arrow conversion. Integer fields require Python integers within the declared width and reject booleans and fractional values. Supply floats for floating fields and strings for string fields. Nested structs, arrays and maps check the same rules at each leaf. A rejected value cannot reach an Iceberg create or append.

Use an explicit SQL cast for intentional narrowing. For example, declare `amount double` for `[(12.9,)]`, then use `CAST(amount AS INT)` if truncation is required. Preserve financial quantities using `Decimal` and a suitable decimal type. The façade rejects rounding, nonfinite decimals, finite float32 overflow and implicit time loss from datetime to date. Pass `stamp.date()` when extracting the date is intentional. A timezone-free timestamp preserves the wall clock. These checks are stricter than Classic Spark in some cases.

Typed Arrow tables, batches and mapped Arrow columns keep their safe-cast behavior. Schema inference without a declared type remains a separate path. Sampling and disabling verification remain unsupported.

## DataFrame operations

| API | Supported behavior |
| --- | --- |
| `dropDuplicates(subset=None)`, `drop_duplicates` | Return one complete row per distinct key tuple. Omit the subset to compare all columns. An empty subset keeps one row when the input has rows. Any matching row may be selected when payloads differ. |
| `unionByName(other, allowMissingColumns=True)` | Keep the left column order and append right-only columns in their original order. Use typed nulls for absent columns and keep duplicates. Common columns support matching types and widening among integer, long, double and decimal. |
| `dropna`, `na.drop` | Keep rows that meet the requested nonmissing count. Both null and double NaN count as missing. Positive and negative infinity count as present. |
| `fillna`, `na.fill` | Fill null and double NaN using scalar replacements or a column-to-value mapping. Scalars apply to compatible columns in the subset. Mapping values use the target column's type and checked conversion. |
| `GroupedData.sum`, `avg`, `mean`, `min`, `max` | Aggregate the named numeric columns or all numeric columns. Dictionary aggregations support count, sum, avg, mean, min and max and follow the Python mapping's order. |
| `functions.min_by`, `functions.max_by` | Select a value using the minimum or maximum non-null order key. Tied order keys can select any matching value. |
| `Column.eqNullSafe`, `Column.between`, `Column.isNaN`, `functions.isnan` | Build native predicates. Null-safe equality treats two null values as equal. Bounds are inclusive and follow SQL null propagation. |

## Filtering by key and classifying rows

A semi join keeps each left row that has a match. An anti join keeps each left row that has none. A null in any key component prevents a match. Repeated right keys never multiply left rows. The output lists keys in the supplied order followed by the remaining left columns. The local façade accepts `semi`, `leftsemi`, `left_semi` and their anti equivalents. Use `left_semi` and `left_anti` with the core API. Distributed placement currently supports inner and left outer joins.

```python
from repark_dotnet.spark.sql import SparkSession, functions as F

with SparkSession.builder.create() as spark:
    events = spark.createDataFrame([(1, " north "), (2, None)], "id INT, label STRING")
    allowed = spark.createDataFrame([(1,), (1,)], "id INT")
    report = events.join(allowed, "id", "left_semi").select(
        "id",
        F.when(F.col("label").isNull(), "unknown")
        .when(F.length(F.trim("label")) == 0, "empty")
        .otherwise(F.upper(F.trim("label")))
        .alias("region"),
    )
    assert report.collect() == [(1, "NORTH")]
```

`when` selects the first true predicate. False and null predicates fall through. An omitted `otherwise` yields null. SQL supports searched `CASE WHEN … THEN … ELSE … END` and `IF(condition, value, fallback)`. Both result expressions must have compatible types. Numeric branches can widen, while mixed date and timestamp branches need an explicit cast. Only the chosen result executes. A derived table can appear in `FROM` or `JOIN`, including its own ordering and limit. Use unqualified column names and introduce an optional alias with `AS`. Correlated and scalar subqueries are outside this dialect.

`length` counts Unicode code points and `trim` removes ordinary spaces at both ends. The tested Linux build uses system ICU root casing for `upper` and `lower`. Systems without accessible Linux ICU use .NET invariant casing, which can differ on contextual mappings and expansions such as ß. `year`, `month` and `dayofmonth` extract calendar fields from dates, UTC instants and timestamp-without-timezone wall clocks. These functions propagate nulls.

## Column names and missing values

The façade resolves names case-sensitively and uses UTC and checked casts. Quote literal dotted column names when supplying column expressions, as in `F.col("`order.id`")`. Deduplication subsets and name-based union match the schema's stored names directly. When consuming unnamed aggregate columns, Spark can include internal optimizer metadata in the schema. Use explicit aliases in shared code when selecting report fields by name.

```python
from repark_dotnet.spark.sql import SparkSession, functions as F

with SparkSession.builder.create() as spark:
    monday = spark.createDataFrame(
        [(1, "west", 5), (1, "west", 5), (2, "west", None)],
        "id BIGINT, region STRING, amount BIGINT",
    )
    tuesday = spark.createDataFrame(
        [(3, 7, "west", "online")],
        "id BIGINT, amount BIGINT, region STRING, channel STRING",
    )

    totals = (
        monday.unionByName(tuesday, allowMissingColumns=True)
        .dropDuplicates(["id"])
        .na.fill({"amount": 0})
        .groupBy("region")
        .agg(F.sum("amount").alias("total"))
    )
    assert totals.first().total == 12
```

The [native tests](../tests/spark/test_spark_extended.py) cover plan construction, checked conversions and boundary cases. The [Classic Spark comparisons](../scripts/spark/test_extended.py) compare field names, logical types, nullability and row multiplicities with the stock JVM engine. See the [Spark and Iceberg guide](spark-iceberg.md) for the other execution routes.

## Membership, ranges and text predicates

With the core DataFrame API or the Spark façade, use `col("region").isin("NE", "SW")` for membership and `col("qty").between(1, 10)` for inclusive bounds. A Python string argument is a literal. Use `col("threshold")` to refer to a different input column. The SQL forms are `IN`, `NOT IN`, `BETWEEN` and `NOT BETWEEN`. SQL requires a nonempty list. An empty DataFrame membership list returns false, including for null inputs.

A match returns true even if the list also contains null. An unmatched value with a null in the list yields unknown, so negating that test still excludes the row from a filter. A null bound in `BETWEEN` follows the three-valued conjunction of the two comparisons. An applicable false comparison is enough to return false. Comparisons use RePark .NET's existing scalar types and numeric conversion rules.

```python
from repark_dotnet.spark.sql import functions as F

recent = sales.where(
    F.col("region").isin(["NE", "SW"])
    & F.col("qty").between(1, F.col("capacity"))
    & F.col("sku").like("A_%")
)
```

`like` matches the entire string. A percent sign matches any number of characters, and an underscore matches one Unicode code point. A backslash escapes a wildcard or another backslash. SQL can supply an explicit escape character, as in `sku LIKE 'A!_%' ESCAPE '!'`. For literal tests use `contains`, `startswith` or `endswith`. These compare case-sensitively and treat percent signs and underscores as ordinary text.

For a direct integer or Date32 Parquet column with literal candidates or bounds, the engine can skip row groups whose recorded extrema exclude every match. It evaluates the residual predicate on retained groups. Nulls, dynamic expressions, missing statistics and negation can limit pruning. Compare `parquetRowGroupsRead` and `batchPredicateRows` in the profile. Set `batch_predicates=False` to check the scalar filter independently of file pruning.

## Grouped filters and distinct counts

```sql
SELECT desk, COUNT(DISTINCT symbol) AS symbols, SUM(units) AS quantity
FROM trades
WHERE units > 0
GROUP BY desk
HAVING symbols >= 2 AND COUNT(*) >= 10
ORDER BY quantity DESC
```

`WHERE` filters input rows. `HAVING` filters the completed groups and keeps only true predicates. It can reference grouping columns, output aliases and aggregate calls omitted from the output. A grouping column takes precedence over an alias of the same name. A matching aggregate in `HAVING` can reuse a projected metric.

```python
from repark_dotnet.spark.sql import functions as F

active = (
    trades.filter(F.col("units") > 0)
    .groupBy("desk")
    .agg(F.count_distinct("symbol").alias("symbols"),
         F.sum("units").alias("quantity"), F.count("*").alias("rows_seen"))
    .filter((F.col("symbols") >= 2) & (F.col("rows_seen") >= 10))
    .select("desk", "symbols", "quantity")
    .orderBy(F.col("quantity").desc())
)
```

`count_distinct` and `countDistinct` count unique non-null values. The result is a non-null 64-bit integer. A group of null values returns zero, as does a global count on an empty input. One aggregate stage supports one distinct source column alongside ordinary metrics. Project computed values to a named column first. Use separate stages for independent distinct columns.

Without spill, the engine accounts for group state and unique values in memory. With spill enabled it sorts by the grouping keys and value, counting adjacent changes. For [integer counts in text groups](adaptive-aggregation.md#counting-distinct-integers-within-text-groups), a single in-memory run can count directly from sorted rows. The general reducer compares keys in sorted Arrow pages and materializes a key at group and page boundaries. When the only metric is a single distinct count, it returns the resulting page directly. Mixed aggregates can require extra disk space to replay the projected columns in input order for ordinary reductions.

## Text and calendar transforms

```python
from repark_dotnet.spark.sql import functions as F

report = events.select(
    F.substring("reference", -4, 4).alias("suffix"),
    F.lpad("code", 6, "0").alias("padded"),
    F.concat_ws("/", "region", "desk").alias("label"),
    F.add_months("invoice_date", 1).alias("due"),
    F.datediff(F.last_day("invoice_date"), "invoice_date").alias("remaining"),
)
```

SQL accepts the same function names. `substring` counts Unicode code points, starting at one. Negative positions count from the end and zero starts at the first character. `substr` also accepts an omitted length. `lpad` and `rpad` truncate long inputs or repeat a pad string. `concat_ws` skips null inputs, preserves empty strings and returns null for a null separator. In Python, separators and pads are literal strings. Use column expressions to vary them by row.

`date_add` and `date_sub` shift by whole days. `add_months` clips to the last valid day of the target month. `last_day` finds the end of the input month. These functions produce Arrow date32. `datediff(end, start)` returns signed 32-bit days. Date arguments accept dates and timestamps, with UTC day boundaries for instants. Cast string inputs to dates explicitly. Out-of-range results raise an overflow error.

## Set operations

| SQL | DataFrame | Copies of each row in the result |
| --- | --- | --- |
| `INTERSECT` | `left.intersect(right)` | One when both inputs contain the row |
| `INTERSECT ALL` | `left.intersectAll(right)` | The smaller of the two input counts |
| `EXCEPT` | `left.subtract(right)` | One when only the left input contains the row |
| `EXCEPT ALL` | `left.exceptAll(right)` | Left count minus right count, with a minimum of zero |

These operations compare the complete row by position, including equal nulls. Inputs need the same width and matching Arrow types. Output names come from the left. Use explicit casts before combining inputs with different types. SQL also accepts `MINUS` as a synonym for `EXCEPT`. `INTERSECT` binds more tightly than `UNION` and `EXCEPT`. Parentheses can override precedence. Specify an outer `ORDER BY` for deterministic ordering.

The native executor puts right-hand rows first in a stable sort on all data columns. For each run of equal values it tracks a single row and the right-hand count. The sort shares the query memory and spill budgets. Provision spill for both inputs when they exceed the in-memory state limit.
