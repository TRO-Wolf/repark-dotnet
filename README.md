# RePark .NET

[Build and test](#build-and-verify) · [Docs](docs/README.md) · [Python API](docs/spark-batch.md) · [Iceberg](docs/iceberg-dotnet.md) · [AWS Qualification](docs/aws-glue-s3tables-qualification.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

> **RePark .NET** is the **.NET (`C#`) version of RePark** — a standalone analytical SQL, lazy DataFrame (PySpark & Polars styles), and native Apache Iceberg V2/V3 engine built on .NET 11, C# 15, and Apache Arrow. It is packaged for Python as `repark-dotnet` (`ReparkSession` / `import repark_dotnet as rp`) with **no JVM, no Spark installation, no PyIceberg, and no Rust RePark runtime dependencies**.

All query planning, vectorized Arrow execution, Iceberg catalog/storage/commit authority (Local SQLite, REST, AWS Glue RPC/REST, and AWS S3 Tables), and local RAM + persistent SQLite WAL disk block caching live in C#, while Python remains typed and thin.

The [engine diagram](docs/architecture.svg) shows the query path, snapshot commits and the path from local maps to authenticated remote reducers. The [architecture](docs/architecture.md) covers the Python protocol, Arrow buffer ownership, distributed shuffle and recovery design, streaming checkpoints and PySpark compatibility milestones.

The [source map](docs/architecture.md#source-map) shows where to make changes and how to check them.

The [Spark and Iceberg guide](docs/spark-iceberg.md) shows how to run a PySpark-style transform locally, insert C# operators into a Spark job, connect an unmodified PySpark client and read or update a pinned Iceberg table. See the [batch API](docs/spark-batch.md), [distributed plans](docs/distributed-plans.md), [native Iceberg scans](docs/iceberg-native.md) and [transaction recovery](docs/iceberg-recovery.md) for supported operations and limits.

## Roadmap

The [delivery plan](docs/roadmap.md) tracks query performance, Spark SQL compatibility and Iceberg qualification. The [December 21 audit](docs/audit-2026-12-21.md) covers the static partition write issue and its fix. The [controlled comparison](tools/benchmarks/paired-pr-controls.md) separates the two PRs from the Q21 bitmap change. The [pinned Parquet and distinct count study](tools/benchmarks/pinned-decode-and-counts.md) measures Q17 reads and Q21 allocation at two scales. The [composite grouping study](tools/benchmarks/composite-admission-and-decoder.md) covers Q10 memory, all 22 queries and the physical Parquet reads behind Q17 and Q13. See the [Q9 spill and worker study](tools/benchmarks/spill-reuse-and-scaling.md) for Q5 runtime controls and the [scaling study](tools/benchmarks/scale-2026-12-22.md) for concurrent processes. Studies name engine milestones such as 0.98, which are not package versions. See [version numbers](docs/roadmap.md#version-numbers) for the revision behind each milestone.

The [native .NET Iceberg guide](docs/iceberg-dotnet.md) covers local SQLite, REST, AWS Glue (RPC & REST), and AWS S3 Tables access for Iceberg V2 and V3 from C# and Python (`ReparkSession` / `SparkSession`, including declarative YAML multi-catalog setup and opt-in RAM + persistent disk caching). The base wheel includes the native .NET engine — **no PyIceberg, JVM, or Rust RePark runtime dependency is required**. Spark 4.1 with the Apache Iceberg Java 1.12 connector independently verifies interoperability. See the [AWS Glue & S3 Tables qualification runbook](docs/aws-glue-s3tables-qualification.md), [Iceberg dependency audit and upgrade guide](docs/iceberg-audit.md), [implementation roadmap](docs/iceberg-integration-plan.md) and [production qualification plan](docs/iceberg-production-qualification.md) for evidence and qualification scope.

The [Spark roadmap](docs/spark-integration-plan.md) tracks PySpark compatibility, the executor bridge and Connect. Earlier milestones are in the [0.25–0.34](docs/history/waves-025-034.md) and [0.35–0.44](docs/history/waves-035-044.md) plans.

## Run a query

Build a Linux x86-64 wheel from this checkout with the SDK pinned in [global.json](global.json), Python 3.12 and uv. The wheel bundles the .NET host. Install it in a Python 3.10+ environment.

```bash
uv run --no-project --python 3.12 --with build==1.6.1 python scripts/build_wheel.py
python -m pip install ./dist/repark_dotnet-0.100.0-py3-none-linux_x86_64.whl
```

```python
from repark_dotnet import Session, functions as F

with Session() as session:
    sales = session.createDataFrame({
        "team": ["east", "west", "east", "west"],
        "amount": [20, 8, 30, None],
    })
    sales.createOrReplaceTempView("sales")
    leaders = (
        sales.filter(F.col("amount").isNotNull())
        .groupBy("team").agg(F.sum("amount").alias("revenue"))
        .orderBy(F.col("revenue").desc()).limit(1)
    )
    print(leaders.collect())  # [{'team': 'east', 'revenue': 50}]

    sql = session.sql("""
        SELECT team, SUM(amount) AS revenue FROM sales
        WHERE amount IS NOT NULL
        GROUP BY team ORDER BY revenue DESC LIMIT 1
    """)
    assert sql.toArrow().equals(leaders.toArrow())
    print(sql.explain())
```

For interactive notebooks and scripts, use `import repark_dotnet as rp` directly with no context manager or teardown boilerplate. Module-level helpers (`rp.sql`, `rp.read`, `rp.table`, `rp.range`, `rp.create_dataframe`, `rp.from_dicts`, `rp.scan_parquet`, `rp.register_catalog`) share the active session and close automatically when Python or a Jupyter kernel exits. Call `rp.stop()` anytime if you want to release memory or reset temporary views early.

```python
import repark_dotnet as rp

print(rp.sql("SELECT 5 / 2 AS q").collect()[0].q)  # 2.5

sales = rp.from_dicts([{"team": "east", "amount": 20}, {"team": "west", "amount": 8}])
sales.createOrReplaceTempView("sales")
rp.sql("SELECT team, SUM(amount) AS revenue FROM sales GROUP BY team").show()
```

A session starts a private .NET worker on its first local action and reuses it for later actions. Keep the session open across queries to amortize startup. The worker reopens source files and resets query state on each action. Closing the session releases the process. Use `Session(reuse_worker=False)` for a fresh process per action.

Parquet scans use one reader by default. For files with multiple row groups, try `Session(parquet_parallelism=4)` and inspect `frame.profile()["maxParquetReadersPerScan"]`. This is a ceiling. A [short filtered scan](docs/architecture.md#short-filtered-parquet-scans) can use one reader to avoid queueing wide batches. The [0.12 performance plan](docs/history/performance-0.12.md) covers reader limits, memory, benchmark methodology and rollback.

With spill enabled, grouped COUNT, SUM and AVG can keep frequently repeated keys in memory. Eligible ordered reductions can also combine repeated keys before sorting. Distributed jobs can opt into [map-side aggregation](docs/grouped-shuffle.md) for COUNT, MIN and MAX. See [adaptive aggregation](docs/adaptive-aggregation.md) for the resource limits, profile counters and opt-out.

The [correlated subquery guide](docs/sql-subqueries.md) covers SQL EXISTS, IN, and scalar aggregate comparisons. The [type reference](docs/types.md) covers checked division and `try_divide`.

The [predicate guide](docs/spark-batch.md#membership-ranges-and-text-predicates) covers SQL IN, BETWEEN and LIKE and their DataFrame equivalents. Integer and date membership filters can skip Parquet row groups without reading their data pages.

RePark .NET 0.25 estimates whether [caching decoded Parquet pages](docs/architecture.md#shared-parquet-pages) will save enough reads, stores [parallel hash join](docs/join-planning.md#parallel-hash-probes) matches in compact blocks and can [count distinct values](docs/architecture.md#distinct-integer-pairs) directly within ordered groups. [Shared reductions](docs/architecture.md#shared-integer-reductions) cover integers and exact decimal sums and averages. The [execution benchmarks](tools/benchmarks/README.md#shared-scans-joins-and-reductions) compare each path with its control.

RePark .NET can evaluate a filter and compute global counts and exact decimal sums directly from selected Arrow rows. It also drops columns after their last use in eligible scans. The [scan guide](docs/architecture.md#filtered-scans) explains the controls and profile counters.

For spill-enabled execution, `Session(spill_directory=path, execution_parallelism=4)` allows up to four workers for eligible integer-key grouping, distinct-pair sorting and merging spilled pairs. The default is one worker. See [aggregation limits](docs/adaptive-aggregation.md) and [benchmark controls](tools/benchmarks/tpch.md#profiling-filtered-scans-in-020).

RePark .NET can reorder eligible inner joins, choose a hash build side with or without spill and filter definite misses before spilling probe rows. Inspect `frame.explain()` and `frame.profile()["joinOrders"]` to compare planned and actual intermediate row counts. The [join planning guide](docs/join-planning.md) explains costs, profile counters and overrides.

A transformation constructs a plan. Each action evaluates that plan. `collect()` returns Python dictionaries and `toArrow()` returns a PyArrow table. For a large result, iterate over batches in a `with` block so stopping early also reaps the local worker.

```python
with Session(batch_size=8192, max_state_rows=1_000_000) as session:
    orders = session.read.parquet("orders.parquet")
    selected = orders.where(F.col("quantity") > 0).select("customer", "quantity")
    with selected.iter_batches() as batches:
        for batch in batches:
            print(batch.num_rows)
    selected.write.parquet("positive-orders.parquet")
```

## Implemented surface

See the [0.35–0.44 engineering guide](docs/history/waves-035-044.md) for operator profiling, verification targets and the scope of these releases.
See the [native execution plan](docs/native-performance.md) for grouped reductions, bounded Parquet decoding, decimal sorting and worker page reuse through 0.48.

| Area | Available in this milestone |
| --- | --- |
| Python | Session, temp views, SQL, select/selectExpr, filter/where, withColumn/with_columns, rename, drop, distinct/dropDuplicates, groupBy/pivot/unpivot/agg, inner/left/right/full/left_semi/left_anti/cross joins (with `left_on`/`right_on` and equality expressions), union/unionByName, intersect/except, orderBy, limit, describe/summary, Polars `.str`/`.dt`/`.list`/`.struct`/`.ta`/`.over` chaining, `repark_dotnet.ta` (all 161 pure-C# TA-Lib indicators & candlestick patterns), Structured Streaming (`readStream`/`writeStream`, watermarks, tumbling/sliding `window`, stateful `update`/`append`, Iceberg `MERGE` upsert sink), count, take, tail, slice, show, printSchema, Jupyter `_repr_html_`, explain, profile |
| SQL | SELECT, DISTINCT, AS aliases, FROM and JOIN derived tables, INNER/LEFT/RIGHT/FULL/LEFT SEMI/LEFT ANTI JOIN USING, CROSS JOIN, WHERE, [correlated filters](docs/sql-subqueries.md), GROUP BY, HAVING, [ordered, partition-only & TA-Lib indicator windows](docs/windows.md) (`TA_*` and bare `OVER (...)` indicators + `(expr).field` struct access), [COUNT(DISTINCT column)](docs/spark-batch.md#grouped-filters-and-distinct-counts), COUNT/SUM/AVG/MIN/MAX/MIN_BY/MAX_BY/STDDEV/STDDEV_POP/VARIANCE/VAR_POP/FIRST/LAST/MEDIAN, UNION, [INTERSECT and EXCEPT](docs/spark-batch.md#set-operations) with optional ALL, ORDER BY output columns, LIMIT |
| Expressions | Searched CASE, IF, checked casts, math (`abs`, `ceil`, `floor`, `round`, `sqrt`, `pow`, `exp`, `ln`, `log10`, `%`/`mod`, `greatest`, `least`), regex & [text/calendar functions](docs/spark-batch.md#text-and-calendar-transforms) (`rlike`, `regexp_replace`, `regexp_extract`, `split`, `replace`, `reverse`, `initcap`, `date_trunc`, `date_format`, `dayofweek`, `quarter`, `weekofyear`, `hour`/`minute`/`second`, `to_date`, `to_timestamp`, `current_date`, `window`), scalar aggregate arguments, decimal/float32/date/timestamp literals, comparisons, +, −, ×, /, TRY_DIVIDE, three-valued AND/OR/NOT, IS NULL and IS NOT NULL |
| Types | Arrow null, int32, int64, float32, float64, boolean, UTF-8, binary, structs/lists/maps, exact decimal128, date32 and timestamps. Integer arithmetic is checked. In SELECT, `1.25` is decimal128, `1.25F` is float32, and `1.25D` or `1.25e0` is float64. See [numeric literals](docs/types.md#numeric-literals-in-select) |
| Technical Analysis (`RePark.Ta`) | Full pure-C# zero-dependency TA-Lib 0.4/0.6 suite (161 functions: 18 Overlap, 5 Price Transform/AvgDev, 31 Momentum, 3 Volume, 3 Volatility, 5 Hilbert Cycle, 9 Statistic, 11 Math Operators, 15 Math Transforms, and 61 `CDL*` Candlestick Patterns) running directly on Arrow buffers via single-sort partitioned `IndicatorWindow` or zero-sort stream mode, accessible from `repark_dotnet.ta`, `Column.ta`, `spark.sql.functions.ta_*`, and Spark SQL `OVER (...)` — zero native C/C++ TA-Lib DLLs |
| Input and output | Python mappings and rows, PyArrow tables, batches and readers, Polars/pandas zero-copy import & export, local uncompressed Arrow IPC streams, indexed IPC files, single Parquet files, streaming CSV and JSON/NDJSON files, and versioned multi-file Parquet & Iceberg V2/V3 tables. File writes use a temporary file and atomic publication |
| Spark preview | Local `repark_dotnet.spark.sql` batch API, Classic Spark 4.3 Arrow bridge, separate [loopback Spark Connect 4.3 host](docs/spark-connect.md) (Range, LocalRelation, Offset/Tail/Unpivot/NA/Explode, `spark.catalog.*` RPCs, parameterized SQL, Iceberg V3 reads/DDL/DML) |
| Iceberg V2 & V3 | Native C# Local SQLite, REST, AWS Glue (RPC & REST + Lake Formation), and AWS S3 Tables (`*--table-s3`) catalogs; V2 position & equality deletes, V3 Puffin deletion vectors, `_row_id` lineage, `timestamp_ns`, defaults, COW & MOR `UPDATE`/`DELETE`/`MERGE INTO` (columnar + spill-capable), multi-spec [partition evolution](docs/iceberg-native.md), schema & sort-order evolution, WAP branches/tags, `OPTIMIZE` compaction, [maintenance](docs/iceberg-maintenance.md), [reconciliation & recovery](docs/iceberg-recovery.md), declarative YAML session config, and opt-in RAM + persistent SQLite WAL disk block cache |
| Local execution | Batch pull, shared Arrow buffers, scan-pipeline column pruning beneath `withColumn`/`project`, SIMD integer/float32/float64/decimal filters and vectorized numeric projections, zero-allocation UTF-8 string-keyed columnar hash grouping (in-memory & adaptive spill), columnar zero-boxing sort gather, hash equi-joins, positional union, shared memory and disk quotas, spill-capable joins and aggregates, disk-backed merge sort and Top-K |

Use `AS` for output aliases. Grouping keys and join keys are named columns, and identifiers are case sensitive. Positional set operations and join keys require matching types. Inner and left joins retain the left fields and append the right non-key fields. Rename colliding non-key columns before those joins. Semi and anti joins return only the left fields with shared keys first. See [join and conditional examples](docs/spark-batch.md#filtering-by-key-and-classifying-rows). Rows tied on every sort key have unspecified relative order. Dropping every column is unsupported.

## Checkpointed workloads

| Workload | Entry point | Recovery boundary |
| --- | --- | --- |
| Query a consistent table during writes | `session.read.snapshot(path, version=...)` | Readers bind an immutable manifest. Writers publish complete Parquet fragments through an optimistic version commit. |
| Run partitioned SQL with a global result | `repark_dotnet.jobs.run_query_job(map_sql, partitions, checkpoint, reduce_sql=...)` | Bounded local processes commit partition results, then one global worker reduces the ordered IPC exchange. Restart validates and reuses committed stages. |
| Group by key across workers | `repark_dotnet.shuffle.run_grouped_aggregate(..., keys=..., metrics=..., reducers=...)` | Native hash maps feed one IPC exchange per bucket. Each local or authenticated remote reducer commits independently. |
| [Join two partitioned inputs](docs/partitioned-join.md) | `repark_dotnet.shuffle.run_partitioned_join(..., keys=..., how="left", reducers=...)` | Both inputs use the same native hash. One reducer per bucket joins the two exchanges and preserves duplicate matches. |
| Transform appended rows | `SnapshotPipeline(source, sink, sql).drain(session)` | Each eligible input version commits transformed rows and its checkpoint together in the sink. |
| Read adjacent rows | `F.lag("amount", 1, 0).over(spec)` or SQL `LEAD(amount) OVER (...)` | Explicit null placement and bounded lookahead across batches. |
| Rank within groups | `F.rank().over(Window.partitionBy(...).orderBy(...))` or SQL `OVER (...)` | Partition counters and peer keys carry across batches and spill runs. |

Run `python examples/revenue_pipeline.py` for a complete example that ingests two sales batches, commits posted transactions, runs a global revenue report and verifies that a restart reuses the result.

The [generated Iceberg benchmark](tools/benchmarks/README.md#synthetic-iceberg-snapshots) writes an isolated table, appends rows and checks grouped results against the original snapshot. The [Spark compatibility suite](scripts/spark/README.md) compares the same generated Parquet orders in both engines.

The [snapshot contract](docs/snapshots.md), [job API](docs/jobs.md) and [window semantics](docs/windows.md) specify the supported filesystem and query behavior.

## Running with a memory budget

`max_memory_bytes` defaults to 256 MiB per query execution. Sort, Top-K, hash join, grouping and distinct share this budget for retained state. `max_state_rows` defaults to one million per operator. Configure an existing spill directory to enable disk-backed sorting, ordered limits, joins, grouping and distinct. The following example limits retained state to 32 MiB and the combined size of live spill files to 1 GiB.

```python
from tempfile import TemporaryDirectory
from repark_dotnet import Session, functions as F

with TemporaryDirectory() as scratch, Session(
    max_memory_bytes=32 << 20,
    spill_directory=scratch,
    max_spill_bytes=1 << 30,
) as session:
    events = session.read.parquet("events.parquet")
    query = events.filter(F.col("id") >= 1000).select("id", "value").orderBy("id")
    print(query.profile())
```

`profile()` runs the plan to completion, discards result batches, and returns counters. A later `collect()` or `iter_batches()` executes it again. `peakMemoryBytes` measures estimated retained operator state. Input decoding, transient expression values, runtime overhead and consumer-owned output use additional memory. `peakSpillBytes` counts simultaneously live run-file bytes. `spillBytesWritten` includes intermediate merges. With a spill directory, joins partition oversized build inputs and replay skewed partitions in bounded chunks. Grouping and distinct use a stable external sort and keep one group active during reduction. A single oversize record, insufficient working memory or a full spill quota can still raise `resource_limit`.

Parquet inputs remain at their original paths and must stay accessible through each action. The C# reader prunes columns required by a projection or aggregate directly above a scan or filter chain. It can skip row groups using signed-integer min/max statistics and still evaluates the original filter on candidate rows. A plain `COUNT(*)` can use footer counts with zero column chunks decoded. `parquetRowGroupsRead`, `parquetRowGroupsSkipped` and `parquetColumnChunksRead` show the work performed.

For grouped aggregation and inner or left equijoins, one coordinator can run reducers on distinct Linux hosts. Select the hosts explicitly with the [remote reducer pool](docs/remote-reducers.md). The [two-host recovery drill](docs/cluster-drill.md) checks results against single-process RePark .NET and PySpark after interrupting an upload. Automatic cluster placement, keyed streaming state, Python UDFs and ML remain on the roadmap. The acceptance criteria are in the [delivery plan](docs/architecture.md#delivery-and-acceptance).

The [type reference](docs/types.md) specifies decimal precision, scale, temporal comparisons and SQL literals. The [operations guide](docs/operations.md) covers deadlines, query correlation, peak process memory, installation and rollback.

## Build and verify

The [CI guide](docs/ci.md) lists the checks that run on pull requests, pushes and manual dispatch. Run [the five-engine semi join benchmark](tools/benchmarks/README.md#parquet-semi-join) locally for performance comparisons.

Run `scripts/check_python.sh` with `uv` installed. The command runs the same pinned tools as CI in isolated Python 3.12 environments. It checks the package, tests, scripts, examples, benchmarks and new Python files anywhere in the checkout, respecting Git exclusions.

- Ruff checks imports, undefined names, function annotations and formatting. Run `uvx ruff@0.17.6 format .` to apply the formatter.
- Mypy checks function bodies and calls. Annotate every parameter and return value, including private helpers, fixtures, variadic arguments and functions returning `None`. Use concrete types for public APIs and narrow dynamic inputs at the boundary.
- The [mypy configuration](mypy.ini) lists optional external imports that can be absent from the isolated check. CI also checks the library on Python 3.10. For dependency-aware checks, run `scripts/check_python.sh --profile spark43 /path/to/venv/bin/python`. The `spark43`, `iceberg-spark` and `ice` profiles check the library and their integration helpers using the corresponding installed types. The wheel includes `py.typed` so applications can check their use of RePark .NET.

Install the SDK pinned in [global.json](global.json) and put its `dotnet` executable on `PATH`.

```bash
dotnet restore RePark.slnx --locked-mode
dotnet build RePark.slnx -c Release --no-restore
dotnet test RePark.slnx -c Release --no-build
python -m pip install -e ./python pytest
python -m pytest -q tests
```

The editable client discovers the Release build in this checkout. Set `REPARK_CLI` (legacy `QENGINE_CLI` is also accepted as a fallback) to an executable or a framework-dependent CLI DLL to select another host. Build a wheel for the current operating system and architecture with the following commands. Linux x86-64 is the verified package target.

```bash
python -m pip install build
python scripts/build_wheel.py
```

On Linux x86-64, run `scripts/verify_release.sh` for the complete release check, including independent SHA-256 checks of two wheel and software inventory builds, dependency audits, clean wheel installation and Spark comparison.

The C# tests exercise cancellation, concurrent execution, source schema changes, shared-budget admission, spill cleanup and Arrow batch lifetime. The Python suite also checks failed writes, early worker exit, projected Parquet scans and on-disk sorting.

The optional [PySpark differential suite](tests/spark/test_spark_parity.py) runs the same SQL in both engines and checks names, types, row values, and ordering. It uses Python 3.11+, PySpark 4.3.0 and a Spark-compatible JDK. The verified environment used Python 3.12 and JDK 21.

```bash
python -m pip install pyspark==4.3.0
SPARK_LOCAL_IP=127.0.0.1 python -m pytest -q tests/spark/test_spark_parity.py
```

## Embed in C#

Reference `src/RePark/RePark.csproj`. Bind once to inspect the result schema, then pull and dispose each batch. In this example `sales.arrows` is an Arrow IPC stream with an integer `amount` column.

```csharp
using System.Text.Json;
using RePark;

var sources = new Dictionary<string, string> { ["sales"] = Path.GetFullPath("sales.arrows") };
var plan = SqlPlanner.Parse("SELECT COUNT(*) AS n FROM sales WHERE amount > 0");
var result = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new EngineOptions());

foreach (var batch in result.Read(CancellationToken.None))
{
    using (batch)
        Console.WriteLine(((Apache.Arrow.Int64Array)batch.Column(0)).GetValue(0));
}
```

The standalone host accepts one versioned JSON request on stdin and writes Arrow IPC on stdout. The [wire contract](docs/architecture.md#shared-wire-and-operator-contracts) specifies plans, options and error reporting. The [benchmarks](tools/benchmarks/README.md) document the measured workload and reproduction commands.

## License

The project is licensed under the [Apache License, Version 2.0](LICENSE). Bundled dependencies retain their respective licenses. The wheel build generates a CycloneDX inventory alongside the package.
