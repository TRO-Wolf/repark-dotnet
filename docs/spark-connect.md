# Spark Connect 4.3

The .NET Spark Connect endpoint serves the stock PySpark 4.3 client over authenticated loopback HTTP/2. Administrators mount Parquet files and Iceberg catalogs. Iceberg mounts default to read-only. The client and server run without a Spark JVM.

## Run locally

Use Python 3.12 with the [pinned client dependencies](../scripts/spark/spark43-py312.lock) and the repository's .NET SDK. Extract the Spark Connect protocol from the pinned PySpark installation, then build the separate host.

```bash
python scripts/spark/prepare_connect.py
dotnet build -c Release src/RePark.Connect/RePark.Connect.csproj

export REPARK_CONNECT_TOKEN="$(openssl rand -hex 24)"
dotnet src/RePark.Connect/bin/Release/net11.0/RePark.Connect.dll \
  --port 15002 --table orders=/absolute/path/orders.parquet
```

Use one `--table name=path` per file. Use `--port 0` to request an available port and read the resulting `REPARK_CONNECT_PORT` startup line (legacy `QENGINE_CONNECT_TOKEN` / `QENGINE_CONNECT_TOKENS` env vars remain accepted as fallbacks). Pass the same access token to the Python process.

```python
import os

from pyspark.sql import SparkSession, functions as F

token = os.environ["REPARK_CONNECT_TOKEN"]
spark = SparkSession.builder.remote(f"sc://localhost:15002/;token={token}").getOrCreate()
try:
    rows = (
        spark.table("orders")
        .groupBy("customer_id")
        .agg(F.count("*").alias("orders"), F.sum("amount").alias("total"))
        .orderBy(F.col("customer_id").asc_nulls_last())
        .collect()
    )
finally:
    spark.stop()
```

## Supported batch plans

- Read mounted tables by name, create and drop session views, and use supported CTEs, `JOIN ON`, parameterized SQL, and window functions (including pure-C# `RePark.Ta` TA-Lib indicator windows over `OVER (...)`). The [stock client tests](../scripts/spark/test_connect.py) include v3 deletion vectors, `VERSION AS OF`, `Float32`, `Binary`, and `Struct` values.
- Mount a local Iceberg catalog with `--iceberg-catalog alias=existing-root`. The separate `--iceberg-writable alias` grant enables supported SQL DDL (`CREATE`/`CREATE OR REPLACE`/`DROP` namespaces and tables, CTAS, `ALTER TABLE` schema/partition/properties/rename, `TRUNCATE TABLE`, `SHOW TBLPROPERTIES`, `DESCRIBE EXTENDED`), `INSERT`, `UPDATE`, `DELETE`, `MERGE` (including source column aliases), and `DataFrameWriterV2` (`writeTo` `create`, `append`, `overwrite`, predicate `overwrite(condition)`, `overwritePartitions`, `replace`, `createOrReplace`) for that local catalog, plus `spark.catalog.*` inspection RPCs. The [DML handler](../src/RePark.Connect/ConnectIcebergDml.cs) enforces server-side and per-token write grants (`--iceberg-writable` plus optional `--token-policy`), supports local DDL/`DataFrameWriterV2` and authorized DML (`INSERT`, `UPDATE`, `DELETE`, `MERGE`), and fails closed on unauthorized catalogs or unsupported remote DDL/static-partition operations. Use a disposable warehouse for verification.
- Build relations with `Range`, bounded `LocalRelation` (Arrow uploads), `Offset`/`Tail`, `ToDf`, `Unpivot`, `NAFill`/`NADrop`, and collection generators (`explode`, `posexplode`, `inline` and outer variants).
- Filter, select named columns and stars, use aliases, add or rename columns, drop columns, and limit results. Use simultaneous `withColumns` assignments against the input schema.
- Group by named columns (including `Float32`, `Binary`, and supported `Struct` keys) and use `count`, `sum`, `avg`, `min`, `max`, `min_by`, and `max_by`. Use aliases for computed output names. The stock client tests cover single-column `count_distinct`, `approx_count_distinct`, `median` and `collect_set`.
- Use `length`, `trim`, `upper`, `lower`, `year`, `month`, `dayofmonth` and chained `when` expressions. Alias computed results explicitly.
- Use cross joins or inner, left outer, right outer, full outer, left semi and left anti equijoins. Supply names for a USING join, or compare columns from the two inputs with equality and AND. Use aliased DataFrame columns or qualified references for self-joins. USING keys appear once in the visible schema. Semi and anti joins preserve left multiplicity and omit all right-side fields. Other joins emit each matching pair. Null keys never match. Join key types must match.
- Sort globally with either direction and either null order. Use `distinct()` for whole-row deduplication, `union()` for position-based union, and `unionByName(allowMissingColumns=...)` for matching names. Positional `intersect`, `intersectAll`, `subtract` and `exceptAll` require matching types.
- Analyze schema, request a basic explain, collect rows, count rows, interrupt active operations (all, by operation ID, or by operation tag), and resume disconnected reattachable executions via `ReattachExecute` with bounded response buffering (16 MiB per operation, up to 16 per session) and `ReleaseExecute(ReleaseUntil)` cleanup. Server `EngineOptions` govern memory, spill and parallelism. Column resolution is case-sensitive and the session timezone is UTC.

Client-supplied file paths, non-Iceberg DataFrame writes, UDFs, and streaming are outside this profile. Clients receive gRPC errors for unsupported operations. Retrying a non-reattachable interrupted read starts a new query.

## Runtime boundaries

By default the host listens on IPv4 loopback (`127.0.0.1`) with plaintext HTTP/2. Supply `--tls-cert <pem-or-pfx>` (with optional `--tls-key` or `--tls-password-env`) to enable HTTPS/TLS over HTTP/2; binding a non-loopback `--listen <ip>` without `--tls-cert` fails closed at startup. Configure `REPARK_CONNECT_TOKENS` (legacy `QENGINE_CONNECT_TOKENS` accepted as fallback) with comma-separated distinct tokens to isolate sessions between callers. Optional `--token-policy <json>` narrows each token principal's visible tables, visible Iceberg catalogs, and writable Iceberg aliases (writable aliases must also be enabled via `--iceberg-writable`, and unlisted principals default to deny-all). The host scopes sessions and active operations to the authenticated token and avoids returning mount paths in query errors, `DESCRIBE EXTENDED`, or analysis responses.

The endpoint admits four concurrent executions or analysis calls and up to 64 active sessions. Queries have a two-minute server deadline and also honor client cancellation and earlier client deadlines. Requests are capped at 4 MiB, serialized Arrow batches at 7 MiB, and native state at 256 MiB per query under the engine's memory accounting. A query can have up to 512 columns and is subject to plan depth and complexity limits. The host drops idle sessions after 15 minutes when admitting new requests.

## Verification

The [stock client verifier](../scripts/spark/test_connect.py) builds its own fixtures, starts a disposable host, and checks results and gRPC statuses using separate processes. It exercises plan-ID self-joins, duplicate output names, null ordering, aggregations, token isolation, operation cancellation, release and reconnect, resource limits, rejected requests and explicitly authorized local Iceberg DML. See [verification commands](../scripts/spark/README.md#stock-spark-connect-43-smoke-test).
