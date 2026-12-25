# Spark integration plan

See the [integration guide](spark-iceberg.md) for supported features and the [delivery plan](roadmap.md) for release gates.

The [December 21 audit](audit-2026-12-21.md#spark-and-python) separates the complete Classic matrix from the hosted subset, Connect and the independent Spark 4.1 Iceberg round trip. The [static partition fix](audit-2026-12-21.md#static-partition-fix) is verified locally and on loopback catalogs.

## Outcome and proof

A Python team can move an existing batch transform to the C# engine with an explicit import change, add a RePark .NET stage to a real Spark job, or point a stock PySpark Connect client at a RePark .NET service. Each route needs independent proof. The first usable delivery is a real Spark job reading Parquet, running native filters and projections on its executors, finishing a global aggregation in Spark, and matching Spark alone.

| Route | Who plans and executes | What proves it works |
| --- | --- | --- |
| `repark_dotnet.spark.sql` | The Python façade builds RePark .NET plans. .NET binds and runs them locally or through an eligible RePark .NET execution strategy. | Compare generated orders on stock Spark 4.3, including nulls, duplicates, empty files and grouped results. Verify the RePark .NET process tree has no Spark JVM. |
| `repark_dotnet.spark.bridge` | A real Spark driver plans the job. Spark workers pass Arrow batches to a partition-local C# operator and return a Spark DataFrame. | Spark event log and matching native attempt receipts from two executor processes, plus a downstream Spark shuffle with keys spanning partitions. |
| Spark Connect endpoint | An unmodified PySpark client sends logical plans to a RePark .NET service. RePark .NET owns analysis, execution and result delivery. | An isolated client with no `repark_dotnet` imports executes a versioned conformance suite through `SparkSession.builder.remote(...)`. |

Keep ordinary `repark_dotnet.Session`, its dictionary results, protocol v1–v3 clients and existing local snapshot users working. No package shadows `pyspark`. A missing feature reports the unsupported operation, profile and remedy before execution whenever it can be known. Record the chosen executor in explain output and telemetry. Switching engines requires an explicit caller choice.

## Execution design

```mermaid
flowchart TD
    A[Python application] --> B[RePark .NET Spark API]
    A --> C[Classic Spark driver]
    D[Stock PySpark Connect client] --> E[Authenticated gRPC service]
    E --> F[Session and plan translator]
    B --> G[RePark .NET logical plan]
    F --> G
    G --> H[C# binder and optimizer]
    H --> I[Local Arrow operators or eligible RePark .NET job]
    I --> J[Arrow result stream]
    J --> B
    J --> E
    C --> K[Spark source and partition scheduler]
    K --> L[Executor Python mapInArrow]
    L --> M[Validated C# row-local plan]
    M --> N[Arrow batches back to Spark]
    N --> O[Spark joins, windows, shuffle and sink]
    P[Pinned Iceberg source] --> H
    P --> K
```

Choose one scheduler per execution boundary. A Spark task can be retried or speculated. It has no catalog write authority and starts no RePark .NET remote shuffle. A standalone RePark .NET action can use [checkpointed jobs](jobs.md) or [remote reducers](remote-reducers.md) only after the planner proves the supported distribution and ordering. Report any local stage and its resource limits. Reject a requested distributed plan that cannot be placed.


## Compatibility gates

Use the [case matrix](../scripts/spark/case-matrix.json) and [verification instructions](../scripts/spark/README.md). Each required case must select the expected number of tests and pass setup, execution and cleanup. A profile-specific difference needs an explicit disposition. Never count an unsupported operation as verified.

| Stage | Scope | Acceptance |
| --- | --- | --- |
| S0 | Stock Spark 4.3.0 on Java 21 | Verify defaults and explicit SQL settings. Compare schemas and duplicate-preserving results on generated Arrow and Parquet inputs. |
| S1 | Typed Python sessions and Arrow transport | Check precision, timestamp kind, nullability, quoted names, cancellation, batch boundaries, owned resources and bounded staging. |
| S2 | [Executor bridge](spark-iceberg.md) | Check partition-local results, downstream shuffle, task retries, cancellation and independent executors. Compare worker receipts against event logs. |
| S3 | [Batch DataFrames](spark-batch.md) | Exercise joins, grouping, offsets, windows, missing data, set operations and error behavior. Match order only where the query defines it. Keep dialect differences explicit. |
| S4 | [Distributed placement](distributed-plans.md) | Require compatible distribution and ordering. Compare partition contents, validate exchange receipts and restart with a pinned input. Reject unsupported plans. |
| S5 | [Connect](spark-connect.md) | Verify the 4.3 client with the pinned protocol and an isolated loopback service. Check session isolation, cancellation, quotas, typed failures and deterministic cleanup. |
| S6 | Iceberg and release | Use the [JDBC catalog comparison](../scripts/iceberg/spark_roundtrip.py) with Spark 4.1, the Iceberg 1.12 connector and independent Java reads. Preserve old snapshots across writes and record the tested connector. Spark 4.3 Iceberg interoperability waits for an Apache Iceberg Spark 4.3 runtime. |

## Repark-style interface

The [local SQL interface](spark-batch.md#repark-style-sql) exposes `repark_dotnet.ReparkSession`, module-level `sql()` and selected snake_case aliases. Both styles use the [same Spark SQL subset](roadmap.md#one-sql-dialect) and native engine. Check [session ownership](../tests/spark/test_repark_session.py) and [profile isolation](../tests/spark/test_repark_profiles.py) alongside API coverage.

Use the pinned Spark profiles for SQL behavior. Track differences from Rust Repark's module-level ANSI SQL in migration guidance. Keep native execution independent of the reference engines.

## Next coverage

1. Index each Python signature against the stock profile, including defaults, overloads, error types and side effects. Link the record to the implementation and executed test.
2. Exercise composed DataFrame pipelines over generated fixtures. Include unordered duplicate keys, deterministic tie breakers, null propagation, decimal overflow and missing files.
3. Compare single-process and partitioned plans under cancellation, spill and restart. Track cold and warm timing, memory, temporary storage and output cardinality independently.
4. Qualify Connect beyond loopback separately with an explicit authentication and authorization model. Keep arbitrary uploads and remote code execution outside the supported service surface.
