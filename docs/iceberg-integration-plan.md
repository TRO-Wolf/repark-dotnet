# Native Iceberg integration plan

Use the [API guide](iceberg-dotnet.md) for supported operations and the [capability matrix](../scripts/iceberg/native-matrix.json) to locate tests. The design below includes planned work. A milestone alone does not establish support. See the [roadmap](roadmap.md) for the current sequence.

## Current release status (`0.100.0`)

Building on the [December 21 audit](audit-2026-12-21.md) (`0.90.0` at `f14555e`) and its [static partition fix](audit-2026-12-21.md#static-partition-fix), `0.100.0` completes the `RePark` / `repark-dotnet` rename, adds full native `Float32`, `Binary`/`Struct` key support (and `FixedSizeBinary` ↔ `Binary` scalar comparisons plus `IS NULL`/`IS NOT NULL`/`startsWith`/`LIKE` prefix/`Float32`/`FixedSizeBinary` manifest, file and row-group pruning), expanded Spark Connect 4.3 parity (including Iceberg v3 DDL/DML and `spark.catalog.*`), Structured Streaming Phase 1 & 2 (watermarks, windows, stateful update mode, and native Iceberg `MERGE` upsert sinks), pure-C# 161-function TA-Lib (`RePark.Ta`), and hardened REST/Glue/S3 Tables journaling (pre-recorded rebase upload plans, CTAS input fingerprinting and crash reconciliation, vended credentials, `cache_meta` O(1) disk cache accounting, in-transaction expiration reader-pin checks, and offline legacy SQLite catalog migration). C# owns v2/v3 Parquet operations with zero PyIceberg dependency. Check each operation against the [matrix](../scripts/iceberg/native-matrix.json) and the [AWS qualification tiers](aws-glue-s3tables-qualification.md).

The [earlier qualification report](iceberg-production-qualification.md) records the six-gate run with Spark 3.5 and 4.3, offline drills and both two-hour endurance runs. Those results belong to the named builds. Current checks use Spark 4.3 Classic and Connect, plus a separate Spark 4.1.4 / Iceberg 1.12.0 JDBC round trip. Live provider acceptance, independent physical failover and rollback need separate evidence. Keep mixed-version writes disabled.

## 0.86 operation identity and REST recovery

Local writers reserve an operation family with a commit ID. A replay must establish that the original family and intent match before returning success. REST writers journal upload progress separately from catalog submission. On restart, compare receipts with the pinned snapshot, object versions and retained proofs. Retain ambiguous objects. Follow the [recovery guide](iceberg-recovery.md) and [qualification plan](iceberg-production-qualification.md) for restart, fault and upgrade checks.

## Decision and completion criteria

Implement Iceberg in C# in this repository. A .NET application must be able to open a catalog, plan a scan, consume Arrow batches, publish changes, recover after a lost response and maintain a table with Python, Java and Spark absent. The Python package should let a PySpark user keep familiar session, DataFrame, SQL and catalog calls after changing the import. Both clients use the same .NET planner and transaction code.

**Zero PyIceberg dependencies** applies to the base wheel, every extra, type definitions, development tools, fixtures, benchmarks, locks, build images and CI. This includes `pyiceberg-core`, transitive installs, subprocesses, dynamically loaded modules and plugins that invoke the package. No optional compatibility backend survives the migration. Historical reports may name the old implementation. PyArrow remains the Python Arrow boundary. General-purpose .NET libraries for Arrow, Parquet, Avro, compression, SQLite, cloud SDKs and cryptography can be pinned and audited. Iceberg semantics and catalog transactions stay in this tree. Independent Spark/Java implementations run only in external interoperability tests or explicitly selected real Spark jobs.

Deliver **native v2 Parquet parity first**. Close the dependency removal milestone as soon as every supported 0.48 operation has a replacement and all project dependencies have been removed. Continue to full coverage of the adopted format versions, file types, catalog profiles, operational features and Spark APIs below. Track each capability independently. A successful v2 read never qualifies a write, another catalog or a later format version.

## Architecture and ownership

```mermaid
flowchart TD
    Py["repark_dotnet.spark.sql and repark_dotnet.Session"] --> Host["Versioned CLI and worker protocol"]
    Connect["Stock PySpark Connect client"] --> Server["RePark.Connect translator"]
    App["Embedded .NET application"] --> Session["RePark .NET C# session and SQL binder"]
    Host --> Session
    Server --> Session
    Session --> Catalog["Catalog, grants and FileIO"]
    Catalog --> Meta["Table metadata, schema, specs, refs and immutable pin"]
    Meta --> Plans["Manifest planner, delete applicability and residuals"]
    Plans --> Scan["Bounded file tasks and Arrow readers"]
    Scan --> Engine["RePark .NET operators and distributed execution"]
    Engine --> Result["Arrow results, profiles and typed errors"]
    Engine --> Write["Attempt-owned data, deletes and file metrics"]
    Write --> Commit["Coordinator validates files and writes manifests"]
    Commit --> Journal["Durable intent, conditional publish and reconciliation"]
    Journal --> Catalog
    Journal --> Receipt["Commit receipt and checkpoint"]
```

Proposed project boundaries keep the existing C# executor reusable and avoid circular dependencies.

| Location | Responsibility | Must stay outside |
| --- | --- | --- |
| `src/RePark.Iceberg/` | Standalone .NET library. Organize by `Types`, `Metadata`, `Manifests`, `Transforms`, `Planning`, `Catalogs`, `IO`, `Writing`, `Transactions` and `Maintenance`. Own immutable models, typed expressions, table operations and protocol rules. | Python objects, Spark classes, SQL parsing, global credentials and driver process state. |
| `src/RePark.Iceberg.Aws/` | Optional .NET provider for S3 ranges, multipart uploads, role refresh, signed requests and Glue. Reference the shared Iceberg library. | Assumptions about a default cloud identity or unrestricted buckets. |
| [RePark storage](../src/RePark/Storage/Iceberg/) and [SQL](../src/RePark/Sql/) | Reference the library. Bind relations to immutable scans, translate predicates, execute Arrow tasks, apply visibility, plan mutations and coordinate winners. Reuse ParquetSharp, spill and query resource accounting. | A second catalog client or independent copy of the commit algorithm. |
| [CLI](../src/RePark.Cli/) and [Connect](../src/RePark.Connect/) | Compose providers, scope sessions, negotiate capabilities and translate commands, errors and result batches. | Exposing arbitrary filesystem paths or arbitrary CLR/JVM class loading to remote clients. |
| [Python Iceberg package](../python/repark_dotnet/iceberg/) and [Spark façade](../python/repark_dotnet/spark/sql/) | Typed option builders, plan construction, Arrow conversion, exceptions, receipt access and compatibility aliases. | Manifest traversal, file selection, credential acquisition, row loops, staging whole tables or deciding whether to retry a commit. |
| `tests/RePark.Iceberg.Tests/`, [integration runners](../scripts/iceberg/) and [benchmarks](../tools/benchmarks/) | Standalone format contracts, service fixtures, differential API tests, crash tests and reproducible measurements. | Production code depending on an oracle or generating its own sole expected answers. |

### Contracts to freeze before parallel implementation

1. **Embedded API.** Expose asynchronous catalog and table interfaces with namespace segments, explicit identifiers, capability discovery, typed selectors, scan builders and transactions. Return bounded `IAsyncEnumerable<RecordBatch>` streams with caller-owned batches, cancellation and asynchronous disposal. Keep a pure .NET entry point independent of the CLI. Build and run an external consumer from the packaged .NET artifacts.
2. **Session and wire contract.** Negotiate a versioned Iceberg capability set with the host. Keep existing v1–v3 operations compatible. Transport logical identifiers, selectors, typed expressions, options and operation IDs. Encode 64-bit IDs losslessly. Return schema, opaque pins, diagnostics and receipts. Page metadata results and stream Arrow data under backpressure. A worker restart must reopen the exact pin or return a stale-pin error. Never silently rebind to the latest snapshot.
3. **Scan identity.** Include catalog identity, authorization scope, table UUID, immutable metadata location and digest, snapshot and sequence, schema, partition and sort IDs, reference and selector semantics. Tasks carry object identity, byte length, physical format, split and absolute row offset, record count, spec and partition tuple, field IDs, sequence numbers, delete references, projected columns and residual. Cache only immutable objects. Recheck access, invalidate on metadata-only commits and isolate sessions.
4. **Write identity.** Persist the operation ID, target UUID or absence requirement, catalog version, base ref/head, schema/spec/order IDs, isolation level, logical input digest, operation, scope and winning attempt digests before submission. Record proof of success, conflict, rejection or unresolved outcome. Preserve old receipt lookup across upgrades. Spark-style methods return the same public result as PySpark. A separate native API returns durable receipts.
5. **Error contract.** Map missing namespace/table/ref, duplicate object, invalid field or option, denied access, stale snapshot, unsupported capability, corruption, quota, cancellation, conflict and unknown commit to stable .NET and Python errors. Include a redacted operation ID and retry classification. Fail unsupported combinations before scanning rows or creating files. Never fall back to a different engine.

## Python compatibility contract

These examples are **target syntax**. The current façade does not yet execute the complete sequence. A trusted application supplies catalog credentials and allowed locations to the host. The Java class name below identifies a recognized Spark configuration convention. The application supplies `catalog_uri`, `warehouse`, an existing `snapshot_id` and the `next_day` and `corrections` DataFrames with the daily aggregate schema.

```python
from repark_dotnet.spark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("daily-sales")
    .config("spark.sql.catalog.prod", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.prod.type", "rest")
    .config("spark.sql.catalog.prod.uri", catalog_uri)
    .config("spark.sql.catalog.prod.warehouse", warehouse)
    .getOrCreate()
)

orders = spark.table("prod.sales.orders")
prior = (
    spark.read.format("iceberg")
    .option("snapshot-id", str(snapshot_id))
    .load("prod.sales.orders")
)
daily = prior.groupBy("sales_day").agg(F.sum("amount").alias("revenue"))
daily.writeTo("prod.analytics.daily_sales").using("iceberg").partitionedBy(
    "sales_day"
).create()
next_day.writeTo("prod.analytics.daily_sales").append()
corrections.writeTo("prod.analytics.daily_sales").overwritePartitions()
history = spark.sql("SELECT snapshot_id, committed_at FROM prod.sales.orders.snapshots")
spark.stop()
```

Treat Spark 4.3 as the pinned Python profile. Record method signatures, overloads, keyword handling, builder mutation, return types, row/schema metadata, exceptions, analysis timing and known differences. Verify each Spark/Iceberg runtime combination with a matching connector. Use standalone PySpark API tests where the corresponding connector is unavailable, and mark the table behavior unqualified. Publish an explicit list of unavoidable differences, including the import, cluster administration, credential configuration and engine-specific diagnostics.

| Surface | Required behavior | Delivery |
| --- | --- | --- |
| Session and catalog | `builder.config`, `getOrCreate`, `newSession`, default catalog, namespace, quoted and multipart identifiers, temp-view precedence, `spark.catalog` list/get/exists/create/drop/refresh calls and isolated caches. Map allowlisted Spark catalog properties to native providers. | N1–N4, N8 |
| Batch reads | `spark.table`, `spark.read.table`, `read.format("iceberg").option(s).load`, SQL and current RePark .NET helpers. Support `snapshot-id`, `as-of-timestamp` in milliseconds, `branch`, `tag`, incremental bounds, split sizing and supported read tuning. Match case-insensitive option keys, value coercion and invalid combinations. | N3–N5, N9 |
| Time travel and metadata | Numeric and named `VERSION AS OF`, `TIMESTAMP AS OF`, branch/tag suffixes, numeric-name precedence and schema semantics. Include history, snapshots, refs, metadata log, files, data/delete files, manifests, entries, partitions, historical `all_*` relations and supported metadata columns such as `_file`, `_pos`, `_spec_id` and `_partition`. | N4, N8, N11 |
| WriterV2 | `df.writeTo(name)` with `using`, `option(s)`, `tableProperty`, `partitionedBy`, version-specific clustering support, `create`, `replace`, `createOrReplace`, `append`, `overwrite(condition)` and `overwritePartitions`. Test column binding by name, required fields, nullability, transform arguments and atomicity. | N6–N8 |
| Legacy writes and SQL | `df.write.format("iceberg")`, `mode`, `save`, `saveAsTable`, `insertInto`, SQL INSERT, CTAS, RTAS, DDL, SHOW, DESCRIBE and EXPLAIN. Verify position-based insert separately. Match supported catalog behavior for existing/absent targets, static versus dynamic overwrite and refresh. | N6–N8 |
| Mutations and operations | SQL UPDATE, DELETE, MERGE, branch writes, write-audit-publish, procedures, view DDL and version-appropriate `DataFrame.mergeInto`. Expose existing `merge_iceberg`, `plan_iceberg`, inspection, maintenance and reconciliation helpers as typed wrappers. | N7–N9, N11 |
| Streaming and remote use | `readStream`, `writeStream`, table sinks, checkpoint location, triggers, restart and progress reporting. Qualify actual Connect analysis, actions and cancellation separately from the import-compatible façade. | N9–N10 |

Compatibility references include [Spark catalog configuration](https://iceberg.apache.org/docs/latest/spark-configuration/), [Iceberg queries](https://iceberg.apache.org/docs/latest/spark-queries/), [writes](https://iceberg.apache.org/docs/latest/spark-writes/), [PySpark WriterV2](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrameWriterV2.html), [mergeInto](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.mergeInto.html), [procedures](https://iceberg.apache.org/docs/latest/spark-procedures/) and [streaming](https://iceberg.apache.org/docs/latest/spark-structured-streaming/). Pin exact reference releases, fixture hashes and expected differences in N0.

## Implementation waves

Use the [current priorities](roadmap.md#current-priorities) to choose work. The waves below retain the original acceptance criteria. N0–N8 now have implementations and tests, with partial and rejected cases tracked individually. N9–N11 include append ranges, mounted Connect catalogs and v3 provider tests. Evaluate coverage by operation. N12 remains workload-specific. The numbering is independent of release versions. Each wave must pass against an installed build before dependents can claim its capabilities.

### N0 · Freeze behavior and build independent fixtures

Maintain the [machine-readable matrix](../scripts/iceberg/native-matrix.json) by entry point, Spark profile, catalog, storage, table version, file format, operation and test ID. Use the [dependency audit](iceberg-audit.md) for install checks. Record supported, partial, rejected and unqualified cases. Inventory public types, serialized pins, journal records, CLI messages, saved checkpoints and direct `catalog.client` use.

Create reproducible Java Iceberg and Spark fixtures with checked digests, expected metadata and ordered or multiset results. Include empty tables, mixed schemas and specs, multi-file manifests, deletes, refs, corrupt inputs and lost-response transcripts. Replace the fixture server with an independent REST implementation or a protocol stub backed by Java-generated tables. Freeze old recovery records as sanitized data. The new tests and libraries must be independent of PyIceberg from their first commit.

**Acceptance** — A clean .NET test runner can verify fixture digests and load the expected rows without Python or a JVM. N3 tests the reader against those rows. A separate job regenerates the fixtures with the pinned independent implementation. Every current test has a mapped successor or a documented reason for replacement.

### N1 · Metadata, types, transforms and storage contracts

After N0, implement version-aware metadata JSON, immutable schemas with field, list-element and map key/value IDs, identifiers, aliases, name mapping, partition specs, sort orders, snapshots, logs, refs, statistics and properties. Preserve extension fields on permitted updates and reject unsupported required features. Implement canonical single-value encodings, decimal scale, signed zero, NaN, UUID, binary, UTC versus local timestamps and nested nullability. Implement identity, void, bucket, truncate and temporal transforms with correct negative and pre-epoch behavior.

Build injectable local FileIO and catalog interfaces with cancellation, bounded reads, atomic conditional operations, object identity and location policy. Limit malformed metadata size, nesting, decompression and record counts.

**Acceptance** — Compare metadata round trips, field IDs, bucket hashes and transforms against Java golden vectors. Reject invalid IDs, conflicting paths, truncated metadata and unsafe locations before data access.

### N2 · Standalone local catalog and manifest planner

After N1, load existing local SQLite catalogs through a documented storage mapping. Verify compatibility on a copy of a 0.48 warehouse before mutating one. Support namespace and table discovery, missing versus empty tables, metadata-only revisions, time travel and lineage validation. Read Avro object containers for manifest lists and manifests, including schema resolution, codecs, inherited IDs and sequences, entry status and content. Avro metadata is required even when data files are Parquet.

Stream bounded tasks rather than materializing an entire table plan in a JSON request. Plan per writer spec, apply inclusive partition and file statistics tests, keep unknown bounds, project residuals and account for hidden filter/delete columns. Track bytes, manifests, tasks and cache hits. Handle server-planned tasks through the same validation contract later.

**Acceptance** — An embedded C# process resolves a table and lists exactly the independently expected data and delete tasks across current, historical, evolved and empty snapshots. A deliberately incomplete statistic cannot remove a matching row.

### N3 · Native visible rows and the first Python vertical slice

After N2, connect tasks to existing C# Parquet and delete code. Resolve columns by durable ID through renames, reordering, optional additions, drop/re-add and legal promotions. Complete nested Arrow and expression support before claiming nested tables. Validate row counts, offsets, file identity and delete file metadata. Apply position deletes by exact referenced path and absolute position, including skipped groups. Respect sequence and partition scope separately for equality and position deletes. Use older data sequences for equality matching and preserve same-commit inserts. Apply deletes before residuals, limits and aggregates. Add memory admission, bounded spill and cleanup for large indexes.

Expose the first end-to-end path through `spark.table`, `read.format("iceberg").load`, numeric snapshot options, SQL SELECT and embedded .NET. Verify identical field IDs, rows and errors through all clients. No Python planning or whole-table conversion is permitted.

**Acceptance** — A clean wheel without extras and an independent .NET executable read the same pinned local v2 table, including both delete types. Refresh observes a later commit while an already bound relation remains pinned. Test cancellation, tiny quotas and corrupted deletes before publishing any result.

### N4 · REST, remote storage and the Spark read surface

Build REST and S3 providers against N1 in parallel with N2–N3. Integrate after N3. Implement [REST catalog negotiation](https://iceberg.apache.org/rest-catalog-spec/), defaults and overrides, endpoints, namespace encoding, pagination, ETags, OAuth refresh, delegated credentials and authorized scan planning. Authenticate each metadata, manifest, data and delete request. Authorize redirects and storage prefixes, guard against traversal and symlink escapes, redact secrets and scope all caches to the active identity.

Add S3 conditional ranges with version or ETag fencing, exact byte validation, retry ceilings, coalescing and cleanup. Preserve the current read-only Glue profile. Track native Glue writes, S3 Tables, Azure and GCS as separate provider qualifications. Include catalog listing and refresh, branches, tags, timestamp selection and metadata tables. Resolve a snapshot or timestamp against its historical schema, a branch against the table schema and a tag against its referenced snapshot schema. Test numeric ref names and conflicting selectors against the pinned Spark runtime.

**Acceptance** — Repeat local results on isolated REST and S3 fixtures. Demonstrate projection and pruning with observed object traffic. Deny stale identity, expired grants, unauthorized manifest paths, short responses and cross-session cache reuse. Record live Glue separately until tested.

### N5 · Distributed scan planning and native append ranges

After N3, add locality-aware split planning, small-file packing, shared delete references, bounded concurrency, backpressure and cancellation. Preserve absolute positions and exact coverage through range splitting, retries, speculation and worker loss. Workers receive immutable tasks and least-privilege read access. Rebind only through the coordinator.

Implement incremental append scans over an exclusive start and inclusive end, validating UUID and ancestry. Distinguish an empty range from a missing ancestor. Reject expired history, divergent branches and disallowed non-append operations with an actionable refresh error. Preserve the current append-drain contract through native requests.

**Acceptance** — Match one-worker results against multiple workers with lost tasks and changed catalog heads. Show no gaps or duplicate rows across consecutive ranges and deterministic behavior on restart.

### N6 · Native files, transactions and WriterV2

Build file writers against N1 and complete publication after N2–N4. Write Parquet with Iceberg field IDs, metrics, split offsets, correct bounds and truncation, partition routing, file rolling, distribution, sort order and bounded open writers. Produce compatible data files, manifests, manifest lists and snapshot metadata. Preserve unknown supported metadata and correct reference/log and sequence updates. The coordinator accepts one validated output per logical task. Never publish speculative losers.

Implement local conditional creation, REST create where atomic creation is supported, append, table replacement, full overwrite, predicate overwrite and dynamic partition overwrite. Distinguish replacing table metadata from replacing rows. Handle conflicts on evolved specs and partially matching files. Support WriterV2, applicable legacy calls, SQL INSERT, CTAS and RTAS. Reject atomic commands on providers that cannot meet the contract. Do not manufacture atomicity with a visible empty table followed by an append.

**Acceptance** — A fresh Spark reader and the native reader agree on schema IDs, partitions, metrics, history, content and row multiplicity after each operation. Concurrent creators yield one winner. Empty writes, invalid schemas, reordered columns and retries have documented effects.

### N7 · Recovery, concurrent writers and row-level changes

After N6, implement the durable progression `reserved → staged → validated → submitted → committed | rejected | unknown`. Persist submission intent before sending the catalog request. Validate table identity, ref head, schema/spec/order and operation-specific conflict filters. Perform catalog-native compare-and-swap. Allow rebase only when the operation's isolation and explicit base contract permit it. Treat timeouts after submission as unknown. Reconcile by authoritative catalog history and operation proof, including later commits. An expired history that prevents proof remains unresolved. Never infer failure from a changed head.

Migrate the current journal and checkpoint formats, including in-flight writes. For standard Python calls generate an operation ID before the first attempt and expose it on errors. Allow callers to supply a stable ID across process restarts. Two intentional identical appends must remain distinct. Only the same ID and matching intent can replay a receipt.

Implement scoped keyed merge, SQL DELETE, UPDATE and MERGE, including null semantics, ambiguous source matches and conditions involving target rows. Implement file-selective copy-on-write first, then v2 position/equality delete writing and merge-on-read under explicit table settings. Test branch-specific writes and audit publication. Validate partition moves, concurrent additions, delete conflicts and serializable versus snapshot isolation.

**Acceptance** — Crash before and after every durable boundary, lose a successful response, retry concurrently and insert an unrelated later commit. Independent history must show exactly one logical effect or an explicit unresolved outcome. No orphan cleanup may delete a possible winner.

### N8 · Evolution, maintenance and operational parity

After N6–N7, implement namespace and table DDL, properties, nested add/rename/move/drop and safe promotions, partition and sort evolution, identifier safeguards and metadata-only commits. Cover branch/tag creation, retention, rollback, fast-forward, cherry-pick and snapshot selection. Add Spark-compatible procedures for data and delete rewrites, manifest rewrites, snapshot expiration, orphan discovery, statistics collection, importing compatible files and supported migration operations.

Start cleanup with a dry-run report. Compute reachability across retained snapshots, all refs, active readers and pending writes. Apply age and location safeguards and revalidate against the current catalog immediately before deleting. Separate metadata-only drop from purge. Recheck authorization for destructive operations.

**Acceptance** — Reopen old snapshots after evolution. Compare rows before and after compaction, including deletes and mixed specs. Inject a concurrent commit during cleanup and verify every reachable object survives. Match the [existing maintenance](iceberg-maintenance.md) and [recovery](iceberg-recovery.md) cases.

### Dependency removal milestone · N0–N8

The original provider dependency has been removed. The [migration tests](../tests/iceberg/test_iceberg_migration.py) protect the 70 original contracts and check for dependency reintroduction. The [installed-wheel check](../scripts/iceberg/check_install.py) verifies that `Catalog` resolves to the native implementation. Preserve the following criteria on upgrades.

- Replace exposed provider table/type objects with native descriptors and explicit type factories. Retain `Catalog.local/rest/glue`, core session helpers, selector keywords, exceptions and receipts where semantically equivalent. Document migration from `catalog.client`, including namespace creation, table lookup, schema definitions and append. Map supported legacy reader choices to native operations only when results and limits match. Otherwise give a migration error.
- Remove PyIceberg dependencies and optional markers from package metadata. Keep `[iceberg]` and `[glue]` as empty compatibility aliases only if clean installs require them. Remove type imports, module exemptions, lock entries, generated images and plugin-based planner selection. Rebuild from a clean environment with dependency resolution enabled.
- Rewrite all [audited callers](iceberg-audit.md#dependency-inventory), including reference loaders, mock REST services, benchmark metadata. Use independent Java/Spark fixtures, signed manifests and expected answers. If a third-party benchmark lacks an independent Iceberg planner, report that version as unavailable. Never count a staged Parquet comparison as Iceberg.
- Verify source imports, strings that dynamically load backends, subprocess launches, wheel metadata, resolved package trees, build inventories and loaded modules. Test clean base and optional installs with `pyiceberg` and `pyiceberg_core` blocked and absent. Check runs with cloud credentials disabled against local fixtures. Run .NET reads, writes and recovery in an image without Python or JVM binaries.
- Require Ruff, annotated Python APIs, mypy for all active profiles, the existing release suite and replacement integration cases. Fail on skipped required tests. Publish before/after dependency counts, artifact hashes and operator migration instructions.

### N9 · Streaming sources, sinks and changes

After N5 and N7, add micro-batch reads with source offsets tied to UUID, reference, snapshot and file position. Test bounded files/bytes per trigger, starting timestamps, forward progress through empty commits and explicit policies for delete and overwrite snapshots. Preserve fail-closed defaults for unsupported changes. Implement sink epochs with durable query ID, epoch ID and intent fingerprint. Publish once, reconcile after restart, then advance the checkpoint. Treat change feeds with before/after semantics as a separate feature from append scans.

**Acceptance** — Kill workers and the driver between source read, sink commit and checkpoint. Match a replayed independent event trace, including compaction, late arrivals, ref divergence and retention loss. Document precise guarantees for each source/sink pair.

### N10 · Connect and cross-process execution

After N4 for reads and N7 for writes, route supported stock PySpark Connect relations, commands, SQL, catalog methods, interrupts and session close to the same C# service. Require authenticated, isolated identities, bounded messages, server-owned catalogs and explicit write grants. Keep real Spark execution distinct. A Spark executor running a RePark .NET transformation cannot independently commit the table. Test Connect reconnect, duplicate command delivery and cancellation during publication.

**Acceptance** — Unmodified clients run the supported matrix against independent sessions. A disconnected client can recover its receipt without publishing twice. Unsupported RPCs fail explicitly. No client can request arbitrary host paths or read another identity's cache.

### N11 · Complete the format and provider matrix

Track the [Apache Iceberg specification](https://iceberg.apache.org/spec/) by adopted version. At this audit v1–v3 are adopted and v4 is a draft. Pin a specification revision per qualification run. Keep drafts behind explicit development gates.

| Track | Required implementation and evidence |
| --- | --- |
| v1 and upgrades | Read/write v1 metadata, IDs, legacy manifests, partition evolution and data files. Test v1 → v2 → v3 upgrades, historical reads and safe rejection of downgrades. |
| v2 completion | Mixed manifests, partition transforms, sort/distribution requirements, equality and position deletes, snapshot refs and full read/write/maintenance behavior. Include Avro and ORC **data files** separately from required Avro metadata. |
| v3 | Support nanosecond timestamps, unknown, variant, geometry, geography, column defaults, multi-argument transforms, row lineage, deletion vectors in Puffin and encryption key metadata. Validate required row IDs and sequence inheritance through updates and compaction. Test incompatible feature rejection before opening data. |
| Ancillary specifications | Qualify views, statistics and partition statistics, Puffin blobs, supported indexes and encryption with key rotation, missing-key errors and redacted diagnostics. Use independent fixtures for each encoding. |
| Catalogs and storage | Publish per-operation results for local SQLite, REST, Glue, S3 Tables and additional supported catalog protocols such as Hive Metastore and JDBC. Cover local files, S3, Azure, GCS and Hadoop-compatible storage separately, including credentials, conditional writes, listing behavior and failure injection. Do not assume one backend's commit primitive applies to another. |

**Acceptance** — Every advertised combination has a passing independent read, write and recovery result where applicable. Document unsupported combinations and their rejection tests. Do not label partial coverage as full format or universal PySpark compatibility.

### N12 · Production qualification and rollout

Use the [qualification plan](iceberg-production-qualification.md) for acceptance criteria, independent readers, fault injection and workload-specific rollout. Run the [generated inventory](../scripts/iceberg/qualify_inventory.py) and [snapshot benchmark](../tools/benchmarks/README.md#synthetic-iceberg-snapshots) in disposable storage. Exercise the Spark 4.3 Classic/Connect and Spark 4.1.4 / Iceberg 1.12.0 JDBC interop paths with the [installed-wheel matrix](../scripts/spark/README.md). Require separate evidence for live provider behavior, physical worker recovery and long-running operations.
