# Storage retained by Iceberg snapshots

**One current file can hide substantial retained history.** After 60 compactions in a disposable warehouse, the current table read one 68,499-byte Parquet file. Retained snapshots still referenced 179 other files totalling 2,178,833 bytes. Metadata JSON occupied another 16,122,551 bytes across 181 revisions.

## Inspect a local catalog

The [native inventory](../src/QEngine.Iceberg/Planning/IcebergRetentionInspection.cs) accounts for data and delete files referenced by one immutable metadata revision. The typed [Python method](../python/qengine/iceberg/_dotnet.py) calls C# once. It needs no write grant or session. A local catalog mounted with a logical prefix is supported. Remote catalogs and remote storage are outside this operation.

```python
from qengine.iceberg import NativeCatalog

catalog = NativeCatalog.local(disposable_warehouse)
usage = catalog.retention_inventory("lab.events")
print(usage["table_uuid"], usage["metadata_sha256"], usage["snapshot_id"])
for name, group in (
    ("current", usage["current"]),
    ("other_heads", usage["other_heads"]),
    ("history_only", usage["history_only"]),
):
    print(name, group["data_files"], group["data_bytes"], group["delete_files"], group["delete_bytes"])
```

C# callers use `await IcebergRetentionInspection.InspectAsync(table, cancellationToken: token)` with a loaded `IcebergTable`. The result identifies the pinned metadata digest even if a writer advances the catalog during inspection.

Each authorized, resolved path counts once. The current snapshot takes precedence, followed by other branch and tag heads, then every other retained snapshot. A file used by both main and a tag counts under main. `snapshot_count` includes snapshots outside the current ancestry. `file_visits` counts all live descriptors before deduplication. The response omits paths.

The sizes come from manifest descriptors. This method never opens Parquet data, scans unrelated directories, estimates unreferenced objects or authorizes deletion. Files in all three groups can be essential. Physical storage costs also include manifests, metadata, statistics, catalog records, staging and any untracked objects.

The defaults allow 1,000 retained snapshots, 1,000,000 live file visits and a separate 64 MiB cross-snapshot index budget. Per-snapshot validation uses the [existing inventory limits](iceberg-dotnet.md#stream-a-file-inventory). These budgets bound individual indexes, with additional memory for decoding and metadata. Incomplete reads, conflicting descriptors, duplicate paths in a snapshot, cancellation or limits fail the request without partial totals. Work grows with the manifests and live entries across snapshots, including shared entries visited repeatedly.

## What the warehouse retained

The [local drill](../scripts/iceberg/qualify_warehouse_retention.py) used one generated unpartitioned v2 table. Each cycle appended two batches of 128 distinct integer IDs, each duplicated. It compacted the current files, discarded the successful acknowledgement at the Python boundary, reopened the catalog and reconciled the original receipt. It checked the first snapshot and current rows after each cycle.

After the final cycle it replayed all 60 compactions against their original bases. The head and metadata digest stayed unchanged. It read all 180 snapshots, checked every ID and its multiplicity, and matched the union of paths and lengths with all 180 Parquet files on disk. All temporary warehouse files were removed. No snapshot expiration or orphan deletion ran.

| Cycles | Rows at head | Current bytes | Historical Parquet bytes | Metadata JSON bytes | Avro bytes | Warehouse bytes |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 512 | 1,868 | 2,340 | 9,424 | 21,581 | 37,617 |
| 15 | 7,680 | 17,751 | 164,556 | 1,057,913 | 400,956 | 1,682,819 |
| 30 | 15,360 | 34,561 | 582,410 | 4,096,273 | 867,345 | 5,664,352 |
| 45 | 23,040 | 51,566 | 1,253,352 | 9,117,356 | 1,397,178 | 11,945,415 |
| 60 | 30,720 | 68,499 | 2,178,833 | 16,122,551 | 1,990,376 | 20,528,444 |

Warehouse bytes include all files under the generated warehouse, including maintenance records. The SQLite catalog lives outside this directory. The JSON column sums all retained metadata documents. It does not represent the size of any one document. Rewriting the entire active data set each cycle stresses retention. The observed growth depends on this workload and compaction policy.

The run took 276.66 seconds with 277 supervisor samples. Peak sampled child-tree RSS was 351.77 MiB, minimum available RAM was 85.88 GiB and minimum free disk was 285.75 GiB. The host carried other test jobs. This was a 60-cycle correctness and growth check. The earlier [two-hour recovery run](iceberg-production-qualification.md#local-endurance-on-december-14-2026) used fresh tables and a different wheel.

### Independent checks

The [Spark JDBC comparison](../scripts/iceberg/spark_roundtrip.py) used Spark 3.5.8 and Apache Iceberg 1.10.0. Spark appended twice, overwrote the table and tagged the first snapshot. Spark's observed file sets matched C# for the current head (two files, 1,964 bytes), the tag alone (one, 424 bytes) and other history (two, 1,261 bytes). A fresh Spark session ran this case before other writers advanced SQLite's write-ahead log. A prior attempt to create the fixture on a reused JDBC session hit `SQLITE_BUSY_SNAPSHOT`. The Classic Spark 4.3 tests exercise the adapter separately. The 4.3 Iceberg connector remains unqualified.

On a separate static six-cycle fixture with 18 snapshots, a Python loop over `inspect`, `snapshots` and `files` per snapshot took a median 2,588 ms (2,571–2,641 ms). The new single call took 200 ms (195–212 ms). Both returned the same head, UUID and current and historical counts and lengths. The loop used the [previous A wheel](../benchmarks/isolated-left-replay.md#reproduce-the-measurements). Run A–B–B–A then B–A–A–B with a fresh Python process per observation, starting the clock after imports and catalog construction. This compares client round trips for this small static fixture. It does not measure scan throughput or establish single-revision consistency for a loop with concurrent writers.

## Reproduce

Use the [installed Linux environment and supervised launcher](iceberg-production-qualification.md#reproduce-the-offline-checks) with a wheel containing the API. Use generated data and a fresh output directory.

```bash
run retained scripts/iceberg/qualify_warehouse_retention.py \
    --cycles 60 --rows-per-append 128 --report "$out/retained.json"
```

The command accepts 1–100 cycles and 1–250 distinct IDs per append. The warehouse is always temporary. Keep the report, log and independent supervisor timeline. Only accept a passed run with all requested cycles, three verified snapshots per cycle, complete cleanup and intact resource reserves.

The December 14, 2026 run used .NET SDK 11.0.100, CPython 3.12, PyArrow 26.0.1 and QEngine 0.88.0 on Linux x86-64. Runtime sources match `8f53fb0`. The checked-in launcher also handles supervisor termination. Its workload functions match the measured run.

- Wheel SHA-256 `8a1ceb0cf176441687ef9532b06d35e20ed2043ea4fce67e45a4148c2d32b2ac`
- Report SHA-256 `ad975daa04b12bb4925780046eefefff01e0ced5eb989da9e7e389926d5d909f`

Before proposing expiration, inventory metadata and manifest reachability, include active readers and pending commits, and verify protection of named references. Any eventual cleanup needs independent retention policy, pointer revalidation and deletion receipts.
