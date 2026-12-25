# Storage retained by Iceberg snapshots

**One current file can hide substantial retained history.** After 60 compactions in a disposable warehouse, the current table read one 68,499-byte Parquet file. Retained snapshots still referenced 179 other files totalling 2,178,833 bytes. Metadata JSON occupied another 16,122,551 bytes across 181 revisions.

## Inspect a local catalog

The [native inventory](../src/RePark.Iceberg/Planning/IcebergRetentionInspection.cs) accounts for data and delete files referenced by one immutable metadata revision. The typed [Python method](../python/repark_dotnet/iceberg/_dotnet.py) calls C# once. It needs no write grant or session. A local catalog mounted with a logical prefix is supported. Remote catalogs and remote storage are outside this operation.

```python
from repark_dotnet.iceberg import NativeCatalog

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

## Trace metadata and manifests

Use [the native metadata inventory](../src/RePark.Iceberg/Planning/IcebergMetadataInspection.cs) to explain the storage behind a table's snapshots. The local reader needs no write grant. To compare both inventories at the same revision, pass the digest from the first call.

```python
usage = catalog.retention_inventory("lab.events")
metadata = catalog.metadata_inventory(
    "lab.events",
    pinned_snapshot_ids=reader_snapshot_ids,
    expected_metadata_sha256=usage["metadata_sha256"],
)
print(metadata["current_metadata_bytes"], metadata["previous_metadata_bytes"])
print(metadata["manifest_visits"], metadata["current"]["data_manifests"])
```

Supply additional positive snapshot IDs for readers outside the local registry. The catalog automatically includes registered pins. A stale digest or unknown pin fails the request. After a digest mismatch, repeat both reads together. In C#, use `catalog.InspectMetadataAsync(identifier, pinnedSnapshotIds, expectedMetadataSha256)` to include catalog activity. The lower-level `IcebergMetadataInspection.InspectAsync(table, pinnedSnapshotIds)` uses just the loaded revision and caller pins. Its `Activity` is null.

The inventory includes the current JSON and the previous metadata files directly listed in its `metadata-log`. It does not follow older logs recursively. It counts distinct snapshot IDs across those revisions. Each group reports counts and bytes for manifest lists, data manifests and delete manifests. A shared manifest counts once in the first applicable group.

| Group | Eligible snapshots |
| --- | --- |
| `current` | Current snapshot |
| `other_heads` | Other branch and tag heads in the current metadata |
| `pinned` | Registered and explicit reader pins, including those found only in the direct log |
| `history_only` | Remaining snapshots in the current metadata |
| `previous_only` | Remaining snapshots found only in earlier revisions |

`manifest_visits` counts references in the lists of distinct snapshots, including repeated references to the same manifest. Each distinct manifest is opened to check its length. The inventory does not decode its entries, read table rows or search the directory. A missing object, invalid history, conflicting identity, reused list across distinct snapshots or exceeded limit fails the operation. Defaults allow 1,000 revisions including the current one, 1,000 distinct snapshots, 100,000 manifest visits, 64 MiB of metadata JSON and a separate 64 MiB index budget. These limits exclude decoder buffers and other process memory.

**Keep all groups protected.** The inventory has limited evidence about pending operations and cannot discover unregistered readers or unpublished files. A [publication test](../tests/RePark.Iceberg.Tests/Merge/MergePromotionInventoryTests.cs) stages a revision and checks the old pointer and every file's digest while the writer is active. The reader sees the new revision only after publication, even if the writer loses its reply. A reader bound earlier continues to see its original revision. No group or absent path authorizes deletion.

### Register a local reader

Use an explicit [reader registration](../src/RePark.Iceberg/Catalogs/IcebergLocalCatalog.Readers.cs) when a scheduler needs a snapshot to remain visible in inventory across processes or restarts. Ordinary scans remain read-only and do not register automatically. Registration and release require a namespace write grant on an existing RePark .NET SQLite catalog with native local locations. Inspection needs only read access. A registration records a dependency. It cannot stop an external process from removing files.

The example assumes a populated table, a writable `catalog` and a session with that catalog mounted as `local`. Save the table name and all three registration fields durably before sending the request. In a restartable job, generate the UUID once per logical reader.

```python
from uuid import uuid4

from repark_dotnet.iceberg import ReaderRegistration

name = "lab.events"
revision = catalog.metadata_inventory(name)
snapshot = revision["snapshot_id"]
if snapshot is None:
    raise ValueError("The table has no snapshot to register")
reader = ReaderRegistration(uuid4(), snapshot, revision["metadata_sha256"])
# Persist name and reader here, before submitting the first request.
catalog.register_reader(name, reader)
try:
    rows = session.read.iceberg("local.lab.events", snapshot_id=reader.snapshot_id, reader="native").toArrow()
finally:
    catalog.release_reader(name, reader)
```

- Register before depending on the files. The initial transaction checks the selected snapshot against the current revision's exact SHA-256. If the revision has already advanced, start from a fresh inventory. Keep the reader registered until all lazy results and asynchronous consumers have finished.
- A new registration or release must affect exactly one row. The catalog rechecks the reader ID, table name, UUID, revision, snapshot and active or retired state in the same transaction. It sends a success reply only after commit. Do not start a read after a rejected registration. After a failed release, treat the files as protected until the exact release succeeds.
- The catalog stores reader ownership as the table UUID in lowercase, hyphenated text. [Inventory](../src/RePark.Iceberg/Catalogs/IcebergLocalCatalog.Activity.cs) checks active registrations by catalog, namespace and table name before separating earlier table UUIDs. A malformed owner stops the inspection. Otherwise an equality filter could miss a reader whose UUID had been converted to a blob. [Replay and release](../tests/RePark.Iceberg.Tests/Catalogs/ReaderRegistrationTests.cs) also reject a malformed owner. Preserve the pin and investigate the catalog before continuing.
- Reader IDs also require canonical text. A matching ID stored as a blob or with a change of case or hyphen placement could otherwise look unused. The catalog looks for these aliases across active and retired rows and rejects ambiguous matches before registration or release. Inventory rejects noncanonical active IDs on the current table. This lookup cannot detect unrelated changes to the ID. The first new registration on an older catalog builds a secondary SQLite index over all reader IDs. Allow time and disk for the index. Until then, lookup can scan earlier registrations.
- If an acknowledgement is lost, recover the stored identity and retry the same action. Registration replay survives pointer advancement within the same table. Release is idempotent. A retired UUID cannot be reassigned or reactivated. Never release a registration while another attempt could still be reading.
- A crashed client can leave an active registration. There is no timeout. The catalog retains retired IDs to reject delayed retries. At most 1,000 active registrations are allowed per table identity. Retired rows do not count toward that limit and currently have no pruning policy.
- C# callers use `IcebergReaderRegistration`, `RegisterReaderAsync`, `InspectMetadataAsync` and `ReleaseReader` on `IcebergLocalCatalog`. Upgrade the Python package and CLI together. The Python inventory rejects a response without activity counts. Protocol v3 adds `icebergRegisterReader` and `icebergReleaseReader` as single-request actions.

The [catalog inventory](../src/RePark.Iceberg/Catalogs/IcebergLocalCatalog.Activity.cs) checks the SQLite data version and pointer around the manifest walk. A concurrent catalog commit, even on another table or one that restores the original pointer, can invalidate the inspection. Retry from a fresh inventory. The inspector assumes immutable warehouse files. An active registration whose exact revision or snapshot cannot be found in the inspected history fails the inspection. Investigate the missing history before proceeding.

| Field in `metadata["activity"]` | Interpretation |
| --- | --- |
| `registered_readers` | Active registrations for this catalog, name and table UUID |
| `registered_snapshots` | Distinct registered snapshot IDs, including current and named heads |
| `registered_revisions` | Distinct registered metadata digests |
| `schema_staging_attempts` | Pending [schema revisions](#inspect-pending-evolution-and-keyed-merges) |
| `partition_staging_attempts` | Pending [partition spec revisions](#inspect-pending-evolution-and-keyed-merges) |
| `keyed_merge_staging_attempts` | Pending [keyed merges](#inspect-pending-evolution-and-keyed-merges) submitted through the writer API |
| `epoch_staging_attempts` | [Append epochs](#inspect-pending-append-epochs) on a local sink awaiting publication or confirmed cleanup |
| `data_staging_attempts` | [Batch writes](#inspect-pending-batch-writes) on existing local tables awaiting publication or confirmed cleanup |
| `compaction_staging_attempts` | [Recorded compactions](#inspect-pending-compactions) awaiting publication or confirmed cleanup |
| `merge_staging_attempts` | Recorded local SQL MERGE staging attempts, including abandoned or unrecovered attempts |
| `unresolved_merge_reservations` | Local reservations without a matching SQL MERGE family receipt or table-scoped fence |

A staging attempt can belong to a reserved operation. Do not sum these fields to count writers. An empty report cannot rule out unregistered readers, other write families, legacy uncertainty markers or unpublished files. Use [MERGE recovery](iceberg-recovery.md#choose-a-recovery-action-for-a-public-sql-merge) for individual outcomes. These counts never authorize cleanup.

#### Registration check on December 14, 2026

The [installed-wheel test](../scripts/iceberg/test_warehouse_retention.py) drops the registration and release replies, reopens the catalog, reads the earlier snapshot after publication and verifies that a delayed registration cannot revive it. [Native tests](../tests/RePark.Iceberg.Tests/Catalogs/ReaderRegistrationTests.cs) exercise concurrent retries, the capacity boundary, a release during inspection and a pointer change followed by restoration.

For a larger local check, use [the supervised setup](../tools/benchmarks/indexed-left-replay.md#reproduce) and two fresh tables. On each table append 12 batches of 128 consecutive integer IDs, repeating each ID twice. Register two independent readers immediately after each of the first four commits. Verify all four historical snapshots and the current 3,072 rows. Alternate A–B–B–A then B–A–A–B on one logical CPU, five calls per process. Use the same expected digest for every call.

- A used the [previous wheel](../tools/benchmarks/q9-runtime.md#reproduce) from `75238e6` with four explicit pins. B used `1918095` with the eight registrations and no explicit pins. B's wheel SHA-256 was `65ee23db19898054668ea281030e0a304c872cc9168bf225c5be61973d762132`.
- All 80 calls agreed on every shared field, including 78 manifest visits and four pinned lists. Catalog and warehouse hashes were unchanged across inspections. After release all 11 noncurrent lists belonged to history, with unchanged warehouse bytes.
- On the first table only A–B–B–A passed the [sibling activity screen](../tools/benchmarks/q9-runtime.md#uninstrumented-session-comparisons). Median latency rose from 164.97 to 169.39 ms. On the second only B–A–A–B passed, with 165.49 and 163.97 ms. Sampling every 50 ms on that table recorded 126–129 MiB peak process-tree RSS. The first table's one-second sampling missed short processes. These results establish equivalence on the fixture. Neither table yielded a complete timing comparison in both orders.

#### Upgrading the reader ID lookup

Eight [native cases](../tests/RePark.Iceberg.Tests/Catalogs/ReaderRegistrationTests.cs) reproduced duplicate registration or reuse of a retired ID on the earlier engine. Both [installed tests](../scripts/iceberg/test_warehouse_retention.py) reproduced the blob case. The updated [local catalog](../src/RePark.Iceberg/Catalogs/IcebergLocalCatalog.Readers.cs) rejected these attempts, including both insertion orders for an ambiguous ID.

To check a larger upgrade, use the [supervised local setup](../tools/benchmarks/indexed-left-replay.md#reproduce) and two Linux 0.88.0 wheels. First use the [earlier build](iceberg-production-qualification.md#mixed-recovery-with-registered-readers) at `a205b25` on a disposable catalog. Create a three-row table and register one reader. In that fixture only, copy the registration 100,000 times with distinct canonical IDs and the release flag set. Stop the original client.

Open the same catalog with the new wheel, SHA-256 `155c670e2f97ec385bda7bd311d689b5dfbf98a8aad786a8766d9d06a7d742f7`. Replay the live registration, then register and replay a second reader. The inventory showed exactly two active readers. Releasing each twice left 100,002 distinct retired IDs and unchanged table metadata. The client rejected attempts to reuse either ID and an older retired ID.

The fixture’s Python SQLite 3.45.1 connection reported 4,911,104 bytes for the new index in `dbstat`. After reopening, `EXPLAIN QUERY PLAN` selected `repark_iceberg_reader_lookup` for the equivalent normalized lookup (pre-rename catalogs with `qengine_iceberg_*` tables fail closed rather than mixing table prefixes). The index size depends on catalog names, row count and SQLite settings. This check measured storage on the fixture. It leaves upgrade latency and concurrent migration unqualified.

#### Verifying reader registration and release

A skipped SQLite insert could previously return success with no active pin. A trigger that removed a retired row could also erase the evidence needed to reject a delayed registration. On the earlier build, eight [native fault cases](../tests/RePark.Iceberg.Tests/Catalogs/ReaderRegistrationTests.cs) and the [installed skipped-insert check](../scripts/iceberg/test_warehouse_retention.py) reproduced incorrect acknowledgements. The revised catalog checks the affected count and reads the exact registration back before committing. The tests cover removed and altered rows, deferred constraint failure at commit, reopening, historical reads and safe retries. These checks cover the transaction itself. They cannot detect every later change by another client.

We used two installed Linux 0.88.0 builds on .NET 11.0.100 and CPython 3.12. A used the [creation inventory build](#inspect-pending-table-creation) at `a10f31c`. B used `c6d7d2f` with wheel SHA-256 `be0d7c68ae885d6d682052baeb8b9be569bb1db6a44c0737c1948d510753a73a`. We verified each native host against its wheel.

**Earlier writer without reader registration.** We also paired B with the [original retention build](#reproduce) at `8f53fb0`. Use two disposable catalogs, swapping which build creates and which overwrites. In each case, run each step in a fresh process with the same catalog root.

1. Create a table containing `[1, 1, 2]`. Use B to register the first snapshot and its metadata digest.
2. With the other writer, replay the create and overwrite that snapshot with `[4, 4, 7, 8]`. Use B to replay the overwrite and the original registration. Check that a new reader ID with the old digest fails and the original manifest list stays pinned.
3. Read both snapshots with the earlier build. Release twice with B and retry registration with the retired ID. Check both snapshots again with the earlier build.

Both directions preserved the rows and duplicate counts. After release, B rejected the retired ID and classified the first manifest list as history. The earlier build saw one historical data file both before and after release. Its retention totals cannot distinguish a registered reader. Keep [mixed-version writes disabled](iceberg-recovery.md#upgrade-or-roll-back-local-writers).

**Cost of checking the stored row.** On one logical CPU, create one disposable table with `[1, 1, 2]` per process. Use five new reader UUIDs. For each UUID, time registration, registration replay, release and release replay in order with a monotonic timer around each Python call. Exclude the first cycle. Verify unchanged inventory, five distinct retired IDs and refusal of a delayed registration. Each total below is the median of two process medians of the four-call cycle. Each call includes CLI startup. Controls use A for both labels.

| Builds | Order | A / B ms | Change ms | Ratio | Paired changes | Peak sibling activity |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Control | ABBA | 616.30 / 609.46 | -6.83 | 0.989 | -0.98%, -1.23% | 7.10% |
| Revised | ABBA | 642.39 / 716.44 | +74.05 | 1.115 | +21.93%, +0.00% | 92.29% |
| Revised | BAAB | 581.03 / 592.21 | +11.18 | 1.019 | +2.08%, +1.77% | 11.55% |
| Control | BAAB | 590.26 / 591.68 | +1.42 | 1.002 | -1.73%, +2.18% | 13.54% |

All 16 processes passed the recovery and inventory checks. Peak sampled process-tree RSS ranged from 112.25 to 131.91 MiB. The revised build took longer in both orders. One ABBA pair accounted for almost all of that order's increase. Registration replay and release replay also took 14.4% and 21.0% longer in ABBA, even though neither performs the new readback. Both revised comparisons exceeded the [sibling activity limit](../tools/benchmarks/q9-runtime.md#uninstrumented-session-comparisons). Keep the correctness check. Repeat on quiet cores and measure in-process SQLite time separately before attributing a latency cost to the extra lookup.

#### Protect other readers and receipts

A direct row count and a read of the new registration can both succeed while a trigger deletes another reader’s pin. The [reader transactions](../src/RePark.Iceberg/Catalogs/IcebergLocalCatalog.Readers.cs) and [write attempt registrations](../src/RePark.Iceberg/Transactions/IcebergLocalCatalog.WriteStaging.cs) now read SQLite’s `total_changes()` alongside the expected row. Each operation uses a fresh connection with pooling disabled. One direct change, one total change and the exact stored identity are required. An extra counted change rolls back the transaction before the client gets a reader acknowledgement or the writer starts staging output.

This check covers registration and release of readers, registration of creators and registration of writes against existing tables. It does not prove that later writers preserve these records. Keep the catalog under exclusive administrative control. An external trigger that writes an audit row during these operations will also cause a conflict.

On the [staging inventory build](#locate-registered-output-for-one-operation), four native cases and three installed Python cases exposed failures. We repeated them on `8f3dca9` with the Linux x86-64 0.88.0 wheel SHA-256 `7e8792647fc9d98b0d1366cf260c75021ea9b8d1da799affc8b3b7aa64822dd2`.

- The [reader tests](../tests/RePark.Iceberg.Tests/Catalogs/ReaderRegistrationTests.cs) preserved a historical pin when registering or releasing a different reader. A separate deferred foreign key forced a failure at commit after exactly one row changed. Reopening and retrying preserved the original reader identity.
- The [write tests](../tests/RePark.Iceberg.Tests/Transactions/WriteStagingTests.AttemptIdentity.cs) blocked creation and append before the staging callback could run when a trigger deleted an existing receipt. The prior receipt remained available for reconciliation.
- The [installed tests](../scripts/iceberg/test_warehouse_retention.py) protected a retired reader ID during another registration, a release and an append. Once the injected fault was removed, a delayed request for the retired ID still failed. The append committed once and replayed.

The [interrupted epoch](iceberg-recovery.md#interrupted-local-append-epoch) retained one private file, one registration and both original sink rows. The [two-build append drill](iceberg-recovery.md#replay-between-two-builds-of-the-same-version) preserved 25,003 rows on both plain and partitioned tables in both directions. These disposable catalog checks leave mixed-version writes disabled.

#### Cost of protecting other catalog records

We compared the [staging inventory wheel](#locate-registered-output-for-one-operation) at `aad60f9` (A) with [the isolation checks](#protect-other-readers-and-receipts) at `8f3dca9` (B). The only runtime changes were the reader and staging registration checks. Controls used A twice. Both installed Linux builds used CPython 3.12 and the pinned .NET 11 SDK.

Repeat the [four-call reader cycle](#verifying-reader-registration-and-release) and [six-table publication procedure](iceberg-recovery.md#local-publication-cost) separately. Use one logical CPU and a fresh disposable catalog per process. Each cell gives A / B milliseconds, the median of two process medians per side. The two sibling columns show the highest activity on the paired hardware thread during any process in that order.

| Order | Reader cycle | Reader sibling | Create | Append | Empty append | Write sibling |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Control ABBA | 552.8 / 548.9 | 2.31% | 282.4 / 272.0 | 296.7 / 278.9 | 236.3 / 229.3 | 2.76% |
| Revised ABBA | 533.4 / 550.2 | 3.87% | 272.1 / 277.3 | 273.4 / 280.6 | 231.0 / 232.4 | 5.06% |
| Revised BAAB | 547.2 / 531.5 | 2.06% | 300.0 / 284.2 | 317.9 / 285.3 | 246.9 / 241.4 | 5.26% |
| Control BAAB | 556.8 / 555.0 | 3.27% | 319.1 / 312.8 | 324.8 / 312.9 | 256.4 / 242.0 | 1.72% |

All 32 processes passed. Across 80 reader IDs, registration and release replays preserved inventory and the final retired ID in each process stayed retired. The 288 timed writes passed receipt, snapshot and staging checks. Sampled peak process-tree RSS ranged from 114.7 to 129.5 MiB for readers and 214.5 to 235.2 MiB for writes. We did not isolate SQLite time, allocations or GC.

The sign changed with process order for every operation. In ABBA the reader cycle took 3.14% longer (+1.76% and +4.55% in the two pairs). Release alone took 7.4% longer. In BAAB the cycle took 2.86% less and release took 1.5% less. ABBA creation, append and empty append increased by 1.93%, 2.61% and 0.62%. BAAB append fell by 10.26%, but the two baseline process medians differed by 10.15% and an A/A pair moved by 11.61%. Keep the isolation checks. These measurements cannot establish a consistent latency change.

### Inspect pending table creation

Use a read-only local catalog and a known namespace and table name. A table can have files in progress before it has a readable metadata pointer.

```python
state = catalog.creation_inventory("lab.events")
if state["staging_attempts"]:
    print("Keep creation output protected")
if state["table_exists"]:
    revision = catalog.metadata_inventory("lab.events")
```

The [native inspection](../src/RePark.Iceberg/Transactions/IcebergLocalCatalog.Creation.cs) reads the pointer and count in one SQLite snapshot. C# callers use `IcebergLocalCatalog.InspectCreation`. The typed Python result contains only `table_exists` and `staging_attempts`. A later metadata inspection reads a new snapshot and can observe another commit. The pointer check does not open or validate the table's files.

| Observation | Interpretation |
| --- | --- |
| No table, pending attempts | One or more creators registered before output. An interrupted writer can leave a record. |
| Table present, pending attempts | One creator may have won while another still has private output. Keep those attempts separate from the winning table's [activity](#register-a-local-reader). |
| Zero pending attempts | This catalog has no recorded creator for the name. Older writers and other clients may still have files in progress. |

A read does not initialize the staging table. Each new local creator registers its own provisional UUID, operation and private directory before creating output. This includes empty and nested tables. Publication inserts the pointer, records the receipt and retires only the winning attempt in one transaction. A failed retirement rolls back all three changes. A known loser cleans its own files and removes only empty parent directories within its provisional root. If an unexpected file prevents removal, the record remains. After an ambiguous commit the writer preserves the output. Reconcile the original operation before considering any retry.

[Concurrent creator tests](../tests/RePark.Iceberg.Tests/Transactions/WriteStagingTests.Creation.cs) cover duplicate delivery and different operations targeting one name. The [installed-wheel tests](../scripts/iceberg/test_creation_inventory.py) suppress retirement and confirm that a later successful create and replay leave the earlier evidence visible. The [commit failure tests](../tests/RePark.Iceberg.Tests/Transactions/WriteStagingTests.CommitFailure.cs) force a deferred SQLite constraint failure after receipt insertion. They check restored registrations and preserved output for populated and empty creates, append, overwrite and an append epoch. See the [native process interruption drill](iceberg-recovery.md#interrupted-local-table-creation) for a competing winner during Parquet staging.

#### Inspect a creator’s private data

When you have the original creation commit ID, use the [per-operation inspection](../src/RePark.Iceberg/Transactions/IcebergLocalCatalog.CreationInventory.cs) even if the name has no published table. C# callers use `InspectCreationStaging`. Python callers use the same read-only local catalog as above.

```python
output = catalog.creation_staging_inventory("lab.events", commit_id)
print(output["table_exists"], output["registered_attempts"])
print(output["missing_paths"], output["empty_directories"], output["attempts_with_files"])
print(output["observed_files"], output["observed_bytes"])
```

[Creation and existing-table inspection](#locate-registered-output-for-one-operation) both check the stored identities before visiting any paths. A matching UUID encoded as a SQLite blob can disappear from an equality lookup even though a text conversion displays the original ID. Both inspections match operation IDs across differences in case and hyphen placement. They require canonical lowercase, hyphenated text for matching operation, table and attempt IDs. An operation lookup cannot detect arbitrary corruption that changes the identifier beyond those spellings. If those checks fail, preserve the registrations and output while investigating the catalog.

Each matching attempt contributes to exactly one of the three path counts. The file count includes unfinished and zero-byte files directly inside the registered data directory. Byte totals use observed lengths. A table can exist while an earlier attempt for the same operation still has files. A missing path can mean registration preceded directory creation, or private cleanup finished before a marker could retire.

The inspection returns the supplied operation ID and aggregate observations. It omits paths, provisional UUIDs and individual attempt IDs. It skips metadata files and unrelated operations. It rejects links, nested directories, a target containing the published pointer, and more than 10,000 matching attempts or 10,000 observed files. It requires native local storage. A catalog commit during inspection invalidates the result. File contents can change without a catalog commit. Use the [recovery process](iceberg-recovery.md#interrupted-local-table-creation) to reconcile the operation separately. No count proves writer liveness or authorizes replay or deletion.

#### Creating small tables

The Linux 0.88.0 wheels were the [append epoch build](#append-epoch-timing) from `36f7403` (A) and `a10f31c` (B), SHA-256 `346858f7d517f407d1f449c049fbd4587a345c711da9b4c2b941b42d3ad08de4`. Use the [supervised single-CPU procedure](#cost-of-registration-on-small-writes) with one fresh warehouse per process. In each process time eight calls to `frame.write.iceberg` in create mode, each with a different name, a fresh UUID and 128 consecutive long IDs repeated twice. Then time eight empty creates with the same schema via `catalog.create_table`. Replay the last call per mode outside timing. Use the median of each process's eight calls, then the median of two processes per side. Both controls put A on both sides.

| Builds | Order | Creates | First side ms | Second side ms | Ratio | Paired changes | Peak sibling activity |
| --- | --- | --- | ---: | ---: | ---: | --- | ---: |
| Control | ABBA | Populated | 349.11 | 359.90 | 1.031 | −1.09%, +7.43% | 13.81% |
| Control | ABBA | Empty | 273.97 | 278.15 | 1.015 | −0.26%, +3.38% | 13.81% |
| A and B | ABBA | Populated | 342.09 | 338.43 | 0.989 | −2.40%, +0.33% | 3.62% |
| A and B | ABBA | Empty | 221.79 | 317.64 | 1.432 | +30.44%, +58.87% | 3.62% |
| A and B | BAAB | Populated | 307.49 | 329.84 | 1.073 | +2.16%, +13.32% | 4.08% |
| A and B | BAAB | Empty | 250.15 | 276.18 | 1.104 | +37.21%, −13.40% | 4.08% |
| Control | BAAB | Populated | 336.23 | 284.70 | 0.847 | −23.92%, −6.97% | 4.05% |
| Control | BAAB | Empty | 269.61 | 230.97 | 0.857 | −27.36%, −1.30% | 4.05% |

All 256 creates committed. Each process verified 16 distinct tables, 16 receipts, eight snapshots and 2,048 rows in the receipts. The first and last populated tables returned the expected duplicate IDs. Sampled peak process-tree RSS ranged from 200 to 228 MiB. Both comparison orders passed the sibling activity screen. The opening control failed it. Empty creates took longer in both orders, but the BAAB increase was smaller than the control movement and one pair reversed direction. The candidate's empty-create medians differed by 40.71% in BAAB. The installed measurements include host startup, storage latency and transport.

#### Reader recovery across these builds

We used two fresh catalogs, reversing which wheel created and which appended. First B attempted a create under a trigger that suppressed retirement. The fixture verified rollback directly before retrying the operation. The next creator published `[1, 1, 2]` and registered a reader. The other build replayed that creation, appended `[3]` and retried the registration. The original reader survived and a new reader ID with the stale digest failed. Both builds read the three original rows and the four current rows. Both rejected attempts to revive the reader after release. B still counted the failed creator, independently of the winning UUID's empty activity report. A has no creation inventory and can leave unregistered output. Do not use this result to approve mixed-version cleanup.

#### Empty creation in a reused .NET process

To separate CLI startup from local commit work, build `RePark.Iceberg` in locked Release mode at the same two revisions. Run the same four sequences with one logical CPU. Open a fresh writable catalog and create one namespace per process. Call `WriteAsync` 24 times with distinct names and operation UUIDs, mode `CreateEmpty`, a nullable long field and a callback returning no files and a fixed SHA-256 input digest. Discard four warmups. After timing, open each table, check for 24 distinct UUIDs and no current snapshots, then verify the receipt count. Check for zero pending records on B. Use `Stopwatch` around each call and measure the process-wide allocation delta with `GC.GetTotalAllocatedBytes(true)` outside that interval.

| Builds | Order | First side ms | Second side ms | Paired changes | Peak sibling activity |
| --- | --- | ---: | ---: | --- | ---: |
| Control | ABBA | 107.84 | 107.75 | −0.54%, +0.39% | 12.46% |
| A and B | ABBA | 105.05 | 150.81 | +42.69%, +44.43% | 7.92% |
| A and B | BAAB | 108.48 | 113.27 | +47.58%, −40.50% | 2.90% |
| Control | BAAB | 31.14 | 45.83 | +64.56%, +29.66% | 9.88% |

The median allocated bytes per call increased from 191,560 to 216,512 in both comparisons. Sampled peak process-tree RSS ranged from 60 to 64 MiB across the timed and diagnostic workers. The two candidate process medians in BAAB were 163.28 and 63.27 ms. The closing control also shifted substantially. Avoid quoting a fixed latency penalty from these runs.

In a separate diagnostic build of B, wrap `RegisterCreateAttempt` after the initial cancellation check in `IcebergWriteDiagnostics.Measure("register")`. Use the [meter listener](../scripts/iceberg/MeasureWritePhases.cs) across four more workers. Over 80 measured calls the median registration took 28.86 ms and the median publication took 28.13 ms. Median total time was 81.52 ms. These medians are independent. Investigate connection, statement and transaction costs while preserving a durable registration before any output and atomic retirement on publication.

### Inspect pending append epochs

Use `catalog.metadata_inventory(name)["activity"]["epoch_staging_attempts"]` to count registered append attempts against the current local sink UUID. In C# the property is `IcebergCatalogActivity.EpochStagingAttempts`. Keep the files protected even after the client exits. The count conveys no retry or deletion rights.

The [native writer](../src/RePark.Iceberg/Transactions/IcebergLocalWriter.cs) keeps three identities separate.

| Identity | What it establishes |
| --- | --- |
| Logical operation UUID | The same source interval maps to the same operation across retries. Published epochs retain their original data receipt and context digest. |
| Checkpoint attempt UUID | The [rejection ledger](../src/RePark.Iceberg/Transactions/IcebergLocalCatalog.EpochRecovery.cs) can prove a specific submission failed during staging. Follow the [recovery rules](iceberg-recovery.md#resume-a-rejected-append) before resubmitting. |
| Private data directory UUID | Every physical write that reaches staging gets a fresh registration before creating output, even for duplicate submissions and C# callers without a checkpoint attempt ID. |

A changed epoch retires its exact registration in the same SQLite transaction as the pointer, receipt and rejection cleanup. An empty epoch keeps the registration through private output cleanup. An interrupted write can leave a registration indefinitely. Successful cleanup can leave zero registrations even when the checkpoint still needs reconciliation.

The [duplicate delivery tests](../tests/RePark.Iceberg.Tests/Transactions/WriteStagingTests.cs) stage two physical writers with the same operation. Only the winner's directory survives. The [checkpoint tests](../scripts/iceberg/test_drain.py) first force a staging rejection and then suppress retirement on a fresh attempt. The old rejection survives rollback, the new attempt stays visible and the cursor stays put. The earlier proof cannot authorize another attempt.

Use matching Python and CLI builds. With the two wheels below, each mixed pair rejected the other's activity schema. The older inspector also refused to report a table with an unfamiliar epoch registration. Using matched packages, a rejection on either version resumed on the other and replayed on the original version with the same operation and three rows. Older writers can still stage unregistered epochs.

#### Append epoch timing

A was the [schema and merge wheel](#small-write-comparison) from `67c46c0`. B was the Linux 0.88.0 wheel from `36f7403` with SHA-256 `8119a92a1eacabdcdc1759202316b74297e3ee91c8d6c12d2ac420bcb15c3ce5`. Follow the [small write procedure](#cost-of-registration-on-small-writes) with a fresh source, sink, checkpoint and stream per process. Append frames 0–6 to the source before timing. Starting just after frame zero, time six consecutive `drain_appends` calls, one interval per call, with no transform. Replay the final interval outside timing and read sink snapshots 1, 3 and 6. Use the median of the two process medians per side. Run the unchanged wheel on both sides of the opening and closing controls.

| Builds | Order | First side ms | Second side ms | Ratio | Paired changes | Peak sibling activity |
| --- | --- | ---: | ---: | ---: | --- | ---: |
| A and A | ABBA | 600.17 | 594.91 | 0.991 | −6.40%, +4.91% | 21.02% |
| A and B | ABBA | 583.90 | 668.52 | 1.145 | +6.11%, +24.32% | 87.63% |
| A and B | BAAB | 613.68 | 610.06 | 0.994 | +1.78%, −2.92% | 79.28% |
| A and A | BAAB | 586.62 | 582.14 | 0.992 | −1.13%, −0.39% | 56.39% |

All 96 timed calls committed. Every process verified six epoch receipts, 1,536 final rows with duplicates, 21 manifest visits, replay and empty staging. Sampled peak process-tree RSS ranged from 198 to 225 MiB. All four groups failed the [sibling activity check](../tools/benchmarks/q9-runtime.md#uninstrumented-session-comparisons). The baseline medians in the ABBA comparison differed by 17.35%. Repeat on quiet cores before assigning a latency cost to the extra transaction.

### Inspect pending batch writes

Read `catalog.metadata_inventory(name)["activity"]["data_staging_attempts"]` for attempts against this existing local table. The [C# writer](../src/RePark.Iceberg/Transactions/IcebergLocalWriter.cs) registers appends, full and dynamic partition overwrites, predicate overwrites, deletes and updates before creating output. The count excludes creation, streaming epochs, keyed merges, SQL MERGE, compaction, metadata-only changes and remote writes. A catalog without the staging table reports zero. An unrecognized staging kind for this table fails inspection. Use matching CLI and Python builds.

The operation UUID identifies a logical retry. Every physical submission that stages data uses a fresh attempt UUID for its private data directory. The inventory returns counts without paths or operation IDs. Even a published operation can have an outstanding attempt from another process. Do not subtract receipts from these counts or remove files based on them.

| Outcome | What the local writer does |
| --- | --- |
| Digest-verified replay before staging | Returns the verified receipt without another registration |
| New snapshot | Checks the pointer, records one receipt and retires the exact attempt in one transaction. A missing insertion or retirement rolls back publication |
| Empty append, empty dynamic overwrite or unchanged mutation | Keeps the attempt until the writer cleans its private files. The receipt references the original head |
| Cancellation, conflict or replay after staging | Tries to remove private output before retiring the attempt. Failed cleanup or retirement can leave a record |
| Interrupted writer or lost commit acknowledgement | Preserves evidence. Reconcile the operation against the expected table identity. A missing receipt leaves the outcome unknown |

A staged write adds one durable SQLite transaction before output. An unchanged or rejected write that cleans its files also uses a separate retirement transaction. An inventory can require a retry even when the head stays unchanged, because registration and retirement change the catalog.

[Native tests](../tests/RePark.Iceberg.Tests/Transactions/WriteStagingTests.cs) overlap duplicate attempts, cancel after staging, move output away before cleanup and suppress a receipt insert. The [installed-wheel test](../scripts/iceberg/test_warehouse_retention.py) prevents retirement, verifies rollback, then retries and replays successfully. The first record remains visible.

For a separate interruption check, seed a disposable table with two appends of `[1, 1, 2, 3]`. End the C# writer process inside the staging callback after copying a generated Parquet input into the attempt directory. Reopen in Python, check the old metadata digest and reconcile the same operation. In three append and three overwrite trials the client observed one pending attempt and no receipt. Resubmission with the original operation UUID and expected snapshot committed once and replayed once. The original eight rows remained readable. The new snapshots returned twelve and four rows respectively. The interrupted file retained its digest and its registration in all six trials. This tests interruption before publication. Storage loss during commit remains untested.

#### Locate registered output for one operation

Use a read-only local catalog, the operation ID saved before submission and the original table UUID. The [C# inventory](../src/RePark.Iceberg/Transactions/IcebergLocalCatalog.WriteInventory.cs) checks that identity against the current metadata and returns counts through `NativeCatalog.write_staging_inventory`. It returns no paths or attempt IDs. No namespace write grant is needed.

```python
output = catalog.write_staging_inventory(
    "lab.events", operation_id, expected_table_uuid=recorded_table_uuid
)
print(output["metadata_sha256"], output["registered_attempts"])
print(output["observed_files"], output["observed_bytes"])
```

The four counts below add up to `registered_attempts`. Multiple attempts can share the same operation ID.

| Field | What the inspection found |
| --- | --- |
| `other_revision_attempts` | The base metadata digest differs from the current digest. The inspector skips the path because the table layout may have changed. |
| `missing_paths` | The target directory or metadata file was absent. Registration can precede file creation or survive cleanup. |
| `empty_directories` | The target directory existed with no entries. |
| `attempts_with_files` | The target directory held files or the registered metadata file existed. The inventory sums observed file counts and lengths across this group. |

For data writes, append epochs, keyed merges and compaction, the inspector visits only each registered attempt’s direct data directory. For schema and partition changes it checks the named metadata file. It never opens staged file contents or walks the warehouse. Use [creation inventory](#inspect-pending-table-creation) for new tables and [SQL MERGE recovery](iceberg-recovery.md#preview-and-reclaim-a-private-attempt) for private MERGE staging. Relocated exports and remote catalogs are outside this API.

The [staging tests](../tests/RePark.Iceberg.Tests/Transactions/WriteStagingTests.Inventory.cs) check that the write kind and base digest are stored as text. The writer records lowercase SHA-256. A malformed digest stops inspection before the inspector can classify current output as belonging to an older revision. Table activity also rejects an invalid owner UUID or kind. A well-formed registration for an earlier table UUID stays outside the current table’s totals.

One request accepts at most 10,000 registrations and 10,000 observed files. Unexpected nested directories, symbolic links and a concurrent catalog change cause the inspection to fail. File creation and growth can occur without a catalog change. Treat the counts as observations. Even an empty report cannot establish that an operation stopped or that a file may be removed. Reconcile the operation independently before deciding how to proceed.

The [native tests](../tests/RePark.Iceberg.Tests/Transactions/WriteStagingTests.Inventory.cs) include a live writer paused inside its callback, an unrelated operation, a symlink on an older revision and 10,001 registrations. The [Python tests](../scripts/iceberg/test_warehouse_retention.py) check a failed retirement that left a registration after removing the output. A table UUID mismatch raises `QueryError` with code `iceberg_conflict`.

We repeated the six append and overwrite interruptions described above on the installed Linux x86-64 0.88.0 wheel from `aad60f9` (SHA-256 `93d28c93df399b908a4c1658e1e3634fe958f9a58b8503f9150517c29f9c1302`). Before retry, each inspection counted one registered attempt and one 572-byte file. After the successful retry and replay, the interrupted attempt counted under `other_revision_attempts`. The file on disk still had its original digest. The [append epoch drill](iceberg-recovery.md#interrupted-local-append-epoch) also checks the inventory while a writer holds a partially filled file open.

#### Cost of registration on small writes

The Linux 0.88.0 wheels had SHA-256 `9a9a5ed1c83980c4d0693829c69348618663f19db366e6d9bdedec70f84edaed` for the compaction baseline at `3232f5b` (A) and `37049eb7c5d5d550cac25fade33c507735163210bcbaccd3f559b0ba95c83036` for batch registration with the receipt check (B). The six interruption trials used B.

To repeat, follow the [supervised setup](../tools/benchmarks/indexed-left-replay.md#reproduce) on one logical CPU, with one .NET processor and one Arrow I/O thread. Run A–B–B–A followed by B–A–A–B. Use a fresh temporary warehouse, session and process for each invocation. Prepare nine frames with a single long `id` column. Frame *i*, starting at zero, contains 128 consecutive IDs starting at *128i*, then the same 128 again. Use a separate empty table for each mode. Append frame zero outside timing, then time each `frame.write.iceberg` call with a fresh commit UUID and the previous snapshot as the expected head. Replay the last call outside timing. Check sorted IDs at snapshots 1, 5 and 9. Group each process's eight calls by median, then take the median of the two processes per build.

| Order | Mode | A ms | B ms | Change ms | B / A | Largest paired increase |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| ABBA | Append | 234.42 | 240.22 | +5.80 | 1.025 | 3.47% |
| ABBA | Overwrite | 237.99 | 253.28 | +15.29 | 1.064 | 7.67% |
| BAAB | Append | 256.58 | 264.53 | +7.96 | 1.031 | 8.15% |
| BAAB | Overwrite | 253.01 | 272.73 | +19.72 | 1.078 | 9.23% |

All eight processes verified replay, empty activity counts, 20 data receipts including table creation, and the sampled rows. Appends ended with 2,304 rows and 45 manifest visits. Overwrites ended with 256 rows and 17 visits. Sampled peak process-tree RSS ranged from 221 to 242 MiB. ABBA passed the [sibling activity check](../tools/benchmarks/q9-runtime.md#uninstrumented-session-comparisons). Its largest same-build spreads were 1.06% for append and 3.48% for overwrite. BAAB reached 23.87% sibling activity and 18.94% same-build spread. Keep the safety check and treat the added latency as a cost to investigate. The second order is too noisy to isolate the cost of the transaction from other variation.

### Inspect pending evolution and keyed merges

A schema change or partition change can replace the metadata head without creating a snapshot. Compare the **metadata digest** as well as the snapshot ID. The [C# publication path](../src/RePark.Iceberg/Transactions/IcebergLocalCatalog.MetadataPublication.cs) validates the revision before registration. An unchanged revision records its receipt without staging. A changed revision uses a fresh attempt UUID for its metadata filename. Replaying a completed request skips registration.

The [keyed merge writer](../src/RePark.Iceberg/Merge/IcebergLocalCatalog.Merge.cs) registers before creating its private data directory. An unchanged keyed merge can have staged output, so its registration lasts through private cleanup. Use `keyed_merge_staging_attempts` for `frame.write.merge_iceberg(...)` and `merge_staging_attempts` for SQL MERGE. Keyed merges have their own receipt kind. SQL MERGE reservations and recovery actions apply only to SQL MERGE.

For each changed operation the pointer, receipt and retirement of the winning attempt share one SQLite transaction. A failed exclusive file creation leaves conservative evidence because the writer cannot claim ownership of that path. Preserve the record and investigate. A receipt for one attempt cannot prove another attempt's files are safe to remove.

- [Native tests](../tests/RePark.Iceberg.Tests/Transactions/WriteStagingTests.cs) check the filename, base digest, new pointer and receipt at retirement. They also block retirement for all three operations against the same original head, then retry a keyed merge while the three earlier records remain visible.
- The [installed-wheel test](../scripts/iceberg/test_warehouse_retention.py) suppresses retirement, checks rollback and retries each operation with the same commit ID. It checks the new and pinned rows after replay. An interrupted attempt remains in its own category.
- In six additional disposable catalogs a writer exited its own process after detecting a new metadata file. Each started with `[1, 1, 2, 3]`. Three writers renamed `id` to `event_id` and three added a four-bucket transform on `id`. Fresh clients saw the original digest, one pending record and no receipt. In this controlled test the first process was known to have exited. Resubmission committed once and replayed once, preserving the snapshot ID, original rows and digest of the interrupted file. This check covers exit before publication. A missing receipt alone cannot establish a safe retry in a live system.

#### Small-write comparison

Use the [batch timing procedure](#cost-of-registration-on-small-writes) with `6578381` as A and the new Linux 0.88.0 wheel as B. The SHA-256 values were `37049eb7c5d5d550cac25fade33c507735163210bcbaccd3f559b0ba95c83036` and `6cb217bf09fffd17268ae1447bd1c1e435aa468305c560163bcbcb3a635128f0`. The interruption check used B.

In each process, create three separate tables and append long IDs 0–127. Add a four-bucket field `b0` on the second table before timing. Time eight successive operations per table, updating the expected head or schema and spec IDs after each call. Rename `id` through `id1` to `id8` on the first table, rename the partition field through `b1` to `b8` on the second, and merge one new ID from 128 through 135 on the third. Replay the last operation and read the original snapshot and current rows outside timing.

| Order | Operation | A ms | B ms | Change ms | B / A | Largest paired increase |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| ABBA | Schema | 161.49 | 174.55 | +13.06 | 1.081 | 9.19% |
| BAAB | Schema | 161.11 | 173.07 | +11.96 | 1.074 | 10.44% |
| ABBA | Partition | 164.73 | 173.73 | +9.00 | 1.055 | 7.06% |
| BAAB | Partition | 160.74 | 173.73 | +12.99 | 1.081 | 8.70% |
| ABBA | Keyed merge | 248.88 | 256.50 | +7.62 | 1.031 | 3.15% |
| BAAB | Keyed merge | 244.97 | 258.33 | +13.36 | 1.055 | 6.83% |

All 192 timed calls succeeded. Both orders passed the sibling screen with at most 4.18% activity. Across eight processes the sampled peak process-tree RSS ranged from 209 to 242 MiB. All produced the same counts of rows, snapshots, receipts, previous metadata files and manifest visits. The largest same-build spreads were 3.11% for schema, 2.16% for partitions and 2.89% for keyed merges. All three operations slowed in both orders. The additional durable registration transaction is a candidate for separate profiling. Keep the protection while investigating the cost. These small local calls do not predict latency on a different filesystem or at warehouse scale.

### Inspect pending compactions

`catalog.metadata_inventory(name)["activity"]["compaction_staging_attempts"]` counts [local compaction attempts](../src/RePark.Iceberg/Compaction/IcebergLocalCatalog.Compaction.cs) that have entered staging and have no confirmed retirement. A nonzero count may represent a running writer, an interrupted writer or an unsuccessful cleanup. A successful retry of the same operation may coexist with an older pending attempt.

The [staging record](../src/RePark.Iceberg/Transactions/IcebergLocalCatalog.WriteStaging.cs) ties the catalog, namespace, table, UUID, operation, attempt and base metadata digest together. The writer commits it before creating its private output. No-op and already committed requests skip staging. A new compaction costs one additional SQLite transaction and an indexed record per attempt. The inventory returns a count and omits paths and identifiers. Install the matching CLI and Python wheel together.

- **Successful write.** The [publication transaction](../src/RePark.Iceberg/Catalogs/IcebergLocalCatalog.Transactions.cs) advances the pointer, inserts the receipt and retires only the winning attempt. All three changes commit or roll back together.
- **Known failure or concurrent replay.** The caller can retire its record after cleaning its own output. A failed cleanup or database error leaves conservative evidence for investigation.
- **Lost reply or interruption.** Reconcile the original operation against the expected table identity. A receipt proves publication of that operation. It cannot explain every staging attempt. Keep any remaining records and files protected. This inventory does not discover earlier writers that never registered, identify individual abandoned files or authorize deletion.

The [compaction tests](../tests/RePark.Tests/IcebergCompactionTests.cs) run two writers with one operation ID and observe two, one and zero registrations as they finish. They also reject a skipped registration before the rewrite callback, cancel after staging and force retirement to fail inside publication. The last case preserves the old pointer and leaves no receipt. Retrying successfully still leaves the prior record visible.

In three local interruption drills, a C# rewrite callback copied one generated Parquet input into its own staging directory and exited the process before returning. A fresh Python client saw the old pointer, one pending attempt and no matching receipt. The same operation then committed once and replayed once. Both snapshots returned the same eight rows with duplicates, and the interrupted file kept its original digest. Each drill used a fresh temporary catalog. The installed Linux wheel SHA-256 was `9a9a5ed1c83980c4d0693829c69348618663f19db366e6d9bdedec70f84edaed`. The failure occurred before publication. This drill does not simulate storage loss during SQLite commit.

### Account for statistics files

A metadata commit can replace statistics without changing the snapshot. Group these objects by the revision referencing them, independently of reader pins and named snapshot heads.

```python
for group in (metadata["current_statistics"], metadata["previous_only_statistics"]):
    print(group["files"], group["bytes"], group["partition_files"], group["partition_bytes"])
print(metadata["statistics_visits"])
```

The first two fields count table statistics and the other two count partition statistics. The current revision takes priority. Each distinct authorized path counts once across the direct log, even if different URI spellings resolve to it. Each reference counts toward the default 100,000 visits, including duplicates. C# callers can set `IcebergMetadataInspectionLimits.MaxStatisticsVisits`. Distinct paths also consume the existing shared index budget.

The local inspector opens each distinct object to check its length. Missing objects, confinement failures, inconsistent sizes or footer lengths and conflicting file roles fail the request. The inventory neither decodes Puffin blobs or partition rows nor exposes storage paths or key metadata. It cannot detect same-length byte substitution. It does not establish which statistics a live reader still needs.

The [Spark 3.5 JDBC test](../scripts/iceberg/spark_roundtrip.py) generated partition statistics and then generated table statistics twice for the same snapshot. Java and C# agreed on five visits, one current and one superseded statistics file and one shared partition file. The [native tests](../tests/RePark.Iceberg.Tests/Planning/IcebergMetadataInspectionTests.cs) also use unequal lengths to distinguish replacements and check invalid references and budgets.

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

On a separate static six-cycle fixture with 18 snapshots, a Python loop over `inspect`, `snapshots` and `files` per snapshot took a median 2,588 ms (2,571–2,641 ms). The new single call took 200 ms (195–212 ms). Both returned the same head, UUID and current and historical counts and lengths. The loop used the [previous A wheel](../tools/benchmarks/isolated-left-replay.md#reproduce-the-measurements). Run A–B–B–A then B–A–A–B with a fresh Python process per observation, starting the clock after imports and catalog construction. This compares client round trips for this small static fixture. It does not measure scan throughput or establish single-revision consistency for a loop with concurrent writers.

## Repeated compaction and manifest growth

The inventory exposed an accumulating planning cost. The [local compactor](../src/RePark.Iceberg/Compaction/IcebergCompactionCommit.cs) previously forwarded every unaffected parent data manifest, including manifests containing only deletions from earlier replacements. It now uses the live entries it already decodes. A manifest with no live files stays reachable through its original snapshot and drops out of the new list. A partially affected manifest retains its unselected files. The current replacement still records every file it removed. The input limit counts all visited manifests, including those omitted from the new list.

Two independent December 14 runs used the 60-cycle command below with generated data and the same controls. Both verified 30,720 head rows, replayed 60 original receipts, reread all 180 snapshots and matched 180 Parquet files, 181 JSON files and 539 Avro files on disk. The first snapshot was pinned during metadata inspection. Both temporary warehouses were removed after validation.

| Measurement | Before | After |
| --- | ---: | ---: |
| Data manifests in the final list | 180 | 4 |
| Final list bytes | 7,276 | 1,821 |
| References visited across 180 lists | 16,290 | 889 |
| Distinct data manifests across all snapshots | 359 | 359 |
| All Avro bytes | 1,993,083 | 1,516,603 |
| Metadata JSON bytes | 15,890,494 | 15,889,948 |
| Whole drill seconds | 272.53 | 197.94 |
| Peak sampled process-tree RSS, MiB | 346.91 | 329.16 |

Manifest visits fell 94.5%. The four final manifests are specific to replacing three single-file inputs with one output. The number can be larger with retained live files. File names, UUIDs, snapshot IDs and timestamps vary between generated warehouses. Timing is descriptive, with one endurance run per wheel on a shared host. Across both runs available RAM stayed above 87 GiB and free disk above 335 GiB. The supervisor sampled once per second. No old object was physically removed by compaction.

The [Spark JDBC fixture](../scripts/iceberg/spark_roundtrip.py) uses Java Iceberg to validate JSON lengths and digest, three lists, six manifest references and five distinct manifests on the tag workload. A supplied pin takes the middle snapshot out of history. Creating a branch on that snapshot moves its contribution into named heads. For a second table Spark reads three native replacements with 3, 4 and 4 manifests. It checks the original deletion counts of 2, 3 and 3 and duplicate row multiplicity at each version. The fixture opens a fresh Spark session after the native writes. An earlier pooled JDBC reader could not see the newly created SQLite table.

### Cost of reading the current snapshot

A paired local check used two independently generated 12-cycle tables with 36 snapshots, 6,144 identical rows each and a single current Parquet file. The final manifest count was 36 before and 4 after. Use the same two appends and one compaction per cycle as the warehouse drill, with 128 IDs per append. Keep each table unchanged for the measurements. Run A–B–B–A then B–A–A–B with a fresh process per invocation. Pin one CPU, one execution worker and one Parquet reader, 256 MiB tracked memory and 1 GiB spill. Use the loopback launcher and a 50 ms supervisor interval.

Time each inventory once. Then open a session with worker reuse and perform six independent `session.read.iceberg("local.lab.events", reader="native")` calls. Start timing before binding, record the first batch with `iter_batches()`, consume all batches into an Arrow table, then convert the ID column to a Python list. Verify every ID from 0 through 3,071 appears twice. Medians below pool four first reads or twenty warm reads per side. The inventories run before the reads, so cold refers to worker start with a potentially warm filesystem cache.

| Median | Before | After |
| --- | ---: | ---: |
| Data and delete inventory, ms | 327.97 | 225.52 |
| Metadata inventory, ms | 209.88 | 183.66 |
| First read through Arrow, ms | 172.44 | 159.60 |
| Warm first batch, ms | 11.84 | 5.64 |
| Warm through Arrow, ms | 12.05 | 5.79 |
| Warm through Python conversion, ms | 12.25 | 5.92 |
| Profiled worker allocation, MB | 4.76 | 0.66 |
| Sampled process-tree peak RSS, MiB | 161.41 | 157.46 |

Warm Arrow time fell 52.0%. Individual observations ranged from 9.19–18.58 ms before and 4.73–9.66 ms after. All four paired invocation medians improved. Separate worker profiles showed zero GC pause, 1,024 tracked peak bytes and no spill. A separate `toArrow()` run measured 12.37 versus 5.86 ms. These small local fixtures emphasize planning cost. They cannot predict large scans or remote throughput.

## Reproduce

Use the [installed Linux environment and supervised launcher](iceberg-production-qualification.md#reproduce-the-offline-checks) with a wheel containing the API. Use generated data and a fresh output directory.

```bash
run retained scripts/iceberg/qualify_warehouse_retention.py \
    --cycles 60 --rows-per-append 128 --report "$out/retained.json"
```

The command accepts 1–100 cycles and 1–250 distinct IDs per append. The warehouse is always temporary. Keep the report, log and independent supervisor timeline. Only accept a passed run with all requested cycles, three verified snapshots per cycle, complete cleanup and intact resource reserves.

The original December 14, 2026 run used .NET SDK 11.0.100, CPython 3.12, PyArrow 26.0.1 and RePark .NET (formerly QEngine) 0.88.0 on Linux x86-64. Runtime sources match `8f53fb0`. The checked-in launcher also handles supervisor termination. Its workload functions match the measured run.

- Wheel SHA-256 `8a1ceb0cf176441687ef9532b06d35e20ed2043ea4fce67e45a4148c2d32b2ac`
- Report SHA-256 `ad975daa04b12bb4925780046eefefff01e0ced5eb989da9e7e389926d5d909f`

The two follow-up builds used the same platform and SDK. Use the same command with each installed wheel. These runs include the final metadata inventory and physical Avro census.

| Runtime revision | Wheel SHA-256 | Report SHA-256 |
| --- | --- | --- |
| `5cd44f6` | `47f688c9ed8d59fba3d4c6bdd9e2b8b1741b1d451e962d14e84b0cae7cf119be` | `d34c9a57f173c9341206e86c10d618e1f187e827f77d2f2af6a9908bc135737b` |
| `5cc2674` | `2fee8bc7d8c555d383a4aaa5284d94bcb0e6d726e20ef2a9de9d30948d719c92` | `cbd9a2abc7aae13e41d012673f3f38651335671e8e15122c102caaf4d7aa35a1` |

Before proposing expiration, account for unregistered readers, pending writes beyond the observed creation, batch, epoch, evolution, merge and compaction records and objects outside the inspected history. Any eventual cleanup needs an independent retention policy, pointer revalidation and deletion receipts.
