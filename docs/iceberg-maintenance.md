# Iceberg schema evolution and compaction

Use these operations with a writable `Catalog.local` SQLite catalog and a disposable or dedicated Iceberg v2 warehouse. Both operations require the expected table UUID, current main snapshot ID, current schema ID and a durable operation UUID. Capture the base with `Catalog.inspect` and persist it with the operation UUID before calling maintenance. An empty table has a snapshot ID of `None`.

## Evolve a schema

```python
base = catalog.inspect("sandbox.orders")
receipt = catalog.evolve_schema(
    "sandbox.orders",
    [
        {"op": "rename", "column": "label", "to": "description"},
        {"op": "promote", "column": "quantity", "type": "long"},
        {"op": "add", "column": "source", "type": "string"},
        {"op": "move_after", "column": "source", "relative_to": "label"},
    ],
    expected_table_uuid=base["uuid"],
    expected_snapshot_id=base["snapshot_id"],
    expected_schema_id=base["schema_id"],
    commit_id=schema_operation_uuid,
)
```

One metadata commit applies the complete change list. Existing fields retain their IDs through renames, reordering and promotion. Optional additions receive fresh IDs. Dropping and adding a field with the same name leaves existing rows null for the new field. The operation keeps prior snapshots and their schemas and creates no data snapshot.

Changes address fields by their exact paths in the expected schema. Use `move_first`, `move_before` or `move_after` to reorder. The relative operations require `relative_to`, and all move operations can position a newly added field. Use `drop` to remove a field. Supported promotions are int to long, float to double and a decimal precision increase at the same scale. Drops protect identifier fields and partition or sort sources. Promotions protect partition and sort sources. Legacy name aliases cannot move to a different field ID. Additions take Iceberg type strings and are nullable. Schema packets do not set defaults, change requiredness, or modify partition specs or sort orders.

The receipt gives the resulting schema ID and the base snapshot ID. A no-op returns `unchanged` with the existing schema ID.

## Change nested fields

Use one conditional packet when changes must succeed or fail together. In this example `items` is an array of structs with `qty` and `sku` fields. The `lookup` column maps strings to structs that contain a `label` field.

```python
base = catalog.inspect("sandbox.orders")
changes = [
    {"op": "rename", "column": "items.element.qty", "to": "quantity"},
    {"op": "promote", "column": "items.element.qty", "type": "long"},
    {"op": "add", "column": "items.element.note", "type": "string"},
    {"op": "move_after", "column": "items.element.note", "relative_to": "items.element.sku"},
    {"op": "rename", "column": "lookup.value.label", "to": "title"},
]
receipt = catalog.evolve_schema(
    "sandbox.orders", changes,
    expected_table_uuid=base["uuid"],
    expected_snapshot_id=base["snapshot_id"],
    expected_schema_id=base["schema_id"],
    commit_id=schema_operation_uuid,
)
```

Every reference to an existing field uses its **original path** within the packet. The second operation above promotes the same field ID renamed by the first operation. A later packet must use the new name. Renames take a single sibling name. Moves use a full sibling path and cannot reparent fields. Use exact, case-sensitive names without literal dots in path components.

| Target | Example path | Allowed changes |
| --- | --- | --- |
| Struct child | `customer.code` | Add an optional field, relax nullability, rename, reorder, safely promote or drop |
| Struct child inside an array | `items.element.qty` | Same operations as a struct child |
| Struct child inside a map value | `lookup.value.label` | Same operations as a struct child |
| Primitive array element or map value | `scores.element`, `counts.value` | Safe promotion or relax nullability |
| Map key or its descendants | `lookup.key` | No changes |

Repeat the explicit `element` and `value` segments to descend through multiple containers. The catalog preserves nullability unless explicitly relaxed, rejects empty resulting structs and protects referenced descendants when dropping a parent. Where a legacy name mapping exists, historical names remain reserved within their sibling scope.

Persist the original base, packet and operation UUID. On a lost response call `catalog.reconcile("sandbox.orders", schema_operation_uuid)` or retry the identical request. A reused ID with changed intent conflicts. If a competing revision wins, inspect the current schema and review paths before issuing a new operation. Use `catalog.inspect_snapshot(..., snapshot_id=...)` to compare the historical `schema` and `current_schema`, including every nested field ID.

### Spark SQL

With a writable local catalog registered as `lab`, the following statements are an alternative example starting from the original schema. Each call commits independently and sees names published by the previous call.

```python
spark.sql("ALTER TABLE lab.sandbox.orders RENAME COLUMN items.element.qty TO quantity")
spark.sql("ALTER TABLE lab.sandbox.orders ALTER COLUMN items.element.quantity TYPE BIGINT")
spark.sql("ALTER TABLE lab.sandbox.orders ADD COLUMNS (items.element.note STRING, lookup.value.rank INT)")
spark.sql("ALTER TABLE lab.sandbox.orders ALTER COLUMN items.element.note AFTER sku")
spark.sql("ALTER TABLE lab.sandbox.orders ALTER COLUMN lookup.value.rank FIRST")
spark.sql("ALTER TABLE lab.sandbox.orders DROP COLUMN lookup.value.rank")
```

The facade also accepts `ADD COLUMN` for one primitive. Quote individual identifiers with backticks when necessary. `AFTER` accepts a bare sibling or a qualified sibling in the same parent. Use the catalog API for a durable caller-supplied operation ID, multi-operation atomicity or `move_before`. The SQL subset requires a three-part or longer registered table name and a local write grant. It does not implement arbitrary Spark DDL or remote schema commits.

### Cross-engine visibility and upgrades

A schema change can advance the metadata pointer while leaving the snapshot ID unchanged. Check both schema ID and snapshot ID before issuing dependent writes. In the active Spark 4.1.4 / Iceberg 1.12.0 JDBC interop lane (as well as the historical Spark 3.5.8 / Iceberg 1.10.0 check), a reused JVM session can continue to report an earlier pointer after a native commit, even after `REFRESH TABLE`. Use a fresh Spark session and bind the table again for this profile. Verify the expected schema before writing. The test does not establish automatic refresh for long-lived JDBC clients.

Run `scripts/iceberg/offline.sh /path/to/new/python scripts/iceberg/qualify_schema_replay.py --other-python /path/to/old/python` with the installed 0.61 and 0.60 environments. The test uses temporary local catalogs to replay top-level changes in both directions. It also verifies that 0.60 can reconcile the nested change receipt and read the original and evolved data. Submit nested schema changes with 0.61 or later.

## Add a complete nested field

An `add` change can supply a primitive Iceberg type name or an ID-free struct, list or map descriptor. The catalog allocates new IDs for the entire subtree, including list elements and map keys and values. The added field is optional, so old files read as null. To add a list of structs to the orders table in the previous example, use a fresh operation UUID.

```python
base = catalog.inspect("sandbox.orders")
receipt = catalog.evolve_schema(
    "sandbox.orders",
    [{
        "op": "add",
        "column": "events",
        "type": {
            "type": "list",
            "element": {
                "type": "struct",
                "fields": [
                    {"name": "code", "type": "long", "required": True},
                    {"name": "labels", "type": {"type": "map", "key": "string", "value": "long"}},
                ],
            },
        },
    }],
    expected_table_uuid=base["uuid"],
    expected_snapshot_id=base["snapshot_id"],
    expected_schema_id=base["schema_id"],
    commit_id=addition_uuid,
)
```

In this example, a present event must have a code. Children, list elements and map values default to optional. Set `required`, `element-required` or `value-required` in the corresponding descriptor to require them. Keys must be non-null primitives. Empty structs, caller-assigned IDs and unknown options are rejected. C# callers pass the descriptor as JSON in `IcebergSchemaChange.Type`.

In a later operation, `{"op": "make_optional", "column": "events.element.code"}` permits null codes. The catalog protects map keys, identifier fields and their ancestors. It rejects tightening nullable fields to required. Use the catalog API for these operations. The Spark-style SQL subset still adds only primitive fields.

## Evolve the partition spec

Use a fresh operation UUID and the current schema and spec IDs. The change preserves the partition IDs of existing fields and affects future writes. Reads continue to use each manifest’s writer spec.

```python
base = catalog.inspect("sandbox.orders")
receipt = catalog.evolve_partition(
    "sandbox.orders",
    [{"op": "add", "name": "id_bucket", "source_column": "id", "transform": "bucket[16]"}],
    expected_table_uuid=base["uuid"], expected_snapshot_id=base["snapshot_id"],
    expected_schema_id=base["schema_id"], expected_spec_id=base["spec_id"],
    commit_id=partition_operation_uuid,
)
print(receipt.spec_id, receipt.status)
```

## Compact small Parquet files

```python
base = catalog.inspect("sandbox.orders")
receipt = catalog.compact(
    "sandbox.orders",
    expected_table_uuid=base["uuid"],
    expected_snapshot_id=base["snapshot_id"],
    expected_schema_id=base["schema_id"],
    commit_id=compaction_operation_uuid,
    small_file_bytes=4 * 1024**2,
    max_input_bytes=64 * 1024**2,
    max_rows=250_000,
    max_decoded_bytes=64 * 1024**2,
)
```

Compaction qualifies unpartitioned, unsorted v2 tables with a single partition spec, primitive columns, unencrypted Parquet data and no live delete files. It selects every nonempty live file at or below the threshold, checks the input budgets and reads the selected files against the current schema. It rereads the output and compares the decoded Arrow rows before replacing the selected files in one Iceberg `replace` snapshot. Consumers of the append-only incremental API stop at that snapshot. Larger files and prior snapshots stay available. Fewer than two eligible files return an `unchanged` receipt. The receipt reports the numbers of replaced and produced files and their row count.

The byte and row budgets bound the rewrite group. The decoded limit checks uncompressed Parquet row-group sizes and the Arrow data accumulated for the rewrite, while metadata, codec buffers, writer allocations and verification have additional memory overhead. The output is a single Parquet file whose size depends on its data and compression settings. Keep the selected group within the memory available to the process.

After a rewrite, inspect [retained storage](iceberg-retained-files.md) to account for older snapshots. A small current file count can coexist with substantial retained data and metadata.

## Recover interrupted maintenance

SQLite checks the exact metadata revision at publication. After a lost response, reopen the same catalog and call `catalog.reconcile("sandbox.orders", operation_uuid)`. Check the receipt type, table UUID and operation ID. A conflict requires reviewing the new base before issuing another logical operation.

Tests use disposable SQLite catalogs and native Iceberg tables. Local maintenance also includes snapshot expiration (`ExpireSnapshotsAsync`, checking active `repark_iceberg_readers` pins inside the publish transaction) and orphan-file cleanup (`RemoveOrphanFilesAsync`), both starting from read-only dry-run inventories (`apply=False`) before explicit application. Remote REST, AWS Glue, and AWS S3 Tables evolution, compaction, and maintenance procedures are qualified separately in the [AWS qualification runbook](aws-glue-s3tables-qualification.md). Manifest-only rewrites remain outside this profile.
