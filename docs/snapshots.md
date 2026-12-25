# Local Parquet table snapshots

A snapshot is an immutable Arrow schema and an ordered list of Parquet files. The first commit is version 1. Successful writes return the committed version. A DataFrame captures its version when `read.snapshot` is called, so later actions and SQL temp views keep seeing the same rows while writers advance the table.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from repark_dotnet import Session, load_snapshot, snapshot_version

with TemporaryDirectory() as work, Session() as session:
    orders = Path(work) / "orders"
    frame = session.createDataFrame({"id": [10, 11], "amount": [12, 7]})
    v1 = frame.write.snapshot(orders, expected_version=0, max_rows_per_fragment=1)
    old = session.read.snapshot(orders)
    addition = session.createDataFrame({"id": [12], "amount": [33]})
    v2 = addition.write.snapshot(orders, "append", expected_version=v1)

    assert old.count() == 2
    assert session.read.snapshot(orders, version=v2).count() == 3
    assert snapshot_version(orders) == 2
    assert len(load_snapshot(orders, v2).fragments) == 3
```

| Operation | Commit semantics |
| --- | --- |
| `create` | Requires an uncommitted table directory. Version zero denotes the absence of a commit. |
| `append` | Requires an existing table and the same Arrow schema, including field order, logical parameters, nullability and metadata. The new fragment list starts with the entire preceding list. |
| `overwrite` | Requires an existing table. Installs a new fragment list, allows a schema change and preserves the table's identity and all earlier snapshots. |
| Empty input | Commits a version with the input schema. An empty append preserves the preceding fragment list. An empty overwrite installs a zero-fragment snapshot. |

`max_rows_per_fragment` bounds rows per new file and defaults to one million. The writer consumes result batches incrementally. `load_snapshot` returns the table ID, version, schema, operation, manifest digest and absolute fragment paths. The Python reader captures a SHA-256 digest of its immutable manifest. The C# binder verifies that digest against the same bytes it parses. Its dataset scan opens one file at a time, checks its schema and pushes eligible projections and row-group filters into each file. A snapshot with zero files still supplies its declared Arrow schema. SQL consumers can register the captured DataFrame as a temp view.

## Publication and recovery

Store a table in a trusted directory on one local POSIX filesystem that supports exclusive file creation, atomic hard links and directory `fsync`. Its containing directory must be durable. Keep writers on filesystems that honor flushes through to persistent storage. Remote object stores, network filesystems and Windows have different publication or durability primitives.

1. A writer reads the current immutable manifest. An explicit `expected_version` must match this base. Omitting it captures the head visible when the write begins.
2. The writer creates uniquely named Parquet files under `_repark/fragments`, closes the codec, flushes the file contents and syncs the fragment directory. It checks the encoded schema before publication.
3. The writer creates and syncs a temporary manifest under `_repark/versions`. It uses an atomic hard link to install that inode in the next numbered version slot, then syncs the versions directory before returning. The link determines visibility. A different write targeting the same slot receives `SnapshotConflict`, which carries the expected and observed versions.
4. Readers use committed version names. Prepared manifests and unattached fragments have no effect on a scan. Recovery locates the current head with logarithmically many probes of the contiguous version numbers. The size of an individual manifest scales with the number of live fragments.

A process that exits before installation can leave unreferenced files. Exiting after installation can leave a visible commit whose acknowledgement was lost. If the final sync itself fails, inspect the version and manifest before deciding whether to retry. The writer reclaims its own files on a definite pre-publication failure. It preserves files that a visible or indeterminate commit might reference. Historical manifests and fragments are retained indefinitely. External changes to their files violate the snapshot contract. For cleanup, inventory every retained manifest and coordinate with active readers and writers.

### Retry a direct write after a lost acknowledgement

For a retryable create, append or overwrite, generate a UUID and persist it with the table path, mode, expected version and immutable input reference before the first attempt. For example, an application restoring its saved append request can call the following.

```python
version = addition.write.snapshot(
    orders, "append", expected_version=1,
    commit_id="130b79cb-7678-42de-8e93-f8344aa22a0f",
)
assert version == 2
```

Every retry uses the same arguments and input. Once the write occupies version 2, a matching retry syncs the manifest directory and returns 2, even if the table has since advanced. A different UUID or mode in that slot raises `SnapshotConflict`. For table creation, pass `expected_version=0`. The UUID is available as `load_snapshot(orders, version).commit_id`.

Replay checks the UUID and mode at the one specified version. It skips input execution and content hashing after finding the committed write. Reusing a UUID with different input at the same slot can therefore acknowledge the earlier payload. Moving a request to a new expected version targets a new slot and can append the rows again. Use a fresh UUID for each logical write. For writes made without a commit ID, reconcile an uncertain outcome against the committed version before submitting another append.

## Incremental append pipelines

`SnapshotPipeline` consumes a source table into a dedicated sink table one committed input version at a time. Its transform is one SQL query over the fixed alias `input`. Projections, filters, scalar arithmetic, comparisons and boolean/null expressions run through the C# SQL frontend. Aggregations, joins, ranking windows, sorting and limits are outside this row-local transform contract.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from repark_dotnet import Session, SnapshotPipeline, load_snapshot

with TemporaryDirectory() as work, Session() as session:
    source, sink = Path(work) / "orders", Path(work) / "large_orders"
    session.createDataFrame({"id": [1, 2], "amount": [7, 12]}).write.snapshot(source)
    session.createDataFrame({"id": [3], "amount": [20]}).write.snapshot(source, "append")
    pipeline = SnapshotPipeline(
        source, sink, "SELECT id, amount * 2 AS doubled FROM input WHERE amount >= 10",
        transform_revision="large-orders-r1",
    )
    progress = pipeline.drain(session, max_versions=2)
    assert progress.checkpoint_version == 2 and progress.commits_written == 2
    assert pipeline.drain(session).commits_written == 0
    assert session.read.snapshot(sink).collect() == [{"id": 2, "doubled": 24}, {"id": 3, "doubled": 40}]
    assert load_snapshot(sink).transaction["inputVersion"] == 2
```

Each invocation captures the source head and processes at most `max_versions` epochs, default 64. Larger backlogs can be drained by repeating the call. The pipeline reads only newly appended fragments and validates the earlier fragment-list prefix and schema. The initial create is the first epoch. Every epoch advances the sink by one version, even if the input append is empty or the filter drops every row.

The checkpoint lives in the sink manifest alongside the data. It records the canonical source path, table ID, input version, SHA-256 of the consumed manifest, exact SQL digest, transform revision and a deterministic commit ID. A crash before sink installation permits replay of the epoch. A crash after installation is recovered by validating the stored checkpoint and syncing its directory. Competing compatible drains use the same version slot. A losing writer verifies the winning transaction before skipping work. The sink publishes each input version at most once and a successful drain reports the observed checkpoint. Concurrent callers may observe a checkpoint beyond their own captured head.

Pin the Python package and C# host together for the lifetime of a transform revision. In release-controlled deployments, use the digest of the pinned engine build plus the transform release as `transform_revision`. Resume with the same revision and SQL. When adopting an engine release with different query semantics, assign a new revision, replay into a fresh sink, compare historical output, then switch consumers. A changed revision or SQL fails checkpoint validation. The default revision is `"1"`.

An input overwrite changes the meaning of the accumulated rows. The drain stops at that version, retaining completed earlier epochs. To switch histories deliberately, create a fresh source from the desired snapshot and replay it into a fresh sink. A manually modified sink, replaced source identity or changed checkpoint manifest digest also requires reconciliation. This mechanism provides bounded micro-batch ingestion on the local snapshot format. Stateful event-time processing, external sink transactions and background scheduling require separate implementations.
