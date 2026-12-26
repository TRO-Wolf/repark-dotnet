# Iceberg publication and restart recovery

The SQLite catalog supports local v2/v3 table creation, conditional writes, row-level COW/MOR mutations, and maintenance. Remote writers (`IcebergRestWriter` and `IcebergGlueWriter`) support journaled conditional publication across REST, AWS Glue (Native RPC and Iceberg REST), and AWS S3 Tables, covering create/CTAS, append, overwrite, dynamic partition overwrite, and COW/MOR `DELETE`/`UPDATE`/`MERGE`, with pre-recorded upload plans across optimistic CAS/409 rebases. See the [AWS qualification runbook](aws-glue-s3tables-qualification.md) for loopback, scale, and opt-in non-production AWS qualification tiers. Each deployment still needs tests for its catalog, authentication, conditional commits, storage policy and filesystem.

## Authorize a disposable REST target

Create the table through the catalog owner. For writes the REST server must advertise the commit endpoint. Configure the [remote read policy](iceberg-dotnet.md#remote-catalogs) first. Set `REPARK_ICEBERG_REST_JOURNAL` (legacy `QENGINE_ICEBERG_REST_JOURNAL` accepted as fallback) to an existing private, durable directory shared by all writer processes on the host. Set `REPARK_ICEBERG_REST_WRITE_TABLE` (legacy `QENGINE_ICEBERG_REST_WRITE_TABLE` accepted as fallback) to a JSON object identifying one approved table. Use the exact URI with a trailing slash, storage location without a trailing slash, and the actual table UUID.

```json
{
  "uri": "https://catalog.example.org/",
  "warehouse": "analytics",
  "identifier": ["sandbox", "orders"],
  "tableUuid": "a13130ff-c937-4d4b-af47-ee166ab260cd",
  "location": "s3://example-lab/warehouse/sandbox/orders"
}
```

Pass only the nonsecret storage settings to the catalog. The S3 provider needs read access and conditional creation of new objects in the approved location.

```python
from repark_dotnet.iceberg import Catalog, s3_storage

catalog = Catalog.rest(
    "https://catalog.example.org/",
    warehouse="analytics",
    storage=s3_storage(
        endpoint="https://s3.us-east-2.amazonaws.com",
        region="us-east-2",
        allowed_locations=["s3://example-lab/warehouse/sandbox/"],
        scratch_directory="/srv/repark/scratch/reads",
    ),
    write_namespaces=["sandbox"],
)
engine.register_catalog("lab", catalog)
base = catalog.inspect("sandbox.orders")
receipt = changes.write.iceberg(
    "lab.sandbox.orders", mode="append", commit_id=durable_operation_uuid,
    expected_table_uuid=base["uuid"], expected_snapshot_id=base["snapshot_id"],
)
```

For the Spark-style API, register the same catalog on a RePark .NET SparkSession and build the DataFrame in that session. The alternative builder settings under `spark.sql.catalog.lab.` are `type=rest`, `uri`, `warehouse`, `write-namespaces`, `s3.endpoint`, `client.region`, `allowed-locations` and `scratch-directory`. The host must independently grant the [exact table and journal](../src/RePark.Iceberg/Catalogs/Rest/HOST_CONFIGURATION.md).

```python
spark.register_catalog("lab", catalog)
batch = spark.createDataFrame([(4, "winner")], ["id", "item"])
batch.writeTo("lab.sandbox.orders").using("iceberg").option(
    "repark.commit-id", str(durable_operation_uuid)
).append()
```

Use the same UUID and identical input when replaying this operation. WriterV2 resolves the target at submission. Use the explicit API above when the job must condition the commit on a previously recorded snapshot.

Persist the operation UUID and base before submitting, including when the expected snapshot is `None`. The coordinator stages Parquet and Avro files, durably inventories the planned uploads, creates unique S3 objects, records one publication claim in SQLite, then submits a conditional [REST commit](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml). Its requirements check table UUID, main snapshot, schema, partition spec and sort order. Explicit conflicts require a new decision about the winning base. Unreferenced objects can remain after failed attempts. Retain them through reconciliation and apply an independent catalog-aware retention policy.

For conditional append and whole-table overwrite on a supported REST table, Python automatically checks for an existing operation in the durable journal. With a matching intent it hashes the ordered input against the current target schema and checks the original request fingerprint. A mismatch conflicts. To return a receipt, the writer reloads the authorized table and verifies the recorded snapshot is still a current ancestor with the same manifest list, operation ID and fingerprint. Missing proof leaves the outcome unknown. A matching journal entry alone cannot authorize a successful replay.

This path skips native Parquet staging, S3 uploads and REST commit requests. Python still transfers the input and the host validates and hashes it. A new operation stages and hashes together, including when two first submissions race. Embedded callers can opt in with the digest callback on `IcebergRestWriter.WriteAsync`. Use identical validation and digest rules in both callbacks.

### Reconcile a REST operation without a writer

After a dropped response, call `catalog.reconcile("sandbox.orders", durable_operation_uuid)`. The [CLI](../src/RePark.Cli/IcebergRequests.cs) and the static [C# overload](../src/RePark.Iceberg/Catalogs/Rest/IcebergRestWriter.cs) open the existing journal read-only. A catalog that advertises only the table GET endpoint can supply the proof. Keep the same origin, namespace grant, S3 location and host-authorized table UUID.

```csharp
var receipt = await IcebergRestWriter.ReconcileAsync(
    settings, ["sandbox", "orders"], ["sandbox"], operationId, cancellationToken);
```

If `iceberg-publications.db` is missing or SQLite cannot read `publication`, the outcome is unknown. Restore the original evidence before retrying. The read path does not initialize tables or add an upload inventory to a legacy journal. After a successful lookup with no matching claim, C# returns `null`. Python reports `CommitUnknown` in both situations. Neither result establishes that resubmission is safe.

Upload inspection needs both `publication` and `upload_plan`. With only the publication table, reconciliation can still verify a retained snapshot, while `inspect_uploads()` reports `CommitUnknown`. Both calls preserve the original journal. Missing tables, malformed intents and invalid journal flags must be investigated before resubmission. In particular, the [native reader](../src/RePark.Iceberg/Catalogs/Rest/IcebergRestJournal.cs) accepts only SQLite integers 0 and 1 for rejection and abandonment. A fractional value or text in a flag column could otherwise appear to be zero. The [installed checks](../scripts/iceberg/test_rest_journal.py) verify that bad evidence stops recovery before loading the table.

For a matching claim, reconciliation checks the latest catalog response for table identity, retained snapshot, manifest list, operation and input fingerprint. A missing intent, rollback or expired history requires investigation. Never replay an uncertain operation with a new UUID. Keep the same journal across restarts. For both local and REST writes, reconcile before resubmitting after a schema change. The staged input digest includes target field IDs and types. Adding a nullable column can change the digest and cause an otherwise identical retry to conflict. The preview does not migrate 0.48 journals or coordinate independent journal volumes. Resolve any pending operations before upgrading.

### Interrupted REST uploads

Starting with 0.85, the local REST database keeps an `upload_plan` entry before the first PUT. It binds one attempt to the operation, grant digest, table UUID, fingerprint and each intended object's location, length and SHA-256. Keep the database private and persistent. An upload plan records intended keys. It cannot prove that any specific version was uploaded.

The conditional commit requires a separate `publication` claim linked to the attempt. A caught failure before claim can leave an abandoned inventory. A process interruption can leave an unclaimed inventory whose writer may still be active. The original successful path removes only its own plan after verifying the catalog outcome. After a definite catalog conflict, the writer records the rejection and then makes a best-effort attempt to delete that attempt's own unpublished data, manifest and manifest-list objects. Lost acknowledgements and other uncertain outcomes keep every object, and their claimed inventories stay available for investigation. Reconciliation still requires retained catalog proof. An unresolved claim must never be submitted again merely because an object is missing.

Keep all ambiguous objects and attempts. Investigate actual object versions and references from every retained snapshot, branch, tag and in-flight writer before making a cleanup decision. Apart from a rejected attempt's own uploads, nothing deletes objects automatically. The [independent Java drill](iceberg-production-qualification.md) rejects a manifest upload, verifies the stranded data version's digest against the plan, retries the same operation, then checks all historical results.

#### Verify REST journal transitions

Before the first PUT, the [native journal](../src/RePark.Iceberg/Catalogs/Rest/IcebergRestJournal.UploadPlans.cs) checks the serialized plan, attempt ID, operation ID and active flag in the insertion transaction. Before the catalog POST, it checks the [publication claim](../src/RePark.Iceberg/Catalogs/Rest/IcebergRestJournal.cs) with its exact checksummed intent and unset rejection flag. Each mutation must affect one row and account for the only change SQLite counted on that fresh connection. This also covers abandonment, rejection and removal of a completed plan. No journal transaction spans network I/O.

The writer retains the SHA-256 digest of the exact plan it recorded before uploading. It compares the journal with that digest in the transaction that claims, abandons or retires the attempt. New publication claims also carry the digest so that `inspect_uploads()` can verify the retained inventory after a restart. Earlier claims without this field keep their original identity and manifest checks. No journal migration is needed.

This protects against a replacement inventory with its own valid checksum and the same operation, attempt and manifest list. The [fault tests](../tests/RePark.Iceberg.Tests/Catalogs/Rest/IcebergRestUploadPlanTests.cs) replace a Parquet digest and recompute the checksum. A substitution during upload prevents the commit POST and leaves the unclaimed evidence untouched. A substitution during the POST prevents retirement of the claimed plan. Inspection then fails until the original evidence is restored. Reconciliation of the receipt still uses the retained snapshot proof. Protect access to the journal itself. These checksums do not authenticate a journal rewritten together with its claims.

If the check fails, the transaction rolls back and the caller gets `CommitUnknown`. Reconcile the same operation using the original journal. A failed plan check stops uploads. A failed claim can leave uploaded objects and an abandoned inventory. Failed inventory removal after a successful POST can leave both the claim and the objects visible. A replay still requires fresh retained snapshot proof.

Do not install triggers that write audit records into this journal. Extra counted changes fail verification even when the intended row looks right. The checks cover SQLite changes in one transaction. They cannot detect later edits or replace a lost journal. An open handle fails if the file disappears. A new writable journal can initialize an empty database, so restore missing evidence before opening another writer.

The [native fault tests](../tests/RePark.Iceberg.Tests/Catalogs/Rest/IcebergRestUploadPlanTests.cs) inject skipped, rewritten and deleted rows at these boundaries. The [installed test](../scripts/iceberg/test_rest_journal.py) uses a disposable REST server and versioned Moto bucket to count uploads and POSTs across three different failures of the same operation.

On the installed Linux 0.88.0 wheel with these checks, the test first committed a seed row. Each temporary trigger tried to erase all publication claims, including the seed. The counts below exclude the seed and describe each step separately.

| Fault or action | New object uploads | New commit POSTs | State after reopening |
| --- | ---: | ---: | --- |
| Insert upload plan | 0 | 0 | No claim or plan |
| Insert publication claim | 3 | 0 | One abandoned plan |
| Remove inventory after commit | 3 | 1 | Verified claim, its plan and the abandoned plan |
| Retry the same input and operation | 0 | 0 | Same verified snapshot |

On the Linux 0.88.0 wheel with SHA-256 `fd20ba10efb422902f0b1ea0750fcfa6533b1e7f49b631bc8764f37822017c3d`, the installed test also replaced the retained claim's Parquet digest and recomputed the plan checksum. Inspection returned `CommitUnknown`. Restoring the exact plan recovered the original inventory, including the separate abandoned attempt. The same test on the [earlier wheel](iceberg-production-qualification.md#rest-recovery-on-december-15-2026) had returned an inventory for the substituted plan.

All six object versions matched the retained inventories. The original seed receipt reconciled after each fault. The separate [REST round trip](../scripts/iceberg/rest_roundtrip.py) reconciled a lost response and exercised 14 retries without additional staging, uploads or commit requests. This evidence covers local protocol behavior. Provider failures and the latency cost of the added SQLite checks remain unmeasured.

#### Inspect an operation after a restart

Open the original journal on a recovery host with the same REST table grant. The inspector opens the existing database read-only. Keep the original endpoint, warehouse, table UUID, storage prefix and namespace grants. Grant version listing restricted to the table prefix and reads of specific object versions. The engine signs one bounded version-list request per planned key and uses version-pinned, ETag-conditional range reads for content verification.

```python
report = catalog.inspect_uploads(
    "sandbox.orders", durable_operation_uuid, expected_table_uuid=base["uuid"]
)
print(report.publication, report.verified_snapshot_id)
for attempt in report.attempts:
    for item in attempt.objects:
        print(attempt.attempt_id, attempt.state, item.location, item.expected_sha256)
        for version in item.versions:
            print(version.version_id, version.is_latest, version.state, version.length)
```

The C# entry point is `IcebergRestWriter.InspectUploadsAsync(settings, identifier, grantedNamespaces, operationId, tableUuid, token)`. Both APIs return observations at several points in time. Quiesce writers before investigating an incident.

| Observation | Interpretation |
| --- | --- |
| `verified` | The catalog supplied matching retained ancestry, operation, manifest list and fingerprint. Reconcile for the authoritative receipt. Successful paths may already have removed their own inventory. |
| `unresolved` | A claim exists and retained proof is unavailable. This includes a process killed before the catalog applied the request and an expired original snapshot. Preserve the journal and stop. |
| `absent` or `rejected` | No claim was observed, or the conditional request was explicitly rejected. A missing claim cannot exclude a live uploader. |
| `unclaimed`, `abandoned`, `claimed` | The upload attempt might still be active, caught an error before claiming, or owns the publication claim. Each operation can retain multiple attempts. |
| Empty versions | No exact key was visible in the completed listing. A partial listing or denied request fails inspection. |
| `matched` | A pinned version matched size and SHA-256. Check `is_latest`. A newer version may differ. A match proves neither commit nor safe deletion. |
| `size-mismatch`, `digest-mismatch`, `delete-marker`, `unversioned`, `over-budget` | Retain these observations for investigation. The last three provide no verified content digest. |

One inspection admits at most 16,384 objects, 64 versions per exact key and 32,768 versions overall. Truncated prefix listings fail closed. Hashing uses at most 1 MiB per range and caps the total bytes scheduled for hashing at the configured S3 scratch budget. The inspector never deletes, rewrites, claims or resubmits. It does not enumerate every reference to these files. Preserve all objects until a separate catalog-wide reachability and retention review.

## Drain a contiguous append range

```python
from repark_dotnet.iceberg.pipeline import drain_appends

receipt = drain_appends(
    engine, "market.bronze.events", "lab.sandbox.orders",
    checkpoint="/mnt/repark/checkpoints/events-to-orders",
    stream_id=stable_stream_uuid,
    source_uuid=source_table_uuid, target_uuid=target_table_uuid,
    after_snapshot_id=previous_source_pin, through_snapshot_id=next_source_pin,
    expected_snapshot_id=previous_target_pin,
    transform_revision="orders-v1", calendar_id=calendar_sha256,
    transform=lambda batch: batch.select("id", "amount"),
)
```

Use a dedicated checkpoint directory and stream UUID for one source branch and one target. The first source snapshot is exclusive. Each next interval starts at the prior inclusive end and uses the prior target receipt. Do not infer ordering from numeric snapshot IDs. A rewrite, deletion, broken ancestry or expired bound requires investigation and potentially a separately published full refresh.

The transform must be deterministic and reference only its input. Change the revision when changing semantics. The sink snapshot stores source bounds, UUID, ref, plan digest, revision and optional calendar identity. A filter that emits no rows records verified progress without publishing a snapshot. A per-stream lock serializes drainers. A retry of the same epoch reconciles the original operation before re-evaluating input. The cursor advances atomically after verification. Preserve both the checkpoint and journal. Recovery assumes retained catalog history and exclusive ownership of the target base. This API covers a single sink. Calendar and bar publication across two tables still needs a joint completion marker.

### Resume a rejected append

Use a writable local target, one trusted checkpoint directory per stream and the original stream, table identities, bounds, base, transform revision and calendar. Each submission has its own attempt UUID. The logical operation ID remains stable. If staging exceeded its byte limit, correct the limit and call `drain_appends` again with the same logical inputs.

| Evidence | Behavior |
| --- | --- |
| Matching verified commit | Recover the original result without running the transform again. Check the target UUID, context, receipt type, snapshot and counts before advancing progress. |
| Missing receipt and native staging rejection for exactly this attempt | Recheck the unchanged target base, source bounds and transform digest. Persist a fresh attempt before resubmitting. Publication retires the rejection evidence together with the receipt. |
| Ambiguous submission, prior fence, damaged acknowledgement, changed plan or inconsistent cursor | Stop without advancing progress. Preserve both the catalog and the checkpoint, investigate the original operation and reconcile after recovering authoritative state. |

The [native rejection ledger](../src/RePark.Iceberg/Transactions/IcebergLocalCatalog.EpochRecovery.cs) must contain the exact catalog, operation, attempt, namespace, table name, UUID and context digest after recording a refusal. Recording the same proof twice is safe. Changing its identity, losing another proof or inserting extra rows rolls back the transaction. A fresh submission must retire every matching refusal in the transaction that records its receipt, even when the append adds no rows.

If the catalog rejects either check, keep the newest intent and reconcile its operation. A previous attempt’s proof cannot authorize re-evaluation after restart. The [checkpoint tests](../scripts/iceberg/test_drain.py) exercise both a second rejection that would erase the first and a publication that would retain an old refusal. In both cases the target and cursor must stay unchanged.

The [epoch staging count](iceberg-retained-files.md#inspect-pending-append-epochs) tracks physical writes. Neither a pending registration nor a zero count establishes whether to replay. A staging rejection is recorded only on a definite validation or conversion failure in the native staging callback. Cancellation, host loss and a missing receipt alone cannot establish that proof. Older checkpoints with a verified receipt still replay. Older unresolved intents remain uncertain. Never delete a journal, change a stream ID or edit a cursor to bypass uncertainty.

## Reproduce the fault drills

Run these commands with a fresh environment containing the installed wheel and the Iceberg test lock. The REST drill uses local sockets, dummy credentials and disposable storage. The recovery drill terminates only its own consumer subprocesses.

```bash
uv pip install -r scripts/spark/ice-py312.lock 'moto[server]==5.2.6'
python scripts/iceberg/rest_roundtrip.py
python scripts/iceberg/recovery_soak.py --epochs 32
```

### Verify local publication before commit

The [local catalog](../src/RePark.Iceberg/Catalogs/IcebergLocalCatalog.Transactions.cs) checks the final metadata pointer and receipt in the same SQLite transaction that publishes the change. A changed head must point back to its base. A no-op must preserve both pointers. The receipt must still identify the exact catalog, table, operation, fingerprint, metadata location, snapshot and operation family. The check includes the context digest, file counts and row counts. It runs after retirement of any [write attempt](../src/RePark.Iceberg/Transactions/IcebergLocalCatalog.WriteStaging.cs) in that transaction.

- Before output, registration must leave the exact new attempt in the catalog. For an existing table the base metadata digest must also match at retirement. A missing, changed or reinserted attempt prevents a changed publication.
- A local SQL MERGE keeps its lease through publication. The final check requires the writer’s own staging registration for that exact table UUID, operation and attempt. This covers changes and no-ops. A reservation or a different attempt for the operation cannot replace it. A verified receipt replay still needs no new staging.
- A failed final check raises a conflict and rolls back publication. A lost response from `COMMIT` can still leave an unknown outcome. Preserve uncertain files and reconcile the same operation before deciding whether to retry.
- After cleaning private output on a known failure, replay or no-op, a separate transaction may retire that attempt. If SQLite reports additional changes on this fresh connection, the catalog rolls back the retirement. Even an audit trigger that writes another row can leave the marker visible. Inspect the files and operation history separately. A remaining marker never grants permission to remove output.

The original four [installed fault cases](../scripts/iceberg/test_publication_proof.py) inject changes after an append deletes its staging row. One removes the receipt, two alter its row count or operation family and one restores the old pointer. These are synthetic faults in disposable catalogs. They test the state at the transaction boundary. Later changes by other clients remain outside this guarantee.

All four cases reproduced incorrect success replies with [build A](#local-publication-cost). With build B, each write failed before commit, the old rows stayed visible, an exact retry published once and the next delivery replayed. The pointer fault also fired on independent cleanup. One marker remained after the successful retry. The [attempt identity cases](../tests/RePark.Iceberg.Tests/Transactions/WriteStagingTests.AttemptIdentity.cs) cover a changed base digest before publication, refused output and reinserted markers. The [publication cases](../tests/RePark.Iceberg.Tests/Transactions/WriteStagingTests.Publication.cs) cover empty creation, receipt fields, table type, unchanged history and cleanup. The [deferred constraint cases](../tests/RePark.Iceberg.Tests/Transactions/WriteStagingTests.CommitFailure.cs) continue to preserve output after an ambiguous commit.

#### Check the stored receipt before replay

SQLite can store text, blobs and fractional values in integer columns. A numeric getter can turn a snapshot ID followed by trailing text into the original ID or truncate a fractional row count. The [local receipt reader](../src/RePark.Iceberg/Catalogs/IcebergLocalCatalog.Transactions.cs) checks the stored value before reporting success. Snapshot IDs may be absent. Numbers must be nonnegative integers, file counts must fit a signed 32-bit integer and the unchanged flag must be 0 or 1.

If the evidence fails these checks, reconciliation and an identical retry return `CommitUnknown` in Python. Preserve the operation UUID, catalog and files. Stop automatic retries and investigate the original receipt against independent evidence. These checks cannot detect a replacement with another plausible integer. A different table or fingerprint still conflicts when the catalog checks that identity.

The [installed fault tests](../scripts/iceberg/test_publication_proof.py) also forbid new creation staging while replaying the original operation. The [reader inventory tests](../tests/RePark.Iceberg.Tests/Catalogs/ReaderRegistrationTests.cs) check that a noninteger active snapshot or a binary digest stops inspection before it can classify the corresponding historical manifest list. An incomplete inventory cannot authorize cleanup.

#### Protect earlier receipts and reader pins

Publication also checks SQLite’s total row changes on a fresh, unpooled connection. It expects one receipt, a head change only for a new revision, exact write staging retirement when applicable and the counted epoch refusals. The final pointer and receipt query reads this counter without an extra round trip. A trigger that writes an audit row can therefore cause a conflict even if the new pointer and receipt are correct. This check covers changes SQLite counts in this transaction. It cannot detect arbitrary catalog corruption or later writes.

The fifth installed publication case attempts to erase earlier receipts during retirement. The failed append must preserve both earlier receipts, the head and historical rows. The same fault also prevents independent cleanup from retiring its marker. Removing the fault allows a single commit and exact replay, with the old marker still visible. The [native publication tests](../tests/RePark.Iceberg.Tests/Transactions/WriteStagingTests.Publication.cs) also exercise a trigger that deletes a registered reader during a changed append and a no-op. Both must keep the registration through rollback, retry and replay.

#### Verify namespace creation

When creating a local namespace, the catalog checks the write grant first. If the namespace is new, it requires exactly one inserted row, the `exists=true` marker for that catalog and namespace, and exactly one change counted by SQLite on the fresh connection. A skipped insert, a rewritten marker or another counted write causes a conflict and rolls back the transaction. This includes trigger writes to audit tables. The `if_not_exists=True` option accepts an existing namespace and still checks any new insertion.

Only explicit catalog initialization in `OpenWritable` can create `catalog.db`. [Native tests](../tests/RePark.Iceberg.Tests/Catalogs/NamespacePublicationTests.cs) check that namespace and table publication through a recovery handle fail without leaving an empty database when the original is missing. A normal Python `create_namespace` request uses the initializing path. Recover the original catalog before resuming writes if the database disappears.

The [installed catalog tests](../scripts/iceberg/test_catalog.py) use disposable SQLite triggers to suppress the insertion or erase an earlier table receipt. After a conflict, remove the injected fault in the fixture, reopen the catalog and reconcile the earlier operation. Check that the original table UUID replays, retry creation and create a table under the new namespace.

#### Rejected epochs across two builds

We used two installed Linux 0.88.0 wheels with distinct verified native hosts. The SHA-256 digests were `7e8792647fc9d98b0d1366cf260c75021ea9b8d1da799affc8b3b7aa64822dd2` for `8f3dca9` and `4ee322aa2bc382edc86d283c4b281f496b84c3d7744d01b909b372f35c2660ee` for `92eafba`. The earlier build acknowledged the simulated deletion of older receipts and failed both new [checkpoint fault cases](../scripts/iceberg/test_drain.py). All three cases passed on the later build.

For the normal retry path, start with a fresh disposable local warehouse. Append 12,501 rows to the source after the lower bound. Seed the sink with two identical rows and pin that snapshot. Alternate builds in four new processes with one checkpoint. Refuse staging twice with `max_stage_bytes=1`, then publish the same interval under the default limit and replay with a transform that fails if called. Repeat with the other build first.

Both orders preserved the two original rows through both refusals. The third distinct attempt retired both proofs and published one receipt. Replay kept the same receipt, cursor and 12,503 rows. The original two rows stayed readable at the pinned snapshot until release. This covers a local two-build retry. It does not qualify other writers for recovery or cleanup.

#### Replay between two builds of the same version

The [append drill](../scripts/iceberg/qualify_write_replay.py) requires different package versions by default. Use `--compare-hosts` for two development builds of one version. Before starting, each interpreter hashes its bundled CLI and checks that digest against the installed wheel manifest. The drill rejects an overridden CLI or equal host hashes and reports both SHA-256 values with every result. Preserve the original wheels and verify the installed binaries against them separately. This mode measures compatibility between native builds. It cannot qualify a version upgrade.

Use two installed environments with the [offline launcher](iceberg-production-qualification.md#reproduce-the-offline-checks). Point `NEW_PYTHON` and `OLD_PYTHON` at their respective interpreters, preserving the virtual environment symlinks.

```bash
python scripts/ci/watch_resources.py --disk-path . --disk-path "${TMPDIR:-/tmp}" --min-free-ram-bytes 17179869184 \
  --min-free-disk-bytes 21474836480 --report replay-resources.json -- \
  scripts/iceberg/offline.sh "$NEW_PYTHON" scripts/iceberg/qualify_write_replay.py \
  --other-python "$OLD_PYTHON" --compare-hosts
```

The two builds below passed in both directions on unpartitioned tables and tables partitioned by zone. Each run created three rows, appended 25,000, replayed the append and rejected a changed payload under the same UUID. All 25,003 rows, file inventory, history and receipt matched. The new build also passed the [creation interruption](#interrupted-local-table-creation) and [epoch interruption](#interrupted-local-append-epoch) drills, each with one private file remaining.

#### Local publication cost

We used installed Linux 0.88.0 wheels, SDK 11.0.100, CPython 3.12 and PyArrow 26.0.1. A used the [reader verification build](iceberg-retained-files.md#verifying-reader-registration-and-release) at `c6d7d2f`. B used `74a0909` with wheel SHA-256 `a0b851776567347abc4b5dac34d5eab2082148011982bdd80145602e88e75791`.

Use the [offline resource supervisor](iceberg-production-qualification.md#reproduce-the-offline-checks) with one logical CPU and a fresh catalog per process. Create six tables in order. For each table, write two copies of the integers 0–127, append the same rows and submit a zero-row append with the same schema. Give each operation a new UUID and supply the previous snapshot for both appends. Time each Python write call separately. Check these results outside the timer.

- Replay each operation on the sixth table. Read the first and latest snapshots of the first and sixth tables. Verify sorted values and duplicates.
- Require 18 distinct receipts, 3,072 recorded rows, 12 snapshots, six unchanged receipts and zero pending creation and data attempts. Require six non-null previous pointers and run SQLite `quick_check`.

Controls used A on both sides. Each reported time is the median of two process medians, with six observations per operation in each process. The 288 calls include transport and local persistence. Allocation and GC costs were not measured separately.

| Builds | Order | Operation | A / B ms | Change ms | Ratio | Paired changes | Peak sibling activity |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| Control | ABBA | create | 306.58 / 313.39 | +6.80 | 1.022 | +6.0%, -1.2% | 14.55% |
| Control | ABBA | append | 309.22 / 306.98 | -2.24 | 0.993 | +0.3%, -1.7% | 14.55% |
| Control | ABBA | empty append | 248.19 / 256.36 | +8.17 | 1.033 | +4.0%, +2.6% | 14.55% |
| Revised | ABBA | create | 290.96 / 277.67 | -13.30 | 0.954 | -8.9%, +0.2% | 3.38% |
| Revised | ABBA | append | 302.25 / 277.24 | -25.01 | 0.917 | -12.8%, -3.0% | 3.38% |
| Revised | ABBA | empty append | 239.49 / 239.72 | +0.23 | 1.001 | -0.9%, +1.1% | 3.38% |
| Revised | BAAB | create | 309.48 / 306.78 | -2.70 | 0.991 | -12.3%, +12.8% | 3.45% |
| Revised | BAAB | append | 301.74 / 305.56 | +3.83 | 1.013 | -7.7%, +11.2% | 3.45% |
| Revised | BAAB | empty append | 251.57 / 251.24 | -0.32 | 0.999 | -4.2%, +4.0% | 3.45% |
| Control | BAAB | create | 292.71 / 280.33 | -12.38 | 0.958 | -2.5%, -5.9% | 9.76% |
| Control | BAAB | append | 288.83 / 283.29 | -5.54 | 0.981 | +2.3%, -6.0% | 9.76% |
| Control | BAAB | empty append | 237.97 / 239.49 | +1.52 | 1.006 | +3.7%, -2.4% | 9.76% |

All 16 processes passed. Peak sampled process-tree RSS ranged from 221.53 to 238.09 MiB. The largest paired slowdown was 12.8% for creation. Append changed direction between orders, and empty appends moved by less than 0.4 ms in each revised comparison. The first control exceeded the [sibling activity limit](../tools/benchmarks/q9-runtime.md#uninstrumented-session-comparisons). The second control's 4.2% change in creation time exceeded the revised comparison's 0.9% change. Keep the checks for correctness. The runs establish no consistent latency improvement.

### Interrupted local table creation

Use the [competing creator drill](../scripts/iceberg/qualify_creation_recovery.py) with Linux procfs and an installed wheel. It creates a new temporary catalog and operates only on generated rows.

```bash
python scripts/ci/watch_resources.py --disk-path . --disk-path "${TMPDIR:-/tmp}" --min-free-ram-bytes 17179869184 \
  --min-free-disk-bytes 21474836480 --report creation-resources.json -- \
  scripts/iceberg/offline.sh python scripts/iceberg/qualify_creation_recovery.py
```

The first writer starts a 400,000-row create. The drill stops its own native child while the Parquet file is open and checks the [name-scoped inventory](iceberg-retained-files.md#inspect-pending-table-creation). With the first writer still stopped, an independent client creates the same name with three other rows. After killing the stopped child the drill reopens the catalog and reconciles both operation IDs. It replays only the winner.

Three runs on the [creation inventory wheel](iceberg-retained-files.md#creating-small-tables) observed 230,514, 311,296 and 263,336 bytes in the first writer's open file. Each run found one pending creator before and after publication, one unchanged private file and exactly one snapshot containing `[-2, -2, -1]`. The first operation remained unresolved. The winning UUID's metadata inventory showed no activity. Check both inventories when investigating a name collision. The presence of the winning table cannot establish the outcome of another operation.

The current drill also compares [each creator’s private data](iceberg-retained-files.md#inspect-a-creators-private-data) against the first writer’s frozen files. It checks the losing attempt before publication, after the competing commit, after process loss and after replay. The published creator must have zero registered attempts each time it is inspected. The script verifies the winning rows and hashes the private files independently of the inventory.

On the Linux 0.88.0 wheel with [native inspection](../src/RePark.Iceberg/Transactions/IcebergLocalCatalog.CreationInventory.cs) from `4549d1a` and SHA-256 `eb676b0cb8ad0ad39e32aab9663da1fd226a21a3e5586b006fa2cc78953a5c4b`, the interruption probe first detected 33,578 bytes. The first creator retained one private file. Only the three competing rows appeared in the single published snapshot. Four separate [append replay cases](#replay-between-two-builds-of-the-same-version) against the `92eafba` build matched all 25,003 rows in both directions, with and without partitioning.

### Interrupted local append epoch

The [epoch drill](../scripts/iceberg/qualify_epoch_recovery.py) needs Linux procfs, the installed wheel and a disposable local warehouse. Run it under the [resource supervisor](../scripts/ci/watch_resources.py).

```bash
python scripts/ci/watch_resources.py --disk-path . --disk-path "${TMPDIR:-/tmp}" --min-free-ram-bytes 17179869184 \
  --min-free-disk-bytes 21474836480 --report epoch-resources.json -- \
  scripts/iceberg/offline.sh python scripts/iceberg/qualify_epoch_recovery.py
```

The drill registers a reader on the sink, starts a 400,000-row append and stops its own native child while a sink Parquet file is open. It inspects the live catalog before killing the child, then checks the same checkpoint and catalog from a new session. The [staging inventory](iceberg-retained-files.md#locate-registered-output-for-one-operation) must agree with the private file count and byte lengths while the child is stopped, after interruption, after reopening the checkpoint and after reader release. A missing receipt leaves progress unresolved. The transform must never run again during this check.

Three runs on the [epoch registration wheel](iceberg-retained-files.md#append-epoch-timing) observed 99,220, 230,514 and 361,810 bytes in the open file. Each retained one pending epoch, one private file with unchanged digest and the two original rows at both the pin and the head. Releasing the reader preserved the pending count. This covers interruption during local staging. Separate drills are still needed for storage failures during commit.

The 32-epoch [post-commit drill](../scripts/iceberg/recovery_soak.py) on the same wheel lost eight acknowledgements and interrupted the client 16 times before recording progress and eight times after. Recovery and replay yielded 48 rows, 24 sink snapshots and eight unchanged epochs. A final check of the disposable catalog found 32 distinct operation IDs, 32 distinct context digests and no outstanding source or sink activity. This short run does not qualify the build for [extended operation](iceberg-production-qualification.md#local-endurance-on-december-14-2026).

Three further runs on the [write staging inventory wheel](iceberg-retained-files.md#locate-registered-output-for-one-operation) first detected 132,044, 164,871 and 328,983 bytes in the open Parquet file. The writer can add bytes between detection and suspension. After suspension the inventory matched the actual length on disk in every check. One private file and one registration remained in each run. The checkpoint stayed unresolved, both original sink rows remained visible and releasing the reader preserved the staged output.

### Interrupted local SQL MERGE

The [local MERGE drill](../scripts/iceberg/qualify_merge_recovery.py) creates temporary catalogs and synthetic rows. On Linux with procfs, it kills only its own .NET child after observing an open spill database or staged Parquet file. While the Parquet writer is stopped, a second process fences its operation and tries recovery while the first process still holds its lease. A third case discards a successful native response. The installed Python receipt decoder then attempts its usual fence.

```bash
scripts/iceberg/offline.sh python scripts/iceberg/qualify_merge_recovery.py
```

| Interruption | What to check |
| --- | --- |
| During source spill | The pointer and file inventory still match their pins. The spill directory is empty. The interrupted ID has no verified receipt and its fence blocks publication. |
| During Parquet staging | 0.80 writes into a private attempt directory until all data files are complete. The live lease protects the stopped writer. After the kill, preview reports its private files and applying recovery reclaims them. Check the original snapshot and retry the cleanup to verify its counts. |
| Response lost after publication | Reconciliation returns the original receipt. Verify it against the expected table and operation. Replaying the original request must preserve the head. |

The drill owns the entire fixture, including every file it removes at teardown. After a real interruption, preserve the operation ID and consult the catalog journal and snapshot history. A missing receipt by itself does not establish that a new write or physical file deletion is safe.

### Preview and reclaim a private attempt

For a local SQL MERGE submitted by your job, use the table identifier and original operation UUID. The Spark-style SQL entry point accepts a caller-supplied UUID for a local MERGE. Persist it before dispatch if the driver can terminate. When omitted, SQL generates the UUID and includes it in a `CommitUnknown` error after a lost native response. The existing catalog requires a namespace write grant even for preview. Reconcile the operation separately to determine its commit outcome.

```python
preview = catalog.recover_merge_staging("sales.orders", operation_id)
if preview.eligible_attempts:
    result = catalog.recover_merge_staging("sales.orders", operation_id, apply=True)
    print(result.deleted_files, result.deleted_bytes)
```

The embedded C# entry point is `IcebergLocalCatalog.RecoverMergeStaging(identifier, operationId, apply: false)`. Applying recovery rechecks the current table identity, lost-response fence, absent receipt, SQLite registration, filesystem ownership and exclusive writer lease. Active and skipped attempt counts show why a call may leave private files in place. An operator can repeat the call after a writer exits.

The writer promotes completed data by renaming its private payload directory into the warehouse on the same filesystem before manifest creation. A crash between promotion and catalog publication can leave unreferenced warehouse data. Files from that interval, older writers and historical snapshots are outside this API’s scope. Keep those files for separate catalog-aware maintenance. A second interruption while removing the final ownership files can leave a small registry entry or an empty private directory whose proof is incomplete. Recovery skips those remnants.

#### Verify the staging registration and its removal

Before calling the MERGE writer, the local catalog verifies a single registration with the exact catalog, namespace, name, table UUID, operation UUID and independent attempt UUID. If this proof fails, the transaction rolls back and the writer does not run. Preserve the operation ID and reconcile the outcome. Failure of one attempt says nothing about competing writers for that operation.

The writer keeps its lease until cleanup ends. Cleanup now checks that the catalog removed just the intended row before unlinking private files. An ignored delete or an extra change such as erasing a receipt rolls back the database work and leaves the private proof in place. A committed operation remains recoverable. Custom triggers that write audit rows into the catalog also count as extra changes. Keep the managed recovery tables free of these triggers.

An applied recovery uses a separate SQLite savepoint per eligible attempt. If it cannot verify the removal, it skips the attempt and retains its payload. Other attempts can still finish. The eligible count reflects the initial ownership and lease checks. Check the deleted and skipped counts to determine what finished. SQLite cannot roll back a file unlink, so an I/O interruption can still leave the remnants described above.

[Staging fault tests](../tests/RePark.Iceberg.Tests/Merge/MergeStagingRecoveryTests.Proof.cs) cover four registration faults, two cleanup attempts against published receipts and three recovery faults. Each recovery test injects a fault in the middle of three attempts. The first and third finish, the second keeps its original bytes and a fresh client finishes it after the fault is removed.

Six additional cases held a second registration for the same operation while removing the writer’s registration during staging or deleting or redirecting it during receipt insertion. The prior build accepted all six publications. With the [final check](#verify-local-publication-before-commit), the original pointer and receipt survive, the attempted change has no receipt and the other attempt remains eligible for recovery after fencing. The [Python test](../tests/iceberg/test_native_iceberg_sql_merge.py) also checks that a reservation survives a rejected MERGE and that the pinned rows and Parquet file set stay unchanged.

The installed Linux 0.88.0 wheel at `f313d56` (SHA-256 `cd708e6a11ff0b2c00f5e19af429984ef3a52635b7222f0c0031b6c3219ea998`) passed the reservation test, the three interruption cases and all four promotion cases below. The earlier wheel accepted the redirected registration during the same Python test.

The installed Linux 0.88.0 build at `72df90d` (SHA-256 `c706eb915e53eeec9a72d762661cee7f170d93e9a8af8658a8e39c990461313d`) passed the [local interruption drill](../scripts/iceberg/qualify_merge_recovery.py). All three cases verified replay and 80,000 final rows. The live lease protected the interrupted Parquet attempt. After the writer exited, recovery removed its one private file. The [promotion drill](../scripts/iceberg/qualify_merge_promotion.py) also verified historical pins and named references across native loss, driver loss and both publication orders. All data came from disposable local fixtures.

### Inspect output after promotion

A scheduler can record the intended table UUID and operation UUID before submitting a local SQL MERGE. Use the durable record after a driver restart. This example assumes `catalog` is mounted in `spark`, `merge_sql` is the MERGE statement, and the job has persisted the values of `operation_id` and `table_uuid`.

```python
spark.sql(merge_sql, commit_id=operation_id, expected_table_uuid=table_uuid)
```

If the result is uncertain, reconcile using the original UUID to look for a commit receipt. To inspect files that reached the warehouse, call the following Python method on the local catalog with the namespace write grant.

```python
inventory = catalog.inspect_merge_promotion(
    "sales.orders", operation_id, expected_table_uuid=table_uuid
)
for attempt in inventory.attempts:
    for file in attempt.files:
        print(file.file_path, file.reference_state, file.retained_snapshot_ids, file.named_references)
```

The embedded C# call is `await catalog.InspectMergePromotionAsync(identifier, operationId, expectedTableUuid, token)`. The inspection reads registrations for this operation, its private promotion descriptor and retained table metadata. `catalog_state_stable` reports whether the catalog pointer, receipt, fence and attempt registrations agreed on both reads. Writers and file state can change after those observations. If the table name has been reused, compare `table_uuid` with `current_table_uuid` and consult `issues`.

A file marked `referenced` appeared in the inspected metadata. `not_observed` means the completed scan found no reference at the inspected revision. Missing or incomplete evidence can produce `unknown`. Inspecting creates no fence and grants no deletion authority. The normal writer removes its private proof after completion. A committed receipt with an empty attempt list is an expected result. Use a fresh operation only after establishing the outcome of the previous submission. Executing the SQL again resolves its source and target against the current catalog.

The [promotion drill](../scripts/iceberg/qualify_merge_promotion.py) holds a competing SQLite write transaction in a disposable catalog and tests the loss of the native writer and the Python driver separately. Run it with the installed wheel on Linux.

```bash
scripts/iceberg/offline.sh python scripts/iceberg/qualify_merge_promotion.py
```

### Fence a surviving local MERGE after driver loss

Persist the operation UUID and the intended table UUID before submitting the SQL statement. Passing `expected_table_uuid` at submission checks that the table currently bound to that name matches the recorded identity. The native write also verifies its bound snapshot and UUID at publication. A replacement driver can explicitly request a fence when the original native writer might still be running.

```python
outcome = catalog.fence_merge(
    "sales.orders", operation_id, expected_table_uuid=table_uuid
)
if outcome.status == "already-committed":
    assert outcome.receipt is not None
    print(outcome.receipt.snapshot_id)
```

| Outcome | Meaning for the job |
| --- | --- |
| `fenced` | A matching reservation or registered attempt authorized the durable fence. A late publication or retry for this exact intent cannot advance the table. |
| `already-fenced` | The durable fence was already present. The replacement driver can repeat the same request after losing a response. |
| `already-committed` | Publication won. The result carries the data receipt for the original operation and table UUID. Use its snapshot and row count to reconcile the job. |
| `unknown` | The catalog found no matching receipt, fence, reservation or eligible registered attempt. For an unreserved submission this can occur before registration or after an uncommitted attempt has cleaned up. A future writer can still register. Keep the intent outstanding. |

The local catalog requires a namespace write grant. A different current table UUID or a receipt owned by a different identity raises `IcebergConflict`. A transport failure can obscure a successful fence. Repeat the same guarded request with the persisted IDs to recover its outcome. The C# entry point is `catalog.FenceMergeUnacknowledged(identifier, operationId, expectedTableUuid)`.

The fence records its decision in the SQLite transaction that checks the current table identity, existing receipt and registration. A receipt-insert trigger guards older local RePark .NET writers whose commit and table pointer share that transaction. An attempted late insert rolls back the transaction. Opening a pre-rename SQLite catalog containing legacy `qengine_iceberg_*` tables fails closed rather than mixing catalog metadata schemas. The fence writes catalog state only. File inspection and private staging cleanup remain explicit operations.

The Linux promotion drill also exercises both publication orders after the Python driver dies. Run `--phase fence-first` or `--phase writer-first` to select one. Use the same release for the writer and replacement. A pre-0.86 winner has no SQL MERGE family proof. Use the dedicated reservation drill below for mixed-version recovery.

### Reserve a local MERGE before dispatch

A scheduler that needs to stop a writer even before its first native registration can reserve the operation. Persist a fresh operation UUID, the target identifier, the expected table UUID and the job's input identity. Obtain the reservation acknowledgement before launching the SQL writer.

```python
claim = catalog.reserve_merge("sales.orders", operation_id, expected_table_uuid=table_uuid)
if claim.status in ("reserved", "already-reserved"):
    # The submitting scheduler has established that this job has yet to dispatch.
    spark.sql(merge_sql, commit_id=operation_id, expected_table_uuid=table_uuid)
elif claim.status == "already-committed":
    assert claim.receipt is not None
    print(claim.receipt.snapshot_id)
else:  # already-fenced
    raise RuntimeError("This operation was fenced; reconcile the job before resubmission")
```

If the reservation response is lost, repeat the same request with the persisted identifiers. `already-reserved` confirms the record exists. It gives no indication whether a previous scheduler launched its writer. A replacement that cannot establish dispatch state can call `fence_merge` with the same identifiers. A matching commit returns a verified SQL MERGE receipt. A winning fence prevents a later publication, including a no-op. Always use a unique operation UUID for each logical write because older data receipts cover multiple kinds of data writes.

The C# entry point is `catalog.ReserveMergeOperation(identifier, operationId, expectedTableUuid)`. It requires a namespace write grant on a local catalog with native file locations. The reservation covers the catalog, namespace, table name, table UUID and operation UUID. It survives private staging cleanup and occupies a durable row for that identity. SQL binding and publication still perform their own snapshot, schema, partition spec and replay checks. Reserving and fencing write only to the local catalog database.

An older catalog-wide uncertainty marker carries no table UUID. If the catalog finds that marker without a matching verified receipt or scoped fence, reservation raises `CommitUnknown`. Reconcile the original operation before dispatch.

To reproduce scheduler loss with disposable tables, run the installed wheel on Linux. The default exercises fence-first and writer-first outcomes for both changes and no-ops. Add `--writer-python /path/to/older/venv/bin/python` to test a prior writer against the new catalog state. [Qualification drill](../scripts/iceberg/qualify_merge_reservation.py)

```bash
scripts/iceberg/offline.sh python scripts/iceberg/qualify_merge_reservation.py --require-installed-wheel
```

### Verify a recovery marker before acknowledging it

A scheduler can lose a response while the original writer is still running. When a new local reservation or fence is needed, the .NET catalog now reads the exact marker back before committing the SQLite transaction. A scoped marker must match the catalog, namespace, table, table UUID and operation UUID. The older uncertainty marker covers the catalog and operation UUID only. The catalog uses a fresh connection and checks that the insert changed one row in total, including trigger effects. An existing matching marker can be observed again without another insert. Fencing a missing catalog leaves the database absent.

If the marker check fails, the transaction rolls back and the caller gets `IcebergCommitUnknownException` in C# or `CommitUnknown` through the Python MERGE API. Preserve the original identifiers. A failed reservation gives no authority to dispatch a writer. After a failed fence a late writer may still win publication. Reconcile with the same identifiers and resolve the catalog failure before repeating the recovery request. Neither outcome permits deletion of staged or retained files.

[Native fault tests](../tests/RePark.Iceberg.Tests/Merge/MergeFenceTests.Proof.cs) cover ignored inserts, deleted markers, a single insert redirected to another identity and a trigger that leaves the marker in place but deletes an existing receipt. They exercise the catalog-wide uncertainty marker, scoped reservation and scoped fence. All twelve combinations previously returned success. Each now preserves the earlier receipt and operation state. A fresh recovery client can obtain the required marker after the fault is removed and block a late no-op. The [Python test](../tests/iceberg/test_native_iceberg_sql_merge.py) checks a late mutation through SQL after both reservation and fence failures.

We repeated the [scheduler loss drill](../scripts/iceberg/qualify_merge_reservation.py) with the installed Linux 0.88.0 wheel from `722a468` (SHA-256 `79ed308c76d00c429658a174edc7bc223be5c2bf3fb756e126c8190944599732`). Each of the four cases killed the scheduler after reservation and before writer registration. Both fence-first cases retained the original 16 rows. With the writer first, the mutation produced 24 rows and the no-op kept 16. Fresh clients verified the retained snapshot and rejected missing and recreated identities in every case.

### Look up a local operation after a restart

Use the table UUID and operation UUID persisted by the scheduler. Lookup requires the namespace write grant. It opens the existing catalog for reading, verifies the current table identity and reads the reservation, fence and receipt in one database transaction. It also works on older catalog schemas without migrating them.

```python
state = catalog.lookup_merge("sales.orders", operation_id, expected_table_uuid=table_uuid)
if state.status == "committed":
    assert state.receipt is not None
    print(state.receipt.snapshot_id, state.receipt.rows)
```

| Status | What the scheduler can conclude |
| --- | --- |
| `absent` | No matching durable reservation, fence or receipt was visible. A previously dispatched writer can still publish. |
| `reserved` | The exact reservation exists. Writer dispatch and completion remain undetermined. |
| `fenced` | A scoped fence prevents publication by this operation. |
| `committed` | A matching SQL MERGE receipt was verified. It includes the operation ID, table UUID, affected count and snapshot. |
| `conflict` | The table identity or recorded operation authority conflicts. Verify the persisted identifiers before acting. |

A legacy catalog-wide uncertainty record can yield `CommitUnknown`. Lookup creates no reservation and fences no writer. To stop a writer, follow the [fencing procedure](#fence-a-surviving-local-merge-after-driver-loss). The equivalent C# API is `IcebergLocalCatalog.LookupMergeOperation(identifier, operationId, expectedTableUuid)`.

## Upgrade or roll back local writers

Version 0.86 stores `operation_family` in the same SQLite transaction as the receipt and table pointer. A SQL MERGE, including a no-op, records `sql-merge`. Older data receipts keep a null family. The new guarded lookup, reservation and fencing APIs raise `CommitUnknown` for these ambiguous receipts. Generic reconciliation can still expose a data receipt. Never treat that alone as proof of SQL MERGE. Read-only lookup does not migrate the schema.

1. Stop scheduling writes. Drain all workers and reconcile outstanding operations using their original job inputs, table identity and history. Back up the catalog, warehouse, journals and checkpoints consistently. Preserve unresolved intents for investigation.
2. Upgrade all writers and recovery controllers together. Use a disposable copy to verify retained reads and reservation behavior. Initializing the writable catalog migrates receipt storage. A new reservation installs its guard atomically. Recheck existing reservations under the new controller before dispatch.
3. A delayed 0.85 client lacks family proof. SQLite rolls back an attempted receipt and pointer change for a protected UUID, including a legitimate 0.85 MERGE. An old writer that wins before the guard exists can still leave an ambiguous receipt. Older readers also lack the new recovery checks. Keep mixed-version writes disabled.
4. To roll back, drain again, preserve every new receipt and retain the upgraded journal and database. Validate historical reads on a copy. Keep protected or uncertain work on the 0.86 recovery controller. Do not remove triggers, backfill old receipts, restore an older pointer over newer commits, or retry outstanding writes under new UUIDs. Resume writes only with a compatible writer fleet and reconciled job state.

These guards cover writers that insert native receipts in the same transaction as publication. Independent catalog writers need their own coordination. A reservation does not bind the complete SQL statement. Keep the immutable job intent and source identity.

## Migrate a legacy QEngine SQLite catalog offline

Opening a pre-rename SQLite catalog that contains any `qengine_iceberg_*` table, trigger, index, or view fails closed in `IcebergLocalCatalog` to prevent mixed-version catalog metadata. Use [migrate_legacy_catalog.py](../scripts/iceberg/migrate_legacy_catalog.py) offline after stopping all writers and readers:

```bash
# 1. Inspect read-only (no files modified)
python3 scripts/iceberg/migrate_legacy_catalog.py /path/to/catalog --inspect

# 2. Apply offline after resolving any active pins, staging rows, or uncertain markers
python3 scripts/iceberg/migrate_legacy_catalog.py /path/to/catalog --apply
```

- `--inspect` / `--dry-run` opens `catalog.db` with `mode=ro`, `PRAGMA query_only=ON`, and `PRAGMA trusted_schema=OFF`, reporting legacy `qengine_iceberg_*` objects, `catalog_name` values, and any blockers.
- `--apply` refuses to proceed if active reader pins, unresolved `write_staging` / `create_staging` / `merge_staging` rows, `uncertain` markers, unknown `qengine_iceberg_*` objects, or colliding `repark_iceberg_*` objects exist.
- Before modifying `catalog.db`, `--apply` writes a timestamped SQLite backup (`catalog.db.bak.<UTC>`, mode `0600`), then atomically renames the 9 legacy tables and drops/recreates the 3 guard triggers and 4 indexes as `repark_iceberg_*` in one `BEGIN IMMEDIATE` transaction, followed by `PRAGMA integrity_check`.
- Existing `catalog_name` values (such as `"qengine"`) are preserved unchanged so table entries and commit fingerprints remain intact; open migrated catalogs with matching `catalog-name` settings.

For remote writers, when `REPARK_ICEBERG_REST_JOURNAL` and per-catalog `journal-directory` are unset, session initialization also fails closed if `~/.cache/qengine/journal/iceberg-publications.db` exists while `~/.cache/repark-dotnet/journal/iceberg-publications.db` does not. Point `REPARK_ICEBERG_REST_JOURNAL` at the existing directory or move the journal after reconciling in-flight operations.

## Choose a recovery action for a public SQL MERGE

For each logical write, persist a unique operation UUID, the table UUID, the original target snapshot, SQL and ordered source identity before dispatch. Use different UUIDs for different steps of the same job. In 0.86 a local MERGE reservation blocks a same-table append using its UUID. A pre-0.86 data receipt cannot establish which step completed. Stop and verify the job history before acting.

| Situation | Local SQLite | REST with the original journal |
| --- | --- | --- |
| Lost acknowledgement | Call `lookup_merge` with both UUIDs. Verify the receipt against the job record. An absent or reserved state leaves dispatch unresolved. | Call `reconcile`. Preserve the journal and the original proof if the result remains unknown. |
| Immediate repeat after a change | A new `spark.sql` call binds the new head. Even identical SQL and input can raise `IcebergConflict`. Look up the original receipt. | An exact repeat can return the original outcome when the recorded submission still has verifiable snapshot evidence. |
| Immediate repeat after a no-op | The original base is unchanged. An identical repeat can succeed with no new snapshot. | An identical repeat can verify the original no-op without another upload or POST. |
| A later write advanced the head | Use lookup. Repeating the public SQL with the new base can conflict even after a no-op. | A later data commit can preserve the original proof. Reconcile to the original snapshot, never substitute the current one. |
| Changed source, SQL or target identity | Stop. A new intent requires its own approval of the base and its own operation UUID. | Stop. Preserve the old intent and resolve it before deciding whether to issue a different write. |

These rules cover the public `spark.sql` entry point. The [local native replay test](../tests/iceberg/test_native_iceberg_sql_merge.py) supplies the original base explicitly. The [native statement executor](../src/RePark.Cli/Statements/SqlStatementExecutor.Dml.cs) inspects the current head on each call. Only the REST path can rebind the original snapshot from the journal. A missing receipt alone never authorizes resubmission.

## Recover a REST SQL MERGE

Keep the original journal, table UUID, SQL, operation ID and ordered source values available across restarts. Inspect the outcome with `catalog.reconcile(identifier, operation_id)` on the same REST catalog. A verified change or no-op carries the original snapshot ID. Exact replay via `spark.sql` also checks the clause, source identity and values, and the original target binding. A later data commit can advance the head while leaving the original proof reachable. Changed input, changed schema or a replaced table can invalidate the replay. An unresolved submission raises `CommitUnknown`. A rejected conditional commit remains rejected under its operation ID. Reconciliation and exact replay of a recorded submission do not POST the change again.

REST SQL MERGE requires a current snapshot and writes through a versioned S3 grant. Two writers pinned to the same parent still compete for one conditional commit, even when they selected different files. Local reservation, lookup and fencing operate on the SQLite catalog. REST deployments use their journal and the catalog's snapshot evidence. [Supported target and SQL](iceberg-dotnet.md#merge-into-an-existing-rest-table)

## Concurrent append drill

The [REST roundtrip](../scripts/iceberg/rest_roundtrip.py) holds two independent writer requests at the same snapshot until both reach the loopback server. The server accepts one append and drops its response. It rejects the second request as stale. Replaying the rejected operation must reproduce the conflict without another POST. The fixture then decides to append that row on the new base under a fresh operation ID.

The drill also switches the catalog pointer during five WriterV2 retries. The first writer load sees the original schema. The later proof check sees the changed revision. Equivalent schema and partition spec IDs can change, and another commit can advance the head, while the original operation remains provable. Expiring the operation snapshot, removing an intermediate ancestor or rolling back before the operation must raise `CommitUnknown`. Independent native inspection checks that the revised metadata can still be read. The drill uses synthetic revisions of a disposable table.

After the retry advances the head, the first writer must recover its original snapshot from the journal. Two independent clients then retry the winning UUID concurrently with identical and changed input. Only the identical request can replay. The Linux drill counts temporary publication directories, S3 uploads and REST commit requests. All three counts must stay at zero during the retry checks. Use `--allow-legacy-staging` only to measure an older wheel that still creates temporary directories. The drill checks the parent chain, the exact five authoritative rows and the live file inventory against versioned Moto S3. The fixture shares a journal on one host. A production catalog and independent journal volumes still need separate qualification.
