"""Run conditional native REST commits against a protocol stub and a versioned Moto S3 bucket."""

from __future__ import annotations

import argparse
import json
import logging
import sqlite3
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from copy import deepcopy
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, BrokenBarrierError, Event, Lock, Thread
from typing import Any, Protocol
from uuid import UUID, uuid4

import pytest
from recovery_observers import StagingObserver, UploadAttempts, moto_s3
from repark_dotnet import QueryError, Session
from repark_dotnet.iceberg import Catalog, CommitUnknown, IcebergConflict, WriteReceipt
from repark_dotnet.spark.sql import SparkSession
from rest_fixture import _BUCKET, _LOCATION, _WAREHOUSE, IDENTIFIER, NAME, SCHEMA, host_grant, versioned_bucket

_PATH = "/v1/namespaces/lab/tables/orders"


@dataclass
class State:
    posts: int = 0
    advertise_commit: bool = True
    loads: int = 0
    conflicts: int = 0
    dropped_responses: int = 0
    lose_response: bool = False
    race: Callable[[], None] | None = None
    load_race: Callable[[dict[str, Any]], None] | None = None
    load_race_after: int = 0
    get_barrier: Barrier | None = None
    post_barrier: Barrier | None = None
    commit_first: str | None = None
    requests: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class RecoveryChecks:
    staging: StagingObserver
    uploads: UploadAttempts
    state: State
    require_optimized: bool
    retries: int = 0
    retry_stage_workspaces: int = 0
    retry_uploads: int = 0
    retry_posts: int = 0

    @contextmanager
    def no_publication(self) -> Iterator[None]:
        """A durable retry may verify its input and proof, but must not publish again."""
        stages, uploads, posts = self.staging.attempts, self.uploads.total, self.state.posts
        yield
        staged = self.staging.attempts - stages
        uploaded, posted = self.uploads.total - uploads, self.state.posts - posts
        assert uploaded == 0, "Retry uploaded data or manifests"
        assert posted == 0, "Retry resubmitted a REST commit"
        if self.require_optimized:
            assert staged == 0, "Retry created a native publication staging workspace"
        self.retries += 1
        self.retry_stage_workspaces += staged
        self.retry_uploads += uploaded
        self.retry_posts += posted


def initial_table() -> dict[str, Any]:
    return {
        "format-version": 2,
        "table-uuid": str(uuid4()),
        "location": _LOCATION,
        "last-sequence-number": 0,
        "last-updated-ms": 1700000000000,
        "last-column-id": 2,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "id", "type": "long", "required": False},
                    {"id": 2, "name": "item", "type": "string", "required": False},
                ],
            }
        ],
        "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0,
        "last-partition-id": 999,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "properties": {},
        "snapshots": [],
        "snapshot-log": [],
        "refs": {},
    }


class ObjectStore(Protocol):
    def put_object(self, *, Bucket: str, Key: str, Body: bytes, IfNoneMatch: str) -> object: ...


def publish_metadata(s3: ObjectStore, head: dict[str, Any], metadata: dict[str, Any]) -> None:
    """Publish a disposable immutable revision, including fixture-authored catalog changes."""
    key = f"warehouse/lab/orders/metadata/{uuid4()}.metadata.json"
    s3.put_object(Bucket=_BUCKET, Key=key, Body=json.dumps(metadata).encode(), IfNoneMatch="*")
    head.update({"metadata-location": f"s3://{_BUCKET}/{key}", "metadata": metadata})


@contextmanager
def server(s3: ObjectStore, initial: dict[str, Any]) -> Iterator[tuple[str, State, dict[str, Any]]]:
    state = State()
    lock = Lock()
    committed = Event()
    head: dict[str, Any] = {}

    def publish(metadata: dict[str, Any]) -> None:
        publish_metadata(s3, head, metadata)

    publish(initial)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args: object) -> None:
            pass

        def reply(self, payload: dict[str, Any], status: int = 200) -> None:
            data = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:
            if self.path.startswith("/v1/config?"):
                table = "/v1/{prefix}/namespaces/{namespace}/tables/{table}"
                endpoints = ["GET " + table]
                if state.advertise_commit:
                    endpoints.append("POST " + table)
                self.reply({"defaults": {}, "overrides": {}, "endpoints": endpoints})
                return
            if self.path != _PATH:
                return self.reply({}, 404)
            with lock:
                barrier = state.get_barrier
            if barrier is not None:
                try:
                    barrier.wait(timeout=20)
                except BrokenBarrierError:
                    return self.reply({"error": {"message": "concurrent retries did not both arrive"}}, 500)
                with lock:
                    if state.get_barrier is barrier:
                        state.get_barrier = None
            with lock:
                state.loads += 1
                loaded = deepcopy(head)
                race = None
                if state.load_race is not None:
                    if state.load_race_after:
                        state.load_race_after -= 1
                    else:
                        race, state.load_race = state.load_race, None
                if race is not None:
                    # Pin this response to the old object and advance the catalog before replying.
                    # The retry's later proof load must observe the new revision deterministically.
                    metadata = deepcopy(loaded["metadata"])
                    race(metadata)
                    publish(metadata)
                self.reply(loaded)

        def do_POST(self) -> None:
            if self.path != _PATH:
                return self.reply({}, 404)
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert request["identifier"] == {"namespace": ["lab"], "name": "orders"}
            with lock:
                state.posts += 1
                state.requests.append(request)
                barrier = state.post_barrier
                race, state.race = state.race, None
            if race is not None:
                race()
            if barrier is not None:
                try:
                    barrier.wait(timeout=20)
                except BrokenBarrierError:
                    return self.reply({"error": {"message": "concurrent writers did not both arrive"}}, 500)
                with lock:
                    if state.post_barrier is barrier:
                        state.post_barrier = None
            # An optional fixture hook orders competing real POSTs after both have arrived.
            # It lets qualification cover each destructive-write winner without scheduler luck.
            if state.commit_first is not None:
                operation = request["updates"][0]["snapshot"]["summary"]["repark.commit-id"]
                if operation != state.commit_first and not committed.wait(timeout=20):
                    return self.reply({"error": {"message": "preferred writer did not commit"}}, 500)
            with lock:
                metadata = deepcopy(head["metadata"])
                base = metadata.get("current-snapshot-id")
                assert len(request["requirements"]) == 5
                requirements = {item["type"]: item for item in request["requirements"]}
                if requirements["assert-ref-snapshot-id"] != {
                    "type": "assert-ref-snapshot-id",
                    "ref": "main",
                    "snapshot-id": base,
                }:
                    state.conflicts += 1
                    return self.reply(
                        {"error": {"type": "CommitFailedException", "code": 409, "message": "stale"}}, 409
                    )
                for key in ("table-uuid", "current-schema-id", "default-spec-id", "default-sort-order-id"):
                    assert requirements["assert-" + key]["uuid" if key == "table-uuid" else key] == metadata[key]
                add, ref = request["updates"]
                assert add["action"] == "add-snapshot"
                snapshot = add["snapshot"]
                snapshot_id = snapshot["snapshot-id"]
                assert snapshot.get("parent-snapshot-id") == base
                assert snapshot["sequence-number"] == metadata["last-sequence-number"] + 1
                assert ref == {
                    "action": "set-snapshot-ref",
                    "ref-name": "main",
                    "type": "branch",
                    "snapshot-id": snapshot_id,
                }
                assert snapshot["manifest-list"].startswith(_LOCATION + "/metadata/")
                metadata["last-updated-ms"] = snapshot["timestamp-ms"]
                metadata["last-sequence-number"] = snapshot["sequence-number"]
                metadata["current-snapshot-id"] = snapshot_id
                metadata["refs"]["main"] = {"snapshot-id": snapshot_id, "type": "branch"}
                metadata["snapshots"].append(snapshot)
                metadata["snapshot-log"].append({"timestamp-ms": snapshot["timestamp-ms"], "snapshot-id": snapshot_id})
                publish(metadata)
                if state.commit_first is not None:
                    committed.set()
                if state.lose_response:
                    state.lose_response = False
                    state.dropped_responses += 1
                    self.close_connection = True
                    return
                self.reply(head)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as http:
        thread = Thread(target=http.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{int(http.server_address[1])}/", state, head
        finally:
            http.shutdown()
            thread.join(timeout=5)
            assert not thread.is_alive(), "REST fixture did not stop"


def qualify_concurrent_writers(
    connect: Callable[[], Catalog], state: State, head: dict[str, Any], checks: RecoveryChecks
) -> dict[str, int | bool]:
    """Hold both real POSTs before checking their base, then recover without duplicate effects."""
    identity = head["metadata"]["table-uuid"]
    base = head["metadata"]["current-snapshot-id"]
    operations = [uuid4(), uuid4()]
    rows = [(101, "concurrent-left"), (102, "concurrent-right")]

    def append(
        index: int, expected: int, operation: UUID, *, payload: tuple[int, str] | None = None, mode: str = "append"
    ) -> WriteReceipt:
        # Separate sessions and CLI workers must reach the server independently.
        with Session(timeout_seconds=30, reuse_worker=False) as writer:
            writer.register_catalog("remote", connect())
            return writer.createDataFrame([payload or rows[index]], SCHEMA).write.iceberg(
                IDENTIFIER,
                mode=mode,
                expected_table_uuid=identity,
                expected_snapshot_id=expected,
                commit_id=operation,
            )

    def contend(index: int) -> WriteReceipt | IcebergConflict | CommitUnknown:
        try:
            return append(index, base, operations[index])
        except (IcebergConflict, CommitUnknown) as error:
            return error

    posts, conflicts, dropped = state.posts, state.conflicts, state.dropped_responses
    stages, data_uploads, uploads = checks.staging.attempts, checks.uploads.data, checks.uploads.total
    previous_retry_stages = checks.retry_stage_workspaces
    barrier = state.post_barrier = Barrier(2)
    state.lose_response = True
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            pending = [pool.submit(contend, index) for index in range(2)]
            outcomes = [future.result(timeout=45) for future in pending]
    finally:
        barrier.abort()
        state.post_barrier = None
    assert sum(isinstance(outcome, IcebergConflict) for outcome in outcomes) == 1, outcomes
    assert sum(isinstance(outcome, CommitUnknown) for outcome in outcomes) == 1, outcomes
    assert checks.staging.attempts == stages + 2
    assert checks.uploads.data == data_uploads + 2 and checks.uploads.total == uploads + 6
    winner = next(index for index, outcome in enumerate(outcomes) if isinstance(outcome, CommitUnknown))
    loser = 1 - winner
    attempts = state.requests[posts:]
    assert len(attempts) == 2 and state.conflicts == conflicts + 1 and state.dropped_responses == dropped + 1
    assert all(
        next(item for item in request["requirements"] if item["type"] == "assert-ref-snapshot-id")["snapshot-id"]
        == base
        for request in attempts
    )
    candidates = {request["updates"][0]["snapshot"]["snapshot-id"] for request in attempts}
    published = head["metadata"]["current-snapshot-id"]
    assert len(candidates) == 2 and published in candidates
    assert candidates.intersection(snapshot["snapshot-id"] for snapshot in head["metadata"]["snapshots"]) == {published}
    reopened = connect()
    assert reopened.inspect(NAME)["snapshot_id"] == published
    with checks.no_publication():
        with pytest.raises(IcebergConflict):
            reopened.reconcile(NAME, operations[loser])
        with pytest.raises(IcebergConflict):
            append(loser, base, operations[loser])
    with checks.no_publication():
        first_recovery = connect().reconcile(NAME, operations[winner])
        assert isinstance(first_recovery, WriteReceipt) and first_recovery.snapshot_id == published
        assert append(winner, base, operations[winner]) == first_recovery
    with checks.no_publication():
        with pytest.raises(IcebergConflict):
            append(winner, base, operations[winner], payload=(rows[winner][0], "changed"))
        with pytest.raises(IcebergConflict):
            append(winner, base, operations[winner], mode="overwrite")
    assert state.posts == posts + 2

    retry = append(loser, published, uuid4())
    assert retry.status == "committed" and retry.rows == 1 and state.posts == posts + 3
    assert checks.staging.attempts == stages + 3 + checks.retry_stage_workspaces - previous_retry_stages
    assert checks.uploads.data == data_uploads + 3 and checks.uploads.total == uploads + 9
    with checks.no_publication():
        recovered = connect().reconcile(NAME, operations[winner])
        assert isinstance(recovered, WriteReceipt)
        assert recovered.status == "replayed" and recovered.rows == 1 and recovered.snapshot_id == published
        assert append(winner, base, operations[winner]) == recovered
        assert connect().reconcile(NAME, retry.commit_id).snapshot_id == retry.snapshot_id
    before_replays = deepcopy(head)

    def completed_retry(payload: tuple[int, str] | None) -> WriteReceipt | IcebergConflict:
        try:
            return append(winner, base, operations[winner], payload=payload)
        except IcebergConflict as error:
            return error

    barrier = state.get_barrier = Barrier(2)
    try:
        with checks.no_publication(), ThreadPoolExecutor(max_workers=2) as pool:
            pending_retries = [
                pool.submit(completed_retry, payload) for payload in (None, (rows[winner][0], "concurrent-change"))
            ]
            retry_outcomes = [future.result(timeout=45) for future in pending_retries]
            assert retry_outcomes[0] == recovered
            assert isinstance(retry_outcomes[1], IcebergConflict)
    finally:
        barrier.abort()
        state.get_barrier = None
    assert head == before_replays, "Concurrent completed retries changed the authoritative head"
    assert state.posts == posts + 3
    assert head["metadata"]["current-snapshot-id"] == retry.snapshot_id
    latest = head["metadata"]["snapshots"][-1]
    assert latest["snapshot-id"] == retry.snapshot_id and latest["parent-snapshot-id"] == published
    with Session(timeout_seconds=30, reuse_worker=False) as reader:
        catalog = connect()
        reader.register_catalog("remote", catalog)
        assert catalog.inspect(NAME)["snapshot_id"] == retry.snapshot_id
        assert reader.table(IDENTIFIER).orderBy("id").toArrow().to_pylist() == [
            {"id": 1, "item": "apple"},
            {"id": 2, "item": "orange"},
            {"id": 4, "item": "winner"},
            {"id": 101, "item": "concurrent-left"},
            {"id": 102, "item": "concurrent-right"},
        ]
        assert sum(file["record_count"] for file in catalog.files(NAME)) == 5
    return {
        "concurrent_writers": 2,
        "concurrent_lost_ack_reconciled": True,
        "concurrent_completed_retries": 2,
        "concurrent_completed_replays": 1,
        "concurrent_changed_payload_conflicts": 1,
        "conflict_retried": True,
        "final_rows": 5,
    }


def qualify_interleaved_recovery(
    s3: ObjectStore,
    state: State,
    head: dict[str, Any],
    checks: RecoveryChecks,
    connect: Callable[[], Catalog],
    retry: Callable[[], None],
    receipt: WriteReceipt,
    earlier_revision: dict[str, Any],
) -> dict[str, int]:
    """Change valid metadata after the input-schema load and before the fresh retry proof."""
    original = deepcopy(head["metadata"])
    operation = next(row for row in original["snapshots"] if row["snapshot-id"] == receipt.snapshot_id)
    middle = next(
        row["snapshot-id"] for row in original["snapshots"] if row.get("parent-snapshot-id") == receipt.snapshot_id
    )
    predecessor = operation["parent-snapshot-id"]

    def revise(change: str) -> Callable[[dict[str, Any]], None]:
        def mutate(metadata: dict[str, Any]) -> None:
            if change == "metadata":
                # New equivalent current schema/spec IDs do not invalidate a retained publication.
                schema = deepcopy(
                    next(row for row in metadata["schemas"] if row["schema-id"] == metadata["current-schema-id"])
                )
                schema["schema-id"] = max(row["schema-id"] for row in metadata["schemas"]) + 1
                metadata["schemas"].append(schema)
                metadata["current-schema-id"] = schema["schema-id"]
                spec = {"spec-id": max(row["spec-id"] for row in metadata["partition-specs"]) + 1, "fields": []}
                metadata["partition-specs"].append(spec)
                metadata["default-spec-id"] = spec["spec-id"]
                metadata["properties"]["fixture.revision"] = "interleaved"
                metadata["last-updated-ms"] += 1
            elif change == "successor":
                # Both revisions and their manifest lists came from genuine native commits.
                metadata.clear()
                metadata.update(deepcopy(original))
            elif change in ("expired", "gap"):
                removed = receipt.snapshot_id if change == "expired" else middle
                metadata["snapshots"] = [row for row in metadata["snapshots"] if row["snapshot-id"] != removed]
                metadata["snapshot-log"] = [row for row in metadata["snapshot-log"] if row["snapshot-id"] != removed]
                metadata["last-updated-ms"] += 1
            else:
                assert change == "rollback"
                metadata["current-snapshot-id"] = predecessor
                metadata["refs"]["main"]["snapshot-id"] = predecessor
                metadata["last-updated-ms"] += 1
                metadata["snapshot-log"].append(
                    {"snapshot-id": predecessor, "timestamp-ms": metadata["last-updated-ms"]}
                )

        return mutate

    retry_loads = 0
    try:
        for change in ("metadata", "successor", "expired", "gap", "rollback"):
            publish_metadata(s3, head, deepcopy(earlier_revision if change == "successor" else original))
            state.load_race = revise(change)
            # WriterV2 first inspects the UUID, then the writer loads its input schema and proof.
            state.load_race_after = 1
            loads = state.loads
            with checks.no_publication():
                if change in ("metadata", "successor"):
                    retry()
                else:
                    with pytest.raises(CommitUnknown):
                        retry()
            assert state.load_race is None, "Retry never loaded the catalog"
            assert state.loads == loads + 3, "WriterV2 must inspect UUID, load schema and refresh proof"
            retry_loads += state.loads - loads
            # Native inspection independently rejects malformed revisions: unknown must mean lost proof.
            inspected = connect().inspect(NAME)
            metadata = head["metadata"]
            assert inspected["uuid"] == metadata["table-uuid"]
            assert inspected["snapshot_id"] == metadata["current-snapshot-id"]
            assert inspected["schema_id"] == metadata["current-schema-id"]
            assert inspected["spec_id"] == metadata["default-spec-id"]
    finally:
        state.load_race = None
        publish_metadata(s3, head, original)
    return {
        "interleaved_revision_changes": 5,
        "interleaved_metadata_replays": 2,
        "interleaved_unknown_checks": 3,
        "interleaved_retry_loads": retry_loads,
    }


def private_tmp(root: Path) -> Path:
    """Keep process temp files apart from the observed storage scratch directory."""
    path = root / "process-tmp"
    path.mkdir(mode=0o700)
    return path


def run(
    root: Path, endpoint: str, uploads: UploadAttempts, *, require_optimized_retries: bool = True
) -> dict[str, int | str | bool]:
    s3 = versioned_bucket(endpoint)
    table = initial_table()
    identity = str(table["table-uuid"])
    with (
        # REST publication workspaces live under the storage scratch directory.
        StagingObserver(root / "stage") as staging,
        server(s3, table) as (uri, state, head),
        Session() as session,
        host_grant(root, endpoint, uri, identity, private_tmp(root)) as connect,
    ):
        checks = RecoveryChecks(staging, uploads, state, require_optimized_retries)
        catalog = connect()
        session.register_catalog("remote", catalog)
        data = session.createDataFrame([(1, "apple"), (2, "orange")], SCHEMA)

        def write(base: int | None, commit_id: UUID, mode: str = "append") -> WriteReceipt:
            return data.write.iceberg(
                IDENTIFIER, mode=mode, expected_table_uuid=identity, expected_snapshot_id=base, commit_id=commit_id
            )

        with pytest.raises(ValueError, match="expected_table_uuid"):
            data.write.iceberg(IDENTIFIER, mode="append", expected_snapshot_id=None, commit_id=uuid4())
        with pytest.raises(PermissionError, match="pre-existing"):
            data.write.iceberg(IDENTIFIER, mode="create", expected_snapshot_id=None, commit_id=uuid4())
        # REST supports dynamic overwrite only for partitioned tables; this table is unpartitioned.
        with pytest.raises(QueryError, match="requires a partitioned Iceberg table"):
            write(None, uuid4(), mode="overwritePartitions")
        base_info = catalog.inspect(NAME)
        before_rejected_bases = staging.attempts
        for schema, spec in (
            (base_info["schema_id"] + 1, base_info["spec_id"]),
            (base_info["schema_id"], base_info["spec_id"] + 1),
        ):
            with pytest.raises(IcebergConflict):
                data.write.iceberg(
                    IDENTIFIER,
                    mode="append",
                    expected_table_uuid=identity,
                    expected_snapshot_id=None,
                    expected_schema_id=schema,
                    expected_spec_id=spec,
                    commit_id=uuid4(),
                )
        rejected_base_stages = staging.attempts - before_rejected_bases
        assert state.posts == 0
        state.lose_response = True
        operation = uuid4()
        with pytest.raises(CommitUnknown):
            write(None, operation)
        receipt = connect().reconcile(NAME, operation)
        assert isinstance(receipt, WriteReceipt)
        assert receipt.status == "replayed" and receipt.rows == 2
        with checks.no_publication():
            assert write(None, operation) == receipt and state.posts == 1
            with pytest.raises(IcebergConflict):
                session.createDataFrame([(1, "changed")], SCHEMA).write.iceberg(
                    IDENTIFIER,
                    mode="append",
                    expected_table_uuid=identity,
                    expected_snapshot_id=None,
                    commit_id=operation,
                )
        assert session.table(IDENTIFIER).toArrow().to_pylist() == data.toArrow().to_pylist()

        winner_id = str(uuid4())

        def competing_writer() -> None:
            config = {
                "type": "rest",
                "uri": uri,
                "warehouse": _WAREHOUSE,
                "write-namespaces": "lab",
                "s3.endpoint": endpoint,
                "client.region": "us-east-1",
                "allowed-locations": _WAREHOUSE + "/",
                "scratch-directory": str(root / "stage"),
            }
            settings = {"spark.sql.catalog.remote." + k: v for k, v in config.items()}
            with SparkSession.builder.config(map=settings).create() as spark:
                winner = spark.createDataFrame([(4, "winner")], ["id", "item"])
                winner.writeTo(IDENTIFIER).using("iceberg").option("repark.commit-id", winner_id).append()

        state.race = competing_writer
        losing_id = uuid4()
        with pytest.raises(IcebergConflict):
            write(receipt.snapshot_id, losing_id)
        with pytest.raises(IcebergConflict):
            write(receipt.snapshot_id, losing_id)
        with checks.no_publication():
            competing_writer()  # Same operation and payload after its own head change must not submit again.
        assert state.posts == 3
        current = catalog.inspect(NAME)["snapshot_id"]
        assert current is not None
        with catalog.file_pages(NAME, page_size=1) as pages:
            assert (pages.table_uuid, pages.snapshot_id) == (identity, current)
            original = tuple(file for page in pages for file in page)
        assert len(original) == 2 and sum(file["record_count"] for file in original) == 3
        changed = session.createDataFrame([(1, "pear")], SCHEMA).write.merge_iceberg(
            IDENTIFIER, keys=["id"], expected_snapshot_id=current, expected_table_uuid=identity, commit_id=uuid4()
        )
        assert changed.updated == 1 and changed.unchanged == 2
        assert session.table(IDENTIFIER).orderBy("id").toArrow().to_pydict() == {
            "id": [1, 2, 4],
            "item": ["pear", "orange", "winner"],
        }
        before_overwrite = deepcopy(head["metadata"])
        final = write(changed.write.snapshot_id, uuid4(), "overwrite")
        assert final.status == "committed" and state.posts == 5
        assert catalog.files(NAME, snapshot_id=current) == original
        assert sum(file["record_count"] for file in catalog.files(NAME)) == 2
        assert session.table(IDENTIFIER).collect() == data.collect()
        assert len(head["metadata"]["snapshots"]) == 4
        assert connect().reconcile(NAME, operation) == receipt
        winner_receipt = connect().reconcile(NAME, winner_id)
        assert isinstance(winner_receipt, WriteReceipt)
        interleaved = qualify_interleaved_recovery(
            s3, state, head, checks, connect, competing_writer, winner_receipt, before_overwrite
        )
        # Simulate a catalog rollback that retains the displaced snapshot. It cannot prove current ancestry.
        rollback = deepcopy(head["metadata"])
        rollback["current-snapshot-id"] = current
        rollback["refs"]["main"]["snapshot-id"] = current
        rollback_time = rollback["last-updated-ms"] + 1
        rollback["last-updated-ms"] = rollback_time
        rollback["snapshot-log"].append({"snapshot-id": current, "timestamp-ms": rollback_time})
        key = "warehouse/lab/orders/metadata/rollback.metadata.json"
        s3.put_object(Bucket=_BUCKET, Key=key, Body=json.dumps(rollback).encode(), IfNoneMatch="*")
        head.update({"metadata-location": f"s3://{_BUCKET}/{key}", "metadata": rollback})
        with checks.no_publication():
            with pytest.raises(CommitUnknown):
                connect().reconcile(NAME, final.commit_id)
            with pytest.raises(CommitUnknown):
                write(changed.write.snapshot_id, UUID(final.commit_id), "overwrite")
        assert connect().reconcile(NAME, operation) == receipt
        with closing(sqlite3.connect(root / "iceberg-publications.db")) as db, db:
            db.execute("UPDATE publication SET intent=intent || ' ' WHERE operation=?", (str(operation),))
        with checks.no_publication():
            with pytest.raises(CommitUnknown):
                connect().reconcile(NAME, operation)
            with pytest.raises(CommitUnknown):
                write(None, operation)
        assert state.posts == 5
        contention = qualify_concurrent_writers(connect, state, head, checks)
        assert not list((root / "stage").iterdir())
        assert not list(staging.root.glob("iceberg-publication-*"))
        if require_optimized_retries:
            assert staging.attempts == state.posts + rejected_base_stages, (
                "Unexpected staging beyond new publications and rejected base checks",
                staging.attempts,
                state.posts,
                rejected_base_stages,
            )
        report: dict[str, int | str | bool] = {
            "passed": True,
            "catalog": "loopback-rest",
            "storage": "moto-versioned-s3",
            "posts": state.posts,
            "lost_ack_reconciled": True,
            "conflicts": state.conflicts,
            "merged_rows": 3,
            "stage_workspaces": staging.attempts,
            "rejected_base_stage_workspaces": rejected_base_stages,
            "data_uploads": uploads.data,
            "manifest_uploads": uploads.manifests,
            "retry_checks": checks.retries,
            "retry_stage_workspaces": checks.retry_stage_workspaces,
            "retry_uploads": checks.retry_uploads,
            "retry_posts": checks.retry_posts,
            "optimized_retries_required": require_optimized_retries,
            **contention,
            **interleaved,
        }
        print(json.dumps(report))
        return report


if __name__ == "__main__":
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--allow-legacy-staging",
        action="store_true",
        help="Report pre-0.67 retry staging while checking publication safety",
    )
    arguments = parser.parse_args()
    with moto_s3() as (endpoint, uploads), TemporaryDirectory() as work:
        run(Path(work), endpoint, uploads, require_optimized_retries=not arguments.allow_legacy_staging)
