"""Qualify native append/overwrite contention using only loopback REST and versioned Moto S3.

Run: scripts/iceberg/offline.sh .tools/ice71/final-ice/bin/python
scripts/iceberg/qualify_rest_contention.py
Both winning modes are forced after two independent native workers reach their real POSTs.
The winner loses its acknowledgement, and a successor commits before recovery begins.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
from dataclasses import asdict
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from typing import Any, Literal, Protocol
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from recovery_observers import StagingObserver, UploadAttempts, moto_s3
from repark_dotnet import Session
from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, WriteReceipt
from rest_fixture import _BUCKET, IDENTIFIER, NAME, SCHEMA, host_grant, versioned_bucket
from rest_roundtrip import (
    RecoveryChecks,
    initial_table,
    private_tmp,
    server,
)

Mode = Literal["append", "overwrite"]


class VersionedStore(Protocol):
    def list_object_versions(self, *, Bucket: str) -> dict[str, Any]: ...


def require(condition: object, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def deleted_keys(s3: VersionedStore) -> set[str]:
    result = s3.list_object_versions(Bucket=_BUCKET)
    require(not result.get("IsTruncated"), "Unexpected truncated version evidence")
    return {entry["Key"] for entry in result.get("DeleteMarkers", [])}


def immutable_versions(s3: VersionedStore, rejected: frozenset[str] = frozenset()) -> list[dict[str, object]]:
    """Prove every retained object has one current version.

    Only the rejected attempt's own uploads may carry a delete marker: a writer
    removes its unpublished objects after a definite catalog conflict.
    """
    result = s3.list_object_versions(Bucket=_BUCKET)
    require(not result.get("IsTruncated"), "Unexpected truncated version evidence")
    markers = result.get("DeleteMarkers", [])
    require({entry["Key"] for entry in markers} == rejected, "Publication deleted a retained object")
    require(all(entry["IsLatest"] for entry in markers), "A rejected object was restored")
    versions = [entry for entry in result.get("Versions", []) if entry["Key"] not in rejected]
    keys = [entry["Key"] for entry in versions]
    require(bool(keys) and len(set(keys)) == len(keys), "Publication replaced an immutable object")
    require(
        all(entry["VersionId"] != "null" and entry["IsLatest"] for entry in versions),
        "S3 object is not a current versioned object",
    )
    return sorted(
        [{key: entry[key] for key in ("Key", "VersionId", "ETag", "Size")} for entry in versions],
        key=lambda entry: str(entry["Key"]),
    )


def run_case(root: Path, endpoint: str, uploads: UploadAttempts, winner_mode: Mode) -> dict[str, object]:
    s3 = versioned_bucket(endpoint)
    # The Moto backend outlives each case; earlier cases' rejected objects stay deleted.
    earlier = frozenset(deleted_keys(s3))
    root.mkdir(mode=0o700)
    table = initial_table()
    identity = str(table["table-uuid"])
    modes: tuple[Mode, Mode] = ("append", "overwrite")
    operations = (uuid4(), uuid4())
    candidate_rows = ((101, "append-candidate"), (102, "overwrite-candidate"))
    winner = modes.index(winner_mode)
    loser = 1 - winner
    with (
        # REST publication workspaces live under the storage scratch directory.
        StagingObserver(root / "stage") as staging,
        server(s3, table) as (uri, state, head),
        host_grant(root, endpoint, uri, identity, private_tmp(root)) as connect,
    ):

        def write(
            rows: list[tuple[int, str]], base: int | None, operation: UUID, mode: Mode = "append"
        ) -> WriteReceipt:
            with Session(timeout_seconds=30, reuse_worker=False) as writer:
                writer.register_catalog("remote", connect())
                return writer.createDataFrame(rows, SCHEMA).write.iceberg(
                    IDENTIFIER, mode=mode, expected_table_uuid=identity, expected_snapshot_id=base, commit_id=operation
                )

        seed_rows = [(1, "retained"), (2, "replaced-only-if-overwrite-wins")]
        seed = write(seed_rows, None, uuid4())
        require(seed.status == "committed" and seed.snapshot_id is not None, "Seed failed")
        base = seed.snapshot_id
        seed_keys = {entry["Key"] for entry in immutable_versions(s3, earlier)}
        checks = RecoveryChecks(staging, uploads, state, require_optimized=True)
        state.commit_first = str(operations[winner])
        state.lose_response = True
        barrier = state.post_barrier = Barrier(2)

        def contend(index: int) -> WriteReceipt | CommitUnknown | IcebergConflict:
            try:
                return write([candidate_rows[index]], base, operations[index], modes[index])
            except (CommitUnknown, IcebergConflict) as error:
                return error

        try:
            with ThreadPoolExecutor(max_workers=2) as pool:
                pending = [pool.submit(contend, index) for index in range(2)]
                outcomes = [future.result(timeout=45) for future in pending]
        finally:
            barrier.abort()
            state.post_barrier = None
            state.commit_first = None
        require(isinstance(outcomes[winner], CommitUnknown), "Chosen winner did not lose its ACK")
        require(isinstance(outcomes[loser], IcebergConflict), "Stale competing writer did not conflict")
        require(state.posts == 3 and state.conflicts == 1 and state.dropped_responses == 1, "Race counts differ")
        rejected_keys = frozenset(deleted_keys(s3)) - earlier
        # The loser removes its data file, its manifests and its manifest list.
        require(
            len(rejected_keys) == (4 if modes[loser] == "overwrite" else 3) and not rejected_keys & seed_keys,
            f"Conflict cleanup removed unexpected objects: {sorted(rejected_keys)}",
        )
        attempts = state.requests[1:]
        require(len(attempts) == 2, "Both native workers did not POST")
        require(
            all(
                next(r for r in req["requirements"] if r["type"] == "assert-ref-snapshot-id")["snapshot-id"] == base
                for req in attempts
            ),
            "Writers did not contend on the same base",
        )
        snapshots = head["metadata"]["snapshots"]
        published = head["metadata"]["current-snapshot-id"]
        rejected = next(
            req["updates"][0]["snapshot"]["snapshot-id"]
            for req in attempts
            if req["updates"][0]["snapshot"]["summary"]["repark.commit-id"] == str(operations[loser])
        )
        require(len(snapshots) == 2 and all(s["snapshot-id"] != rejected for s in snapshots), "Loser was published")
        manifest_lists = {
            urlsplit(req["updates"][0]["snapshot"]["manifest-list"]).path.lstrip("/"): req["updates"][0]["snapshot"][
                "snapshot-id"
            ]
            for req in attempts
        }
        require(
            {key for key, snapshot in manifest_lists.items() if snapshot == rejected} <= rejected_keys
            and not {key for key, snapshot in manifest_lists.items() if snapshot != rejected} & rejected_keys,
            "Conflict cleanup did not target only the rejected manifest list",
        )

        # No winner receipt or reconcile call occurs until this real successor has committed.
        successor = write([(201, "successor-before-recovery")], published, uuid4())
        require(successor.status == "committed" and successor.rows == 1, "Successor failed")
        before = deepcopy(head)
        versions_before = immutable_versions(s3, earlier | rejected_keys)
        with checks.no_publication():
            recovered = connect().reconcile(NAME, operations[winner])
            if not isinstance(recovered, WriteReceipt):
                raise RuntimeError("Winner did not reconcile to a write receipt")
            require(
                recovered.table_uuid == identity
                and recovered.commit_id == str(operations[winner])
                and recovered.snapshot_id == published
                and recovered.rows == 1
                and recovered.status == "replayed",
                "Recovered receipt differs from the winning publication",
            )
            require(
                write([candidate_rows[winner]], base, operations[winner], modes[winner]) == recovered,
                "Winner retry did not return its original receipt",
            )
            for new_base in (base, successor.snapshot_id):
                try:
                    write([candidate_rows[loser]], new_base, operations[loser], modes[loser])
                except IcebergConflict:
                    pass
                else:
                    raise RuntimeError("Rejected operation was resurrected")
            try:
                connect().reconcile(NAME, operations[loser])
            except IcebergConflict:
                pass
            else:
                raise RuntimeError("Rejected operation acquired a receipt")
            try:
                write([(candidate_rows[winner][0], "changed-payload")], base, operations[winner], modes[winner])
            except IcebergConflict:
                pass
            else:
                raise RuntimeError("Changed input reused the winner operation")
        require(
            head == before and immutable_versions(s3, earlier | rejected_keys) == versions_before,
            "Replay mutated head or object versions",
        )

        expected = ([] if winner_mode == "overwrite" else seed_rows) + [
            candidate_rows[winner],
            (201, "successor-before-recovery"),
        ]
        with Session(timeout_seconds=30, reuse_worker=False) as reader:
            catalog = connect()
            reader.register_catalog("remote", catalog)
            actual = reader.table(IDENTIFIER).orderBy("id").toArrow().to_pylist()
            require(actual == [{"id": row[0], "item": row[1]} for row in expected], "Final rows differ")
            files = catalog.files(NAME)
            require(sum(file["record_count"] for file in files) == len(expected), "Inventory row count differs")
            require(len({file["file_path"] for file in files}) == len(files), "Inventory duplicated a file")
            old = reader.read.iceberg(IDENTIFIER, snapshot_id=base).orderBy("id").toArrow().to_pylist()
            require(old == [{"id": row[0], "item": row[1]} for row in seed_rows], "Historical base changed")

        metadata = head["metadata"]
        history = metadata["snapshots"]
        require([s["sequence-number"] for s in history] == [1, 2, 3], "Sequence history differs")
        require(
            [s["snapshot-id"] for s in history] == [base, published, successor.snapshot_id], "Snapshot history differs"
        )
        require(
            history[1]["parent-snapshot-id"] == base and history[2]["parent-snapshot-id"] == published,
            "Snapshot ancestry differs",
        )
        require(
            metadata["last-sequence-number"] == 3
            and metadata["current-snapshot-id"] == successor.snapshot_id
            and metadata["refs"]["main"]["snapshot-id"] == successor.snapshot_id,
            "Metadata head differs",
        )
        require(
            [s["snapshot-id"] for s in metadata["snapshot-log"]] == [base, published, successor.snapshot_id],
            "Snapshot log differs",
        )
        with closing(sqlite3.connect(root / "iceberg-publications.db")) as db:
            journal = dict(db.execute("SELECT operation,rejected FROM publication"))
        require(
            len(journal) == 4 and sum(journal.values()) == 1 and journal[str(operations[loser])] == 1,
            "Durable journal did not preserve exactly one rejected attempt",
        )
        require(
            # Each attempt uploads a data manifest/list; overwrite also records removed seed data.
            state.posts == 4 and staging.attempts == 4 and uploads.data == 4 and uploads.manifests == 9,
            f"Unexpected publication work: posts={state.posts}, stages={staging.attempts}, "
            f"data={uploads.data}, manifests={uploads.manifests}",
        )
        require(
            not list((root / "stage").iterdir()) and not list(staging.root.glob("iceberg-publication-*")),
            "Publication scratch leaked",
        )
        return {
            "winner_mode": winner_mode,
            "winner_commit_id": str(operations[winner]),
            "loser_commit_id": str(operations[loser]),
            "rejected_snapshot_id": rejected,
            "snapshot_ids": [base, published, successor.snapshot_id],
            "receipt": asdict(recovered),
            "final_rows": len(expected),
            "historical_rows": len(seed_rows),
            "posts": state.posts,
            "conflicts": state.conflicts,
            "dropped_responses": state.dropped_responses,
            "stage_workspaces": staging.attempts,
            "data_uploads": uploads.data,
            "manifest_uploads": uploads.manifests,
            "retry_stage_workspaces": checks.retry_stage_workspaces,
            "retry_uploads": checks.retry_uploads,
            "retry_posts": checks.retry_posts,
            "object_versions": len(versions_before),
            "versions_sha256": hashlib.sha256(json.dumps(versions_before, sort_keys=True).encode()).hexdigest(),
            "rows_sha256": hashlib.sha256(json.dumps(actual, sort_keys=True).encode()).hexdigest(),
            "metadata_sha256": hashlib.sha256(json.dumps(metadata, sort_keys=True).encode()).hexdigest(),
            "successor_before_recovery": True,
            "rejected_operation_stays_rejected": True,
        }


def qualify() -> dict[str, object]:
    cases = []
    with TemporaryDirectory(prefix="repark-rest-contention-") as work:
        for winner in ("append", "overwrite"):
            with moto_s3() as (endpoint, uploads):
                cases.append(run_case(Path(work) / winner, endpoint, uploads, winner))
    return {
        "passed": True,
        "repark_version": version("repark-dotnet"),
        "catalog": "loopback-rest",
        "storage": "moto-versioned-s3",
        "cases": cases,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    print(json.dumps(qualify(), sort_keys=True))


if __name__ == "__main__":
    main()
