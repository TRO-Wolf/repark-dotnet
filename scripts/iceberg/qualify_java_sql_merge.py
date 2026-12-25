"""Explicit offline SQL MERGE qualification against Java Iceberg and versioned Moto S3.

Invoke through qualify_java_catalog.py --sql-merge. The Java transport delegates
parsing, optimistic validation and durable JDBC commits to Apache Iceberg. Its
fault controls include schema races, lost replies and optional process interruption.
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import time
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import asdict, dataclass, field
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path
from typing import Any
from urllib.request import Request, urlopen
from uuid import UUID, uuid4

import pytest
from qualify_java_catalog import JAVA, classpath
from recovery_observers import StagingObserver, UploadAttempts, moto_s3
from repark_dotnet import QueryError, Session
from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, WriteReceipt
from repark_dotnet.spark.sql import SparkSession
from rest_fixture import IDENTIFIER, NAME, SCHEMA, FixtureBucket, host_grant, require_loopback, versioned_bucket

_SQL = (
    f"MERGE INTO {IDENTIFIER} AS t USING changes AS s ON t.id = s.id "
    "WHEN MATCHED AND s.item = 'drop' THEN DELETE "
    "WHEN MATCHED THEN UPDATE SET item = s.item "
    "WHEN NOT MATCHED THEN INSERT (id, item) VALUES (s.id, s.item)"
)
_NOOP = (
    f"MERGE INTO {IDENTIFIER} AS t USING changes AS s ON t.id = s.id "
    "WHEN MATCHED AND s.id < 0 THEN UPDATE SET item = s.item"
)
Rows = list[tuple[int | None, str | None]]


def _control(uri: str, path: str, *, post: bool = False) -> dict[str, Any]:
    require_loopback(uri)
    request = Request(uri + "fixture/" + path, data=b"" if post else None, method="POST" if post else "GET")
    with urlopen(request, timeout=10) as response:
        return dict(json.load(response))


def _versions(s3: FixtureBucket) -> tuple[tuple[str, str, str, bool], ...]:
    response = s3.list_object_versions(Bucket="repark-lab")
    assert not response.get("IsTruncated"), "Fixture object inventory exceeded a single bounded page"
    assert not response.get("DeleteMarkers"), "Qualification deleted an S3 object version"
    return tuple(sorted((v["Key"], v["VersionId"], v["ETag"], v["IsLatest"]) for v in response.get("Versions", [])))


@dataclass
class Evidence:
    uri: str
    s3: FixtureBucket
    staging: StagingObserver
    uploads: UploadAttempts
    retries: int = 0
    expectations: list[str] = field(default_factory=list)
    receipts: list[dict[str, object]] = field(default_factory=list)

    @contextmanager
    def no_publication(self) -> Iterator[None]:
        before = (_versions(self.s3), self.staging.attempts, self.uploads.total, _control(self.uri, "state")["posts"])
        yield
        after = (_versions(self.s3), self.staging.attempts, self.uploads.total, _control(self.uri, "state")["posts"])
        assert after == before, "Replay or rejected input staged, uploaded, posted or changed object versions"
        self.retries += 1

    def retain(self, receipt: WriteReceipt, operation: UUID, rows: Rows, *, noop: bool = False) -> None:
        assert receipt.snapshot_id is not None and receipt.commit_id == str(operation)
        expected = "|".join(
            sorted(
                f"{key if key is not None else 'null'}={value if value is not None else 'null'}" for key, value in rows
            )
        )
        kind = "append" if not self.expectations or noop else "overwrite"
        self.expectations.append(
            f"{receipt.snapshot_id}\t{kind}\t{operation}\t{expected}\t{'noop' if noop else 'change'}"
        )
        self.receipts.append(asdict(receipt))


def _rows(spark: SparkSession, rows: Rows) -> None:
    assert Counter(map(tuple, spark.table(IDENTIFIER).select("id", "item").collect())) == Counter(rows)


def _verify_abandoned_upload(
    root: Path, s3: FixtureBucket, operation: UUID, identity: str, key: str, version_id: str
) -> str:
    """Verify exactly the retained version against independent, durable pre-PUT evidence."""
    journal = (root / "iceberg-publications.db").as_uri() + "?mode=ro"
    with closing(sqlite3.connect(journal, uri=True)) as db:
        ((attempt, value),) = db.execute(
            "SELECT attempt, plan FROM upload_plan WHERE operation=? AND abandoned=1", (str(operation),)
        )
        assert not db.execute("SELECT 1 FROM publication WHERE operation=?", (str(operation),)).fetchall()
    checksum, payload = value.split(":", 1)
    assert sha256(payload.encode()).hexdigest() == checksum
    plan = json.loads(payload)
    assert plan["TableUuid"] == identity and plan["AttemptId"] == attempt and plan["OperationId"] == str(operation)
    location = "s3://repark-lab/" + key
    assert location.endswith(".parquet") and any(obj["Location"].endswith(".avro") for obj in plan["Objects"])
    (entry,) = (obj for obj in plan["Objects"] if obj["Location"] == location)
    with closing(s3.get_object(Bucket="repark-lab", Key=key, VersionId=version_id)["Body"]) as stream:
        data = stream.read()
    assert entry["Length"] == len(data) and entry["Sha256"] == sha256(data).hexdigest()
    return location


def _exercise(root: Path, endpoint: str, evidence: Evidence, identity: str) -> dict[str, object]:
    initial: Rows = [(1, "café"), (1, "duplicate"), (2, None), (None, "unknown")]
    merged: Rows = [(1, "東京"), (1, "東京"), (None, "unknown"), (3, "new"), (None, "null-source")]
    lost_rows: Rows = [(1, "recovered"), (1, "recovered"), (None, "unknown"), (3, "new"), (None, "null-source")]
    final_rows: Rows = [*lost_rows, (4, "later")]
    scratch = root / "spill"
    scratch.mkdir()
    with host_grant(root, endpoint, evidence.uri, identity, evidence.staging.root) as connect:
        catalog = connect()
        seed_id = uuid4()
        with Session(timeout_seconds=30) as session:
            session.register_catalog("remote", catalog)
            seed = session.createDataFrame(initial, SCHEMA).write.iceberg(
                IDENTIFIER, mode="append", expected_table_uuid=identity, expected_snapshot_id=None, commit_id=seed_id
            )
        evidence.retain(seed, seed_id, initial)
        builder = (
            SparkSession.builder.config("repark.maxStateRows", 64)
            .config("repark.maxMemoryBytes", 64 << 20)
            .config("repark.maxSpillBytes", 8 << 20)
            .config("repark.spillDirectory", str(scratch))
        )
        with builder.create() as spark:
            spark.register_catalog("remote", catalog)
            pinned = spark.table(IDENTIFIER)

            def source(rows: Sequence[tuple[int | None, str | None]]) -> None:
                spark.createDataFrame(rows, SCHEMA).createOrReplaceTempView("changes")

            def receipt(operation: UUID) -> WriteReceipt:
                result = connect().reconcile(NAME, operation)
                assert isinstance(result, WriteReceipt)
                return result

            def sql(statement: str, operation: UUID) -> None:
                result = spark.sql(statement, commit_id=operation, expected_table_uuid=identity)
                assert result.columns == [] and result.collect() == [] and result.count() == 0

            source([(1, "東京"), (2, "drop"), (3, "new"), (None, "null-source")])
            first_id = uuid4()
            before = set(_versions(evidence.s3))
            posts = _control(evidence.uri, "state")["posts"]
            evidence.uploads.deny_next_manifest = True
            with pytest.raises(QueryError):
                sql(_SQL, first_id)
            assert evidence.uploads.denied_manifests == 1
            assert catalog.inspect(NAME)["snapshot_id"] == seed.snapshot_id
            assert _control(evidence.uri, "state")["posts"] == posts
            (stranded,) = set(_versions(evidence.s3)) - before
            orphan = _verify_abandoned_upload(root, evidence.s3, first_id, identity, stranded[0], stranded[1])
            observed = catalog.inspect_uploads(NAME, first_id, expected_table_uuid=identity)
            assert observed.publication == "absent" and observed.verified_snapshot_id is None
            (attempt,) = observed.attempts
            assert attempt.state == "abandoned"
            (uploaded,) = (item for item in attempt.objects if item.versions)
            assert uploaded.location == orphan
            (version_entry,) = uploaded.versions
            assert version_entry.version_id == stranded[1] and version_entry.state == "matched"
            assert len(attempt.objects) > 1
            sql(_SQL, first_id)
            assert stranded in _versions(evidence.s3)
            assert all(file["file_path"] != orphan for file in catalog.files(NAME))
            first = receipt(first_id)
            assert first.rows == 5 and first.status == "replayed"
            recovered = connect().inspect_uploads(NAME, first_id, expected_table_uuid=identity)
            assert recovered.publication == "verified" and recovered.verified_snapshot_id == first.snapshot_id
            assert recovered.attempts == observed.attempts
            evidence.retain(first, first_id, merged)
            _rows(spark, merged)

            source([(999, "ignored")])
            noop_id = uuid4()
            before_files, before_data = catalog.files(NAME), evidence.uploads.data
            sql(_NOOP, noop_id)
            noop = receipt(noop_id)
            assert noop.status == "unchanged" and noop.rows == 0
            assert catalog.files(NAME) == before_files and evidence.uploads.data == before_data
            evidence.retain(noop, noop_id, merged, noop=True)
            with evidence.no_publication():
                sql(_NOOP, noop_id)
                assert connect().reconcile(NAME, noop_id) == noop

            # The fixture's Java writer commits a new schema after native planning and before its POST applies.
            source([(1, "stale")])
            prior = catalog.inspect(NAME)
            _control(evidence.uri, "race-schema", post=True)
            with pytest.raises(IcebergConflict):
                sql(_SQL, uuid4())
            after = catalog.inspect(NAME)
            assert after["snapshot_id"] == prior["snapshot_id"] and after["history"] == prior["history"]
            assert after["schema_id"] != prior["schema_id"] and after["uuid"] == prior["uuid"]
            assert _control(evidence.uri, "state")["conflicts"] == 1
            _rows(spark, merged)

            # Lost acknowledgement occurs only after Apache Iceberg has durably returned from its JDBC commit.
            lost_id = uuid4()
            source([(1, "recovered")])
            _control(evidence.uri, "lose-ack", post=True)
            with pytest.raises(CommitUnknown):
                sql(_SQL, lost_id)
            with evidence.no_publication():
                original = receipt(lost_id)
                sql(_SQL, lost_id)
                assert connect().reconcile(NAME, lost_id) == original
            assert original.status == "replayed" and original.rows == 2
            evidence.retain(original, lost_id, lost_rows)
            _rows(spark, lost_rows)

            later_id = uuid4()
            source([(4, "later")])
            sql(_SQL, later_id)
            later = receipt(later_id)
            evidence.retain(later, later_id, final_rows)
            assert later.snapshot_id != original.snapshot_id
            source([(1, "recovered")])
            with evidence.no_publication():
                sql(_SQL, lost_id)
                assert connect().reconcile(NAME, lost_id) == original
            for statement, incoming in (
                (_SQL.replace("item = s.item", "item = t.item"), [(1, "recovered")]),
                (_SQL, [(1, "changed input")]),
            ):
                source(incoming)
                with evidence.no_publication(), pytest.raises(IcebergConflict):
                    sql(statement, lost_id)
            # Exercise the native staging admission bound against the real remote table.
            # This strict protocol call carries the same SQL clause as the public path.
            head = catalog.inspect(NAME)
            limited = spark.createDataFrame([(4, "bounded")], SCHEMA)
            with evidence.no_publication(), pytest.raises(QueryError, match="(?i)limit|exceed|staging"):
                catalog._row_mutation(
                    limited._frame,
                    ("lab", "orders"),
                    mode="sqlMerge",
                    merge_clause=_SQL.split(" ON ", 1)[1],
                    target_alias="t",
                    source_alias="s",
                    commit_id=uuid4(),
                    expected_table_uuid=identity,
                    expected_snapshot_id=head["snapshot_id"],
                    expected_schema_id=head["schema_id"],
                    expected_spec_id=head["spec_id"],
                    require_expected_snapshot=True,
                    max_stage_bytes=1,
                )
            _rows(spark, final_rows)
            assert Counter(map(tuple, pinned.collect())) == Counter(initial)
            assert Counter(
                map(tuple, spark.read.iceberg(IDENTIFIER, snapshot_id=seed.snapshot_id).select("id", "item").collect())
            ) == Counter(initial)
            assert len(catalog.snapshots(NAME)) == len(evidence.expectations) == 5
        assert not list(scratch.iterdir())
        assert not list((root / "stage").iterdir())
        assert not list(evidence.staging.root.glob("iceberg-publication-*"))
    (root / "expectations.tsv").write_text("\n".join(evidence.expectations) + "\n")
    state = _control(evidence.uri, "state")
    assert state["posts"] == 6 and state["dropped"] == state["conflicts"] == 1
    versions = _versions(evidence.s3)
    assert len({entry[0] for entry in versions}) == len(versions) <= 40, "Publication overwrote or amplified S3 keys"
    assert evidence.staging.attempts <= 7 and evidence.uploads.data <= 6 and evidence.uploads.manifests <= 16, (
        evidence.staging.attempts,
        evidence.uploads,
    )
    return {
        "passed": True,
        "repark_version": version("repark-dotnet"),
        "catalog": "Apache Iceberg 1.10.0 JdbcCatalog",
        "storage": "Moto versioned S3",
        "public_sql_merge": True,
        "manifest_denials": evidence.uploads.denied_manifests,
        "abandoned_version_verified": True,
        "posts_before_failed_upload_retry": 0,
        "java_schema_races": 1,
        "snapshots": len(evidence.expectations),
        "current_rows": len(final_rows),
        "historical_rows": len(initial),
        "noop_preserved_data_files": True,
        "original_receipt_after_successor": asdict(original),
        "receipts": evidence.receipts,
        "retry_checks": evidence.retries,
        "retry_posts": 0,
        "retry_puts": 0,
        "retry_stage_workspaces": 0,
        "native_stage_byte_limit_rejected_before_publication": True,
        "data_puts": evidence.uploads.data,
        "manifest_puts": evidence.uploads.manifests,
        "object_versions": len(versions),
        "stage_workspaces": evidence.staging.attempts,
        "limits": {"java_heap_bytes": 512 << 20, "state_rows": 64, "memory_bytes": 64 << 20, "spill_bytes": 8 << 20},
        **state,
    }


def run_sql_merge(
    root: Path, jars: Path, exercise: Callable[[Path, str, Evidence, str], dict[str, object]] = _exercise
) -> dict[str, object]:
    if not __debug__:
        raise RuntimeError("Run qualification with Python assertions enabled")
    cp = classpath(jars)
    subprocess.run(
        [
            "javac",
            "-proc:none",
            "-cp",
            cp,
            "-d",
            str(root),
            str(JAVA / "SqlMergeCatalog.java"),
            str(JAVA / "SelectiveMerge.java"),
        ],
        check=True,
        timeout=60,
    )
    with moto_s3() as (endpoint, uploads), StagingObserver(root / "native-tmp") as staging:
        s3 = versioned_bucket(endpoint)
        with subprocess.Popen(
            [
                "java",
                "-Xmx512m",
                "-XX:ActiveProcessorCount=3",
                "-cp",
                str(root) + os.pathsep + cp,
                "SqlMergeCatalog",
                endpoint,
            ],
            cwd=root,
            stdin=subprocess.PIPE,
        ) as server:
            try:
                deadline = time.monotonic() + 60
                ready = root / "ready"
                while not ready.exists():
                    if server.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError("Java SQL MERGE catalog did not start")
                    time.sleep(0.05)
                port, identity = ready.read_text().split()
                evidence = Evidence(f"http://127.0.0.1:{int(port)}/", s3, staging, uploads)
                report = exercise(root, endpoint, evidence, identity)
                server.communicate(b"V", timeout=60)
                if server.returncode != 0:
                    raise RuntimeError(f"Independent Java SQL MERGE reader exited with {server.returncode}")
                current_id = evidence.expectations[-1].split("\t")[0]
                assert (root / "verified").read_text().split() == [identity, current_id]
                requests = [json.loads(line) for line in (root / "requests.jsonl").read_text().splitlines()]
                assert len(requests) == report["posts"]
                required = {
                    "assert-table-uuid",
                    "assert-ref-snapshot-id",
                    "assert-current-schema-id",
                    "assert-default-spec-id",
                    "assert-default-sort-order-id",
                }
                assert all({item["type"] for item in request["requirements"]} == required for request in requests)
                report["independent_java_current_and_historical_reads"] = True
                report["all_post_preconditions_verified"] = True
                return report
            finally:
                if server.poll() is None:
                    server.kill()
                    server.wait(timeout=10)
