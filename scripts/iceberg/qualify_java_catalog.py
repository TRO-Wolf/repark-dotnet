"""Exercise native REST writes through Apache Iceberg's Java handlers and a fresh JDBC catalog."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import time
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import pytest
from recovery_observers import UploadAttempts, moto_s3
from repark_dotnet import Session
from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, WriteReceipt
from rest_fixture import IDENTIFIER, NAME, SCHEMA, host_grant, versioned_bucket

JAVA = Path(__file__).resolve().parent / "java"


def classpath(jars: Path) -> str:
    paths: list[str] = []
    for line in (JAVA / "qualification.sha256").read_text().splitlines():
        digest, artifact = line.split()
        name = Path(artifact).name
        path = (jars / name).resolve(strict=True)
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                raise ValueError(f"Unexpected digest for {name}")
        paths.append(str(path))
    return os.pathsep.join(paths)


def exercise(root: Path, endpoint: str, uploads: UploadAttempts, uri: str, identity: str) -> tuple[int, int]:
    with host_grant(root, endpoint, uri, identity, root) as connect, Session(timeout_seconds=30) as session:
        session.register_catalog("remote", connect())
        original = session.createDataFrame([(1, "café"), (1, "café"), (2, None)], SCHEMA)
        operation = uuid4()

        def append() -> WriteReceipt:
            return original.write.iceberg(
                IDENTIFIER, mode="append", expected_table_uuid=identity, expected_snapshot_id=None, commit_id=operation
            )

        with pytest.raises(CommitUnknown):
            append()
        first = connect().reconcile(NAME, operation)
        assert isinstance(first, WriteReceipt) and first.status == "replayed" and first.rows == 3
        assert session.table(IDENTIFIER).toArrow().equals(original.toArrow())
        replacement = session.createDataFrame([(3, "東京")], SCHEMA)
        last = replacement.write.iceberg(
            IDENTIFIER,
            mode="overwrite",
            expected_table_uuid=identity,
            expected_snapshot_id=first.snapshot_id,
            commit_id=uuid4(),
        )
        before = (uploads.data, uploads.manifests)
        assert append() == first
        with pytest.raises(IcebergConflict):
            replacement.write.iceberg(
                IDENTIFIER,
                mode="append",
                expected_table_uuid=identity,
                expected_snapshot_id=first.snapshot_id,
                commit_id=uuid4(),
            )
        assert before == (uploads.data, uploads.manifests)
        assert session.table(IDENTIFIER).toArrow().equals(replacement.toArrow())
        assert first.snapshot_id is not None and last.snapshot_id is not None
        assert last.status == "committed" and last.rows == 1 and first.snapshot_id != last.snapshot_id
        return first.snapshot_id, last.snapshot_id


def run(root: Path, jars: Path) -> dict[str, int | str]:
    if not __debug__:
        raise RuntimeError("Run qualification with Python assertions enabled")
    cp = classpath(jars)
    subprocess.run(
        ["javac", "-proc:none", "-cp", cp, "-d", str(root), str(JAVA / "QualificationCatalog.java")],
        check=True,
        timeout=60,
    )
    with moto_s3() as (endpoint, uploads):
        versioned_bucket(endpoint)
        with subprocess.Popen(
            [
                "java",
                "-Xmx512m",
                "-XX:ActiveProcessorCount=3",
                "-cp",
                str(root) + os.pathsep + cp,
                "QualificationCatalog",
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
                        raise RuntimeError("Java catalog did not start")
                    time.sleep(0.05)
                port, identity = ready.read_text().split()
                ids = exercise(root, endpoint, uploads, f"http://127.0.0.1:{int(port)}/", identity)
                server.communicate(b"V", timeout=60)
                if server.returncode != 0:
                    raise RuntimeError(f"Independent reader exited with {server.returncode}")
                assert (root / "verified").read_text().split() == [identity, *map(str, ids)]
            finally:
                if server.poll() is None:
                    server.kill()
                    server.wait(timeout=10)
        return {
            "repark_version": version("repark-dotnet"),
            "catalog": "Apache Iceberg 1.10.0 JdbcCatalog",
            "storage": "Moto S3",
            "posts": 2,
            "snapshots": 2,
            "historical_rows": 3,
            "current_rows": 1,
            "data_puts": uploads.data,
            "manifest_puts": uploads.manifests,
            "lost_acknowledgements": 1,
            "replay_puts": 0,
            "stale_conflicts": 1,
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jars", type=Path, required=True)
    parser.add_argument("--sql-merge", action="store_true", help="Qualify public native REST SQL MERGE independently")
    args = parser.parse_args()
    with TemporaryDirectory() as directory:
        if args.sql_merge:
            from qualify_java_sql_merge import run_sql_merge

            result = run_sql_merge(Path(directory), args.jars)
        else:
            result = dict(run(Path(directory), args.jars))
        print(json.dumps(result, sort_keys=True))
