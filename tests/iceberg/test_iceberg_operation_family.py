"""Public recovery must distinguish SQL MERGE authority from other data receipts."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from repark_dotnet import _transport
from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, NativeCatalog, s3_storage
from repark_dotnet.spark.sql import SparkSession

_NAME = "lab.orders"
_TABLE = "local." + _NAME


@pytest.mark.parametrize("noop", [False, True])
def test_reserved_uuid_rejects_append_and_allows_only_sql_merge(tmp_path: Path, noop: bool) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", catalog)
        spark.range(3).writeTo(_TABLE).create()
        before = catalog.inspect(_NAME)
        operation, table = uuid4(), before["uuid"]
        assert catalog.reserve_merge(_NAME, operation, expected_table_uuid=table).status == "reserved"
        with pytest.raises(IcebergConflict):
            spark.range(3, 5).writeTo(_TABLE).option("repark.commit-id", str(operation)).append()
        assert catalog.inspect(_NAME) == before
        assert catalog.lookup_merge(_NAME, operation, expected_table_uuid=table).status == "reserved"
        spark.range(3, 3 if noop else 4).createOrReplaceTempView("source")
        spark.sql(
            f"MERGE INTO {_TABLE} t USING source s ON t.id = s.id WHEN NOT MATCHED THEN INSERT *",
            commit_id=operation,
            expected_table_uuid=table,
        )
        recovered = catalog.lookup_merge(_NAME, operation, expected_table_uuid=table)
        assert recovered.status == "committed" and recovered.receipt is not None
        assert recovered.receipt.rows == (0 if noop else 1)
        assert (recovered.receipt.snapshot_id == before["snapshot_id"]) == noop
        assert spark.table(_TABLE).count() == (3 if noop else 4)
        other = uuid4()
        spark.range(8, 9).writeTo(_TABLE).option("repark.commit-id", str(other)).append()
        assert catalog.lookup_merge(_NAME, other, expected_table_uuid=table).status == "conflict"
        assert catalog.lookup_merge(_NAME, operation, expected_table_uuid=table) == recovered


def _catalog(tmp_path: Path) -> NativeCatalog:
    return NativeCatalog.rest(
        "http://127.0.0.1:1/",
        warehouse="s3://fixture/prefix",
        storage=s3_storage(
            endpoint="http://127.0.0.1:2",
            region="us-east-1",
            allowed_locations=["s3://fixture/prefix/"],
            scratch_directory=tmp_path,
        ),
        write_namespaces=["lab"],
    )


@pytest.mark.parametrize(
    "fault", ["operation", "table", "snapshot", "claim", "latest", "digest", "duplicate", "size", "state", "outside"]
)
def test_invalid_upload_observation_never_becomes_proof_or_triggers_a_write(
    tmp_path: Path, fault: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    operation, identity = str(uuid4()), str(uuid4())
    calls: list[str] = []
    root = "s3://fixture/prefix/lab/orders"
    version: dict[str, Any] = {"versionId": "v1", "isLatest": True, "state": "matched", "length": 3, "sha256": "a" * 64}
    item: dict[str, Any] = {
        "location": root + "/data/x",
        "expectedBytes": 3,
        "expectedSha256": "a" * 64,
        "versions": [version],
    }
    attempt = {"attemptId": str(uuid4()), "state": "claimed", "objects": [item]}
    response: dict[str, Any] = {
        "operationId": operation,
        "tableUuid": identity,
        "tableLocation": root,
        "verifiedSnapshotId": 42,
        "publication": "verified",
        "attempts": [attempt],
    }

    def observe(request: dict[str, Any]) -> str:
        calls.append(request["action"])
        return json.dumps(response)

    monkeypatch.setattr(_transport, "text_result", observe)
    catalog = _catalog(tmp_path)
    good = catalog.inspect_uploads(_NAME, operation, expected_table_uuid=identity)
    assert good.verified_snapshot_id == 42 and good.attempts[0].objects[0].versions[0].state == "matched"
    match fault:
        case "operation":
            response["operationId"] = str(uuid4())
        case "table":
            response["tableUuid"] = str(uuid4())
        case "snapshot":
            response["verifiedSnapshotId"] = True
        case "claim":
            response.update(publication="absent", verifiedSnapshotId=None)
        case "latest":
            version["isLatest"] = False
        case "digest":
            version["sha256"] = "b" * 64
        case "duplicate":
            response["attempts"].append(attempt)
        case "size":
            version["length"] = 4
        case "state":
            version["state"] = "delete"
        case "outside":
            item["location"] = root + "-other/data/x"
    with pytest.raises(CommitUnknown):
        catalog.inspect_uploads(_NAME, operation, expected_table_uuid=identity)
    assert calls == ["icebergInspectUploads"] * 2
