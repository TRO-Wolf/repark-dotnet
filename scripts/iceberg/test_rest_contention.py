"""Check real destructive REST contention and fail-closed version evidence."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from qualify_rest_contention import immutable_versions, qualify, run_case
from recovery_observers import UploadAttempts


def test_external_endpoint_is_rejected_before_creating_fixture(tmp_path: Path) -> None:
    root = tmp_path / "unused"
    with pytest.raises(RuntimeError, match="loopback"):
        run_case(root, "https://s3.amazonaws.com", UploadAttempts(), "overwrite")
    assert not root.exists()


def test_native_append_overwrite_contention_recovers_only_the_winner() -> None:
    report = qualify()
    assert report["passed"] is True
    cases = report["cases"]
    assert isinstance(cases, list)
    assert [case["winner_mode"] for case in cases] == ["append", "overwrite"]
    assert [case["final_rows"] for case in cases] == [4, 2]
    for case in cases:
        assert case["posts"] == 4 and case["conflicts"] == 1 and case["dropped_responses"] == 1
        assert case["retry_stage_workspaces"] == case["retry_uploads"] == case["retry_posts"] == 0
        assert case["receipt"]["status"] == "replayed"
        assert case["receipt"]["snapshot_id"] == case["snapshot_ids"][1]
        assert case["rejected_snapshot_id"] not in case["snapshot_ids"]


@pytest.mark.parametrize("damage", ["duplicate", "delete", "null", "old", "truncated", "empty"])
def test_object_version_evidence_rejects_mutation_or_incomplete_proof(damage: str) -> None:
    class Objects:
        def list_object_versions(self, *, Bucket: str) -> dict[str, Any]:
            entry = {"Key": "data.parquet", "VersionId": "v1", "ETag": "digest", "Size": 4, "IsLatest": True}
            result: dict[str, Any] = {"Versions": [entry]}
            if damage == "duplicate":
                result["Versions"].append({**entry, "VersionId": "v2"})
            elif damage == "delete":
                result["DeleteMarkers"] = [{"Key": "data.parquet"}]
            elif damage == "null":
                entry["VersionId"] = "null"
            elif damage == "old":
                entry["IsLatest"] = False
            elif damage == "truncated":
                result["IsTruncated"] = True
            elif damage == "empty":
                result["Versions"] = []
            return result

    with pytest.raises(RuntimeError):
        immutable_versions(Objects())
