"""Typed observations from the native read-only REST upload inspector."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal
from uuid import UUID

from .. import _transport
from ._types import CommitUnknown, IcebergConflict


@dataclass(frozen=True)
class RestObjectVersion:
    version_id: str
    is_latest: bool
    state: Literal["matched", "size-mismatch", "digest-mismatch", "unversioned", "delete-marker", "over-budget"]
    length: int | None
    sha256: str | None


@dataclass(frozen=True)
class RestUploadObject:
    location: str
    expected_bytes: int
    expected_sha256: str
    versions: tuple[RestObjectVersion, ...]


@dataclass(frozen=True)
class RestUploadAttempt:
    attempt_id: str
    state: Literal["unclaimed", "abandoned", "claimed"]
    objects: tuple[RestUploadObject, ...]


@dataclass(frozen=True)
class RestUploadInventory:
    """Journal, snapshot and version observations never grant permission to delete or publish."""

    operation_id: str
    table_uuid: str
    table_location: str
    publication: Literal["absent", "rejected", "unresolved", "verified"]
    verified_snapshot_id: int | None
    attempts: tuple[RestUploadAttempt, ...]


def _require(ok: bool) -> None:
    if not ok:
        raise ValueError("Invalid upload inventory")


def _digest(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("Invalid SHA-256 digest")
    return value


def _size(value: object) -> int:
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError("Invalid size")
    return value


def _objects(items: object) -> list[dict[str, Any]]:
    if not isinstance(items, list) or not all(isinstance(i, dict) for i in items):
        raise ValueError("Invalid inventory entries")
    return items


def _object(item: dict[str, Any], root: str) -> RestUploadObject:
    location = item["location"]
    _require(isinstance(location, str) and location.startswith(root + "/"))
    size, digest = _size(item["expectedBytes"]), _digest(item["expectedSha256"])
    versions: list[RestObjectVersion] = []
    seen: set[str] = set()
    for version in _objects(item["versions"]):
        key, latest, state = version["versionId"], version["isLatest"], version["state"]
        _require(isinstance(key, str) and 0 < len(key) <= 1024 and key not in seen and type(latest) is bool)
        seen.add(key)
        length, sha = version["length"], version["sha256"]
        if state == "delete-marker":
            _require(length is None and sha is None)
        else:
            length = _size(length)
            _require((key == "null") == (state == "unversioned"))
            if state in ("matched", "digest-mismatch"):
                _require(length == size and (_digest(sha) == digest) == (state == "matched"))
            elif state in ("unversioned", "size-mismatch", "over-budget"):
                _require(sha is None and (state == "unversioned" or (length == size) == (state == "over-budget")))
            else:
                raise ValueError("Unknown version state")
        versions.append(RestObjectVersion(key, latest, state, length, sha))
    _require(not versions or sum(v.is_latest for v in versions) == 1)
    return RestUploadObject(location, size, digest, tuple(versions))


def inspect_uploads(
    request: dict[str, Any], operation: str, table_uuid: str, *, env: Mapping[str, str] | None = None
) -> RestUploadInventory:
    try:
        raw = _transport.text_result(request, env=env) if env is not None else _transport.text_result(request)
        result = json.loads(raw)
        _require(isinstance(result, dict) and result["operationId"] == operation and result["tableUuid"] == table_uuid)
        root = result["tableLocation"]
        _require(isinstance(root, str) and root.startswith("s3://") and not root.endswith("/"))
        publication, snapshot = result["publication"], result["verifiedSnapshotId"]
        _require(publication in ("verified", "absent", "rejected", "unresolved"))
        _require(_size(snapshot) > 0 if publication == "verified" else snapshot is None)
        attempts: list[RestUploadAttempt] = []
        ids: set[str] = set()
        for attempt in _objects(result["attempts"]):
            key, state = attempt["attemptId"], attempt["state"]
            _require(isinstance(key, str) and key not in ids and str(UUID(key)) == key and UUID(key).int != 0)
            ids.add(key)
            _require(state in ("claimed", "abandoned", "unclaimed"))
            objects = tuple(_object(o, root) for o in _objects(attempt["objects"]))
            _require(bool(objects) and len({o.location for o in objects}) == len(objects))
            attempts.append(RestUploadAttempt(key, state, objects))
        _require(sum(a.state == "claimed" for a in attempts) <= int(publication != "absent"))
        return RestUploadInventory(operation, table_uuid, root, publication, snapshot, tuple(attempts))
    except _transport.QueryError as error:
        if error.code == "iceberg_conflict":
            raise IcebergConflict(str(error)) from error
        if error.code == "iceberg_commit_unknown":
            raise CommitUnknown(f"Unverified journal for {operation}") from error
        raise
    except (KeyError, ValueError, TypeError, OSError) as error:
        raise CommitUnknown(f"Unverified REST inventory for {operation}") from error
