"""Verify native mutation outcomes and fence ambiguous transport failures."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any
from uuid import UUID, uuid4

from .. import _transport, diagnostics
from ._types import (
    CommitReceipt,
    CommitStatus,
    CommitUnknown,
    CompactionReceipt,
    FormatUpgradeReceipt,
    IcebergConflict,
    MergeFenceResult,
    MergeLookupResult,
    MergeReceipt,
    MergeReservationResult,
    PartitionReceipt,
    RefReceipt,
    SchemaReceipt,
    SortOrderReceipt,
    WriteReceipt,
)


class _MissingReceipt(CommitUnknown):
    """The native host returned no receipt, rather than an invalid receipt."""


_KINDS = {
    "icebergMerge": "merge",
    "icebergWrite": "data",
    "icebergWriteChecked": "data",
    "icebergRowMutation": "data",
    "icebergCreateEmpty": "data",
    "icebergReplaceTable": "data",
    "icebergEvolve": "schema",
    "icebergPartition": "partition",
    "icebergProperties": "properties",
    "icebergCompact": "compaction",
    "icebergFormatUpgrade": "format",
    "icebergRef": "ref",
    "icebergDelete": "delete",
    "icebergSortOrder": "sort",
}
_COUNTS = ("inserted", "updated", "deleted", "unchangedRows")


def _count(value: object, bits: int = 63) -> int:
    if type(value) is not int or not 0 <= value < 2**bits:
        raise ValueError("Expected a nonnegative bounded Iceberg receipt count")
    return value


def _table_uuid(value: object) -> str:
    if not isinstance(value, str) or UUID(value).int == 0:
        raise ValueError("Expected a nonempty Iceberg table UUID")
    return value


def _validated_receipt(
    request: dict[str, Any], result: dict[str, Any], operation: str, context: str | None = None
) -> CommitReceipt | MergeReceipt:
    """Validate the wire contract before constructing any trusted public receipt.

    Older data receipts may omit the optional count/context extensions. A known
    epoch still requires its context, and a MERGE/compaction requires its counts.
    Both flags may be true when replaying an unchanged operation.
    """
    if result["operationId"] != operation:
        raise CommitUnknown(f"No matching Iceberg receipt for {operation}")
    uuid = _table_uuid(result["tableUuid"])
    if request.get("expectedTableUuid") is not None and uuid != request["expectedTableUuid"]:
        raise ValueError("Iceberg receipt belongs to a different table")
    kind = result["kind"]
    expected_kind = request.get("expectedReceiptKind", _KINDS.get(request["action"]))
    if not isinstance(kind, str) or kind not in {
        "data",
        "merge",
        "schema",
        "partition",
        "properties",
        "compaction",
        "format",
        "ref",
        "delete",
        "sort",
    }:
        raise ValueError("Unrecognized Iceberg receipt kind")
    if expected_kind is not None and kind != expected_kind:
        raise ValueError("Unexpected Iceberg receipt kind")
    supplied_context = result.get("contextSha256")
    if supplied_context is not None and (
        not isinstance(supplied_context, str)
        or len(supplied_context) != 64
        or any(char not in "0123456789abcdefABCDEF" for char in supplied_context)
    ):
        raise ValueError("Invalid Iceberg receipt context")
    if context is not None:
        if supplied_context is None:
            raise ValueError("Missing Iceberg epoch receipt context")
        if supplied_context != context:
            raise IcebergConflict("The recovered operation belongs to a different epoch")
    unchanged, replayed = result["unchanged"], result["replayed"]
    if type(unchanged) is not bool or type(replayed) is not bool:
        raise ValueError("Invalid Iceberg receipt flags")
    status: CommitStatus = "unchanged" if unchanged else "replayed" if replayed else "committed"
    rows = _count(result["rows"], 31 if kind in {"schema", "partition", "sort"} else 63)
    snapshot = result["snapshotId"]
    if snapshot is not None and (type(snapshot) is not int or not 0 < snapshot < 2**63):
        raise ValueError("Invalid Iceberg receipt snapshot")
    if request["action"] == "icebergCreateEmpty" or request.get("mode") == "createEmpty":
        if snapshot is not None or rows or unchanged:
            raise ValueError("Invalid empty-table creation receipt")
    if snapshot is None and kind in {"data", "merge", "compaction", "delete"}:
        # Empty-table creation and no-ops on a table with no data snapshot are
        # legitimate. A reconciled legacy data receipt may describe either.
        empty_creation = (
            kind == "data"
            and context is None
            and (
                request["action"] in {"icebergReconcile", "icebergCreateEmpty"} or request.get("mode") == "createEmpty"
            )
        )
        if (not unchanged and not empty_creation) or rows != 0:
            raise ValueError("Missing Iceberg data snapshot")
    if request.get("mode") == "sqlMerge" and "remote" in request and snapshot is None and not unchanged:
        raise ValueError("Missing REST SQL MERGE snapshot")
    base_known = "expectedSnapshotId" in request and (
        request.get("requireExpectedSnapshot") is True
        or request["expectedSnapshotId"] is not None
        or kind in {"schema", "partition", "sort", "properties", "compaction", "merge"}
    )
    if base_known and "remote" not in request:
        base = request["expectedSnapshotId"]
        if kind in {"schema", "partition", "sort", "properties"} or unchanged:
            if snapshot != base:
                raise ValueError("Iceberg receipt changed a preserved snapshot")
        elif (
            kind in {"data", "merge", "compaction", "delete"}
            and request.get("mode") != "createEmpty"
            and snapshot == base
        ):
            raise ValueError("Iceberg receipt did not publish a new snapshot")
    counts_present = any(field in result for field in _COUNTS)
    if kind == "merge" or counts_present:
        counts = tuple(_count(result[field]) for field in _COUNTS)
    else:
        counts = (0, 0, 0, 0)
    inserted, updated, deleted, unchanged_rows = counts
    inputs = _count(result["inputFiles"], 31) if "inputFiles" in result or kind == "compaction" else 0
    outputs = _count(result["outputFiles"], 31) if "outputFiles" in result or kind == "compaction" else 0
    if kind != "compaction" and (inputs or outputs):
        raise ValueError("Unexpected Iceberg file counts")
    if kind != "merge" and unchanged_rows:
        raise ValueError("Unexpected Iceberg unchanged row count")
    if kind in {"schema", "partition", "sort", "properties", "compaction"} and any(counts):
        raise ValueError("Unexpected Iceberg mutation counts")
    if kind == "merge":
        if rows != inserted + updated + unchanged_rows or updated + deleted + unchanged_rows >= 2**63:
            raise ValueError("Inconsistent Iceberg MERGE counts")
        if unchanged != (inserted + updated + deleted == 0):
            raise ValueError("Inconsistent Iceberg MERGE unchanged flag")
        return MergeReceipt(WriteReceipt(uuid, snapshot, operation, rows, status), *counts)
    if kind == "data":
        mutations = inserted + updated + deleted
        if (
            (unchanged and rows != 0)
            or (mutations and rows != mutations)
            or (request.get("mode") == "sqlMerge" and counts_present and rows != mutations)
        ):
            raise ValueError("Inconsistent Iceberg data counts")
        return WriteReceipt(uuid, snapshot, operation, rows, status)
    if kind == "partition":
        return PartitionReceipt(uuid, snapshot, operation, rows, status)
    if kind == "properties":
        return WriteReceipt(uuid, snapshot, operation, rows, status)
    if kind == "schema":
        return SchemaReceipt(uuid, snapshot, operation, rows, status)
    if kind == "sort":
        return SortOrderReceipt(uuid, snapshot, operation, rows, status)
    if kind == "format":
        return FormatUpgradeReceipt(uuid, snapshot, operation, rows, status)
    if kind == "ref":
        return RefReceipt(uuid, snapshot, operation, status)
    if kind == "delete":
        if (unchanged and (rows != 0 or deleted != 0)) or (not unchanged and deleted != rows):
            raise ValueError("Inconsistent Iceberg delete counts")
        return WriteReceipt(uuid, snapshot, operation, rows, status)
    if unchanged:
        if rows or inputs or outputs:
            raise ValueError("Inconsistent unchanged compaction counts")
    elif inputs < 1 or outputs > inputs:
        raise ValueError("Inconsistent Iceberg compaction counts")
    return CompactionReceipt(uuid, snapshot, operation, rows, inputs, outputs, status)


def _fence(request: dict[str, Any], *, env: Mapping[str, str] | None = None) -> None:
    if request["action"] == "icebergReconcile" or "remote" in request:
        return
    # Never resubmit the plan. Send only the identity needed to fence a late publication.
    fields = ("root", "catalog", "writeNamespaces", "identifier", "operationId")
    message = {key: request[key] for key in fields}
    message.update(version=3, action="icebergFence", queryId=str(uuid4()), options={})
    try:
        if env is not None:
            _transport.text_result(message, env=env)
        else:
            _transport.text_result(message)
    except (_transport.QueryError, OSError):
        # The original outcome remains unknown even if the catalog itself cannot be reached.
        return


def _receipt(
    request: dict[str, Any],
    operation: str,
    context: str | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> CommitReceipt:
    if env is not None:
        result = _decode_receipt(request, operation, context, env=env)
    else:
        result = _decode_receipt(request, operation, context)
    return result.write if isinstance(result, MergeReceipt) else result


@diagnostics._phase("python.receipt.transport_decode_validate")
def _decode_receipt(
    request: dict[str, Any],
    operation: str,
    context: str | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> CommitReceipt | MergeReceipt:
    try:
        raw = _transport.text_result(request, env=env) if env is not None else _transport.text_result(request)
        result = _decode_json(raw)
        if result is None:
            raise _MissingReceipt(f"No matching Iceberg receipt for {operation}")
        return _validated_receipt(request, result, operation, context)
    except _transport.QueryError as error:
        if error.code == "iceberg_conflict":
            raise IcebergConflict(str(error)) from error
        if error.code == "iceberg_commit_unknown":
            raise CommitUnknown(
                f"Unable to verify earlier submission {operation}. Reconcile before retrying"
            ) from error
        if error.code in {"host_failed", "cancelled", "deadline_exceeded"}:
            _fence(request, env=env)
            raise CommitUnknown(f"Reconcile Iceberg operation {operation} before retrying") from error
        if request["action"] in {
            "icebergCompact",
            "icebergEvolve",
            "icebergPartition",
            "icebergSortOrder",
        } and error.code in {
            "invalid_query",
            "resource_limit",
        }:
            raise ValueError(str(error)) from error
        raise
    except (KeyError, ValueError, TypeError, OSError) as error:
        _fence(request, env=env)
        raise CommitUnknown(f"Unverified Iceberg response for {operation}") from error


@diagnostics._phase("python.receipt.json_decode")
def _decode_json(value: str) -> dict[str, Any] | None:
    result = json.loads(value)
    if result is not None and not isinstance(result, dict):
        raise ValueError("Expected an Iceberg receipt object")
    return result


def _merge_fence(request: dict[str, Any], operation: str, table_uuid: str) -> MergeFenceResult:
    status, receipt = _guarded_merge_response(request, operation, table_uuid)
    match status:
        case "fenced" | "already-fenced" | "unknown" | "already-committed":
            return MergeFenceResult(operation, table_uuid, status, receipt)
    raise CommitUnknown(f"Unverified fence status for {operation}")


def _merge_lookup(request: dict[str, Any], operation: str, table_uuid: str) -> MergeLookupResult:
    status, receipt = _guarded_merge_response(request, operation, table_uuid, committed_status="committed")
    match status:
        case "absent" | "reserved" | "fenced" | "committed" | "conflict":
            return MergeLookupResult(operation, table_uuid, status, receipt)
    raise CommitUnknown(f"Unverified lookup status for {operation}")


def _merge_reservation(request: dict[str, Any], operation: str, table_uuid: str) -> MergeReservationResult:
    status, receipt = _guarded_merge_response(request, operation, table_uuid)
    match status:
        case "reserved" | "already-reserved" | "already-fenced" | "already-committed":
            return MergeReservationResult(operation, table_uuid, status, receipt)
    raise CommitUnknown(f"Unverified reservation status for {operation}")


def _guarded_merge_response(
    request: dict[str, Any], operation: str, table_uuid: str, *, committed_status: str = "already-committed"
) -> tuple[str, WriteReceipt | None]:
    retry = f"Repeat the same guarded MERGE request for {operation} to recover its outcome"
    try:
        result = _decode_json(_transport.text_result(request))
        if result is None:
            raise ValueError("Missing guarded MERGE response")
        if result["operationId"] != operation or result["tableUuid"] != table_uuid:
            raise CommitUnknown(f"MERGE response did not match operation {operation} and table {table_uuid}")
        status, raw = result["status"], result["receipt"]
        if isinstance(status, str) and status != committed_status and raw is None:
            return status, None
        if status != committed_status or not isinstance(raw, dict):
            raise CommitUnknown(f"Invalid guarded MERGE response for {operation}")
        receipt = _validated_receipt(
            {"action": "icebergReconcile", "expectedTableUuid": table_uuid, "expectedReceiptKind": "data"},
            raw,
            operation,
        )
        if not isinstance(receipt, WriteReceipt):
            raise ValueError("Expected a guarded MERGE data receipt")
        return status, receipt
    except _transport.QueryError as error:
        if error.code == "iceberg_conflict":
            raise IcebergConflict(str(error)) from error
        if error.code in {"iceberg_commit_unknown", "host_failed", "cancelled", "deadline_exceeded"}:
            raise CommitUnknown(retry) from error
        raise
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise CommitUnknown(retry) from error
