"""Read-only inventory of the output of one local SQL MERGE submission."""

from __future__ import annotations

import json
from dataclasses import dataclass


@dataclass(frozen=True)
class MergePromotionFile:
    """A proved output path and the references observed in the inspected metadata."""

    file_path: str
    expected_bytes: int
    exists: bool | None
    actual_bytes: int | None
    referenced_by_current: bool
    retained_snapshot_ids: tuple[int, ...]
    named_references: tuple[str, ...]
    reference_state: str


@dataclass(frozen=True)
class MergePromotionAttempt:
    attempt_id: str
    promotion_state: str
    active_writer: bool | None
    target_directory: str | None
    files: tuple[MergePromotionFile, ...]
    issues: tuple[str, ...]


@dataclass(frozen=True)
class MergePromotionInventory:
    """Observations for the requested table UUID, including incomplete evidence."""

    operation_id: str
    table_uuid: str
    current_table_uuid: str | None
    metadata_location: str | None
    table_identity_matches: bool
    catalog_state_stable: bool
    receipt_state: str
    fenced: bool
    registration_available: bool
    attempts: tuple[MergePromotionAttempt, ...]
    issues: tuple[str, ...]


def decode_inventory(payload: str, operation: str, table_uuid: str) -> MergePromotionInventory:
    result = json.loads(payload)
    if result["operationId"] != operation or result["tableUuid"] != table_uuid:
        raise ValueError("MERGE promotion inventory belongs to a different table or operation")
    attempts: list[MergePromotionAttempt] = []
    for attempt in result["attempts"]:
        files = tuple(
            MergePromotionFile(
                file_path=file["filePath"],
                expected_bytes=file["expectedBytes"],
                exists=file["exists"],
                actual_bytes=file["actualBytes"],
                referenced_by_current=file["referencedByCurrent"],
                retained_snapshot_ids=tuple(file["retainedSnapshotIds"]),
                named_references=tuple(file["namedReferences"]),
                reference_state=file["referenceState"],
            )
            for file in attempt["files"]
        )
        attempts.append(
            MergePromotionAttempt(
                attempt_id=attempt["attemptId"],
                promotion_state=attempt["promotionState"],
                active_writer=attempt["activeWriter"],
                target_directory=attempt["targetDirectory"],
                files=files,
                issues=tuple(attempt["issues"]),
            )
        )
    return MergePromotionInventory(
        operation_id=operation,
        table_uuid=table_uuid,
        current_table_uuid=result["currentTableUuid"],
        metadata_location=result["metadataLocation"],
        table_identity_matches=result["tableIdentityMatches"],
        catalog_state_stable=result["catalogStateStable"],
        receipt_state=result["receiptState"],
        fenced=result["fenced"],
        registration_available=result["registrationAvailable"],
        attempts=tuple(attempts),
        issues=tuple(result["issues"]),
    )
