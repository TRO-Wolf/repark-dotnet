"""Validate local staging observations returned by the installed native host."""

from __future__ import annotations

from typing import Any, cast
from uuid import UUID

from ._types import CreationInventory, CreationStagingInventory, WriteStagingInventory


def decode_creation(result: object) -> CreationInventory:
    if (
        not isinstance(result, dict)
        or set(result) != CreationInventory.__required_keys__
        or type(result["table_exists"]) is not bool
        or type(result["staging_attempts"]) is not int
        or not 0 <= result["staging_attempts"] <= 2**31 - 1
    ):
        raise ValueError("Missing or invalid Iceberg creation inventory")
    return cast(CreationInventory, result)


def _check_counts(result: dict[str, Any], operation: UUID, *, revisions: bool) -> None:
    groups = ("missing_paths", "empty_directories", "attempts_with_files")
    counts = (*groups, "other_revision_attempts") if revisions else groups
    if (
        result["operation_id"] != str(operation)
        or any(
            type(result[k]) is not int or not 0 <= result[k] <= 10_000
            for k in (*counts, "registered_attempts", "observed_files")
        )
        or type(result["observed_bytes"]) is not int
        or not 0 <= result["observed_bytes"] < 2**63
        or sum(result[k] for k in counts) != result["registered_attempts"]
        or result["attempts_with_files"] > result["observed_files"]
        or (not result["attempts_with_files"] and (result["observed_files"] or result["observed_bytes"]))
    ):
        raise ValueError("Inconsistent Iceberg staging inventory")


def decode_creation_staging(result: object, operation: UUID) -> CreationStagingInventory:
    if (
        not isinstance(result, dict)
        or set(result) != CreationStagingInventory.__required_keys__
        or type(result["table_exists"]) is not bool
    ):
        raise ValueError("Missing or invalid Iceberg creation staging inventory")
    _check_counts(result, operation, revisions=False)
    return cast(CreationStagingInventory, result)


def decode_write_staging(result: object, operation: UUID, table: UUID) -> WriteStagingInventory:
    if not isinstance(result, dict) or set(result) != WriteStagingInventory.__required_keys__:
        raise ValueError("Missing or invalid Iceberg write staging inventory")
    digest = result["metadata_sha256"]
    if (
        result["table_uuid"] != str(table)
        or not isinstance(digest, str)
        or len(digest) != 64
        or any(c not in "0123456789abcdef" for c in digest)
    ):
        raise ValueError("Inconsistent Iceberg write staging inventory")
    _check_counts(result, operation, revisions=True)
    return cast(WriteStagingInventory, result)
