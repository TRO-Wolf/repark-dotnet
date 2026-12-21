"""Bind SQL and Python scans to immutable revisions in the native Iceberg host."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from .. import functions as F
from ..dataframe import DataFrame
from ._catalog import resolve_catalog
from ._types import TableIdentifier

if TYPE_CHECKING:
    from ..session import Session


@dataclass(frozen=True)
class IcebergScanPlan:
    """Manifest estimates at one immutable metadata revision. Counts precede row filters and deletes."""

    table_uuid: str
    snapshot_id: int | None
    schema_id: int
    reader: str
    output_columns: tuple[str, ...]
    data_files: int
    data_bytes: int
    record_count: int
    delete_files: int
    delete_bytes: int
    partition_spec_ids: tuple[int, ...] = ()
    planning_reused: bool = False


def plan_table(
    session: Session,
    identifier: TableIdentifier,
    *,
    snapshot_id: int | None,
    ref: str | None,
    as_of_ms: int | None,
    columns: Iterable[str] | None,
    predicate: F.Column | None,
    reader: str,
) -> IcebergScanPlan:
    identifier = identifier if isinstance(identifier, str) else tuple(identifier)
    catalog, parts = resolve_catalog(session, identifier)
    if reader not in ("arrow", "native"):
        raise ValueError("Unknown Iceberg reader")
    return catalog._plan(
        session, parts, snapshot_id=snapshot_id, ref=ref, as_of_ms=as_of_ms, columns=columns, predicate=predicate
    )


def read_table(
    session: Session,
    identifier: TableIdentifier,
    *,
    snapshot_id: int | None,
    ref: str | None,
    as_of_ms: int | None,
    columns: Iterable[str] | None,
    predicate: F.Column | None,
    max_stage_bytes: int | None,
    reader: str,
    reference_type: str | None = None,
    metadata_table: str | None = None,
    start_snapshot_id: int | None = None,
    end_snapshot_id: int | None = None,
) -> DataFrame:
    if max_stage_bytes is not None and (type(max_stage_bytes) is not int or not 0 < max_stage_bytes < 2**63):
        raise ValueError("max_stage_bytes must be a positive 64-bit integer")
    identifier = identifier if isinstance(identifier, str) else tuple(identifier)
    catalog, parts = resolve_catalog(session, identifier)
    if reader not in ("arrow", "native"):
        raise ValueError("Unknown Iceberg reader")
    return catalog._read(
        session,
        parts,
        snapshot_id=snapshot_id,
        ref=ref,
        as_of_ms=as_of_ms,
        columns=columns,
        predicate=predicate,
        reference_type=reference_type,
        start_snapshot_id=start_snapshot_id,
        end_snapshot_id=end_snapshot_id,
        max_stage_bytes=max_stage_bytes,
        metadata_table=metadata_table,
    )
