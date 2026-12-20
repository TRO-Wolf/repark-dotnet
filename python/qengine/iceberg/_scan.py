"""Bind SQL and Python scans to immutable revisions in the native Iceberg host."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .. import functions as F
from ..dataframe import DataFrame
from ._catalog import resolve_catalog
from ._types import TableIdentifier

if TYPE_CHECKING:
    from ..session import Session


_METADATA_TABLES = frozenset(
    {
        "snapshots",
        "history",
        "refs",
        "files",
        "data_files",
        "delete_files",
        "manifests",
        "entries",
        "all_entries",
        "partitions",
        "metadata_log_entries",
    }
)


def _safe_table_exists(session: Session, catalog_alias: str, table_parts: tuple[str, ...]) -> bool:
    catalog = session._catalogs.get(catalog_alias)
    if catalog is None or len(table_parts) < 2:
        return False
    try:
        return catalog.table_exists(table_parts)
    except Exception:
        return False


def bind_sql(session: Session, plan: dict[str, Any]) -> dict[str, Any]:
    """Resolve only referenced tables and share one immutable pin per SQL relation."""
    pins: dict[tuple[tuple[str, ...], int | None, str | None, str | None, int | None, str | None], dict[str, Any]] = {}

    def visit(node: dict[str, Any]) -> dict[str, Any]:
        if node.get("op") == "table":
            parts = tuple(node["identifier"])
            snapshot = int(node["snapshotId"]) if "snapshotId" in node else None
            ref: str | None = str(node["ref"]) if "ref" in node else None
            ref_type: str | None = None
            as_of_ms: int | None = int(node["asOfTimestampMs"]) if "asOfTimestampMs" in node else None
            if len(parts) == 1 and snapshot is None and ref is None and as_of_ms is None and parts[0] in session._views:
                return session._views[parts[0]]
            metadata_table: str | None = None
            # Support Iceberg .branch_<name> and .tag_<name> identifier suffixes.
            if len(parts) >= 2 and (parts[-1].startswith("branch_") or parts[-1].startswith("tag_")):
                suffix = parts[-1]
                kind = "branch" if suffix.startswith("branch_") else "tag"
                suffix_ref = suffix[len(kind) + 1 :]
                if suffix_ref:
                    if snapshot is not None or ref is not None or as_of_ms is not None:
                        raise ValueError("Cannot combine .branch_/.tag_ suffix with VERSION AS OF or TIMESTAMP AS OF")
                    ref = suffix_ref
                    ref_type = kind
                    parts = parts[:-1]
            target_parts = parts
            cur_cat = session._current_catalog
            cur_ns = session._current_namespace
            if len(parts) == 1 and cur_cat and cur_ns:
                target_parts = (cur_cat, *cur_ns, parts[0])
            elif len(parts) == 2:
                if parts[-1].lower() in _METADATA_TABLES and cur_cat and cur_ns:
                    if _safe_table_exists(session, cur_cat, parts):
                        target_parts = (cur_cat, *parts)
                    elif _safe_table_exists(session, cur_cat, (*cur_ns, parts[0])):
                        metadata_table = parts[-1].lower()
                        target_parts = (cur_cat, *cur_ns, parts[0])
                    else:
                        target_parts = (cur_cat, *parts)
                elif cur_cat:
                    target_parts = (cur_cat, *parts)
            elif (
                len(parts) == 3
                and parts[0] not in session._catalogs
                and parts[-1].lower() in _METADATA_TABLES
                and cur_cat
            ):
                if _safe_table_exists(session, cur_cat, parts):
                    target_parts = (cur_cat, *parts)
                else:
                    metadata_table = parts[-1].lower()
                    target_parts = (cur_cat, parts[0], parts[1])
            elif len(parts) >= 4 and parts[-1].lower() in _METADATA_TABLES:
                if parts[0] in session._catalogs:
                    if _safe_table_exists(session, parts[0], parts[1:]):
                        target_parts = parts
                    else:
                        metadata_table = parts[-1].lower()
                        target_parts = parts[:-1]
                elif cur_cat:
                    if _safe_table_exists(session, cur_cat, parts):
                        target_parts = (cur_cat, *parts)
                    else:
                        metadata_table = parts[-1].lower()
                        target_parts = (cur_cat, *parts[:-1])
                else:
                    metadata_table = parts[-1].lower()
                    target_parts = parts[:-1]
            wap_branch = getattr(session, "_wap_branch", None)
            if wap_branch and snapshot is None and ref is None and as_of_ms is None and metadata_table is None:
                ref = wap_branch
                ref_type = "branch"
            pin = (target_parts, snapshot, ref, ref_type, as_of_ms, metadata_table)
            if pin not in pins:
                pins[pin] = session.read.iceberg(
                    target_parts,
                    snapshot_id=snapshot,
                    ref=ref,
                    reference_type=ref_type,
                    as_of_ms=as_of_ms,
                    metadata_table=metadata_table,
                )._plan
            return pins[pin]
        for key in ("input", "left", "right", "subquery", "scalarSubquery", "existsSubquery", "inSubquery"):
            if key in node and isinstance(node[key], dict):
                node[key] = visit(node[key])
        for key in ("where", "expr", "predicate", "having", "on"):
            if key in node and isinstance(node[key], dict):
                visit(node[key])
        for key in ("items", "columns", "args"):
            if key in node and isinstance(node[key], list):
                for item in node[key]:
                    if isinstance(item, dict):
                        visit(item)
        return node

    return visit(plan)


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
