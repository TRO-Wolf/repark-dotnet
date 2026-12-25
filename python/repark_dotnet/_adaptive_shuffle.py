"""Deterministic, bounded reducer placement from verified exchange receipts."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa

from . import jobs
from ._job_checkpoint import JobError, PartitionResult, durable_mkdir, fixed_json, lock_dir

if TYPE_CHECKING:
    from .shuffle import _Runtime


@dataclass(frozen=True)
class AdaptiveReducerGroup:
    """Original hash buckets assigned to one native reducer, in source order."""

    buckets: tuple[int, ...]
    rows: int
    bytes: int
    heavy: bool


@dataclass(frozen=True)
class AdaptiveReducerSchedule:
    """Persisted placement and the actual reducer inputs, in logical group order."""

    target_rows: int
    target_bytes: int
    groups: tuple[AdaptiveReducerGroup, ...]
    run_order: tuple[int, ...]
    exchanges: tuple[PartitionResult, ...]


def validate(enabled: bool, rows: int, size: int, *, grouped: bool = True) -> None:
    if type(enabled) is not bool:
        raise ValueError("adaptive_reducers must be a boolean")
    jobs._positive(rows, "reducer_target_rows", 2**31 - 1)
    jobs._positive(size, "reducer_target_bytes")
    if enabled and not grouped:
        raise ValueError("adaptive_reducers currently supports grouped aggregations only")


def plan(
    parts: Sequence[PartitionResult], target_rows: int, target_bytes: int
) -> tuple[tuple[AdaptiveReducerGroup, ...], tuple[int, ...]]:
    groups: list[AdaptiveReducerGroup] = []
    pending: list[int] = []
    rows = size = 0

    def flush() -> None:
        nonlocal rows, size
        if pending:
            groups.append(AdaptiveReducerGroup(tuple(pending), rows, size, False))
            pending.clear()
            rows = size = 0

    for bucket, part in enumerate(parts):
        if part.rows > target_rows or part.bytes > target_bytes:
            flush()
            groups.append(AdaptiveReducerGroup((bucket,), part.rows, part.bytes, True))
            continue
        if pending and (part.rows > target_rows - rows or part.bytes > target_bytes - size):
            flush()
        pending.append(bucket)
        rows += part.rows
        size += part.bytes
    flush()
    # Integer cross-products compare each group's larger normalized workload
    # without rounding. Start isolated oversized inputs before smaller tasks.
    order = tuple(
        sorted(
            range(len(groups)),
            key=lambda i: (
                -int(groups[i].heavy),
                -max(groups[i].rows * target_bytes, groups[i].bytes * target_rows),
                i,
            ),
        )
    )
    return tuple(groups), order


def prepare(
    root: Path,
    identity: str,
    parts: Sequence[PartitionResult],
    schema: pa.Schema,
    runtime: _Runtime,
    requested_rows: int,
    requested_bytes: int,
    metric_count: int,
) -> AdaptiveReducerSchedule:
    # A merged reducer must not acquire a larger group-count upper bound than
    # its state limit. Conservative row metadata and variable-payload allowances
    # leave most accounted memory free for native reduction and ordered spill.
    per_row = 256 + 64 * (len(runtime.keys) + metric_count)
    target_rows = min(
        requested_rows, runtime.options["maxStateRows"], max(1, runtime.options["maxMemoryBytes"] // 4 // per_row)
    )
    target_bytes = min(requested_bytes, runtime.output_limit, max(1, runtime.options["maxMemoryBytes"] // 16))
    for part in parts:
        runtime.check()
        with pa.ipc.open_stream(part.path) as reader:
            if not reader.schema.equals(schema, check_metadata=False):
                raise JobError("schema_mismatch", "Adaptive reducer inputs have different schemas")
    groups, order = plan(parts, target_rows, target_bytes)
    spec = {
        "version": 1,
        "job": identity,
        "targetRows": target_rows,
        "targetBytes": target_bytes,
        "inputs": [{"bucket": i, "rows": p.rows, "bytes": p.bytes, "sha256": p.sha256} for i, p in enumerate(parts)],
        "groups": [{"buckets": list(g.buckets), "rows": g.rows, "bytes": g.bytes, "heavy": g.heavy} for g in groups],
        "runOrder": list(order),
    }
    with lock_dir(root):
        runtime.check()
        try:
            fixed_json(root / "adaptive.json", spec)
        except JobError as exc:
            if exc.code != "checkpoint_mismatch":
                raise
            raise JobError(
                "checkpoint_corrupt", "Persisted adaptive reducer schedule differs from verified exchanges"
            ) from exc
    durable_mkdir(root / "coalesced")

    def assemble(index: int) -> PartitionResult:
        group = groups[index]
        selected = [parts[i] for i in group.buckets]
        if len(selected) == 1:
            return selected[0]
        output = jobs._exchange_parts(
            root / "coalesced" / f"part-{index:08d}",
            f"{identity}/adaptive/{index}",
            selected,
            runtime.check,
            runtime.output_limit,
        )
        if output.rows != group.rows or output.bytes > runtime.output_limit:
            raise JobError("checkpoint_corrupt", "Coalesced reducer input has invalid row or byte counts")
        with pa.ipc.open_stream(output.path) as reader:
            if not reader.schema.equals(schema, check_metadata=False):
                raise JobError("schema_mismatch", "Coalesced reducer input has an incompatible schema")
        return output

    exchanges = tuple(runtime.parallel(len(groups), assemble))
    return AdaptiveReducerSchedule(target_rows, target_bytes, groups, order, exchanges)
