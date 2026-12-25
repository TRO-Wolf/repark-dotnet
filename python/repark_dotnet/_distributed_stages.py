"""Execute bound continuations over committed shuffle results.

The planner binds schemas and physical contracts. This module schedules native
bucket work and bounded coordinator merges, and publishes each winning output.
"""

from __future__ import annotations

import hashlib
import io
import math
import os
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass, replace
from decimal import Decimal
from pathlib import Path
from time import monotonic
from typing import Any, TypeAlias, cast

import pyarrow as pa

from . import jobs, shuffle
from ._job_checkpoint import JobError, PartitionResult, arrow_rows, digest, durable_mkdir, encoded, verify_result

_BoundStage: TypeAlias = tuple[dict[str, Any], pa.Schema]
_Order = Sequence[tuple[int, bool, bool]]
_SortValue = tuple[int, int | float | Decimal | bytes | None]


_SCAN = {"op": "scan", "name": "input"}


@dataclass(frozen=True)
class StageResult:
    operator: str
    partitions: tuple[PartitionResult, ...]
    intermediate: tuple[PartitionResult, ...] = ()
    maps: tuple[shuffle.MapWinner, ...] = ()
    exchanges: tuple[PartitionResult, ...] = ()


@dataclass(frozen=True)
class DistributedJobResult:
    base: shuffle.GroupedJobResult | shuffle.JoinedJobResult
    stages: tuple[StageResult, ...]

    @property
    def checkpoint(self) -> Path:
        return self.base.checkpoint

    @property
    def fingerprint(self) -> str:
        return self.base.fingerprint

    @property
    def partitions(self) -> tuple[PartitionResult, ...]:
        return self.stages[-1].partitions

    def iter_batches(self) -> Iterator[pa.RecordBatch]:
        """Stream the final committed partitions in physical output order."""
        for partition in self.partitions:
            with pa.ipc.open_stream(partition.path) as reader:
                yield from reader


def execute_stages(
    base: shuffle._BaseJob,
    runtime: shuffle._Runtime,
    options: shuffle._ReducerOptions,
    schema: pa.Schema,
    stages: Sequence[_BoundStage],
) -> tuple[DistributedJobResult, list[dict[str, object]]]:
    parts: tuple[PartitionResult, ...] = base.reducers
    results: list[StageResult] = []
    receipts: list[dict[str, object]] = []
    for index, (stage, output_schema) in enumerate(stages):
        runtime.check()
        folder = base.checkpoint / "stages" / f"stage-{index:04d}"
        spec = [base.fingerprint, index, stage, [(p.partition, p.sha256) for p in parts]]
        identity = _identity(spec)
        operator = stage["op"]
        if operator == "window":
            result = _window(folder, identity, parts, runtime, options, schema, output_schema, stage)
        elif operator == "sort":
            result = _sort(folder, identity, parts, runtime, options, schema, stage)
        else:
            output = _gather(folder / "limit", identity, parts, runtime, schema, (), stage["count"])
            result = StageResult("limit", (output,))
        parts, schema = result.partitions, output_schema
        results.append(result)
        receipts.append(
            {
                "stage": index,
                "job": identity,
                "operator": operator,
                "partitions": [_receipt(p) for p in parts],
                "intermediate": [_receipt(p) for p in result.intermediate],
                "exchanges": [_receipt(p) for p in result.exchanges],
                "maps": [m.attempt for m in result.maps],
            }
        )
    return DistributedJobResult(base, tuple(results)), receipts


def _receipt(part: PartitionResult) -> dict[str, str]:
    return {"partition": part.partition, "attempt": part.attempt, "sha256": part.sha256}


def _identity(spec: object) -> str:
    return hashlib.sha256(encoded(spec)).hexdigest()


def _partition(
    folder: Path,
    identity: str,
    name: str,
    expected: pa.Schema,
    rows: int,
    runtime: shuffle._Runtime,
    write: Callable[[Path, int], None],
) -> PartitionResult:
    durable_mkdir(folder)
    check = runtime.check

    def valid(path: Path) -> bool:
        return shuffle._schema(path).equals(expected, check_metadata=False)

    def verify() -> PartitionResult | None:
        winner = verify_result(folder, identity, name, check)
        if winner is not None and (
            winner.rows != rows or winner.bytes > runtime.output_limit or not valid(winner.path)
        ):
            raise JobError("checkpoint_corrupt", f"Invalid stage winner for {name}")
        return winner

    def execute(stage: Path, lease: int, attempt: str, _: int) -> dict[str, object]:
        path = stage / "result.arrows"
        write(path, lease)
        if path.stat().st_size > runtime.output_limit:
            raise JobError("resource_limit", f"{name} exceeds max_output_bytes")
        if arrow_rows(path, check) != rows or not valid(path):
            raise JobError("invalid_output", f"Invalid stage schema or row count for {name}")
        with path.open("rb") as stream:
            os.fsync(stream.fileno())
        return {
            "version": 1,
            "job": identity,
            "partition": name,
            "attempt": attempt,
            "rows": rows,
            "bytes": path.stat().st_size,
            "sha256": digest(path, check),
        }

    return shuffle._task(folder, name, runtime.attempts, check, verify, execute)


def _native(
    folder: Path,
    identity: str,
    part: PartitionResult,
    runtime: shuffle._Runtime,
    options: shuffle._ReducerOptions,
    plan: Mapping[str, object],
    schema: pa.Schema,
    rows: int,
) -> PartitionResult:
    def write(path: Path, lease: int) -> None:
        shuffle._local_plan(
            runtime.command,
            lease,
            part.partition,
            {"input": (part.path, part.sha256)},
            path,
            plan,
            options,
            runtime.check,
            runtime.timeout,
        )

    return _partition(folder, identity, folder.name, schema, rows, runtime, write)


def _window(
    folder: Path,
    identity: str,
    parts: Sequence[PartitionResult],
    runtime: shuffle._Runtime,
    options: shuffle._ReducerOptions,
    schema: pa.Schema,
    output_schema: pa.Schema,
    spec: dict[str, Any],
) -> StageResult:
    window = spec["expression"]["window"]
    mapped = replace(runtime, keys=window["partition"])
    records, stamps = jobs._inputs(
        (jobs.Partition(f"bucket-{i}", p.path, "ipc") for i, p in enumerate(parts)), runtime.check
    )
    if any(record["sha256"] != part.sha256 for record, part in zip(records, parts)):
        raise JobError("checkpoint_corrupt", "Window input checksum differs from its upstream winner")
    for name, count in (("maps", len(parts)), ("exchanges", runtime.reducers)):
        for index in range(count):
            durable_mkdir(folder / name / f"part-{index:08d}")
    maps, exchanges = shuffle._side(mapped, folder, identity, records, stamps, shuffle._MapPlan(_SCAN, schema=schema))
    plan = {"op": "withColumn", "input": _SCAN, "name": spec["name"], "expr": spec["expression"]}

    def rank(bucket: int) -> PartitionResult:
        part = exchanges[bucket]
        job = _identity([identity, bucket, part.sha256])
        return _native(
            folder / "rank" / f"part-{bucket:08d}", job, part, runtime, options, plan, output_schema, part.rows
        )

    result = tuple(runtime.parallel(len(exchanges), rank))
    return StageResult("window", result, maps=maps, exchanges=exchanges)


def _sort(
    folder: Path,
    identity: str,
    parts: Sequence[PartitionResult],
    runtime: shuffle._Runtime,
    options: shuffle._ReducerOptions,
    schema: pa.Schema,
    spec: dict[str, Any],
) -> StageResult:
    keys = spec["keys"]
    count = spec.get("count")
    plan = {"op": "sort", "keys": keys, "input": _SCAN}
    if count is not None:
        plan = {"op": "limit", "count": count, "input": plan}

    def sort_one(bucket: int) -> PartitionResult:
        part = parts[bucket]
        rows = min(count, part.rows) if count is not None else part.rows
        job = _identity([identity, bucket, part.sha256])
        return _native(folder / "sort" / f"part-{bucket:08d}", job, part, runtime, options, plan, schema, rows)

    runs = tuple(runtime.parallel(len(parts), sort_one))
    intermediate = list(runs)
    level = 0
    order = tuple(
        (schema.get_field_index(key["column"]), key["descending"], key.get("nullsFirst", not key["descending"]))
        for key in keys
    )
    while len(runs) > 1:
        pairs = tuple(runs[i : i + 2] for i in range(0, len(runs), 2))

        def merge_one(index: int) -> PartitionResult:
            pair = pairs[index]
            if len(pair) == 1:
                return pair[0]
            return _gather(
                folder / f"merge-{level:02d}" / f"part-{index:08d}", identity, pair, runtime, schema, order, count
            )

        runs = tuple(runtime.parallel(len(pairs), merge_one))
        intermediate.extend(result for pair, result in zip(pairs, runs) if len(pair) == 2)
        level += 1
    return StageResult("sort", runs, tuple(p for p in intermediate if p != runs[0]))


def _gather(
    folder: Path,
    identity: str,
    parts: Sequence[PartitionResult],
    runtime: shuffle._Runtime,
    schema: pa.Schema,
    order: _Order,
    count: int | None,
) -> PartitionResult:
    identity = _identity([identity, folder.parent.name, folder.name, [_receipt(p) for p in parts]])
    rows = sum(part.rows for part in parts)
    if count is not None:
        rows = min(rows, count)

    def write(path: Path, _: int) -> None:
        started = monotonic()

        def check() -> None:
            runtime.check()
            if runtime.timeout is not None and monotonic() - started >= runtime.timeout:
                raise JobError("deadline_exceeded", "Distributed gather exceeded its deadline")

        with path.open("xb") as output, jobs._LimitedOutput(output, runtime.output_limit) as limited:
            with pa.ipc.new_stream(limited, schema) as writer:
                try:
                    if rows and order:
                        _merge(parts, writer, schema, order, rows, runtime.options, check)
                    elif rows:
                        _append(parts, writer, rows, runtime.options, check)
                except pa.ArrowException as exc:
                    raise JobError("checkpoint_corrupt", f"Cannot read or merge committed Arrow output: {exc}") from exc
        check()

    return _partition(folder, identity, folder.name, schema, rows, runtime, write)


class _BatchInput(io.RawIOBase):
    def __init__(self, stream: io.FileIO, limit: int) -> None:
        self.stream, self.limit = stream, limit

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes | None:
        if not 0 <= size <= self.limit:
            raise JobError("resource_limit", "IPC frame exceeds the coordinator memory budget")
        return self.stream.read(size)


def _open(part: PartitionResult, stack: ExitStack, limit: int, check: Callable[[], None]) -> pa.RecordBatchReader:
    if digest(part.path, check) != part.sha256:
        raise JobError("checkpoint_corrupt", f"Committed stage input changed: {part.partition}")
    stream = stack.enter_context(part.path.open("rb", buffering=0))
    return stack.enter_context(pa.ipc.open_stream(_BatchInput(stream, limit)))


def _append(
    parts: Sequence[PartitionResult],
    writer: pa.ipc.RecordBatchStreamWriter,
    remaining: int,
    options: Mapping[str, int],
    check: Callable[[], None],
) -> None:
    limit = options["maxMemoryBytes"] // 2
    for part in parts:
        with ExitStack() as stack:
            for batch in _open(part, stack, limit, check):
                check()
                count = min(remaining, batch.num_rows)
                if count:
                    writer.write_batch(batch.slice(0, count))
                remaining -= count
                if remaining == 0:
                    return


def _key(batch: pa.RecordBatch, row: int, order: _Order) -> list[_SortValue]:
    values: list[_SortValue] = []
    for index, _, _ in order:
        scalar = batch.column(index)[row]
        if not scalar.is_valid:
            values.append((0, None))
        elif pa.types.is_date32(scalar.type) or pa.types.is_timestamp(scalar.type):
            values.append((1, scalar.value))
        elif pa.types.is_string(scalar.type):
            values.append((1, scalar.as_buffer().to_pybytes()))
        else:
            value = scalar.as_py()
            # Native order is null, ordinary values, then NaN.
            values.append((2, None) if type(value) is float and math.isnan(value) else (1, value))
    return values


def _before(left: list[_SortValue], right: list[_SortValue], order: _Order, ties: bool) -> bool:
    for a, b, (_, descending, nulls_first) in zip(left, right, order):
        if a != b:
            if a[0] == 0 or b[0] == 0:
                return (a[0] == 0) == nulls_first
            # The rank distinguishes nulls and NaNs. Ordinary values for one key
            # share a representation (numeric or UTF-8 bytes).
            left_value = cast(tuple[int, Any], a)
            right_value = cast(tuple[int, Any], b)
            return left_value > right_value if descending else left_value < right_value
    return ties


@dataclass
class _Cursor:
    reader: pa.RecordBatchReader
    batch: pa.RecordBatch | None = None
    row: int = 0

    def advance(self, limit: int, check: Callable[[], None]) -> None:
        self.batch = None
        for batch in self.reader:
            check()
            if batch.get_total_buffer_size() > limit:
                raise JobError("resource_limit", "Merge input batch exceeds the coordinator memory budget")
            if batch.num_rows:
                self.batch, self.row = batch, 0
                return


def _merge(
    parts: Sequence[PartitionResult],
    writer: pa.ipc.RecordBatchStreamWriter,
    schema: pa.Schema,
    order: _Order,
    remaining: int,
    options: Mapping[str, int],
    check: Callable[[], None],
) -> None:
    # Two live input batches, a compacted output batch and cached keys.
    # Conservatively reserve room for IPC serialization and Python scalar copies.
    frame_limit = options["maxMemoryBytes"] // 8
    limit = frame_limit - 32 * len(schema)
    chunk_rows = min(options["batchSize"], max(1, limit // (256 + 64 * len(schema))))

    with ExitStack() as stack:
        left, right = (_Cursor(_open(part, stack, frame_limit, check)) for part in parts)
        for cursor in left, right:
            cursor.advance(limit, check)
        fragments: list[pa.RecordBatch] = []
        payload = buffered = 0

        def flush() -> None:
            nonlocal payload, buffered
            if fragments:
                batch = (
                    fragments[0]
                    if len(fragments) == 1
                    else pa.RecordBatch.from_arrays(
                        [pa.concat_arrays([fragment.column(i) for fragment in fragments]) for i in range(len(schema))],
                        schema=schema,
                    )
                )
                writer.write_batch(batch)
                fragments.clear()
                payload = buffered = 0

        while remaining:
            check()
            if left.batch is None and right.batch is None:
                break
            if right.batch is None or (
                left.batch is not None
                and _before(_key(left.batch, left.row, order), _key(right.batch, right.row, order), order, True)
            ):
                cursor, other, ties = left, right, True
            else:
                cursor, other, ties = right, left, False
            batch, start = cursor.batch, cursor.row
            assert batch is not None
            end = min(batch.num_rows, start + remaining, start + chunk_rows)
            if other.batch is not None:
                boundary = _key(other.batch, other.row, order)
                # All rows in one run before the other head are consecutive.
                low, high = start + 1, end
                while low < high:
                    middle = (low + high) // 2
                    if _before(_key(batch, middle, order), boundary, order, ties):
                        low = middle + 1
                    else:
                        high = middle
                end = low
            fragment = batch.slice(start, end - start)
            size = fragment.nbytes
            if payload + size > limit or buffered + fragment.num_rows > chunk_rows:
                flush()
            fragments.append(fragment)
            payload += size
            buffered += fragment.num_rows
            remaining -= fragment.num_rows
            cursor.row = end
            if end == batch.num_rows and remaining:
                flush()
                del fragment, batch
                cursor.advance(limit, check)
        flush()
