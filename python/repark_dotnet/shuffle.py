"""Checkpointed hash exchange and parallel native aggregation and equijoins."""

from __future__ import annotations

import hashlib
import json
import math
import os
import socket
import tempfile
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from time import monotonic
from typing import TYPE_CHECKING, Protocol, TypedDict, TypeVar, cast
from uuid import UUID, uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from . import _adaptive_shuffle, _transport, jobs
from ._adaptive_shuffle import AdaptiveReducerGroup as AdaptiveReducerGroup
from ._adaptive_shuffle import AdaptiveReducerSchedule
from ._job_checkpoint import (
    JobError,
    PartitionResult,
    arrow_rows,
    attempt_dir,
    digest,
    durable_mkdir,
    encoded,
    fixed_json,
    lock_dir,
    owned_uuid,
    publish,
    reap_abandoned,
    sync_dir,
    verify_result,
)
from .functions import _Metric
from .jobs import Partition

if TYPE_CHECKING:
    from ._distributed_stages import DistributedJobResult


_HASH_VERSION = 1
_T = TypeVar("_T")
_Inputs = Mapping[str, tuple[list[jobs._InputRecord], list[jobs._SourceStamp]]]


class _ReducerLimits(TypedDict):
    batchSize: int
    maxStateRows: int
    maxMemoryBytes: int
    maxSpillBytes: int
    spill: bool
    maxOutputBytes: int


class _ReducerOptions(_ReducerLimits, total=False):
    timeoutMilliseconds: int


class _ReduceBackend(Protocol):
    def reduce(
        self,
        bucket: int,
        source: Path,
        output: Path,
        *,
        groups: list[str],
        measures: list[dict[str, str]],
        options: Mapping[str, object],
        check: Callable[[], None],
        expected_sha256: str,
        expected_rows: int,
        attempt: int,
    ) -> str: ...


class _JoinBackend(Protocol):
    def join(
        self,
        bucket: int,
        left_source: Path,
        right_source: Path,
        output: Path,
        *,
        keys: list[str],
        how: str,
        options: Mapping[str, object],
        check: Callable[[], None],
        expected_left_sha256: str,
        expected_left_rows: int,
        expected_right_sha256: str,
        expected_right_rows: int,
        attempt: int,
    ) -> str: ...


@dataclass(frozen=True)
class _MapPlan:
    wire: Mapping[str, object]
    reduces_rows: bool = False
    schema: pa.Schema | None = None
    spill: bool = False


@dataclass(frozen=True)
class MapWinner:
    partition: str
    attempt: str
    worker: str
    buckets: tuple[PartitionResult, ...]


@dataclass(frozen=True)
class ReducerWinner(PartitionResult):
    bucket: int
    worker: str
    input_rows: int
    input_bytes: int
    elapsed_seconds: float


@dataclass(frozen=True)
class JoinReducerWinner(PartitionResult):
    bucket: int
    worker: str
    left_rows: int
    left_bytes: int
    left_sha256: str
    right_rows: int
    right_bytes: int
    right_sha256: str
    elapsed_seconds: float


class _BucketResults:
    reducers: tuple[PartitionResult, ...]

    def iter_batches(self) -> Iterator[pa.RecordBatch]:
        """Stream committed buckets in index order. Rows have no global sort order."""
        for result in self.reducers:
            with pa.ipc.open_stream(result.path) as reader:
                yield from reader


@dataclass(frozen=True)
class GroupedJobResult(_BucketResults):
    checkpoint: Path
    fingerprint: str
    maps: tuple[MapWinner, ...]
    exchanges: tuple[PartitionResult, ...]
    reducers: tuple[ReducerWinner, ...]
    adaptive: AdaptiveReducerSchedule | None = None


@dataclass(frozen=True)
class JoinedJobResult(_BucketResults):
    checkpoint: Path
    fingerprint: str
    left_maps: tuple[MapWinner, ...]
    right_maps: tuple[MapWinner, ...]
    left_exchanges: tuple[PartitionResult, ...]
    right_exchanges: tuple[PartitionResult, ...]
    reducers: tuple[JoinReducerWinner, ...]


_BaseJob = GroupedJobResult | JoinedJobResult


def _measures(keys: Sequence[str], metrics: Iterable[_Metric | Mapping[str, object]]) -> list[dict[str, str]]:
    measures = []
    names = set(keys)
    for metric in metrics:
        m = metric._wire() if isinstance(metric, _Metric) else metric
        if not isinstance(m, dict) or not set(m) <= {"fn", "name", "column", "orderBy"}:
            raise ValueError(
                "Each metric must be an aggregate over named source columns or a {fn,name,column?,orderBy?} mapping"
            )
        if m.get("fn") not in ("sum", "avg", "min", "max", "count", "min_by", "max_by"):
            raise ValueError(f"Unsupported aggregate function: {m.get('fn')}")
        if not isinstance(m.get("name"), str) or not m["name"] or m["name"] in names:
            raise ValueError("Group keys and metric aliases must have unique nonempty names")
        if (m["fn"] != "count" or "column" in m) and (not isinstance(m.get("column"), str) or not m["column"]):
            raise ValueError("A named source column is required")
        if m["fn"] in ("min_by", "max_by"):
            if not isinstance(m.get("orderBy"), str) or not m["orderBy"]:
                raise ValueError("A named order column is required for min_by or max_by")
        elif "orderBy" in m:
            raise ValueError("Only min_by or max_by may specify an orderBy column")
        names.add(m["name"])
        measures.append(cast(dict[str, str], dict(m)))
    if not measures:
        raise ValueError("Supply at least one aggregate metric")
    return measures


def _expected_output(source: pa.Schema, keys: Sequence[str], measures: Sequence[Mapping[str, str]]) -> pa.Schema:
    fields = [source.field(key) for key in keys]
    for m in measures:
        fn = m["fn"]
        # Ordered aggregates select a (possibly null) value of the original column type,
        # not the order type. This is also the schema of empty reducer outputs.
        t = source.field(m["column"]).type if "column" in m else None
        if fn in ("count", "merge_count"):
            t = pa.int64()
        elif fn in ("sum", "avg"):
            if t is not None and pa.types.is_decimal128(t):
                extra = 10 if fn == "sum" else 4
                scale = t.scale if fn == "sum" else min(38, t.scale + 4)
                t = pa.decimal128(min(38, t.precision + extra), scale)
            elif t in (pa.int32(), pa.int64(), pa.float32(), pa.float64()):
                t = pa.float64() if fn == "avg" or t in (pa.float32(), pa.float64()) else pa.int64()
            else:
                raise JobError("invalid_query", f"{fn} requires a supported numeric column")
        fields.append(pa.field(m["name"], t, nullable=fn not in ("count", "merge_count")))
    return pa.schema(fields)


def _task(
    folder: Path,
    partition: str,
    attempts: int,
    check: Callable[[], None],
    verify: Callable[[], _T | None],
    execute: Callable[[Path, int, str, int], Mapping[str, object]],
) -> _T:
    reap_abandoned(folder)
    for index in range(attempts):
        check()
        previous = verify()
        if previous is not None:
            return previous
        attempt = str(uuid4())
        try:
            with attempt_dir(folder, attempt) as (stage, lease):
                meta = execute(stage, lease, attempt, index)
                check()
                publish(folder, stage, meta)
            result = verify()
            if result is None:
                raise JobError("checkpoint_corrupt", f"Missing winner for {partition}")
            return result
        except JobError as exc:
            if not exc.retryable or index + 1 == attempts:
                raise JobError(
                    exc.code,
                    f"{partition}, attempt {attempt}: {exc}",
                    partition=partition,
                    attempt=attempt,
                    retryable=exc.retryable,
                ) from exc
    raise AssertionError("A validated positive attempt bound must produce a result or raise")


def _map_result(
    folder: Path, identity: str, part: str, fanout: int, check: Callable[[], None], plan: _MapPlan
) -> MapWinner | None:
    winner = folder / "winner"
    if not winner.exists():
        return None
    try:
        m = json.loads((winner / "commit.json").read_bytes())
        if (
            m["version"] != 1
            or m["hashVersion"] != _HASH_VERSION
            or m["job"] != identity
            or m["partition"] != part
            or str(UUID(m["attempt"])) != m["attempt"]
            or len(m["buckets"]) != fanout
        ):
            raise ValueError("invalid map commit identity")
        results = []
        for bucket, record in enumerate(m["buckets"]):
            name = f"buckets/bucket-{bucket:05d}.arrows"
            file = winner / name
            if (
                record["file"] != name
                or record["bucket"] != bucket
                or record["bytes"] != file.stat().st_size
                or digest(file, check) != record["sha256"]
                or arrow_rows(file, check) != record["rows"]
                or (plan.schema is not None and not _schema(file).equals(plan.schema, check_metadata=False))
            ):
                raise ValueError(f"invalid map bucket {bucket}")
            results.append(PartitionResult(part, file, m["attempt"], record["rows"], record["bytes"], record["sha256"]))
        output_rows = sum(p.rows for p in results)
        if (
            type(m["inputRows"]) is not int
            or output_rows > m["inputRows"]
            or output_rows != (m["outputRows"] if plan.reduces_rows else m["inputRows"])
        ):
            raise ValueError("map input count differs from bucket totals")
        if not isinstance(m["worker"], str) or not m["worker"]:
            raise ValueError("missing map worker identity")
        result = MapWinner(part, m["attempt"], m["worker"], tuple(results))
    except (OSError, ValueError, KeyError, TypeError, pa.ArrowException) as exc:
        raise JobError("checkpoint_corrupt", f"Invalid map winner {part!r}: {exc}") from exc
    sync_dir(folder)
    return result


def _input_rows(record: jobs._InputRecord, check: Callable[[], None]) -> int:
    if record["format"] == "parquet":
        return pq.read_metadata(record["path"]).num_rows
    rows = 0
    with pa.ipc.open_stream(record["path"]) as reader:
        for batch in reader:
            check()
            rows += batch.num_rows
    return rows


def _local_plan(
    command: list[str],
    lease: int,
    bucket: int | str,
    sources: Mapping[str, tuple[Path, str]],
    output: Path,
    plan: Mapping[str, object],
    options: _ReducerOptions,
    check: Callable[[], None],
    timeout: float | None,
) -> str:
    for path, sha in sources.values():
        if digest(path, check) != sha:
            raise JobError("checkpoint_corrupt", f"Reducer input checksum mismatch in bucket {bucket}")
    stage = output.parent
    native_options = {key: value for key, value in options.items() if key not in ("spill", "maxOutputBytes")}
    with tempfile.TemporaryDirectory(dir=stage) as scratch:
        if options["spill"]:
            native_options["spillDirectory"] = scratch
        request = {
            "version": 3,
            "action": "execute",
            "queryId": str(uuid4()),
            "sources": {name: str(path) for name, (path, _) in sources.items()},
            "options": native_options,
            "plan": plan,
        }
        pid = stage / "pid"
        jobs._execute(command, request, stage, lease, check, timeout, options["maxOutputBytes"], report_pid=pid)
        return f"{socket.gethostname()}/pid-{int(pid.read_text())}"


def _local_reduce(
    command: list[str],
    lease: int,
    bucket: int,
    source: Path,
    output: Path,
    groups: list[str],
    measures: list[dict[str, str]],
    options: _ReducerOptions,
    check: Callable[[], None],
    sha: str,
    timeout: float | None,
) -> str:
    plan = {"op": "aggregate", "keys": groups, "metrics": measures, "input": {"op": "scan", "name": "input"}}
    return _local_plan(command, lease, bucket, {"input": (source, sha)}, output, plan, options, check, timeout)


def _local_join(
    command: list[str],
    lease: int,
    bucket: int,
    left: PartitionResult,
    right: PartitionResult,
    output: Path,
    keys: list[str],
    how: str,
    options: _ReducerOptions,
    check: Callable[[], None],
    timeout: float | None,
) -> str:
    plan = {
        "op": "join",
        "keys": keys,
        "how": how,
        "left": {"op": "scan", "name": "left_input"},
        "right": {"op": "scan", "name": "right_input"},
    }
    sources = {"left_input": (left.path, left.sha256), "right_input": (right.path, right.sha256)}
    return _local_plan(command, lease, bucket, sources, output, plan, options, check, timeout)


def _keys(keys: Iterable[str]) -> list[str]:
    keys = [keys] if isinstance(keys, str) else list(keys)
    if not keys or any(not isinstance(k, str) or not k for k in keys) or len(keys) != len(set(keys)):
        raise ValueError("Supply one or more distinct nonempty key names")
    return keys


def _join_schema(left: pa.Schema, right: pa.Schema, keys: Sequence[str], how: str | None) -> pa.Schema:
    for key in keys:
        if key not in left.names or key not in right.names:
            raise JobError("invalid_query", f"Missing join key {key!r}")
        if left.field(key).type != right.field(key).type:
            raise JobError("invalid_query", f"Join key {key!r} has different input types")
    fields = list(left)
    for field in right:
        if field.name in keys:
            continue
        if field.name in left.names:
            raise JobError("invalid_query", f"Duplicate output column {field.name!r}")
        fields.append(field.with_nullable(True) if how == "left" else field)
    return pa.schema(fields)


@dataclass
class _Runtime:
    command: list[str]
    keys: list[str]
    reducers: int
    workers: int
    attempts: int
    options: dict[str, int]
    output_limit: int
    timeout: float | None
    stop: Event
    cancel: Event | None

    def check(self) -> None:
        if self.stop.is_set() or (self.cancel is not None and self.cancel.is_set()):
            raise JobError("cancelled", "Shuffle job cancelled")

    def parallel(self, count: int, task: Callable[[int], _T]) -> list[_T]:
        return jobs._parallel(count, self.workers, task, self.stop, self.check)


def _side(
    runtime: _Runtime,
    base: Path,
    identity: str,
    records: Sequence[jobs._InputRecord],
    stamps: Sequence[jobs._SourceStamp],
    plan: _MapPlan,
    phase_timings: dict[str, float] | None = None,
) -> tuple[tuple[MapWinner, ...], tuple[PartitionResult, ...]]:
    check = runtime.check

    def map_one(index: int) -> MapWinner:
        p = records[index]
        folder = base / "maps" / f"part-{index:08d}"

        def execute(stage: Path, lease: int, attempt: str, _: int) -> dict[str, object]:
            started = monotonic()
            buckets = stage / "buckets"
            buckets.mkdir()
            jobs._verify_source(Path(p["path"]), stamps[index], p["id"])
            input_rows = _input_rows(p, check)
            request = {
                "version": 3,
                "queryId": attempt,
                "action": "shuffle",
                "options": runtime.options,
                "sources": {"input": {"path": p["path"], "format": p["format"]}},
                "plan": plan.wire,
                "shuffle": {
                    "keys": runtime.keys,
                    "buckets": runtime.reducers,
                    "directory": str(buckets),
                    "maxOutputBytes": runtime.output_limit,
                },
            }
            with tempfile.TemporaryDirectory(dir=stage) if plan.spill else nullcontext() as scratch:
                if scratch is not None:
                    request["options"] = {**runtime.options, "spillDirectory": scratch}
                jobs._execute(runtime.command, request, stage, lease, check, runtime.timeout, 1 << 20)
            jobs._verify_source(Path(p["path"]), stamps[index], p["id"])
            report = json.loads((stage / "result.arrows").read_bytes())
            (stage / "result.arrows").unlink()
            if report["hashVersion"] != _HASH_VERSION or len(report["partitions"]) != runtime.reducers:
                raise JobError("invalid_output", "Native map returned an incompatible hash manifest")
            files = []
            for bucket, stat in enumerate(report["partitions"]):
                name = f"bucket-{bucket:05d}.arrows"
                file = buckets / name
                if (
                    stat["file"] != name
                    or stat["bucket"] != bucket
                    or stat["bytes"] != file.stat().st_size
                    or stat["rows"] != arrow_rows(file, check)
                    or (plan.schema is not None and not _schema(file).equals(plan.schema, check_metadata=False))
                ):
                    raise JobError("invalid_output", f"Invalid native map output for bucket {bucket}")
                with file.open("rb") as stream:
                    os.fsync(stream.fileno())
                files.append(
                    {
                        "bucket": bucket,
                        "file": f"buckets/{name}",
                        "rows": stat["rows"],
                        "bytes": stat["bytes"],
                        "sha256": digest(file, check),
                    }
                )
            output_rows = sum(f["rows"] for f in files)
            if output_rows > input_rows or (not plan.reduces_rows and output_rows != input_rows):
                raise JobError("invalid_output", f"Map row count differs from source {p['id']!r}")
            sync_dir(buckets)
            receipt = {
                "version": 1,
                "job": identity,
                "partition": p["id"],
                "attempt": attempt,
                "worker": f"{report['workerHost']}/pid-{report['workerPid']}",
                "hashVersion": _HASH_VERSION,
                "buckets": files,
                "inputRows": input_rows,
                "inputBytes": p["bytes"],
                "elapsedSeconds": monotonic() - started,
            }
            if plan.reduces_rows:
                receipt["outputRows"] = output_rows
            return receipt

        return _task(
            folder,
            p["id"],
            runtime.attempts,
            check,
            lambda: _map_result(folder, identity, p["id"], runtime.reducers, check, plan),
            execute,
        )

    started = monotonic() if phase_timings is not None else 0.0
    maps = runtime.parallel(len(records), map_one)
    if phase_timings is not None:
        exchanged_at = monotonic()
        phase_timings["repartition_and_map_checkpoints_seconds"] = exchanged_at - started

    def exchange_one(bucket: int) -> PartitionResult:
        folder = base / "exchanges" / f"part-{bucket:08d}"
        inputs = [m.buckets[bucket] for m in maps]
        return jobs._exchange_parts(folder, f"{identity}/{bucket}", inputs, check, runtime.output_limit)

    exchanges = runtime.parallel(runtime.reducers, exchange_one)
    if phase_timings is not None:
        phase_timings["write_exchange_checkpoints_seconds"] = monotonic() - exchanged_at
    return tuple(maps), tuple(exchanges)


def run_grouped_aggregate(
    partitions: Iterable[Partition],
    checkpoint: Path | str,
    *,
    keys: Iterable[str],
    metrics: Iterable[_Metric | Mapping[str, object]],
    reducers: int = 2,
    max_workers: int = 2,
    max_attempts: int = 3,
    backend: _ReduceBackend | None = None,
    cancel: Event | None = None,
    batch_size: int = 8192,
    max_state_rows: int = 1_000_000,
    max_memory_bytes: int = 256 << 20,
    max_spill_bytes: int = 1 << 30,
    max_output_bytes: int = 1 << 30,
    spill: bool = True,
    timeout_seconds: float | None = None,
    phase_timings: dict[str, float] | None = None,
    partial_aggregation: bool = False,
    adaptive_reducers: bool = False,
    reducer_target_rows: int = 65536,
    reducer_target_bytes: int = 8 << 20,
) -> GroupedJobResult:
    """Hash projected rows, optionally combining COUNT, MIN and MAX locally before exchange."""
    keys = _keys(keys)
    return cast(
        GroupedJobResult,
        _run_shuffle(
            {"input": partitions},
            checkpoint,
            keys,
            _measures(keys, metrics),
            None,
            reducers,
            max_workers,
            max_attempts,
            backend,
            cancel,
            batch_size,
            max_state_rows,
            max_memory_bytes,
            max_spill_bytes,
            max_output_bytes,
            spill,
            timeout_seconds,
            phase_timings,
            partial_aggregation=partial_aggregation,
            adaptive_reducers=adaptive_reducers,
            reducer_target_rows=reducer_target_rows,
            reducer_target_bytes=reducer_target_bytes,
        ),
    )


def run_partitioned_join(
    left_partitions: Iterable[Partition],
    right_partitions: Iterable[Partition],
    checkpoint: Path | str,
    *,
    keys: Iterable[str],
    how: str = "inner",
    reducers: int = 2,
    max_workers: int = 2,
    max_attempts: int = 3,
    backend: _JoinBackend | None = None,
    cancel: Event | None = None,
    batch_size: int = 8192,
    max_state_rows: int = 1_000_000,
    max_memory_bytes: int = 256 << 20,
    max_spill_bytes: int = 1 << 30,
    max_output_bytes: int = 1 << 30,
    spill: bool = True,
    timeout_seconds: float | None = None,
) -> JoinedJobResult:
    """Hash both full inputs on the same keys and execute an inner or left equijoin per bucket."""
    if how not in ("inner", "left"):
        raise ValueError("how must be 'inner' or 'left'")
    return cast(
        JoinedJobResult,
        _run_shuffle(
            {"left": left_partitions, "right": right_partitions},
            checkpoint,
            _keys(keys),
            None,
            how,
            reducers,
            max_workers,
            max_attempts,
            backend,
            cancel,
            batch_size,
            max_state_rows,
            max_memory_bytes,
            max_spill_bytes,
            max_output_bytes,
            spill,
            timeout_seconds,
        ),
    )


def _schema(path: Path) -> pa.Schema:
    with pa.ipc.open_stream(path) as reader:
        return reader.schema


def _can_combine(measures: Sequence[Mapping[str, str]] | None) -> bool:
    # Mixed or order-sensitive lists stay together on the raw exchange path.
    if not measures:
        return False
    return all(m["fn"] in ("min", "max", "count") for m in measures)


def _combine(
    plan: _MapPlan, keys: list[str], measures: list[dict[str, str]], spill: bool
) -> tuple[_MapPlan, list[dict[str, str]]]:
    wire = {"op": "aggregate", "input": plan.wire, "keys": keys, "metrics": measures}
    schema = None if plan.schema is None else _expected_output(plan.schema, keys, measures)
    merge = [
        {"fn": "merge_count" if m["fn"] == "count" else m["fn"], "name": m["name"], "column": m["name"]}
        for m in measures
    ]
    return _MapPlan(wire, reduces_rows=True, schema=schema, spill=spill), merge


def _run_shuffle(
    sides: Mapping[str, Iterable[Partition]],
    checkpoint: Path | str,
    keys: list[str],
    measures: list[dict[str, str]] | None,
    how: str | None,
    reducers: int,
    max_workers: int,
    max_attempts: int,
    backend: _ReduceBackend | _JoinBackend | None,
    cancel: Event | None,
    batch_size: int,
    max_state_rows: int,
    max_memory_bytes: int,
    max_spill_bytes: int,
    max_output_bytes: int,
    spill: bool,
    timeout_seconds: float | None,
    phase_timings: dict[str, float] | None = None,
    *,
    partial_aggregation: bool = False,
    adaptive_reducers: bool = False,
    reducer_target_rows: int = 65536,
    reducer_target_bytes: int = 8 << 20,
    prepare: Callable[[_Inputs, Callable[[], None]], tuple[dict[str, _MapPlan], dict[str, object]]] | None = None,
    finalize: Callable[
        [_BaseJob, _Runtime, _ReducerOptions, pa.Schema], tuple[DistributedJobResult, list[dict[str, object]]]
    ]
    | None = None,
) -> _BaseJob | DistributedJobResult:
    started = monotonic() if phase_timings is not None else 0.0
    _adaptive_shuffle.validate(adaptive_reducers, reducer_target_rows, reducer_target_bytes, grouped=how is None)
    jobs._positive(reducers, "reducers", 256)
    jobs._positive(max_workers, "max_workers", 2**31 - 1)
    jobs._positive(max_attempts, "max_attempts", 2**31 - 1)
    jobs._positive(max_output_bytes, "max_output_bytes")
    if type(partial_aggregation) is not bool:
        raise ValueError("partial_aggregation must be a boolean")
    if type(spill) is not bool:
        raise ValueError("spill must be a boolean")
    options = {
        "batchSize": jobs._positive(batch_size, "batch_size", 2**31 - 1),
        "maxStateRows": jobs._positive(max_state_rows, "max_state_rows", 2**31 - 1),
        "maxMemoryBytes": jobs._positive(max_memory_bytes, "max_memory_bytes"),
        "maxSpillBytes": jobs._positive(max_spill_bytes, "max_spill_bytes"),
    }
    if timeout_seconds is not None:
        if type(timeout_seconds) not in (int, float) or not 0 < timeout_seconds <= (2**31 - 1) / 1000:
            raise ValueError("timeout_seconds must be positive and fit in signed 32-bit milliseconds")
        options["timeoutMilliseconds"] = math.ceil(timeout_seconds * 1000)
    runtime = _Runtime(
        [], keys, reducers, max_workers, max_attempts, options, max_output_bytes, timeout_seconds, Event(), cancel
    )
    inputs = {name: jobs._inputs(parts, runtime.check) for name, parts in sides.items()}
    placement = prepare(inputs, runtime.check) if prepare is not None else None
    runtime.command = _transport._host_command()
    engine = jobs._engine_build(runtime.command, runtime.check)
    remote_build = getattr(backend, "identity", None)
    if remote_build is not None and (
        remote_build.get("engine") != engine.get("identity") or remote_build.get("buildSha256") != engine["sha256"]
    ):
        raise JobError("engine_identity", "Remote pool and local shuffle mapper use different native builds")
    spec: dict[str, object] = {
        "version": 1,
        "protocol": 3,
        "hashVersion": _HASH_VERSION,
        "reducers": reducers,
        "keys": keys,
        "options": options,
        "spill": spill,
        "maxOutputBytes": max_output_bytes,
        "engine": engine,
    }
    plan: dict[str, object] = {"op": "scan", "name": "input"}
    if how is None:
        assert measures is not None
        spec.update(metrics=measures, inputs=inputs["input"][0])
        columns = list(
            dict.fromkeys(keys + [m[field] for m in measures for field in ("column", "orderBy") if field in m])
        )
        plan = {"op": "project", "input": plan, "columns": [{"name": c, "expr": {"col": c}} for c in columns]}
        spec_name = "grouped.json"
    else:
        spec.update(how=how, leftInputs=inputs["left"][0], rightInputs=inputs["right"][0])
        spec_name = "join.json"
    if placement is None:
        plans = {side: _MapPlan(plan) for side in sides}
    else:
        plans, recovery = placement
        spec["placement"] = recovery
    if partial_aggregation and _can_combine(measures):
        assert measures is not None
        plans["input"], measures = _combine(plans["input"], keys, measures, spill)
        # Keep the requested metrics in the original spec. A raw exchange and a
        # partial exchange must never resume from each other's committed files.
        spec["partialAggregation"] = {"version": 1, "merge": measures}
    if adaptive_reducers:
        spec["adaptiveReducers"] = {
            "version": 1,
            "targetRows": reducer_target_rows,
            "targetBytes": reducer_target_bytes,
        }
    identity = hashlib.sha256(encoded(spec)).hexdigest()
    root = Path(checkpoint).expanduser().resolve()
    bases = {side: root if how is None else root / side for side in sides}
    durable_mkdir(root)
    with lock_dir(root):
        if not (root / spec_name).exists() and any(not owned_uuid(p.name, ".repark-pending-") for p in root.iterdir()):
            raise JobError("checkpoint_mismatch", "A new shuffle checkpoint requires a dedicated empty directory")
        fixed_json(root / spec_name, spec)
        folders = [(root / "reducers", reducers)]
        for side, (records, _) in inputs.items():
            folders.extend([(bases[side] / "maps", len(records)), (bases[side] / "exchanges", reducers)])
        for parent, count in folders:
            durable_mkdir(parent)
            for i in range(count):
                (parent / f"part-{i:08d}").mkdir(exist_ok=True)
            sync_dir(parent)

    if phase_timings is not None:
        phase_timings["inspect_sources_and_prepare_checkpoint_seconds"] = monotonic() - started
    maps, exchanges = {}, {}
    for side, (records, stamps) in inputs.items():
        side_identity = identity if how is None else f"{identity}/{side}"
        maps[side], exchanges[side] = _side(
            runtime, bases[side], side_identity, records, stamps, plans[side], phase_timings
        )
    started = monotonic() if phase_timings is not None else 0.0
    schemas = {side: _schema(parts[0].path) for side, parts in exchanges.items()}
    if how is None:
        assert measures is not None
        expected = _expected_output(schemas["input"], keys, measures)
    else:
        expected = _join_schema(schemas["left"], schemas["right"], keys, how)
    reducer_options: _ReducerOptions = {
        "batchSize": options["batchSize"],
        "maxStateRows": options["maxStateRows"],
        "maxMemoryBytes": options["maxMemoryBytes"],
        "maxSpillBytes": options["maxSpillBytes"],
        "spill": spill,
        "maxOutputBytes": max_output_bytes,
    }
    if "timeoutMilliseconds" in options:
        reducer_options["timeoutMilliseconds"] = options["timeoutMilliseconds"]

    adaptive = None
    reducer_inputs = exchanges
    if adaptive_reducers:
        assert measures is not None
        adaptive = _adaptive_shuffle.prepare(
            root,
            identity,
            exchanges["input"],
            schemas["input"],
            runtime,
            reducer_target_rows,
            reducer_target_bytes,
            len(measures),
        )
        reducer_inputs = {"input": adaptive.exchanges}

    def reduce_one(bucket: int) -> ReducerWinner | JoinReducerWinner:
        parts = {side: outcomes[bucket] for side, outcomes in reducer_inputs.items()}
        for side, part in parts.items():
            if not _schema(part.path).equals(schemas[side], check_metadata=False):
                raise JobError("schema_mismatch", f"Shuffle buckets differ in {side} schema")
        folder = root / "reducers" / f"part-{bucket:08d}"
        return _reduce_bucket(
            runtime, folder, identity, bucket, parts, expected, measures, how, reducer_options, backend
        )

    if adaptive is None:
        results = tuple(runtime.parallel(reducers, reduce_one))
    else:
        scheduled = runtime.parallel(len(adaptive.groups), lambda index: reduce_one(adaptive.run_order[index]))
        results = tuple(sorted(scheduled, key=lambda result: result.bucket))
    if phase_timings is not None:
        committed_at = monotonic()
        phase_timings["reduce_and_publish_checkpoints_seconds"] = committed_at - started
    completed: dict[str, object] = {
        "version": 1,
        "job": identity,
        "reducers": [{"bucket": r.bucket, "attempt": r.attempt, "sha256": r.sha256} for r in results],
    }
    job: _BaseJob
    if how is None:
        completed.update(maps=[m.attempt for m in maps["input"]], exchanges=[e.attempt for e in exchanges["input"]])
        job = GroupedJobResult(
            root, identity, maps["input"], exchanges["input"], cast(tuple[ReducerWinner, ...], results), adaptive
        )
        if adaptive is not None:
            completed["adaptive"] = {
                "scheduleSha256": digest(root / "adaptive.json", runtime.check),
                "exchanges": [e.attempt for e in adaptive.exchanges],
            }
    else:
        for side in sides:
            completed[side + "Maps"] = [m.attempt for m in maps[side]]
            completed[side + "Exchanges"] = [e.attempt for e in exchanges[side]]
        job = JoinedJobResult(
            root,
            identity,
            maps["left"],
            maps["right"],
            exchanges["left"],
            exchanges["right"],
            cast(tuple[JoinReducerWinner, ...], results),
        )
    output: _BaseJob | DistributedJobResult = job
    if finalize is not None:
        output, completed["stages"] = finalize(job, runtime, reducer_options, expected)
    runtime.check()
    for records, stamps in inputs.values():
        for p, stamp in zip(records, stamps):
            runtime.check()
            jobs._verify_source(Path(p["path"]), stamp, p["id"])
    with lock_dir(root):
        runtime.check()
        fixed_json(root / "complete.json", completed)
    if phase_timings is not None:
        phase_timings["verify_sources_and_publish_completion_seconds"] = monotonic() - committed_at
    return output


def _reduce_bucket(
    runtime: _Runtime,
    folder: Path,
    identity: str,
    bucket: int,
    parts: Mapping[str, PartitionResult],
    expected: pa.Schema,
    measures: list[dict[str, str]] | None,
    how: str | None,
    options: _ReducerOptions,
    backend: _ReduceBackend | _JoinBackend | None,
) -> ReducerWinner | JoinReducerWinner:
    name = f"bucket-{bucket}"
    job = hashlib.sha256(encoded([identity, bucket, *(p.sha256 for p in parts.values())])).hexdigest()
    receipt: dict[str, str | int] = {}
    for side, part in parts.items():
        receipt.update({side + "Rows": part.rows, side + "Bytes": part.bytes, side + "Sha256": part.sha256})
    check = runtime.check
    if how is None:
        part = parts["input"]
        lower, upper = min(1, part.rows), part.rows
    else:
        left, right = parts["left"], parts["right"]
        lower = left.rows if how == "left" else 0
        upper = left.rows * max(int(how == "left"), right.rows)

    def verify() -> ReducerWinner | JoinReducerWinner | None:
        result = verify_result(folder, job, name, check)
        if result is None:
            return None
        data = json.loads((folder / "winner/commit.json").read_bytes())
        if (
            not _schema(result.path).equals(expected, check_metadata=False)
            or not lower <= result.rows <= upper
            or data.get("bucket") != bucket
            or any(data.get(k) != v for k, v in receipt.items())
            or not isinstance(data.get("worker"), str)
            or not data["worker"]
            or type(data.get("elapsedSeconds")) not in (float, int)
            or not math.isfinite(data["elapsedSeconds"])
            or data["elapsedSeconds"] < 0
        ):
            raise JobError("checkpoint_corrupt", f"Invalid reducer receipt or schema for {name}")
        info = dict(vars(result), bucket=bucket, worker=data["worker"], elapsed_seconds=data["elapsedSeconds"])
        if how is None:
            return ReducerWinner(**info, input_rows=part.rows, input_bytes=part.bytes)
        return JoinReducerWinner(
            **info,
            left_rows=left.rows,
            left_bytes=left.bytes,
            left_sha256=left.sha256,
            right_rows=right.rows,
            right_bytes=right.bytes,
            right_sha256=right.sha256,
        )

    def execute(stage: Path, lease: int, attempt: str, index: int) -> dict[str, object]:
        start = monotonic()
        out = stage / "result.arrows"
        if how is None:
            assert measures is not None
            if backend is None:
                worker = _local_reduce(
                    runtime.command,
                    lease,
                    bucket,
                    part.path,
                    out,
                    runtime.keys,
                    measures,
                    options,
                    check,
                    part.sha256,
                    runtime.timeout,
                )
            else:
                worker = cast(_ReduceBackend, backend).reduce(
                    bucket,
                    part.path,
                    out,
                    groups=runtime.keys,
                    measures=measures,
                    options=options,
                    check=check,
                    expected_sha256=part.sha256,
                    expected_rows=part.rows,
                    attempt=index,
                )
        elif backend is None:
            worker = _local_join(
                runtime.command, lease, bucket, left, right, out, runtime.keys, how, options, check, runtime.timeout
            )
        else:
            worker = cast(_JoinBackend, backend).join(
                bucket,
                left.path,
                right.path,
                out,
                keys=runtime.keys,
                how=how,
                options=options,
                check=check,
                expected_left_sha256=left.sha256,
                expected_left_rows=left.rows,
                expected_right_sha256=right.sha256,
                expected_right_rows=right.rows,
                attempt=index,
            )
        if not isinstance(worker, str) or not worker:
            raise JobError("invalid_output", "Reducer returned an invalid worker identity")
        size = out.stat().st_size
        if size > runtime.output_limit:
            raise JobError("resource_limit", f"{name} exceeds max_output_bytes")
        count = arrow_rows(out, check)
        if not _schema(out).equals(expected, check_metadata=False) or not lower <= count <= upper:
            raise JobError("invalid_output", f"{name} returned an incompatible schema or row count")
        with out.open("rb") as stream:
            os.fsync(stream.fileno())
        return {
            "version": 1,
            "job": job,
            "partition": name,
            "attempt": attempt,
            "rows": count,
            "bytes": size,
            "sha256": digest(out, check),
            "worker": worker,
            "bucket": bucket,
            **receipt,
            "elapsedSeconds": monotonic() - start,
        }

    return cast(ReducerWinner | JoinReducerWinner, _task(folder, name, runtime.attempts, check, verify, execute))
