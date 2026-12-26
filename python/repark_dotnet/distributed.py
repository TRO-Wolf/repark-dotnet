"""Explicit physical placement for the standalone durable shuffle scheduler."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from threading import Event
from typing import Any, NoReturn, TypedDict, cast

import pyarrow as pa
import pyarrow.parquet as pq

from . import functions as F
from . import jobs, shuffle
from ._distributed_stages import DistributedJobResult, _BoundStage, execute_stages
from ._job_checkpoint import JobError, encoded
from .dataframe import _Argument, _arguments, _SortColumn

__all__ = ["DistributedJobResult", "DistributedPlan", "PartitionedScan", "PlacementError", "current_timestamp", "scan"]

_MetricArg = F._Metric | Mapping[str, object]
_PROFILE = "repark-native-v1"
_NUMERIC = (pa.int32(), pa.int64(), pa.float32(), pa.float64())
_SCALAR = (*_NUMERIC, pa.null(), pa.bool_(), pa.string(), pa.date32())
_BOOLEAN = (pa.bool_(), pa.null())
_COMPARISONS = ("eq", "ne", "lt", "le", "gt", "ge")
# Leave sufficient room inside the native 4 MiB request and the remote 64 KiB header
# for paths, options, identities and attempt metadata.
_MAP_PLAN_BYTES, _REDUCER_PLAN_BYTES = 3 << 20, 48 << 10


class _WindowOrderRequired(TypedDict):
    column: str
    descending: bool


class _WindowOrder(_WindowOrderRequired, total=False):
    nullsFirst: bool


class _WindowRequired(TypedDict):
    fn: str
    partition: list[str]
    order: list[_WindowOrder]


class _WindowSpec(_WindowRequired, total=False):
    column: str
    offset: int
    default: dict[str, object]


class PlacementError(JobError):
    """A plan cannot be placed on the distributed scheduler; there is no local fallback."""

    def __init__(self, message: str) -> None:
        super().__init__("unsupported_distributed_plan", message)


def scan(partitions: Iterable[jobs.Partition]) -> PartitionedScan:
    """Reference ordered, immutable IPC-stream or Parquet files without reading them."""
    parts, ids = [], set()
    for part in partitions:
        if not isinstance(part, jobs.Partition) or not isinstance(part.id, str) or not part.id or part.id in ids:
            raise ValueError("Each scan needs unique, nonempty Partition IDs")
        if part.format not in ("ipc", "parquet"):
            raise ValueError("Each scan partition must be 'ipc' or 'parquet'")
        ids.add(part.id)
        parts.append(jobs.Partition(part.id, Path(part.path).expanduser().absolute(), part.format))
    if not parts:
        raise ValueError("Supply at least one partition per scan")
    return PartitionedScan(tuple(parts))


def current_timestamp() -> F.Column:
    """The UTC query clock supplied to explain() and run(); never the mapper's wall clock."""
    return F.Column({"op": "currentTimestamp"}, "current_timestamp()")


def _not_placed(operation: str) -> Callable[..., NoReturn]:
    def fail(*args: object, **kwargs: object) -> NoReturn:
        raise PlacementError(f"{operation} has no supported distributed placement")

    return fail


@dataclass(frozen=True)
class PartitionedScan:
    _partitions: tuple[jobs.Partition, ...]
    # Byte-encoded filters avoid retaining user-mutable Column expressions.
    _steps: tuple[bytes | tuple[str, ...], ...] = ()

    def select(self, *columns: str | list[str] | tuple[str, ...]) -> PartitionedScan:
        """Keep named columns in order. Computed projections and aliases are not placed."""
        return PartitionedScan(self._partitions, (*self._steps, tuple(shuffle._keys(_arguments(columns)))))

    def filter(self, predicate: F.Column) -> PartitionedScan:
        """Run a deterministic scalar predicate on this input before the exchange."""
        if not isinstance(predicate, F.Column):
            raise TypeError("filter expects a RePark Column predicate")
        return PartitionedScan(self._partitions, (*self._steps, encoded(predicate._expr)))

    def group_by(self, *keys: str | list[str] | tuple[str, ...]) -> _GroupedScan:
        if not _arguments(keys):
            raise PlacementError("A global aggregate without group keys is not distributed")
        return _GroupedScan(self, tuple(shuffle._keys(_arguments(keys))))

    def join(self, right: PartitionedScan, on: Iterable[str], how: str = "inner") -> DistributedPlan:
        """Hash both inputs on identical, named keys. Supports inner and left equijoins."""
        if not isinstance(right, PartitionedScan):
            raise PlacementError("An equijoin requires two partitioned scans")
        if how not in ("inner", "left"):
            raise PlacementError("Only inner and left equijoins are distributed")
        return DistributedPlan(self, tuple(shuffle._keys(on)), _right=right, _how=how)

    order_by = _not_placed("Global sort")
    limit = _not_placed("Global limit")
    distinct = _not_placed("Global distinct")
    window = _not_placed("Partitioned windows")


@dataclass(frozen=True)
class _GroupedScan:
    _scan: PartitionedScan
    _keys: tuple[str, ...]

    def agg(self, *metrics: _Argument[_MetricArg]) -> DistributedPlan:
        """Aggregate named source columns; use repark_dotnet.functions for the metrics."""
        try:
            measures = shuffle._measures(self._keys, _arguments(metrics))
        except ValueError as exc:
            raise PlacementError(str(exc)) from exc
        return DistributedPlan(self._scan, self._keys, _metrics=encoded(measures))


@dataclass(frozen=True)
class DistributedPlan:
    _left: PartitionedScan
    _keys: tuple[str, ...]
    _metrics: bytes | None = None
    _right: PartitionedScan | None = None
    _how: str | None = None
    _stages: tuple[bytes, ...] = ()

    def explain(
        self,
        *,
        reducers: int = 2,
        backend: shuffle._ReduceBackend | shuffle._JoinBackend | None = None,
        query_clock: datetime | None = None,
        partial_aggregation: bool = False,
        adaptive_reducers: bool = False,
        reducer_target_rows: int = 65536,
        reducer_target_bytes: int = 8 << 20,
    ) -> dict[str, Any]:
        """Describe placement from input schemas and file sizes, without executing any task."""
        jobs._positive(reducers, "reducers", 256)
        shuffle._adaptive_shuffle.validate(
            adaptive_reducers, reducer_target_rows, reducer_target_bytes, grouped=self._right is None
        )
        reducer_executor = self._executor(backend)
        inputs = {}
        for side, parts in self._sides().items():
            records: list[jobs._InputEntry] = []
            stamps: list[jobs._SourceStamp] = []
            for part in parts:
                path = Path(part.path).resolve(strict=True)
                stamp = jobs._source_stamp(path)
                records.append({"id": part.id, "path": str(path), "format": part.format, "bytes": stamp[2]})
                stamps.append(stamp)
            inputs[side] = records, stamps
        _, _, description, _ = self._prepare(inputs, _clock(query_clock), lambda: None)
        if type(partial_aggregation) is not bool:
            raise ValueError("partial_aggregation must be a boolean")
        if partial_aggregation:
            description["partialAggregation"] = shuffle._can_combine(self._measures())
        if adaptive_reducers:
            description["adaptiveReducers"] = {
                "version": 1,
                "targetRows": reducer_target_rows,
                "targetBytes": reducer_target_bytes,
                "decision": "verified-exchange-rows-and-bytes",
            }
        return {**description, "reducers": reducers, "reducerExecutor": reducer_executor}

    def run(
        self,
        checkpoint: Path | str,
        *,
        reducers: int = 2,
        max_workers: int = 2,
        max_attempts: int = 3,
        backend: shuffle._ReduceBackend | shuffle._JoinBackend | None = None,
        cancel: Event | None = None,
        query_clock: datetime | None = None,
        batch_size: int = 8192,
        max_state_rows: int = 1_000_000,
        max_memory_bytes: int = 256 << 20,
        max_spill_bytes: int = 1 << 30,
        max_output_bytes: int = 1 << 30,
        spill: bool = True,
        partial_aggregation: bool = False,
        adaptive_reducers: bool = False,
        reducer_target_rows: int = 65536,
        reducer_target_bytes: int = 8 << 20,
        timeout_seconds: float | None = None,
    ) -> shuffle.GroupedJobResult | shuffle.JoinedJobResult | DistributedJobResult:
        """Execute or resume the placed plan on a dedicated durable checkpoint directory."""
        self._executor(backend)
        clock = _clock(query_clock)

        stages: list[_BoundStage] = []

        def prepare(
            inputs: shuffle._Inputs, check: Callable[[], None]
        ) -> tuple[dict[str, shuffle._MapPlan], dict[str, object]]:
            nonlocal stages
            plans, recovery, _, stages = self._prepare(inputs, clock, check)
            return plans, recovery

        def finalize(
            base: shuffle._BaseJob, runtime: shuffle._Runtime, options: shuffle._ReducerOptions, schema: pa.Schema
        ) -> tuple[DistributedJobResult, list[dict[str, object]]]:
            return execute_stages(base, runtime, options, schema, stages)

        return shuffle._run_shuffle(
            self._sides(),
            checkpoint,
            list(self._keys),
            self._measures(),
            self._how,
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
            partial_aggregation=partial_aggregation,
            adaptive_reducers=adaptive_reducers,
            reducer_target_rows=reducer_target_rows,
            reducer_target_bytes=reducer_target_bytes,
            prepare=prepare,
            finalize=finalize if self._stages else None,
        )

    def _sides(self) -> dict[str, tuple[jobs.Partition, ...]]:
        return (
            {"input": self._left._partitions}
            if self._right is None
            else {"left": self._left._partitions, "right": self._right._partitions}
        )

    def _measures(self) -> list[dict[str, str]] | None:
        return json.loads(self._metrics) if self._metrics is not None else None

    def _executor(self, backend: shuffle._ReduceBackend | shuffle._JoinBackend | None) -> str:
        if backend is None:
            return "local-native-process"
        operation = "reduce" if self._right is None else "join"
        if not callable(getattr(backend, operation, None)):
            raise PlacementError(f"The specified reducer backend does not support {operation!r}")
        return "remote-reducer-backend"

    def _prepare(
        self,
        inputs: Mapping[str, tuple[Sequence[jobs._InputEntry], Sequence[jobs._SourceStamp]]],
        clock: str | None,
        check: Callable[[], None],
    ) -> tuple[dict[str, shuffle._MapPlan], dict[str, object], dict[str, object], list[_BoundStage]]:
        measures = self._measures()
        operation = "grouped-aggregate" if self._right is None else f"{self._how}-equijoin"
        if len(encoded([self._keys, measures, self._how])) > _REDUCER_PLAN_BYTES:
            raise PlacementError("Distributed reducer specification exceeds the supported size")
        required = None
        if measures is not None:
            columns = (m[field] for m in measures for field in ("column", "orderBy") if field in m)
            required = list(dict.fromkeys((*self._keys, *columns)))
        plans, sides, logical = {}, {}, {}
        for side, (records, stamps) in inputs.items():
            source = self._right if side == "right" else self._left
            assert source is not None
            plans[side], sides[side], logical[side] = _bind_scan(
                source, records, stamps, self._keys, required, clock, check
            )

        if measures is not None:
            expected = shuffle._expected_output(plans["input"].schema, self._keys, measures)
        else:
            expected = shuffle._join_schema(plans["left"].schema, plans["right"].schema, self._keys, self._how)
        stages, physical_stages, expected = self._prepare_stages(expected, check)
        canonical = {"operator": operation, "keys": self._keys, "metrics": measures, "inputs": logical}
        if stages:
            canonical["stages"] = [stage for stage, _ in stages]
        plan_digest = hashlib.sha256(encoded(canonical)).hexdigest()
        recovery = {
            "version": 1,
            "semanticProfile": _PROFILE,
            "queryClock": clock,
            "planDigest": plan_digest,
            "mapPlans": {side: p.wire for side, p in plans.items()},
        }
        exchanges = [{"input": side, "executor": "local-checkpoint-coordinator", "kind": "hash"} for side in sides]
        description: dict[str, object] = {
            "operator": operation,
            "semanticProfile": _PROFILE,
            "queryClock": clock,
            "planDigest": plan_digest,
            "deterministic": True,
            "outputSchema": str(expected),
            "distribution": {"kind": "hash", "keys": list(self._keys), "version": shuffle._HASH_VERSION},
            "exchanges": exchanges,
            "requiredOrder": "declared file order and source row order within each key",
            "outputOrder": "unspecified",
            "scans": sides,
            "metrics": measures,
        }
        if stages:
            recovery.update(stageVersion=1, stages=canonical["stages"])
            description["stages"] = physical_stages
            exchanges.extend(stage["exchange"] for stage in physical_stages)
            description["outputOrder"] = next(
                (stage["outputOrder"] for stage in reversed(physical_stages) if stage["outputOrder"] != "preserved"),
                "bucket order",
            )
            description["distribution"] = physical_stages[-1]["distribution"]
        return plans, recovery, description, stages

    def _prepare_stages(
        self, schema: pa.Schema, check: Callable[[], None]
    ) -> tuple[list[_BoundStage], list[dict[str, Any]], pa.Schema]:
        if len(self._stages) > 24 or any(len(value) > _REDUCER_PLAN_BYTES for value in self._stages):
            raise PlacementError("Distributed continuation exceeds the supported plan size")
        stages, physical = [], []
        for value in self._stages:
            stage = json.loads(value)
            operator = stage["op"]
            if operator == "window":
                if (
                    set(stage) != {"op", "name", "expression"}
                    or not isinstance(stage["name"], str)
                    or not stage["name"]
                ):
                    raise PlacementError("A distributed window needs a name and a window expression")
                window = _window_definition(stage["expression"])
                for column in (*window["partition"], *(key["column"] for key in window["order"])):
                    _field(schema, column)
                name = stage["name"]
                if name in schema.names:
                    raise PlacementError(f"Window output column {name!r} already exists")
                if window["fn"] in ("lag", "lead"):
                    _field(schema, window["column"])
                    schema = _analyze_offset(schema, name, stage["expression"], check)
                else:
                    # Preserve the existing ranking fast path and checkpoint
                    # schema without launching the host for a known Int32 field.
                    schema = schema.append(pa.field(name, pa.int32(), nullable=False))
                distribution = {"kind": "hash", "keys": window["partition"], "version": shuffle._HASH_VERSION}
                exchange = {"kind": "hash", "keys": window["partition"], "executor": "local-checkpoint-coordinator"}
                detail = {
                    "executor": "local-native-process",
                    "requiredOrder": window["order"],
                    "outputOrder": "unspecified",
                }
            else:
                order = stage.get("keys", [])
                for key in order:
                    _field(schema, key["column"])
                distribution = {"kind": "single"}
                exchange = {"kind": "ordered-merge" if order else "gather", "executor": "local-checkpoint-coordinator"}
                detail = {
                    "executor": "local-native-process" if order else "local-checkpoint-coordinator",
                    "requiredOrder": order or "upstream partition order",
                    "outputOrder": order or "preserved",
                }
            stages.append((stage, schema))
            physical.append(
                {**stage, **detail, "distribution": distribution, "exchange": exchange, "outputSchema": str(schema)}
            )
        return stages, physical, schema

    def _append_stage(self, stage: Mapping[str, object]) -> DistributedPlan:
        try:
            packed = encoded(stage)
        except (TypeError, ValueError) as exc:
            raise PlacementError("Distributed continuation requires supported JSON wire literals") from exc
        if len(self._stages) >= 24 or len(packed) > _REDUCER_PLAN_BYTES:
            raise PlacementError("Distributed continuation exceeds the supported plan size")
        return replace(self, _stages=(*self._stages, packed))

    def order_by(self, *columns: _Argument[_SortColumn]) -> DistributedPlan:
        """Globally order the result by named columns or `col(name).asc()`/`.desc()`."""
        arguments: Sequence[_SortColumn] = _arguments(columns)
        try:
            keys = [
                value._wire()
                if isinstance(value, F._SortKey)
                else {"column": F._column_name(value), "descending": False}
                for value in arguments
            ]
        except (TypeError, ValueError) as exc:
            raise PlacementError("Distributed sort requires named columns") from exc
        if not keys or any(
            not isinstance(key["column"], str)
            or not key["column"]
            or type(key["descending"]) is not bool
            or type(key.get("nullsFirst", True)) is not bool
            for key in keys
        ):
            raise PlacementError("Distributed sort requires valid sort keys")
        return self._append_stage({"op": "sort", "keys": keys})

    def limit(self, count: int) -> DistributedPlan:
        """Keep at most count rows globally in the upstream physical order."""
        if type(count) is not int or not 0 <= count < 2**63:
            raise ValueError("limit expects a nonnegative signed 64-bit integer")
        if self._stages:
            previous = json.loads(self._stages[-1])
            if previous["op"] in ("sort", "limit"):
                previous["count"] = min(count, previous.get("count", count))
                return replace(self, _stages=self._stages[:-1])._append_stage(previous)
        return self._append_stage({"op": "limit", "count": count})

    def window(self, name: str, ranking: F.Column) -> DistributedPlan:
        """Append a partitioned ranking, lag or lead window over named source columns."""
        if not isinstance(name, str) or not name or not isinstance(ranking, F.Column):
            raise PlacementError("A distributed window needs a name and a window expression")
        expression = ranking._expr
        _window_definition(expression)
        return self._append_stage({"op": "window", "name": name, "expression": expression})

    distinct = _not_placed("Global distinct")
    filter = _not_placed("Post-exchange filter")
    select = _not_placed("Post-exchange projection")
    join = _not_placed("Chained join")


def _window_definition(expression: object) -> _WindowSpec:
    if not isinstance(expression, dict) or set(expression) != {"window"}:
        raise PlacementError("Only partitioned ranking, lag and lead windows are distributed")
    spec = expression["window"]
    if not isinstance(spec, dict) or not isinstance(spec.get("fn"), str):
        raise PlacementError("A distributed window needs a supported function")
    function = spec["fn"]
    required = {"fn", "partition", "order"}
    if function in ("lag", "lead"):
        required.add("column")
        if not required <= set(spec) <= required | {"offset", "default"}:
            raise PlacementError("Distributed lag/lead accept only a source column, offset and literal default")
        if not isinstance(spec["column"], str) or not spec["column"]:
            raise PlacementError("Distributed lag/lead require a named source column")
        offset = spec.get("offset", 1)
        if type(offset) is not int or not -(2**31 - 1) <= offset <= 2**31 - 1:
            raise PlacementError("Distributed lag/lead offset must be an integer in -2147483647..2147483647")
        default = spec.get("default", {"lit": None})
        if not isinstance(default, dict) or set(default) != {"lit"}:
            raise PlacementError("A distributed lag/lead default must be a literal expression")
    elif function not in ("row_number", "rank", "dense_rank") or set(spec) != required:
        raise PlacementError("Only partitioned row_number, rank, dense_rank, lag and lead windows are distributed")
    partition, order = spec["partition"], spec["order"]
    if (
        not isinstance(partition, list)
        or not partition
        or any(not isinstance(key, str) or not key for key in partition)
        or len(set(partition)) != len(partition)
        or not isinstance(order, list)
        or not order
        or any(
            not isinstance(key, dict)
            or set(key) not in ({"column", "descending"}, {"column", "descending", "nullsFirst"})
            or type(key.get("nullsFirst", True)) is not bool
            or not isinstance(key["column"], str)
            or not key["column"]
            or type(key["descending"]) is not bool
            for key in order
        )
    ):
        raise PlacementError("Distributed windows require named PARTITION BY and ORDER BY keys")
    return cast(_WindowSpec, spec)


def _analyze_offset(
    schema: pa.Schema, name: str, expression: dict[str, object], check: Callable[[], None]
) -> pa.Schema:
    # Bind defaults using the exact native cast and nullability rules. Staging
    # only a zero-row schema keeps this preflight independent of source data,
    # reducer tasks, spill resources and durable checkpoint publication.
    from ._transport import QueryError
    from .session import Session

    check()
    try:
        with Session(reuse_worker=False) as session:
            empty = pa.Table.from_batches([], schema=schema)
            frame = session.createDataFrame(empty).withColumn(name, F.Column(expression, name))
            result = session._analyze(frame._plan)
    except QueryError as exc:
        check()
        raise PlacementError(f"Invalid distributed lag/lead window: {exc}") from exc
    check()
    return result


def _clock(value: datetime | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("query_clock must be a timezone-aware datetime")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _supported(dtype: pa.DataType) -> bool:
    return (
        dtype in _SCALAR
        or pa.types.is_timestamp(dtype)
        or (pa.types.is_decimal128(dtype) and 0 <= dtype.scale <= dtype.precision <= 38)
    )


def _field(schema: pa.Schema, name: str) -> pa.Field:
    if name not in schema.names:
        raise PlacementError(f"Column {name!r} is missing or hidden by an input projection")
    field = schema.field(name)
    if not _supported(field.type):
        raise PlacementError(f"Column {name!r} has an unsupported shuffle or predicate type: {field.type}")
    return field


def _literal_type(value: object) -> pa.DataType:
    if value is None:
        return pa.null()
    if type(value) is bool:
        return pa.bool_()
    if type(value) is int and -(2**63) <= value < 2**63:
        return pa.int64()
    if type(value) is float and math.isfinite(value):
        return pa.float64()
    if isinstance(value, str):
        return pa.string()
    if isinstance(value, dict):
        typ = value.get("type")
        try:
            if typ == "float32" and set(value) == {"type", "value"}:
                raw = value["value"]
                if isinstance(raw, (int, float)) and not isinstance(raw, bool) and math.isfinite(float(raw)):
                    return pa.float32()
                if isinstance(raw, str) and (raw in ("nan", "inf", "-inf") or math.isfinite(float(raw))):
                    return pa.float32()
            if typ == "decimal128" and set(value) == {"type", "precision", "scale", "unscaled"}:
                precision, scale, coefficient = value["precision"], value["scale"], value["unscaled"]
                if (
                    type(precision) is int
                    and type(scale) is int
                    and 0 <= scale <= precision <= 38
                    and precision > 0
                    and isinstance(coefficient, str)
                    and len(coefficient) <= 39
                    and abs(int(coefficient)) < 10**precision
                    and coefficient.removeprefix("-").isascii()
                    and coefficient.removeprefix("-").isdigit()
                ):
                    return pa.decimal128(precision, scale)
            if (
                typ == "date32"
                and set(value) == {"type", "days"}
                and type(value["days"]) is int
                and -(2**31) <= value["days"] < 2**31
            ):
                return pa.date32()
            if (
                typ == "timestamp"
                and set(value) == {"type", "unit", "timezone", "value"}
                and type(value["value"]) is int
                and -(2**63) <= value["value"] < 2**63
                and isinstance(value["timezone"], str)
            ):
                return pa.timestamp(value["unit"], value["timezone"] or None)
        except (ValueError, TypeError):
            pass
    raise PlacementError("Filter literals must be supported scalar RePark literals")


def _comparable(left: pa.DataType, right: pa.DataType) -> bool:
    if pa.types.is_null(left) or pa.types.is_null(right):
        return True
    if pa.types.is_timestamp(left) or pa.types.is_timestamp(right):
        return pa.types.is_timestamp(left) and pa.types.is_timestamp(right) and bool(left.tz) == bool(right.tz)
    if pa.types.is_decimal128(left) or pa.types.is_decimal128(right):
        return all(pa.types.is_decimal128(t) or t in _NUMERIC[:2] for t in (left, right))
    return left == right or (left in _NUMERIC and right in _NUMERIC)


def _predicate(
    expr: object, schema: pa.Schema, clock: str | None, columns: set[str], depth: int = 0
) -> tuple[dict[str, object], pa.DataType]:
    if not isinstance(expr, dict) or depth > 32:
        raise PlacementError("Filter expressions must be simple deterministic scalar predicates")
    if set(expr) == {"col"} and isinstance(expr["col"], str):
        name = expr["col"]
        columns.add(name)
        return expr, _field(schema, name).type
    if set(expr) == {"lit"}:
        return expr, _literal_type(expr["lit"])
    op = expr.get("op")
    if op == "currentTimestamp" and set(expr) == {"op"}:
        if clock is None:
            raise PlacementError("current_timestamp() requires an explicit query_clock")
        return F.lit(datetime.fromisoformat(clock))._expr, pa.timestamp("us", "UTC")

    if op in ("isnull", "isnotnull", "not") and set(expr) == {"op", "arg"}:
        arg, dtype = _predicate(expr["arg"], schema, clock, columns, depth + 1)
        if op == "not" and dtype not in _BOOLEAN:
            raise PlacementError("NOT requires a boolean filter expression")
        return {"op": op, "arg": arg}, pa.bool_()
    if op in (*_COMPARISONS, "and", "or") and set(expr) == {"op", "left", "right"}:
        left, a = _predicate(expr["left"], schema, clock, columns, depth + 1)
        right, b = _predicate(expr["right"], schema, clock, columns, depth + 1)
        if not (a in _BOOLEAN and b in _BOOLEAN if op in ("and", "or") else _comparable(a, b)):
            raise PlacementError(f"Incompatible filter operands for {op!r}: {a}, {b}")
        return {"op": op, "left": left, "right": right}, pa.bool_()
    raise PlacementError(f"Unsupported distributed filter operator: {op!r}")


def _bind_scan(
    source: PartitionedScan,
    records: Sequence[jobs._InputEntry],
    stamps: Sequence[jobs._SourceStamp],
    keys: tuple[str, ...],
    required: list[str] | None,
    clock: str | None,
    check: Callable[[], None],
) -> tuple[shuffle._MapPlan, dict[str, object], list[dict[str, object] | tuple[str, ...]]]:
    steps = [json.loads(step) if isinstance(step, bytes) else step for step in source._steps]
    # Wire JSON includes predicate depth as well as one level per filter and
    # additional levels for the request, projection and typed literals.
    if sum(isinstance(s, dict) for s in steps) > 24:
        raise PlacementError("Too many input filters for a distributed scan")
    expected, expected_read, filters = None, None, None
    for record, stamp in zip(records, stamps):
        check()
        path = Path(record["path"])
        jobs._verify_source(path, stamp, record["id"])
        schema = pq.read_schema(path) if record["format"] == "parquet" else shuffle._schema(path)
        if len(schema.names) != len(set(schema.names)):
            raise PlacementError("Duplicate source column names cannot be distributed")
        # The IPC host validates its entire source schema. Parquet only binds requested fields.
        if record["format"] == "ipc":
            for name in schema.names:
                _field(schema, name)
        visible = schema
        predicates: list[dict[str, object]] = []
        read: set[str] = set()
        for step in steps:
            if isinstance(step, tuple):
                if not set(step) <= set(visible.names):
                    raise PlacementError("An input projection refers to a missing or already hidden column")
                visible = pa.schema([visible.field(name) for name in step])
            else:
                predicate, result_type = _predicate(step, visible, clock, read)
                if result_type not in _BOOLEAN:
                    raise PlacementError("A filter requires a boolean predicate")
                predicates.append(predicate)
        for key in keys:
            _field(visible, key)
        fields = [_field(visible, name) for name in (required if required is not None else visible.names)]
        output = pa.schema(fields)
        read_schema = pa.schema([schema.field(name) for name in sorted(read | set(output.names))])
        if expected is not None and (not output.equals(expected) or not read_schema.equals(expected_read)):
            raise JobError("schema_mismatch", f"Distributed scan schemas differ at partition {record['id']!r}")
        expected, expected_read, filters = output, read_schema, predicates
        jobs._verify_source(path, stamp, record["id"])

    assert expected is not None and expected_read is not None and filters is not None
    wire: dict[str, object] = {"op": "scan", "name": "input"}
    for predicate in filters:
        wire = {"op": "filter", "input": wire, "predicate": predicate}
    # Project over the filter chain: the native Parquet binder reads only output and predicate columns.
    wire = {
        "op": "project",
        "input": wire,
        "columns": [{"name": name, "expr": {"col": name}} for name in expected.names],
    }
    if len(encoded(wire)) > _MAP_PLAN_BYTES:
        raise PlacementError("Distributed mapper specification exceeds the supported size")
    return (
        shuffle._MapPlan(wire, bool(filters), expected),
        {
            "executor": "local-native-process",
            "partitions": len(records),
            "estimatedInputBytes": sum(r["bytes"] for r in records),
            "format": sorted({r["format"] for r in records}),
            "requiredColumns": expected_read.names,
            "exchangeColumns": expected.names,
            "filters": filters,
        },
        steps,
    )
