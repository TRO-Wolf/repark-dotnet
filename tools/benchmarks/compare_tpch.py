"""Validate and compare two tools/benchmarks/tpch.py JSON artifacts without optional dependencies."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from statistics import median, pvariance
from tempfile import NamedTemporaryFile

Object = dict[str, object]
SWITCHES = frozenset(
    "no_join_predicate_pushdown no_fuse_filtered_aggregate no_range_distinct_count no_direct_pair_reduction "
    "no_unique_join_bounds no_clustered_distinct_count no_adaptive_parquet_pages no_parallel_join_probe "
    "no_fuse_multi_aggregate no_reuse_parquet_pages no_sparse_join_probe no_compact_join_replay "
    "no_reuse_parquet_filters no_typed_distinct_count no_clustered_pair_sort no_compact_key_join "
    "no_narrow_pair_spill no_vectorized_join_probe no_narrow_filter_output no_batch_join_probe no_batch_predicates "
    "preserve_join_order no_runtime_join_filters no_arrow_join_spill no_fuse_distinct_count "
    "no_batch_decimal_expressions no_compact_string_groups no_partial_aggregation ordered_aggregation".split()
)
CONTROLS = SWITCHES | {
    "runs",
    "warm_repeats",
    "batch_size",
    "dotnet_tiering",
    "arrow_pool",
    "execution_parallelism",
    "parquet_parallelism",
    "buffer_parquet_input",
    "duckdb_threads",
    "duckdb_memory_limit",
    "join_strategy",
    "repark_dotnet_limits.spill_enabled",
    "repark_dotnet_limits.max_memory_bytes",
    "repark_dotnet_limits.max_state_rows",
    "repark_dotnet_limits.max_spill_bytes",
}
VERSION_PATHS = {"repark_dotnet.package", "repark_dotnet.native_identity.engineVersion"}
COUNTERS = (
    "outputRows",
    "outputBatches",
    "hostPeakWorkingSetBytes",
    "peakMemoryBytes",
    "currentMemoryBytes",
    "peakSpillBytes",
    "currentSpillBytes",
    "spillBytesWritten",
    "spillRuns",
    "parquetRowGroupsRead",
    "parquetRowGroupsSkipped",
    "parquetColumnChunksRead",
)


class ComparisonError(ValueError):
    """The supplied evidence is invalid or not comparable under the requested controls."""


def _object(value: object, path: str) -> Object:
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise ComparisonError(f"{path}: expected an object with string keys")
    return {key: item for key, item in value.items()}


def _list(value: object, path: str) -> list[object]:
    if not isinstance(value, list):
        raise ComparisonError(f"{path}: expected an array")
    return list(value)


def _text(value: object, path: str) -> str:
    if not isinstance(value, str) or not value:
        raise ComparisonError(f"{path}: expected a nonempty string")
    return value


def _int(value: object, path: str, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        raise ComparisonError(f"{path}: expected an integer >= {minimum}")
    return value


def _number(value: object, path: str, *, positive: bool = True) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ComparisonError(f"{path}: expected a finite number")
    try:
        result = float(value)
    except OverflowError as exc:
        raise ComparisonError(f"{path}: number is outside the finite float range") from exc
    if not math.isfinite(result) or result < 0 or positive and result == 0:
        raise ComparisonError(f"{path}: expected a {'positive ' if positive else 'nonnegative '}finite number")
    return result


def _strings(value: object, path: str, *, nonempty: bool = True) -> list[str]:
    result = [_text(item, path) for item in _list(value, path)]
    if nonempty and not result or len(result) != len(set(result)):
        raise ComparisonError(f"{path}: expected {'nonempty, ' if nonempty else ''}unique strings")
    return result


def _sha256(value: object, path: str) -> str:
    text = _text(value, path)
    if re.fullmatch("[0-9a-f]{64}", text) is None:
        raise ComparisonError(f"{path}: expected a lowercase SHA-256 digest")
    return text


def _canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def _finite_tree(value: object) -> None:
    pending = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, float) and not math.isfinite(item):
            raise ComparisonError("Artifact contains a nonfinite number")
        if isinstance(item, dict):
            pending.extend(item.values())
        elif isinstance(item, list):
            pending.extend(item)


def _result(query: Object, path: str) -> tuple[list[str], int, str]:
    columns = _strings(query.get("columns"), f"{path}.columns", nonempty=False)
    rows = _list(query.get("rows"), f"{path}.rows")
    for index, raw in enumerate(rows):
        row = _list(raw, f"{path}.rows[{index}]")
        if len(row) != len(columns):
            raise ComparisonError(f"{path}.rows[{index}]: result width differs from columns")
        for value in row:
            if value is None or isinstance(value, (str, int)):
                continue
            marker = _object(value, f"{path}.rows[{index}]")
            if set(marker) == {"decimal"}:
                text = _text(marker["decimal"], path)
                try:
                    number = Decimal(text)
                except InvalidOperation as exc:
                    raise ComparisonError(f"{path}: invalid decimal result") from exc
                if not number.is_finite():
                    raise ComparisonError(f"{path}: nonfinite decimal result")
            elif set(marker) == {"date"}:
                try:
                    date.fromisoformat(_text(marker["date"], path))
                except ValueError as exc:
                    raise ComparisonError(f"{path}: invalid date result") from exc
            else:
                raise ComparisonError(f"{path}: unsupported typed result marker")
    identity = hashlib.sha256(_canonical({"columns": columns, "rows": rows}).encode()).hexdigest()
    return columns, len(rows), identity


def _output_schema(value: object, path: str, columns: list[str]) -> list[Object]:
    fields: list[Object] = []
    for index, item in enumerate(_list(value, path)):
        location = f"{path}[{index}]"
        field = _object(item, location)
        if set(field) != {"name", "type", "nullable"} or type(field["nullable"]) is not bool:
            raise ComparisonError(f"{location}: expected name, type and boolean nullable without metadata")
        _text(field["name"], f"{location}.name")
        arrow = _object(field["type"], f"{location}.type")
        name = _text(arrow.get("name"), f"{location}.type.name")
        decimal_precision = {"decimal32": 9, "decimal64": 18, "decimal128": 38, "decimal256": 76}
        if name in decimal_precision:
            if set(arrow) != {"name", "precision", "scale"}:
                raise ComparisonError(f"{location}.type: expected decimal name, precision and scale")
            precision = _int(arrow["precision"], f"{location}.type.precision", 1)
            scale = _int(arrow["scale"], f"{location}.type.scale", -(2**31))
            if precision > decimal_precision[name] or scale > 2**31 - 1:
                raise ComparisonError(f"{location}.type: decimal precision or scale is out of range")
        elif re.fullmatch(r"u?int(8|16|32|64)|float(16|32|64)|null|bool|string|large_string|date32|date64", name):
            if name == "null" and not field["nullable"]:
                raise ComparisonError(f"{location}: null fields must be nullable")
            if set(arrow) != {"name"}:
                raise ComparisonError(f"{location}.type: scalar type must contain only its name")
        else:
            raise ComparisonError(f"{location}.type: unsupported Arrow type {name!r}")
        fields.append(field)
    if [field["name"] for field in fields] != columns:
        raise ComparisonError(f"{path}: field names or order differ from result columns")
    return fields


@dataclass(frozen=True)
class Timing:
    cold: tuple[float, ...]
    warm: tuple[float, ...]
    session_actions: tuple[float, ...]
    resources: Object
    phases: dict[str, tuple[float, ...]]
    additional_resources: tuple[Object, ...]

    @property
    def session_median(self) -> float:
        return _number(median(self.session_actions), "session_action_median_seconds")

    def summary(self) -> Object:
        return {
            "cold_median_seconds": median(self.cold),
            "warm_median_seconds": median(self.warm),
            "session_action_seconds": list(self.session_actions),
            "session_action_median_seconds": self.session_median,
            "cold_variance_seconds_squared": pvariance(self.cold),
            "warm_variance_seconds_squared": pvariance(self.warm),
            "phase_median_seconds": {name: median(values) for name, values in self.phases.items()},
            "cold_samples": len(self.cold),
            "warm_samples": len(self.warm),
            "profile_resources": self.resources,
            **({"additional_profile_resources": list(self.additional_resources)} if self.additional_resources else {}),
        }


@dataclass(frozen=True)
class Query:
    identity: str
    columns: list[str]
    row_count: int
    metadata: Object
    engines: dict[str, Timing]
    output_schema: list[Object] | None = None


@dataclass(frozen=True)
class MemoryWindow:
    name: str
    start_utc_ns: int
    end_utc_ns: int
    driver_peak_bytes: int


@dataclass(frozen=True)
class MemoryTrace:
    process_group: int
    windows: tuple[MemoryWindow, ...]


@dataclass(frozen=True)
class Artifact:
    config: Object
    queries: dict[str, Query]
    capabilities: tuple[str, ...]
    memory: MemoryTrace | None = None


def _memory_trace(value: object, queries: dict[str, Query]) -> MemoryTrace:
    trace = _object(value, "memory_phases")
    group = _int(trace.get("process_group"), "memory_phases.process_group", 1)
    observed = _list(trace.get("windows"), "memory_phases.windows")
    expected = ["generation", *(f"{q}.{engine}" for q in queries for engine in ("duckdb", "repark_dotnet"))]
    if len(observed) != len(expected):
        raise ComparisonError("memory_phases: incomplete windows")
    windows: list[MemoryWindow] = []
    previous_end = previous_peak = 0
    for name, item in zip(expected, observed, strict=True):
        path = f"memory_phases.{name}"
        raw = _object(item, path)
        if raw.get("name") != name:
            raise ComparisonError(f"{path}: unexpected phase order")
        start = _int(raw.get("start_utc_ns"), path, max(previous_end, 1))
        previous_end = _int(raw.get("end_utc_ns"), path, start + 1)
        previous_peak = _int(raw.get("driver_peak_bytes"), path, max(previous_peak, 1))
        windows.append(MemoryWindow(name, start, previous_end, previous_peak))
    return MemoryTrace(group, tuple(windows))


def _phase_timings(
    value: object, path: str, samples: dict[str, tuple[float, ...]], measure_schema: bool
) -> dict[str, tuple[float, ...]]:
    data = _object(value, path)
    required = {f"{mode}_{stage}" for mode in ("cold", "warm") for stage in ("first_pull", "arrow", "python")}
    if measure_schema:
        required.update(("cold_schema", "warm_schema"))
    if set(data) != required | {"worker_first_parse", "worker_repeat_parse"}:
        raise ComparisonError(f"{path}: expected worker probes and cold/warm materialization timings")
    phases: dict[str, tuple[float, ...]] = {}
    for name, raw in data.items():
        series = _list(raw, f"{path}.{name}")
        # Worker probes run once per session even with multiple warm actions.
        if len(series) != len(samples["warm" if name.startswith("warm_") else "cold"]):
            raise ComparisonError(f"{path}.{name}: unexpected phase sample count")
        phases[name] = tuple(_number(item, f"{path}.{name}", positive=False) for item in series)
    for mode in ("cold", "warm"):
        for i, elapsed in enumerate(samples[mode]):
            arrow = phases[f"{mode}_arrow"][i]
            conversion = phases[f"{mode}_python"][i]
            schema = phases[f"{mode}_schema"][i] if measure_schema else 0.0
            first = phases[f"{mode}_first_pull"][i]
            if not schema <= first <= arrow or not math.isclose(arrow + conversion, elapsed, abs_tol=1e-9):
                raise ComparisonError(f"{path}: inconsistent {mode} phase timings at sample {i}")
        if measure_schema:
            # Keep the two boundaries from the same action together when pooling runs.
            phases[f"{mode}_schema_to_first_pull"] = tuple(
                first - schema
                for first, schema in zip(phases[f"{mode}_first_pull"], phases[f"{mode}_schema"], strict=True)
            )
    return phases


def _runtime_int(value: object, path: str, *, bits: int = 64, signed: bool = False) -> int:
    bound = 1 << (bits - 1)
    result = _int(value, path, -bound if signed else 0)
    if result >= bound:
        raise ComparisonError(f"{path}: exceeds Int{bits} range")
    return result


def _worker_gc(value: object, path: str) -> Object:
    gc = _object(value, path)
    change = gc.get("largeObjectHeapChangeBytes")
    return {
        "allocated_bytes": _runtime_int(gc.get("allocatedBytes"), f"{path}.allocatedBytes"),
        "gen0_collections": _runtime_int(gc.get("gen0Collections"), f"{path}.gen0Collections", bits=32),
        "gen1_collections": _runtime_int(gc.get("gen1Collections"), f"{path}.gen1Collections", bits=32),
        "gen2_collections": _runtime_int(gc.get("gen2Collections"), f"{path}.gen2Collections", bits=32),
        "pause_milliseconds": _number(gc.get("pauseMilliseconds"), f"{path}.pauseMilliseconds", positive=False),
        "large_object_heap_change_bytes": (
            None if change is None else _runtime_int(change, f"{path}.largeObjectHeapChangeBytes", signed=True)
        ),
    }


def _worker_jit(value: object, path: str) -> Object:
    jit = _object(value, path)
    return {
        "compiled_methods": _runtime_int(jit.get("compiledMethods"), f"{path}.compiledMethods"),
        "compiled_il_bytes": _runtime_int(jit.get("compiledILBytes"), f"{path}.compiledILBytes"),
        "compilation_milliseconds": _number(
            jit.get("compilationMilliseconds"), f"{path}.compilationMilliseconds", positive=False
        ),
    }


def _native_profile(profile: Object, path: str, row_count: int, limits: Object) -> Object:
    counters = {key: _int(profile.get(key), f"{path}.{key}") for key in COUNTERS}
    elapsed = _number(profile.get("elapsedMilliseconds"), f"{path}.elapsedMilliseconds")
    cpu = _number(profile.get("cpuMilliseconds"), f"{path}.cpuMilliseconds", positive=False)
    scope = _text(profile.get("hostPeakWorkingSetScope"), f"{path}.hostPeakWorkingSetScope")
    for key, item in profile.items():
        if type(item) in (int, float):
            _number(item, f"{path}.{key}", positive=False)
    if counters["currentMemoryBytes"] or counters["currentSpillBytes"]:
        raise ComparisonError(f"{path}: resource leak in native profile")
    if counters["outputRows"] != row_count:
        raise ComparisonError(f"{path}: profile outputRows differs from verified result")
    if row_count and not counters["outputBatches"]:
        raise ComparisonError(f"{path}: nonempty result has zero outputBatches")
    if counters["peakMemoryBytes"] > _int(limits["max_memory_bytes"], path, 1):
        raise ComparisonError(f"{path}: peak memory exceeds configured limit")
    if counters["peakSpillBytes"] > _int(limits["max_spill_bytes"], path, 1):
        raise ComparisonError(f"{path}: peak spill exceeds configured limit")
    if counters["peakSpillBytes"] > counters["spillBytesWritten"] or bool(counters["spillRuns"]) != bool(
        counters["spillBytesWritten"]
    ):
        raise ComparisonError(f"{path}: inconsistent spill counters")
    if not limits["spill_enabled"] and any(
        counters[key] for key in ("peakSpillBytes", "spillRuns", "spillBytesWritten")
    ):
        raise ComparisonError(f"{path}: spill counters are nonzero with spill disabled")
    resources: Object = {
        "elapsed_milliseconds": elapsed,
        "cpu_milliseconds": cpu,
        "peak_memory_bytes": counters["peakMemoryBytes"],
        "peak_spill_bytes": counters["peakSpillBytes"],
        "spill_bytes_written": counters["spillBytesWritten"],
        "spill_runs": counters["spillRuns"],
        "host_peak_working_set_bytes": counters["hostPeakWorkingSetBytes"],
        "host_peak_working_set_scope": scope,
    }
    if "workerGc" in profile:
        resources["worker_gc"] = _worker_gc(profile["workerGc"], f"{path}.workerGc")
    if "workerJit" in profile:
        resources["worker_jit"] = _worker_jit(profile["workerJit"], f"{path}.workerJit")
    return resources


def _timing(
    value: object,
    path: str,
    runs: int,
    warm_repeats: int,
    profile_repeats: int,
    row_count: int,
    limits: Object,
    engine: str,
    measure_phases: bool,
    measure_schema: bool,
) -> Timing:
    data = _object(value, path)
    samples: dict[str, tuple[float, ...]] = {}
    for phase in ("setup", "cold", "warm"):
        raw = _list(data.get(f"{phase}_seconds"), f"{path}.{phase}_seconds")
        expected = runs * warm_repeats if phase == "warm" else runs
        if len(raw) != expected:
            raise ComparisonError(f"{path}.{phase}_seconds: expected {expected} raw samples, got {len(raw)}")
        samples[phase] = tuple(_number(item, f"{path}.{phase}_seconds") for item in raw)
        if phase != "setup":
            stated = _number(data.get(f"{phase}_median_seconds"), f"{path}.{phase}_median_seconds")
            if stated != median(samples[phase]):
                raise ComparisonError(f"{path}.{phase}_median_seconds: inconsistent with raw samples")
    profile = _object(data.get("profile"), f"{path}.profile")
    additional: list[Object] = []
    if engine == "repark_dotnet":
        resources = _native_profile(profile, f"{path}.profile", row_count, limits)
        extra = _list(data.get("additional_profiles", []), f"{path}.additional_profiles")
        if len(extra) != profile_repeats - 1:
            raise ComparisonError(f"{path}: expected {profile_repeats} native profile executions")
        for index, entry in enumerate(extra):
            location = f"{path}.additional_profiles[{index}]"
            additional.append(_native_profile(_object(entry, location), location, row_count, limits))
    else:
        system = _object(profile.get("system"), f"{path}.profile.system")
        query = _object(profile.get("query"), f"{path}.profile.query")
        _number(query.get("total_time"), f"{path}.profile.query.total_time")
        _number(query.get("cpu_time"), f"{path}.profile.query.cpu_time", positive=False)
        resources = {
            "peak_memory_bytes": _int(system.get("peak_buffer_memory"), f"{path}.profile.system.peak_buffer_memory"),
            "peak_spill_bytes": _int(system.get("peak_temp_dir_size"), f"{path}.profile.system.peak_temp_dir_size"),
        }
    if ("phase_seconds" in data) != (measure_phases and engine == "repark_dotnet"):
        raise ComparisonError(f"{path}: phase timings disagree with measurement mode")
    phases = (
        _phase_timings(data["phase_seconds"], f"{path}.phase_seconds", samples, measure_schema)
        if "phase_seconds" in data
        else {}
    )
    # The runner appends warm actions in session order. Setup and untimed profiles are separate.
    warm = samples["warm"]
    totals = tuple(
        _number(sum(warm[i * warm_repeats : (i + 1) * warm_repeats], cold), f"{path}.session_action_seconds[{i}]")
        for i, cold in enumerate(samples["cold"])
    )
    return Timing(samples["cold"], warm, totals, resources, phases, tuple(additional))


def validate_artifact(value: object) -> Artifact:
    """Check the current TPC-H artifact format and return immutable timing evidence."""
    data = _object(value, "artifact")
    _finite_tree(data)
    if data.get("workload") != "tpch-derived-parquet-v1" or data.get("verified") is not True:
        raise ComparisonError("Artifact must be a verified tpch-derived-parquet-v1 report")
    measure_phases = data.get("phase_timings", False)
    if not isinstance(measure_phases, bool):
        raise ComparisonError("phase_timings: expected a boolean control")
    measure_schema = data.get("schema_timings", False)
    if not isinstance(measure_schema, bool) or (measure_schema and not measure_phases):
        raise ComparisonError("schema_timings: expected a boolean control requiring phase_timings when enabled")
    runs = _int(data.get("runs"), "runs", 1)
    # Original v1 reports contain one repeat per session.
    warm_repeats = _int(data.get("warm_repeats", 1), "warm_repeats", 1)
    profile_repeats = _int(data.get("profile_repeats", 1), "profile_repeats", 1)
    if profile_repeats > 128:
        raise ComparisonError("profile_repeats exceeds 128")
    _number(data.get("scale_factor"), "scale_factor")
    _number(data.get("generation_seconds"), "generation_seconds")
    host = _object(data.get("host"), "host")
    for key in ("node", "architecture", "platform"):
        _text(host.get(key), f"host.{key}")
    identity = _object(data.get("repark_dotnet"), "repark_dotnet")
    _text(identity.get("package"), "repark_dotnet.package")
    native = _object(identity.get("native_identity"), "repark_dotnet.native_identity")
    for key in ("engineVersion", "framework", "runtimeVersion", "runtimeBuild", "architecture"):
        _text(native.get(key), f"repark_dotnet.native_identity.{key}")
    _int(native.get("protocol"), "repark_dotnet.native_identity.protocol", 1)
    capabilities = _strings(native.get("capabilities"), "repark_dotnet.native_identity.capabilities")
    generator = _object(data.get("generator"), "generator")
    for key in ("duckdb", "extension_package", "seed", "compression"):
        _text(generator.get(key), f"generator.{key}")
    _sha256(generator.get("extension_sha256"), "generator.extension_sha256")
    for key in ("threads", "row_group_size"):
        _int(generator.get(key), f"generator.{key}", 1)
    for key in SWITCHES:
        if type(data.get(key)) is not bool:
            raise ComparisonError(f"{key}: expected a boolean control")
    for key in ("execution_parallelism", "parquet_parallelism", "duckdb_threads"):
        _int(data.get(key), key, 1)
    _text(data.get("duckdb_memory_limit"), "duckdb_memory_limit")
    if data.get("join_strategy") not in ("auto", "build_right"):
        raise ComparisonError("join_strategy: expected auto or build_right")
    limits = _object(data.get("repark_dotnet_limits"), "repark_dotnet_limits")
    if type(limits.get("spill_enabled")) is not bool:
        raise ComparisonError("repark_dotnet_limits.spill_enabled: expected a boolean")
    for key in ("max_memory_bytes", "max_state_rows", "max_spill_bytes"):
        _int(limits.get(key), f"repark_dotnet_limits.{key}", 1)
    inputs = _object(data.get("inputs"), "inputs")
    if not inputs:
        raise ComparisonError("inputs: expected at least one table identity")
    for name, value in inputs.items():
        table = _object(value, f"inputs.{name}")
        _sha256(table.get("sha256"), f"inputs.{name}.sha256")
        for key in ("rows", "row_groups", "bytes"):
            _int(table.get(key), f"inputs.{name}.{key}", 1 if key == "bytes" else 0)
    pool = data.get("arrow_pool")
    if "arrow_pool" in data and pool not in ("system", "mimalloc", "jemalloc"):
        raise ComparisonError("arrow_pool: invalid backend")
    raw_queries = _object(data.get("queries"), "queries")
    if not raw_queries:
        raise ComparisonError("queries: expected at least one verified query")
    queries: dict[str, Query] = {}
    for number, value in raw_queries.items():
        path = f"queries.{number}"
        if re.fullmatch("[1-9][0-9]*", number) is None:
            raise ComparisonError(f"{path}: query identifier must be a positive integer")
        query = _object(value, path)
        if query.get("verified") is not True or "error" in query:
            raise ComparisonError(f"{path}: query is not successfully verified")
        for key in ("canonical_sql", "reference_sql", "repark_dotnet_sql"):
            _text(query.get(key), f"{path}.{key}")
        tables = _strings(query.get("tables"), f"{path}.tables")
        if not set(tables) <= inputs.keys():
            raise ComparisonError(f"{path}.tables: missing input identities")
        columns, row_count, digest = _result(query, path)
        engines = {
            engine: _timing(
                query.get(engine),
                f"{path}.{engine}",
                runs,
                warm_repeats,
                profile_repeats,
                row_count,
                limits,
                engine,
                measure_phases,
                measure_schema,
            )
            for engine in ("repark_dotnet", "duckdb")
        }
        metadata = {
            key: item for key, item in query.items() if key not in {"repark_dotnet", "duckdb", "rows", "columns"}
        }
        native = _object(query["repark_dotnet"], f"{path}.repark_dotnet")
        if pool is not None or "observed_arrow_pools" in native:
            observed = _list(native.get("observed_arrow_pools"), f"{path}.repark.observed_arrow_pools")
            if pool is None or len(observed) != runs or any(item != pool for item in observed):
                raise ComparisonError(f"{path}.repark.observed_arrow_pools: require the declared pool in every run")
        schema = (
            _output_schema(native["output_schema"], f"{path}.repark.output_schema", columns)
            if "output_schema" in native
            else None
        )
        queries[number] = Query(digest, columns, row_count, metadata, engines, schema)
    config = {key: item for key, item in data.items() if key not in {"queries", "generation_seconds", "verified"}}
    # The v1 driver originally used the session default of 8,192 rows.
    batch_size = _int(data.get("batch_size", 8192), "batch_size", 1)
    if batch_size > 2**31 - 1:
        raise ComparisonError("batch_size exceeds the signed 32-bit range")
    config["batch_size"] = batch_size
    # Earlier v1 drivers could only request the default input stream.
    buffered = data.get("buffer_parquet_input", False)
    if type(buffered) is not bool:
        raise ComparisonError("buffer_parquet_input: expected a boolean control")
    config["buffer_parquet_input"] = buffered
    # Earlier drivers could inherit overrides without reporting them.
    # Keep that unknown state distinct from a verified empty environment.
    if "dotnet_tiering" in data:
        tiering = _object(data["dotnet_tiering"], "dotnet_tiering")
        for name, setting in tiering.items():
            if not re.fullmatch(r"(DOTNET|COMPlus)_Tiered(Compilation|PGO)", name) or setting not in ("0", "1"):
                raise ComparisonError("dotnet_tiering: expected known tiering overrides with string values 0 or 1")
    else:
        config["dotnet_tiering"] = None
    config["warm_repeats"] = warm_repeats
    config["profile_repeats"] = profile_repeats
    memory = None
    if "memory_phases" in config:
        memory = _memory_trace(config["memory_phases"], queries)
        # Require matching instrumentation and query order, never identical times, peaks or process IDs.
        config["memory_phases"] = [window.name for window in memory.windows]
    return Artifact(config, queries, tuple(capabilities), memory)


def _compare_config(left: object, right: object, allowed: set[str], differences: Object, path: str = "") -> None:
    if _canonical(left) == _canonical(right):
        return
    if path in allowed:
        differences[path] = {"baseline": left, "candidate": right}
    elif isinstance(left, dict) and isinstance(right, dict) and left.keys() == right.keys():
        for key in left:
            _compare_config(left[key], right[key], allowed, differences, f"{path}.{key}" if path else key)
    else:
        raise ComparisonError(f"Configuration/workload mismatch at {path or 'artifact fields'}")


def compare_artifacts(
    baseline: object,
    candidate: object,
    *,
    allow_controls: Iterable[str] = (),
    allow_version_change: bool = False,
    expect_added_capability: str | None = None,
    max_regression_percent: float | None = None,
) -> Object:
    """Validate identity and compute candidate/baseline ratios; warm RePark .NET time drives the optional gate."""
    controls = set(allow_controls)
    if controls - CONTROLS:
        raise ComparisonError(f"Unknown allowed controls: {sorted(controls - CONTROLS)}")
    if max_regression_percent is not None:
        max_regression_percent = _number(max_regression_percent, "max_regression_percent", positive=False)
    left, right = validate_artifact(baseline), validate_artifact(candidate)
    if "arrow_pool" in controls and ("arrow_pool" not in left.config or "arrow_pool" not in right.config):
        raise ComparisonError("arrow_pool comparison requires verified evidence on both sides")
    differences: Object = {}
    allowed = controls | (VERSION_PATHS if allow_version_change else set())
    if expect_added_capability is not None:
        # Validation already rejects duplicates. Removing the sole new entry
        # must reproduce the original capability list in its original order.
        added = expect_added_capability
        if added not in right.capabilities or tuple(c for c in right.capabilities if c != added) != left.capabilities:
            raise ComparisonError(f"Expected the candidate to add only the capability {added!r}")
        allowed.add("repark_dotnet.native_identity.capabilities")
    _compare_config(left.config, right.config, allowed, differences)
    if list(left.queries) != list(right.queries):
        raise ComparisonError("Query selection or execution order differs")
    comparisons: Object = {}
    regressions: list[str] = []
    for number, before in left.queries.items():
        after = right.queries[number]
        if (before.output_schema is None) != (after.output_schema is None):
            missing = "baseline" if before.output_schema is None else "candidate"
            raise ComparisonError(f"Query {number}: output_schema evidence is missing from {missing}")
        if _canonical(before.output_schema) != _canonical(after.output_schema):
            raise ComparisonError(f"Query {number}: RePark .NET output_schema differs")
        if before.identity != after.identity:
            raise ComparisonError(f"Query {number}: typed output identity differs")
        if _canonical(before.metadata) != _canonical(after.metadata):
            raise ComparisonError(f"Query {number}: SQL/workload metadata differs")
        engines: Object = {}
        for engine, timing in before.engines.items():
            other = after.engines[engine]
            cold = median(other.cold) / median(timing.cold)
            warm = median(other.warm) / median(timing.warm)
            if not math.isfinite(cold) or not math.isfinite(warm):
                raise ComparisonError(f"Query {number}: timing ratio is nonfinite")
            # An explicit repeat-count override permits comparison of individual actions only.
            session_ratio = None
            if left.config["warm_repeats"] == right.config["warm_repeats"]:
                session_ratio = _number(
                    other.session_median / timing.session_median, f"Query {number}.session_action_ratio"
                )
            engines[engine] = {
                "baseline": timing.summary(),
                "candidate": other.summary(),
                "cold_ratio": cold,
                "warm_ratio": warm,
                "session_action_ratio": session_ratio,
            }
            if (
                engine == "repark_dotnet"
                and max_regression_percent is not None
                and warm > 1 + max_regression_percent / 100
            ):
                regressions.append(number)
        comparisons[number] = {
            "columns": before.columns,
            "rows": before.row_count,
            "output_sha256": before.identity,
            "output_schema_verified": before.output_schema is not None,
            **({"output_schema": before.output_schema} if before.output_schema is not None else {}),
            "engines": engines,
        }
    return {
        "comparable": True,
        "passed": not regressions,
        "allowed_controls": sorted(controls),
        "allow_version_change": allow_version_change,
        "expect_added_capability": expect_added_capability,
        "differences": differences,
        "max_warm_regression_percent": max_regression_percent,
        "regressions": regressions,
        "queries": comparisons,
        "evidence": {
            "validation": "internal consistency and declared identities; provenance is not authenticated",
            "resources": "separate profile executions after the last timed action",
        },
    }


def _unique_object(pairs: list[tuple[str, object]]) -> Object:
    result: Object = {}
    for key, value in pairs:
        if key in result:
            raise ComparisonError(f"Duplicate JSON key: {key}")
        result[key] = value
    return result


def load_artifact(path: Path) -> object:
    try:
        value: object = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_object)
        _finite_tree(value)
        return value
    except (OSError, UnicodeError, ValueError, RecursionError) as exc:
        raise ComparisonError(f"{path}: {exc}") from exc


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--allow-version-change", action="store_true")
    parser.add_argument("--expect-added-capability", help="Require exactly this additional worker capability")
    parser.add_argument("--allow-control", action="append", default=[], choices=sorted(CONTROLS))
    parser.add_argument(
        "--max-regression-percent", type=float, help="Fail if any RePark .NET warm median exceeds this increase"
    )
    parser.add_argument("--output", type=Path, help="Also write the structured comparison to this file")
    args = parser.parse_args(argv)
    try:
        result = compare_artifacts(
            load_artifact(args.baseline),
            load_artifact(args.candidate),
            allow_controls=args.allow_control,
            allow_version_change=args.allow_version_change,
            expect_added_capability=args.expect_added_capability,
            max_regression_percent=args.max_regression_percent,
        )
        result["baseline"] = str(args.baseline)
        result["candidate"] = str(args.candidate)
        status = 0 if result["passed"] else 1
    except ComparisonError as exc:
        result = {"comparable": False, "passed": False, "error": str(exc)}
        status = 2
    encoded = json.dumps(result, indent=2, allow_nan=False)
    try:
        if args.output is not None:
            output = Path(args.output)
            for source in (args.baseline, args.candidate):
                if output.resolve() == source.resolve() or (
                    output.exists() and source.exists() and output.samefile(source)
                ):
                    raise OSError("Comparison output must be separate from both input reports")
            with NamedTemporaryFile("w", encoding="utf-8", dir=output.parent, delete=False) as stream:
                temporary = Path(stream.name)
                try:
                    stream.write(encoded + "\n")
                    stream.close()
                    temporary.replace(output)
                finally:
                    temporary.unlink(missing_ok=True)
    except OSError as exc:
        print(json.dumps({"comparable": False, "passed": False, "error": str(exc)}, allow_nan=False))
        return 2
    print(encoded)
    return status


if __name__ == "__main__":
    sys.exit(main())
