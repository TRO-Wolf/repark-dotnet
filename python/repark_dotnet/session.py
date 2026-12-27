"""A local session owns its temp views, input files and active query streams."""

from __future__ import annotations

import atexit
import json
import math
import os
from collections import deque
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import RLock
from typing import TYPE_CHECKING, Any, TypeAlias, cast
from uuid import uuid4
from weakref import WeakSet

import pyarrow as pa

from . import _staging, _transport, diagnostics
from ._source_lifetime import SourcePlan, keep_plan
from ._worker import WorkerSlot
from .dataframe import DataFrame
from .storage import DataFrameReader

if TYPE_CHECKING:
    from .iceberg import Catalog
    from .iceberg._metadata import ScanTaskCache
    from .snapshots import TableSnapshot
    from .streaming import DataStreamReader, StreamingQueryManager, _StreamSourceSpec


_Row = Mapping[str, object] | Sequence[object]
_TableInput: TypeAlias = pa.Table | Mapping[str, object] | Iterable[_Row]
_SchemaInput: TypeAlias = pa.Schema | Sequence[str] | None
_LIVE_SESSIONS_LOCK = RLock()
_LIVE_SESSIONS: WeakSet[Session] = WeakSet()


def _close_live_sessions() -> None:
    with _LIVE_SESSIONS_LOCK:
        sessions = list(_LIVE_SESSIONS)
    pid = os.getpid()
    for session in sessions:
        if session._pid == pid:
            with suppress(Exception):
                session.close()


atexit.register(_close_live_sessions)


def _input_table(data: _TableInput, schema: _SchemaInput) -> pa.Table:
    if schema is not None and not isinstance(schema, pa.Schema):
        if isinstance(schema, str) or not isinstance(schema, Sequence):
            raise TypeError("Use a pyarrow.Schema or a sequence of field names")
        schema = list(schema)
        if not all(isinstance(name, str) and name for name in schema):
            raise ValueError("Field names must be nonempty strings")
        if len(schema) != len(set(schema)):
            raise ValueError("Field names must be unique")
    if isinstance(data, pa.Table):
        if schema is None:
            return data
        if isinstance(schema, pa.Schema):
            return data.cast(schema)
        return data.rename_columns(schema)
    if isinstance(data, Mapping):
        if isinstance(schema, pa.Schema):
            return pa.table(data, schema=schema)
        table = pa.table(data)
        return table if schema is None else table.rename_columns(schema)
    rows = list(data)
    if rows and isinstance(rows[0], Mapping):
        if not all(isinstance(row, Mapping) for row in rows):
            raise TypeError("All rows must be mappings when the first row is a mapping")
        if isinstance(schema, pa.Schema):
            return pa.Table.from_pylist(rows, schema=schema)
        mappings = cast(list[Mapping[str, object]], rows)
        names = schema if schema is not None else dict.fromkeys(key for row in mappings for key in row)
        return pa.table({name: [row.get(name) for row in mappings] for name in names})
    if schema is None:
        raise ValueError("Supply field names or a pyarrow.Schema for positional or empty rows")
    names = schema.names if isinstance(schema, pa.Schema) else schema
    if any(not isinstance(row, Sequence) or isinstance(row, (str, bytes)) or len(row) != len(names) for row in rows):
        raise ValueError("Each row must have exactly one value per field")
    positional = cast(list[Sequence[object]], rows)
    columns = {name: [row[i] for row in positional] for i, name in enumerate(names)}
    return pa.table(columns, schema=schema if isinstance(schema, pa.Schema) else None)


def _wire_plan(
    plan: dict[str, Any], *, prefix: str = "v"
) -> tuple[dict[str, Any], dict[str, dict[str, Any]], set[str]]:
    """Serialize a lazy DAG, preserving shared subplans and captured view snapshots."""
    todo = [plan]
    seen, shared = set(), set()
    while todo:
        node = todo.pop()
        if id(node) in seen:
            shared.add(id(node))
            continue
        seen.add(id(node))
        todo.extend(node[key] for key in ("input", "left", "right") if key in node)
        if node["op"] == "sql":
            todo.extend(node["views"].values())

    identifiers: dict[int, str] = {}
    pending: list[tuple[str, dict[str, Any]]] = []
    sources: set[str] = set()

    def reference(node: dict[str, Any]) -> dict[str, str]:
        identity = id(node)
        if identity not in identifiers:
            name = f"{prefix}{len(identifiers)}"
            identifiers[identity] = name
            pending.append((name, node))
        return {"op": "ref", "id": identifiers[identity]}

    def normalize(node: dict[str, Any]) -> dict[str, Any]:
        if node["op"] in ("scan", "parquet", "snapshot", "iceberg"):
            sources.add(node["name"])
        if node["op"] == "parquet" and "iceberg" in node:
            for kind in ("positionDeletes", "equalityDeletes"):
                sources.update(delete["name"] for delete in node["iceberg"].get(kind, ()))
        if node["op"] == "sql":
            refs = {name: reference(view) for name, view in node["views"].items()}
            return {**node, "views": refs}
        result = node.copy()
        for key in ("input", "left", "right"):
            if key in node:
                child = node[key]
                result[key] = reference(child) if id(child) in shared else normalize(child)
        return result

    root = normalize(plan)
    bindings = {}
    while pending:
        name, view = pending.pop()
        bindings[name] = normalize(view)
    return root, bindings, sources


class Session:
    """A local query session with plan-owned staged inputs.

    ``max_staged_bytes`` optionally limits live session-owned IPC bytes, including
    staged readers and temporary views. The default leaves this limit disabled.
    Close the session or use a with block to release all remaining inputs.
    """

    def __init__(
        self,
        *,
        batch_size: int = 8192,
        max_state_rows: int = 1_000_000,
        max_memory_bytes: int = 256 << 20,
        spill_directory: str | os.PathLike[str] | None = None,
        max_spill_bytes: int = 1 << 30,
        max_staged_bytes: int | None = None,
        timeout_seconds: float | None = None,
        reuse_worker: bool | None = None,
        execution_parallelism: int = 1,
        batch_predicates: bool = True,
        fuse_filtered_aggregate: bool = True,
        range_distinct_count: bool = True,
        direct_pair_reduction: bool = True,
        unique_join_bounds: bool = True,
        clustered_distinct_count: bool = True,
        adaptive_parquet_pages: bool = True,
        parallel_join_probe: bool = True,
        fuse_multi_aggregate: bool = True,
        reuse_parquet_pages: bool = True,
        sparse_join_probe: bool = True,
        compact_join_replay: bool = True,
        reuse_parquet_filters: bool = True,
        typed_distinct_count: bool = True,
        filter_distinct_count: bool = True,
        clustered_pair_sort: bool = True,
        compact_key_join: bool = True,
        narrow_pair_spill: bool = True,
        vectorized_join_probe: bool = True,
        narrow_filter_output: bool = True,
        late_parquet_materialization: bool = True,
        batch_join_probe: bool = True,
        join_predicate_pushdown: bool = True,
        parquet_parallelism: int = 1,
        buffer_parquet_input: bool = False,
        join_strategy: str = "auto",
        adaptive_aggregation: bool = True,
        reorder_joins: bool = True,
        runtime_join_filters: bool = True,
        arrow_join_spill: bool = True,
        fuse_distinct_count: bool = True,
        batch_decimal_expressions: bool = True,
        compact_string_groups: bool = True,
        partial_aggregation: bool = True,
        _worker_env: Mapping[str, str] | None = None,
    ) -> None:
        self._options: dict[str, int | str] = {"batchSize": batch_size, "maxStateRows": max_state_rows}
        if any(type(v) is not int or not 1 <= v <= 2**31 - 1 for v in (batch_size, max_state_rows)):
            raise ValueError("batch_size and max_state_rows must be positive 32-bit integers")
        if any(type(v) is not int or not 1 <= v <= 2**63 - 1 for v in (max_memory_bytes, max_spill_bytes)):
            raise ValueError("max_memory_bytes and max_spill_bytes must be positive 64-bit integers")
        if max_staged_bytes is not None and (
            type(max_staged_bytes) is not int or not 1 <= max_staged_bytes <= 2**63 - 1
        ):
            raise ValueError("max_staged_bytes must be a positive 64-bit integer or None")
        self._options.update(maxMemoryBytes=max_memory_bytes, maxSpillBytes=max_spill_bytes)
        if timeout_seconds is not None:
            if type(timeout_seconds) not in (float, int) or not 0 < timeout_seconds <= (2**31 - 1) / 1000:
                raise ValueError("timeout_seconds must be positive and at most 2147483.647 seconds")
            self._options["timeoutMilliseconds"] = math.ceil(timeout_seconds * 1000)
        if spill_directory is not None:
            path = Path(spill_directory).expanduser().resolve(strict=True)
            if not path.is_dir():
                raise NotADirectoryError(path)
            self._options["spillDirectory"] = str(path)
        if type(execution_parallelism) is not int or not 1 <= execution_parallelism <= 8:
            raise ValueError("execution_parallelism must be an integer between 1 and 8")
        if execution_parallelism > 1:
            self._options["executionParallelism"] = execution_parallelism
        if type(parquet_parallelism) is not int or not 1 <= parquet_parallelism <= 8:
            raise ValueError("parquet_parallelism must be an integer between 1 and 8")
        if parquet_parallelism > 1:
            self._options["parquetParallelism"] = parquet_parallelism
        if type(buffer_parquet_input) is not bool:
            raise ValueError("buffer_parquet_input must be a boolean")
        if buffer_parquet_input:
            self._options["bufferParquetInput"] = True
        if not isinstance(join_strategy, str) or join_strategy not in ("auto", "build_right"):
            raise ValueError("join_strategy must be 'auto' or 'build_right'")
        if join_strategy != "auto":
            self._options["joinStrategy"] = join_strategy
        # Default-on switches are omitted so older workers keep their wire defaults.
        for name, wire_name, enabled in (
            ("join_predicate_pushdown", "joinPredicatePushdown", join_predicate_pushdown),
            ("fuse_filtered_aggregate", "fuseFilteredAggregate", fuse_filtered_aggregate),
            ("range_distinct_count", "rangeDistinctCount", range_distinct_count),
            ("direct_pair_reduction", "directPairReduction", direct_pair_reduction),
            ("unique_join_bounds", "uniqueJoinBounds", unique_join_bounds),
            ("clustered_distinct_count", "clusteredDistinctCount", clustered_distinct_count),
            ("adaptive_parquet_pages", "adaptiveParquetPages", adaptive_parquet_pages),
            ("parallel_join_probe", "parallelJoinProbe", parallel_join_probe),
            ("fuse_multi_aggregate", "fuseMultiAggregate", fuse_multi_aggregate),
            ("reuse_parquet_pages", "reuseParquetPages", reuse_parquet_pages),
            ("sparse_join_probe", "sparseJoinProbe", sparse_join_probe),
            ("compact_join_replay", "compactJoinReplay", compact_join_replay),
            ("reuse_parquet_filters", "reuseParquetFilters", reuse_parquet_filters),
            ("typed_distinct_count", "typedDistinctCount", typed_distinct_count),
            ("filter_distinct_count", "filterDistinctCount", filter_distinct_count),
            ("clustered_pair_sort", "clusteredPairSort", clustered_pair_sort),
            ("compact_key_join", "compactKeyJoin", compact_key_join),
            ("narrow_pair_spill", "narrowPairSpill", narrow_pair_spill),
            ("vectorized_join_probe", "vectorizedJoinProbe", vectorized_join_probe),
            ("narrow_filter_output", "narrowFilterOutput", narrow_filter_output),
            ("late_parquet_materialization", "lateParquetMaterialization", late_parquet_materialization),
            ("batch_join_probe", "batchJoinProbe", batch_join_probe),
            ("batch_predicates", "batchPredicates", batch_predicates),
            ("reorder_joins", "reorderJoins", reorder_joins),
            ("runtime_join_filters", "runtimeJoinFilters", runtime_join_filters),
            ("arrow_join_spill", "arrowJoinSpill", arrow_join_spill),
            ("fuse_distinct_count", "fuseDistinctCount", fuse_distinct_count),
            ("batch_decimal_expressions", "batchDecimalExpressions", batch_decimal_expressions),
            ("compact_string_groups", "compactStringGroups", compact_string_groups),
            ("partial_aggregation", "partialAggregation", partial_aggregation),
            ("adaptive_aggregation", "adaptiveAggregation", adaptive_aggregation),
        ):
            if type(enabled) is not bool:
                raise ValueError(f"{name} must be a boolean")
            if not enabled:
                self._options[wire_name] = False
        if reuse_worker is not None and type(reuse_worker) is not bool:
            raise TypeError("reuse_worker must be a boolean or None")
        self._worker_env = dict(_worker_env) if _worker_env is not None else None
        self._worker = (
            WorkerSlot(automatic=reuse_worker is None, env=self._worker_env) if reuse_worker is not False else None
        )
        self._pid = os.getpid()
        self._temp = TemporaryDirectory(prefix="repark-")
        self._owned_tempdirs: list[TemporaryDirectory[str]] = []
        self._lock = RLock()
        self._pending_releases: deque[tuple[str, Path | None]] = deque()
        self._sources: dict[str, str] = {}
        self._iceberg_live_refs: dict[str, tuple[Any, tuple[str, ...], str | None, str | None, str | None]] = {}
        self._staged_sources: dict[str, int] = {}
        self._max_staged_bytes = max_staged_bytes
        self._staged_bytes = 0
        self._peak_staged_bytes = 0
        self._peak_staged_files = 0
        self._iceberg_scan_cache: ScanTaskCache | None = None
        self._catalogs: dict[str, Catalog] = {}
        self._current_catalog: str | None = None
        self._current_namespace: tuple[str, ...] | None = None
        self._wap_branch: str | None = None
        self._views: dict[str, dict[str, Any]] = {}
        self._stream_sources: dict[str, _StreamSourceSpec] = {}
        self._had_stream_sources = False
        self._streaming_manager: StreamingQueryManager | None = None
        self._streams: WeakSet[_transport.BatchStream] = WeakSet()
        self._closed = False
        with _LIVE_SESSIONS_LOCK:
            _LIVE_SESSIONS.add(self)

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("This RePark session is closed")

    def close(self) -> None:
        if self._streaming_manager is not None:
            self._streaming_manager._stop_all()
        # Interrupt a blocked first read before waiting on the session lock.
        if self._worker is not None:
            self._worker.close()
        with self._lock:
            if self._closed:
                return
            self._closed = True
            try:
                for stream in list(self._streams):
                    stream.close()
            finally:
                self._drain_released_sources()
                self._views.clear()
                self._stream_sources.clear()
                self._sources.clear()
                self._iceberg_live_refs.clear()
                self._staged_sources.clear()
                self._staged_bytes = 0
                self._catalogs.clear()
                if self._iceberg_scan_cache is not None:
                    self._iceberg_scan_cache.clear()
                if self._pid == os.getpid():
                    self._temp.cleanup()
                    for extra in self._owned_tempdirs:
                        with suppress(OSError):
                            extra.cleanup()
                    self._owned_tempdirs.clear()
                with _LIVE_SESSIONS_LOCK:
                    _LIVE_SESSIONS.discard(self)

    stop = close

    def __enter__(self) -> Session:
        self._check_open()
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @property
    def staging_metrics(self) -> dict[str, int | None]:
        """Live owned IPC files/bytes and their session peaks; external input files are excluded."""
        with self._lock:
            self._drain_released_sources()
            return {
                "files": len(self._staged_sources),
                "bytes": self._staged_bytes,
                "peak_files": self._peak_staged_files,
                "peak_bytes": self._peak_staged_bytes,
                "max_bytes": self._max_staged_bytes,
            }

    def _drain_released_sources(self) -> None:
        while True:
            try:
                name, owned_path = self._pending_releases.popleft()
            except IndexError:
                return
            if owned_path is not None:
                owned_path.unlink(missing_ok=True)
            self._sources.pop(name, None)
            self._iceberg_live_refs.pop(name, None)
            self._staged_bytes -= self._staged_sources.pop(name, 0)

    def _release_source(self, name: str, owned_path: Path | None) -> None:
        # GC finalizers can run on arbitrary threads and must never block on a held session lock.
        self._pending_releases.append((name, owned_path))
        if self._lock.acquire(blocking=False):
            try:
                self._drain_released_sources()
            finally:
                self._lock.release()

    def _scan(
        self,
        path: Path,
        operation: str = "scan",
        *,
        staged_bytes: int | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> DataFrame:
        with self._lock:
            self._check_open()
            self._drain_released_sources()
            name = f"input_{uuid4().hex}"
            self._sources[name] = str(path.resolve())
            if staged_bytes is not None:
                self._staged_sources[name] = staged_bytes
                self._staged_bytes += staged_bytes
                self._peak_staged_bytes = max(self._peak_staged_bytes, self._staged_bytes)
                self._peak_staged_files = max(self._peak_staged_files, len(self._staged_sources))
            plan = SourcePlan(self, operation, name, path if staged_bytes is not None else None, metadata)
            return DataFrame(self, plan)

    def _snapshot_scan(self, snapshot: TableSnapshot, start_fragment: int = 0) -> DataFrame:
        return self._scan(
            snapshot.manifest, "snapshot", metadata={"manifestSha256": snapshot.digest, "startFragment": start_fragment}
        )

    @diagnostics._phase("python.arrow.stage_ipc")
    def _stage(
        self,
        schema: pa.Schema,
        batches: Iterable[pa.RecordBatch],
        *,
        max_bytes: int | None = None,
        deadline: float | None = None,
    ) -> DataFrame:
        with self._lock:
            self._check_open()
            self._drain_released_sources()
            if max_bytes is not None and (type(max_bytes) is not int or not 1 <= max_bytes <= 2**63 - 1):
                raise ValueError("max_bytes must be a positive 64-bit integer")
            if self._max_staged_bytes is not None:
                remaining = self._max_staged_bytes - self._staged_bytes
                if remaining <= 0:
                    raise _transport.QueryError(
                        "resource_limit", f"Session IPC staging exceeded its {self._max_staged_bytes}-byte limit."
                    )
                max_bytes = min(max_bytes, remaining) if max_bytes is not None else remaining
            path = Path(self._temp.name) / f"{uuid4().hex}.arrows"
            rows = 0

            def counted() -> Iterator[pa.RecordBatch]:
                nonlocal rows
                for batch in batches:
                    yield batch
                    # Only count batches accepted by the stage writer.
                    rows += batch.num_rows

            size = _staging.write_arrow_stage(path, schema, counted(), max_bytes=max_bytes, deadline=deadline)
            try:
                return self._scan(path, staged_bytes=size, metadata={"stagedRows": rows, "stagedBytes": size})
            except BaseException:
                path.unlink(missing_ok=True)
                raise

    def createDataFrame(
        self, data: _TableInput | pa.RecordBatch | pa.RecordBatchReader, schema: _SchemaInput = None
    ) -> DataFrame:
        """Stage an Arrow table, batch, batch reader, columns dict or sequence of rows."""
        self._check_open()
        if isinstance(data, pa.RecordBatchReader):
            if schema is None:
                return self._stage(data.schema, data)
            prototype = _input_table(pa.Table.from_batches([], schema=data.schema), schema)

            def converted_batches(reader: pa.RecordBatchReader) -> Iterator[pa.RecordBatch]:
                for batch in reader:
                    table = _input_table(pa.Table.from_batches([batch]), schema)
                    yield from table.to_batches()

            return self._stage(prototype.schema, converted_batches(data))
        if isinstance(data, pa.RecordBatch):
            data = pa.Table.from_batches([data])
        table = _input_table(data, schema)
        return self._stage(table.schema, table.to_batches(max_chunksize=cast(int, self._options["batchSize"])))

    @property
    def read(self) -> DataFrameReader:
        self._check_open()
        return DataFrameReader(self)

    @property
    def read_stream(self) -> DataStreamReader:
        from .streaming import DataStreamReader

        self._check_open()
        return DataStreamReader(self)

    @property
    def streams(self) -> StreamingQueryManager:
        with self._lock:
            self._check_open()
            if self._streaming_manager is None:
                from .streaming import StreamingQueryManager

                self._streaming_manager = StreamingQueryManager()
            return self._streaming_manager

    def register_catalog(self, name: str, catalog: Catalog) -> None:
        """Mount an Iceberg catalog under a session-local alias."""
        from dataclasses import replace

        from .iceberg import Catalog

        if not isinstance(name, str) or not name.isidentifier() or not isinstance(catalog, Catalog):
            raise ValueError("Expected a catalog alias and a repark_dotnet.iceberg.Catalog")
        with self._lock:
            self._check_open()
            if name in self._catalogs:
                raise ValueError(f"Catalog {name!r} is already registered")
            if self._worker is not None and catalog._host_env == self._worker_env:
                catalog = replace(catalog, _worker=self._worker)
            self._catalogs[name] = catalog

    def _register_view(self, name: str, frame: DataFrame) -> None:
        if not isinstance(name, str) or not name:
            raise ValueError("Temp views require a nonempty name")
        with self._lock:
            self._check_open()
            self._views[name] = frame._plan

    def table(self, name: str) -> DataFrame:
        with self._lock:
            self._check_open()
            if name in self._views or not self._catalogs:
                return DataFrame(self, self._views[name])
            return self.read.iceberg(name)

    def _resolve_analysis_plan(self, plan: dict[str, Any]) -> dict[str, Any]:
        if not self._stream_sources:
            return plan
        from .streaming import has_stream_source, substitute_stream_source

        if not has_stream_source(plan):
            return plan
        return substitute_stream_source(plan, {sid: spec.empty_plan for sid, spec in self._stream_sources.items()})

    def _parse_sql(self, text: str) -> dict[str, Any]:
        with self._lock:
            self._check_open()
            request: dict[str, Any] = {
                "version": 3,
                "queryId": str(uuid4()),
                "action": "parseSql",
                "sql": text,
                "options": self._options,
            }
            raw = (
                _transport.text_result(request, worker=self._worker, env=self._worker_env)
                if self._worker_env is not None
                else _transport.text_result(request, worker=self._worker)
            )
            return cast(dict[str, Any], json.loads(raw))

    def _sql_views_for_query(self, text: str) -> dict[str, dict[str, Any]]:
        if not self._stream_sources:
            return self._views.copy()
        from .streaming import has_stream_source

        batch_views: dict[str, dict[str, Any]] = {}
        stream_views: dict[str, dict[str, Any]] = {}
        for name, view in self._views.items():
            if has_stream_source(view):
                stream_views[name] = view
            else:
                batch_views[name] = view
        if not stream_views:
            return batch_views
        try:
            parsed = self._parse_sql(text)
        except _transport.QueryError:
            return batch_views
        referenced: set[str] = set()
        stack: list[object] = [parsed]
        while stack:
            node = stack.pop()
            if isinstance(node, list):
                stack.extend(node)
            elif isinstance(node, dict):
                if node.get("op") == "table":
                    ident = node.get("identifier")
                    if isinstance(ident, list) and len(ident) == 1 and isinstance(ident[0], str):
                        referenced.add(ident[0])
                stack.extend(node.values())
        selected = dict(batch_views)
        for name, view in stream_views.items():
            if name in referenced:
                selected[name] = view
        return selected

    def sql(
        self,
        text: str,
        args: Mapping[str, object] | Sequence[object] | None = None,
    ) -> DataFrame:
        with self._lock:
            self._check_open()
            if not isinstance(text, str) or not text.strip():
                raise ValueError("sql expects a nonempty query string")
            if args is not None:
                from ._sql_params import bind_sql_params

                text = bind_sql_params(text, args)
            if self._catalogs:
                from ._native_sql import query_plan

                return DataFrame(self, query_plan(self, text))
            return DataFrame(self, {"op": "sql", "text": text, "views": self._sql_views_for_query(text)})

    @diagnostics._phase("python.request.construct")
    def _request(self, action: str, plan: dict[str, Any]) -> dict[str, Any]:
        self._check_open()
        root, bindings, sources = _wire_plan(plan)
        request = {
            "version": 3,
            "queryId": str(uuid4()),
            "action": action,
            "plan": root,
            "sources": {name: self._sources[name] for name in sources},
            "options": self._options,
        }
        if bindings:
            request["bindings"] = bindings
        return request

    def _streaming_state_step(
        self,
        pre_agg_plan: dict[str, Any],
        streaming_config: dict[str, Any],
        *,
        pre_watermark_plan: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            self._check_open()
            root, bindings, sources = _wire_plan(pre_agg_plan)
            cfg = dict(streaming_config)
            if pre_watermark_plan is not None:
                wm_root, wm_bindings, wm_sources = _wire_plan(pre_watermark_plan, prefix="wm")
                sources.update(wm_sources)
                bindings.update(wm_bindings)
                wm_cfg = dict(cfg["watermark"])
                wm_cfg["preWatermarkPlan"] = wm_root
                cfg["watermark"] = wm_cfg
            request: dict[str, Any] = {
                "version": 3,
                "queryId": str(uuid4()),
                "action": "streamingStateStep",
                "plan": root,
                "sources": {name: self._sources[name] for name in sources},
                "options": self._options,
                "streaming": cfg,
            }
            if bindings:
                request["bindings"] = bindings
            raw = _transport.text_result(request, worker=self._worker, env=self._worker_env)
            return cast(dict[str, Any], json.loads(raw))

    def _execute(self, plan: dict[str, Any]) -> _transport.BatchStream:
        if self._stream_sources:
            from .streaming import has_stream_source

            if has_stream_source(plan):
                raise ValueError("Queries with streaming sources must be executed with write_stream.start()")
        return self._open_stream("execute", plan)

    def _analyze(self, plan: dict[str, Any]) -> pa.Schema:
        with self._open_stream("analyze", self._resolve_analysis_plan(plan)) as stream:
            if next(stream, None) is not None:
                raise _transport.QueryError(
                    "invalid_response", "Schema analysis returned an unexpected batch.", stream.query_id
                )
            return stream.schema

    def _open_stream(self, action: str, plan: dict[str, Any]) -> _transport.BatchStream:
        with self._lock:
            request = self._request(action, plan)
            stream = (
                _transport.BatchStream(request, worker=self._worker, env=self._worker_env)
                if self._worker_env is not None
                else _transport.BatchStream(request, worker=self._worker)
            )
            stream._owner = self  # Keep source files alive while the stream is open.
            stream._cleanup.callback(keep_plan, plan)
            self._streams.add(stream)
            return stream

    def _explain(self, plan: dict[str, Any]) -> str:
        with self._lock:
            request = self._request("explain", self._resolve_analysis_plan(plan))
            if self._worker_env is not None:
                return _transport.text_result(request, worker=self._worker, env=self._worker_env)
            return _transport.text_result(request, worker=self._worker)

    def _profile(self, plan: dict[str, Any]) -> dict[str, Any]:
        if self._stream_sources:
            from .streaming import has_stream_source

            if has_stream_source(plan):
                raise ValueError("Queries with streaming sources must be executed with write_stream.start()")
        with self._lock:
            request = self._request("profile", plan)
            profile = (
                _transport.profile(request, worker=self._worker, env=self._worker_env)
                if self._worker_env is not None
                else _transport.profile(request, worker=self._worker)
            )
            transfers = {path: path.transfer for path in request["sources"].values() if hasattr(path, "transfer")}
            if transfers:
                profile.update(
                    s3Objects=len(transfers),
                    s3ObjectBytes=sum(v[0] for v in transfers.values()),
                    s3FetchedBytes=sum(v[1] for v in transfers.values()),
                    s3GetRequests=sum(v[2] for v in transfers.values()),
                )
            return profile

    def _cache_control(self, op: str, **extra: object) -> dict[str, Any]:
        with self._lock:
            self._check_open()
            request: dict[str, Any] = {
                "version": 3,
                "queryId": str(uuid4()),
                "action": "icebergCacheControl",
                "op": op,
                "options": self._options,
                **extra,
            }
            raw = (
                _transport.text_result(request, worker=self._worker, env=self._worker_env)
                if self._worker_env is not None
                else _transport.text_result(request, worker=self._worker)
            )
            return cast(dict[str, Any], json.loads(raw))

    def cache_stats(self) -> dict[str, Any]:
        """Return live remote Iceberg cache statistics from the native worker."""
        return self._cache_control("stats")

    def clear_cache(self) -> dict[str, Any]:
        """Evict all entries from the worker's remote Iceberg RAM and persistent disk cache."""
        return self._cache_control("clear")

    def invalidate_table_cache(self, identifier: Sequence[str] | str) -> None:
        """Invalidate cached head/vended metadata for one table if the worker is active."""
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        if not parts:
            return
        with self._lock:
            if self._closed or self._worker is None or self._worker._process is None:
                return
        self._cache_control("invalidateTable", identifier=list(parts))

    def _configure_cache(self, **params: object) -> dict[str, Any]:
        return self._cache_control("configure", **params)
