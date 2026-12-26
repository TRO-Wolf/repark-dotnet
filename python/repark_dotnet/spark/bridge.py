"""Execute deterministic, single-input SQL inside classic Spark tasks."""

from __future__ import annotations

import os
import re
import socket
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from functools import lru_cache, partial
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa

from .._job_checkpoint import private_json
from .._partition import analyze_partition_columns, execute_partition
from .._stream_partition import _PartitionStream, stream_partition
from .._transport import BatchStream, _host_command
from ..jobs import _engine_build

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
    from pyspark.sql.types import StructType

    from ..jobs import _EngineBuild


@lru_cache(maxsize=4)
def _identity(command: tuple[str, ...], stamp: tuple[tuple[int, int, int], ...]) -> _EngineBuild:
    # Installed hosts are immutable for a worker's lifetime. Include the file
    # stamp so reusing a Python worker across an upgrade forces a new probe.
    return _engine_build(command, lambda: None)


def _build() -> _EngineBuild:
    command = tuple(_host_command())
    entry = Path(command[-1])
    files = [entry]
    if entry.suffix == ".dll":
        files.append(entry.with_name("RePark.dll"))
    stamp = tuple((s.st_ino, s.st_mtime_ns, s.st_size) for s in map(Path.stat, files))
    return _identity(command, stamp)


def _arrow_schema(schema: StructType) -> pa.Schema:
    from pyspark.sql import types as T

    scalar: dict[type[T.DataType], pa.DataType] = {
        T.IntegerType: pa.int32(),
        T.LongType: pa.int64(),
        T.StringType: pa.string(),
        T.BooleanType: pa.bool_(),
        T.FloatType: pa.float32(),
        T.DoubleType: pa.float64(),
        T.DateType: pa.date32(),
        T.TimestampType: pa.timestamp("us", "UTC"),
        T.TimestampNTZType: pa.timestamp("us"),
    }
    fields = []
    for field in schema:
        dtype = field.dataType
        arrow_type = scalar.get(type(dtype))
        if isinstance(dtype, T.DecimalType) and 0 <= dtype.scale <= dtype.precision <= 38:
            arrow_type = pa.decimal128(dtype.precision, dtype.scale)
        if arrow_type is None:
            raise TypeError(f"Unsupported Spark field {field.name!r} of type {dtype.simpleString()}")
        fields.append(pa.field(field.name, arrow_type, nullable=field.nullable))
    if not fields or len({f.name for f in fields}) != len(fields) or any(not f.name for f in fields):
        raise ValueError("Spark schemas require unique, nonempty field names and at least one column")
    return pa.schema(fields)


def _check_output(actual: pa.Schema, declared: pa.Schema) -> None:
    if (
        actual.names != declared.names
        or actual.types != declared.types
        or any(a.nullable and not d.nullable for a, d in zip(actual, declared))
    ):
        raise ValueError(f"RePark output schema {actual} differs from declared Spark output schema {declared}")


@contextmanager
def _run_partition(
    sql: str,
    source: pa.Schema,
    batches: Iterable[pa.RecordBatch],
    *,
    transport: str,
    max_stage_bytes: int,
    max_batch_bytes: int,
    timeout_ms: int,
) -> Iterator[tuple[BatchStream | _PartitionStream, int]]:
    if transport == "stream":
        with stream_partition(sql, source, batches, max_batch_bytes=max_batch_bytes, timeout_ms=timeout_ms) as stream:
            yield stream, 0
    else:
        with execute_partition(sql, source, batches, max_stage_bytes=max_stage_bytes, timeout_ms=timeout_ms) as result:
            yield result


def _map_partition(
    batches: Iterator[pa.RecordBatch],
    *,
    sql: str,
    source: pa.Schema,
    wire_source: pa.Schema,
    target: pa.Schema,
    build: _EngineBuild,
    transport: str,
    max_stage_bytes: int,
    max_batch_bytes: int,
    timeout_ms: int,
    evidence_dir: str | None,
) -> Iterator[pa.RecordBatch]:
    from pyspark import TaskContext

    task = TaskContext.get()
    if _build() != build:
        raise RuntimeError("Spark driver and executor RePark builds differ")
    counts = dict(input_rows=0, output_rows=0, input_batches=0, output_batches=0)

    def counted_batches() -> Iterator[pa.RecordBatch]:
        for batch in batches:
            if not batch.schema.equals(wire_source):
                raise ValueError("Spark Arrow batch differs from its bound input schema")
            counts["input_rows"] += batch.num_rows
            counts["input_batches"] += 1
            yield pa.RecordBatch.from_arrays(batch.columns, schema=source) if wire_source != source else batch

    with _run_partition(
        sql,
        source,
        counted_batches(),
        transport=transport,
        max_stage_bytes=max_stage_bytes,
        max_batch_bytes=max_batch_bytes,
        timeout_ms=timeout_ms,
    ) as (stream, staged_bytes):
        _check_output(stream.schema, target)
        for batch in stream:
            counts["output_rows"] += batch.num_rows
            counts["output_batches"] += 1
            yield pa.RecordBatch.from_arrays(batch.columns, schema=target)

    if evidence_dir is not None:
        if task is None:
            raise RuntimeError("A Spark task context is required to record partition evidence")
        receipt: dict[str, object] = dict(
            counts,
            stage_id=task.stageId(),
            partition_id=task.partitionId(),
            attempt_number=task.attemptNumber(),
            task_attempt_id=task.taskAttemptId(),
            hostname=socket.gethostname(),
            worker_pid=os.getpid(),
            query_id=stream.query_id,
            native_sha256=build["sha256"],
            staged_bytes=staged_bytes,
            transport=transport,
            input_columns=source.names,
        )
        directory = Path(evidence_dir)
        directory.mkdir(parents=True, exist_ok=True)
        pending = directory / f".{stream.query_id}.pending"
        try:
            private_json(pending, receipt)
            pending.replace(directory / f"{stream.query_id}.json")
        finally:
            pending.unlink(missing_ok=True)


def map_sql(
    frame: DataFrame,
    sql: str,
    *,
    output_schema: StructType | str,
    max_stage_bytes: int = 256 << 20,
    timeout_ms: int = 120_000,
    evidence_dir: str | os.PathLike[str] | None = None,
    transport: str = "staged",
    max_batch_bytes: int = 64 << 20,
) -> DataFrame:
    """Map a projection/filter over the relation 'input' in each Spark partition.

    The returned Spark DataFrame is lazy. The driver analyzes the plan against
    its schema before submission and projects input columns in Spark. The staged
    transport caps each partition's IPC file at max_stage_bytes. The stream
    transport uses OS pipes and caps each input batch at max_batch_bytes.
    evidence_dir is an absolute shared directory for per-attempt receipts.
    """
    from pyspark.sql import DataFrame
    from pyspark.sql.types import StructType

    if not isinstance(frame, DataFrame) or frame.isStreaming:
        raise TypeError("map_sql requires a classic Spark batch DataFrame")
    if type(max_stage_bytes) is not int or not 0 < max_stage_bytes < 2**63:
        raise ValueError("max_stage_bytes must be a positive 64-bit integer")
    if transport not in ("staged", "stream"):
        raise ValueError("transport must be 'staged' or 'stream'")
    if type(max_batch_bytes) is not int or not 0 < max_batch_bytes < 2**31:
        raise ValueError("max_batch_bytes must be a positive 32-bit integer")
    if type(timeout_ms) is not int or not 0 < timeout_ms < 2**31:
        raise ValueError("timeout_ms must be a positive 32-bit integer")
    if evidence_dir is not None:
        evidence_dir = str(Path(evidence_dir).expanduser().resolve())
    spark = frame.sparkSession
    if isinstance(output_schema, str):
        output_schema = spark.createDataFrame([], schema=output_schema).schema
    if not isinstance(output_schema, StructType):
        raise TypeError("output_schema must be Spark schema DDL or a StructType")
    source, target = _arrow_schema(frame.schema), _arrow_schema(output_schema)
    if (
        any(pa.types.is_timestamp(t) and t.tz for t in source.types + target.types)
        and spark.conf.get("spark.sql.session.timeZone") != "UTC"
    ):
        raise ValueError("Spark TimestampType requires spark.sql.session.timeZone=UTC")
    analyzed, ordinals = analyze_partition_columns(sql, source, timeout_ms=timeout_ms)
    _check_output(analyzed, target)
    if not ordinals:
        # Spark's Arrow input needs a column to carry input cardinality, even
        # for a constant-only RePark projection.
        from pyspark.sql.functions import lit

        frame = frame.select(lit(1).alias("__repark_row"))
        source = _arrow_schema(frame.schema)
    else:
        names = [source[index].name for index in ordinals]
        # Spark's mapInArrow resolves each input name as an unquoted column
        # expression. Use positional aliases when a name could be ambiguous.
        safe_names = all(re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*", name) for name in names)
        unique_names = len({name.casefold() for name in source.names}) == len(source)
        if not safe_names or not unique_names:
            aliases = [f"__repark_input_{index}" for index in range(len(source))]
            frame = frame.toDF(*aliases).select(*(aliases[index] for index in ordinals))
        elif len(ordinals) != len(source):
            frame = frame.select(*names)
        source = pa.schema([source[index] for index in ordinals])
    run = partial(
        _map_partition,
        sql=sql,
        source=source,
        wire_source=_arrow_schema(frame.schema),
        target=target,
        build=_build(),
        transport=transport,
        max_stage_bytes=max_stage_bytes,
        max_batch_bytes=max_batch_bytes,
        timeout_ms=timeout_ms,
        evidence_dir=evidence_dir,
    )
    return frame.mapInArrow(run, output_schema)
