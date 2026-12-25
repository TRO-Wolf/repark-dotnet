"""Spark-shaped Structured Streaming façade backed by RePark's micro-batch engine."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from os import PathLike
from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa

from ... import _transport
from ...streaming import (
    DataStreamReader as _NativeStreamReader,
)
from ...streaming import (
    DataStreamWriter as _NativeStreamWriter,
)
from ...streaming import (
    StreamingQuery,
    StreamingQueryManager,
)
from .dataframe import DataFrame
from .errors import translate_query_error
from .types import StructType, _to_arrow

if TYPE_CHECKING:
    from .session import SparkSession

_Path = str | PathLike[str]


def _arrow_schema(schema: StructType | str | pa.Schema) -> pa.Schema:
    if isinstance(schema, pa.Schema):
        return schema
    if isinstance(schema, (StructType, str)):
        return _to_arrow(schema)
    raise TypeError("schema must be a StructType, SQL DDL string, or pyarrow.Schema")


@dataclass(frozen=True)
class DataStreamReader:
    _spark: SparkSession
    _reader: _NativeStreamReader

    def __init__(self, session: SparkSession, _reader: _NativeStreamReader | None = None) -> None:
        object.__setattr__(self, "_spark", session)
        object.__setattr__(self, "_reader", _reader if _reader is not None else session._session.read_stream)

    def format(self, source: str) -> DataStreamReader:
        return DataStreamReader(self._spark, self._reader.format(source))

    def schema(self, schema: StructType | str | pa.Schema) -> DataStreamReader:
        return DataStreamReader(self._spark, self._reader.schema(_arrow_schema(schema)))

    def option(self, key: str, value: object) -> DataStreamReader:
        return DataStreamReader(self._spark, self._reader.option(key, value))

    def options(self, **options: object) -> DataStreamReader:
        return DataStreamReader(self._spark, self._reader.options(**options))

    def load(
        self,
        path: _Path | None = None,
        format: str | None = None,
        schema: StructType | str | pa.Schema | None = None,
        **options: object,
    ) -> DataFrame:
        reader = self._reader
        eff_format = format.strip().lower() if isinstance(format, str) else reader._format
        if eff_format == "csv":
            reader = reader.option("__spark_csv_defaults__", True)
        arrow_schema = _arrow_schema(schema) if schema is not None else None
        try:
            native = reader.load(path, format=format, schema=arrow_schema, **options)
        except _transport.QueryError as error:
            raise translate_query_error(error) from error
        return DataFrame(self._spark, native)

    def parquet(self, path: _Path) -> DataFrame:
        return self.format("parquet").load(path)

    def json(self, path: _Path) -> DataFrame:
        return self.format("json").load(path)

    def csv(self, path: _Path) -> DataFrame:
        return self.format("csv").load(path)

    def arrow(self, path: _Path) -> DataFrame:
        return self.format("arrow").load(path)

    def table(self, tableName: str) -> DataFrame:
        if not isinstance(tableName, str) or not tableName.strip():
            raise ValueError("table expects a nonempty table identifier")
        return self.format("iceberg").load(tableName.strip())


@dataclass(frozen=True)
class DataStreamWriter:
    _frame: DataFrame
    _writer: _NativeStreamWriter

    def __init__(self, frame: DataFrame, _writer: _NativeStreamWriter | None = None) -> None:
        object.__setattr__(self, "_frame", frame)
        if _writer is None:
            spark = frame.sparkSession
            native = _NativeStreamWriter(
                frame._frame,
                _foreach_batch_wrapper=lambda batch: DataFrame(spark, batch),
            )
            object.__setattr__(self, "_writer", native)
        else:
            object.__setattr__(self, "_writer", _writer)

    def format(self, source: str) -> DataStreamWriter:
        return DataStreamWriter(self._frame, self._writer.format(source))

    def outputMode(self, outputMode: str) -> DataStreamWriter:
        return DataStreamWriter(self._frame, self._writer.outputMode(outputMode))

    output_mode = outputMode

    def option(self, key: str, value: object) -> DataStreamWriter:
        return DataStreamWriter(self._frame, self._writer.option(key, value))

    def options(self, **options: object) -> DataStreamWriter:
        return DataStreamWriter(self._frame, self._writer.options(**options))

    def queryName(self, queryName: str) -> DataStreamWriter:
        return DataStreamWriter(self._frame, self._writer.queryName(queryName))

    query_name = queryName

    def partitionBy(self, *cols: str | Sequence[str]) -> DataStreamWriter:
        return DataStreamWriter(self._frame, self._writer.partitionBy(*cols))

    partition_by = partitionBy

    def trigger(
        self,
        *,
        processingTime: str | int | float | None = None,
        once: bool | None = None,
        continuous: str | None = None,
        availableNow: bool | None = None,
    ) -> DataStreamWriter:
        return DataStreamWriter(
            self._frame,
            self._writer.trigger(
                processingTime=processingTime,
                once=once,
                continuous=continuous,
                availableNow=availableNow,
            ),
        )

    def foreachBatch(self, func: Callable[[DataFrame, int], object]) -> DataStreamWriter:
        if not callable(func):
            raise TypeError("foreachBatch expects a callable taking (batch_df, batch_id)")
        return DataStreamWriter(self._frame, self._writer.foreachBatch(cast(Callable[[Any, int], object], func)))

    foreach_batch = foreachBatch

    def start(
        self,
        path: _Path | None = None,
        format: str | None = None,
        outputMode: str | None = None,
        partitionBy: str | Sequence[str] | None = None,
        queryName: str | None = None,
        **options: object,
    ) -> StreamingQuery:
        try:
            return self._writer.start(
                path,
                format=format,
                outputMode=outputMode,
                partitionBy=partitionBy,
                queryName=queryName,
                **options,
            )
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    def toTable(
        self,
        tableName: str,
        format: str | None = None,
        outputMode: str | None = None,
        partitionBy: str | Sequence[str] | None = None,
        queryName: str | None = None,
        **options: object,
    ) -> StreamingQuery:
        try:
            return self._writer.toTable(
                tableName,
                format=format,
                outputMode=outputMode,
                partitionBy=partitionBy,
                queryName=queryName,
                **options,
            )
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    to_table = toTable


__all__ = [
    "DataStreamReader",
    "DataStreamWriter",
    "StreamingQuery",
    "StreamingQueryManager",
]
