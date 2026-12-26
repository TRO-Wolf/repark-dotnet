"""RePark .NET local Arrow DataFrames."""

from typing import TYPE_CHECKING

from . import functions, ta
from ._transport import BatchStream, QueryError
from .dataframe import DataFrame
from .functions import Column, all, col, exclude, lit, when
from .pipeline import DrainResult, PipelineMismatch, SnapshotPipeline
from .polars_api import (
    concat,
    from_arrow,
    from_dicts,
    from_pandas,
    from_polars,
    read_csv,
    read_iceberg,
    read_ipc,
    read_json,
    read_ndjson,
    read_parquet,
    scan_csv,
    scan_iceberg,
    scan_ipc,
    scan_ndjson,
    scan_parquet,
    scan_snapshot,
)
from .session import Session
from .snapshots import SnapshotConflict, TableSnapshot, load_snapshot, snapshot_version
from .window import Window, WindowSpec

_LAZY_SPARK = frozenset(
    {
        "ReparkSession",
        "Row",
        "SparkSession",
        "createDataFrame",
        "create_dataframe",
        "range",
        "read",
        "readStream",
        "register_catalog",
        "sql",
        "stop",
        "table",
    }
)
_LAZY_STREAMING = frozenset(
    {
        "DataStreamReader",
        "DataStreamWriter",
        "StreamingQuery",
        "StreamingQueryManager",
    }
)

if TYPE_CHECKING:
    from .iceberg import Catalog
    from .spark.sql import (
        ReparkSession,
        Row,
        SparkSession,
        create_dataframe,
        createDataFrame,
        range,
        read,
        readStream,
        register_catalog,
        sql,
        stop,
        table,
    )
    from .streaming import DataStreamReader, DataStreamWriter, StreamingQuery, StreamingQueryManager
else:
    # Keep the Spark façade and catalog imports off the core import path.
    def __getattr__(name: str) -> object:
        if name == "Catalog":
            from .iceberg import Catalog as value

            globals()[name] = value
            return value
        if name in _LAZY_STREAMING:
            from . import streaming as streaming_mod

            value = getattr(streaming_mod, name)
            globals()[name] = value
            return value
        if name in _LAZY_SPARK:
            from .spark import sql as facade

            value = getattr(facade, name)
            globals()[name] = value
            return value
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "BatchStream",
    "Catalog",
    "Column",
    "DataFrame",
    "DataStreamReader",
    "DataStreamWriter",
    "DrainResult",
    "PipelineMismatch",
    "QueryError",
    "ReparkSession",
    "Row",
    "Session",
    "SnapshotConflict",
    "SnapshotPipeline",
    "SparkSession",
    "StreamingQuery",
    "StreamingQueryManager",
    "TableSnapshot",
    "Window",
    "WindowSpec",
    "all",
    "col",
    "concat",
    "createDataFrame",
    "create_dataframe",
    "exclude",
    "from_arrow",
    "from_dicts",
    "from_pandas",
    "from_polars",
    "functions",
    "lit",
    "load_snapshot",
    "range",
    "read",
    "readStream",
    "read_csv",
    "read_iceberg",
    "read_ipc",
    "read_json",
    "read_ndjson",
    "read_parquet",
    "register_catalog",
    "scan_csv",
    "scan_iceberg",
    "scan_ipc",
    "scan_ndjson",
    "scan_parquet",
    "scan_snapshot",
    "snapshot_version",
    "sql",
    "stop",
    "ta",
    "table",
    "when",
]


def __dir__() -> list[str]:
    return sorted(set(globals()).union(__all__))
