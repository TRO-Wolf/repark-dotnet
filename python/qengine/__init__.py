"""QEngine local Arrow DataFrames."""

from typing import TYPE_CHECKING

from . import functions
from ._transport import BatchStream, QueryError
from .dataframe import DataFrame
from .functions import Column, col, lit, when
from .pipeline import DrainResult, PipelineMismatch, SnapshotPipeline
from .polars_api import (
    concat,
    from_arrow,
    from_dicts,
    from_pandas,
    from_polars,
    read_iceberg,
    read_ipc,
    read_parquet,
    scan_iceberg,
    scan_ipc,
    scan_parquet,
    scan_snapshot,
)
from .session import Session
from .snapshots import SnapshotConflict, TableSnapshot, load_snapshot, snapshot_version
from .window import Window, WindowSpec

if TYPE_CHECKING:
    from .iceberg import Catalog
    from .spark.sql import ReparkSession, sql, stop
else:
    # Keep the Spark façade and catalog imports off the core import path.
    def __getattr__(name: str) -> object:
        if name == "Catalog":
            from .iceberg import Catalog as value

            globals()[name] = value
            return value
        if name in {"ReparkSession", "sql", "stop"}:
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
    "DrainResult",
    "PipelineMismatch",
    "QueryError",
    "ReparkSession",
    "Session",
    "SnapshotConflict",
    "SnapshotPipeline",
    "TableSnapshot",
    "Window",
    "WindowSpec",
    "col",
    "concat",
    "from_arrow",
    "from_dicts",
    "from_pandas",
    "from_polars",
    "functions",
    "lit",
    "load_snapshot",
    "read_iceberg",
    "read_ipc",
    "read_parquet",
    "scan_iceberg",
    "scan_ipc",
    "scan_parquet",
    "scan_snapshot",
    "snapshot_version",
    "sql",
    "stop",
    "when",
]


def __dir__() -> list[str]:
    return sorted(set(globals()).union(__all__))
