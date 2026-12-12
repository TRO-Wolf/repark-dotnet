"""QEngine local Arrow DataFrames."""

from typing import TYPE_CHECKING

from . import functions
from ._transport import BatchStream, QueryError
from .dataframe import DataFrame
from .functions import Column
from .pipeline import DrainResult, PipelineMismatch, SnapshotPipeline
from .session import Session
from .snapshots import SnapshotConflict, TableSnapshot, load_snapshot, snapshot_version
from .window import Window, WindowSpec

if TYPE_CHECKING:
    from .spark.sql import ReparkSession, sql, stop
else:
    # Keep the Spark façade and its catalog imports off the core import path.
    def __getattr__(name: str) -> object:
        if name in {"ReparkSession", "sql", "stop"}:
            from .spark import sql as facade

            value = getattr(facade, name)
            globals()[name] = value
            return value
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "BatchStream",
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
    "functions",
    "load_snapshot",
    "snapshot_version",
    "sql",
    "stop",
]


def __dir__() -> list[str]:
    return sorted(set(globals()).union(__all__))
