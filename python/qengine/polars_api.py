"""Polars-ergonomic entry points backed strictly by QEngine's native C# engine and Iceberg planner."""

from __future__ import annotations

import atexit
from collections.abc import Iterable, Mapping, Sequence
from os import PathLike
from threading import RLock
from typing import TYPE_CHECKING, Protocol

import pyarrow as pa

from .dataframe import DataFrame
from .session import Session

if TYPE_CHECKING:
    from .functions import Column
    from .iceberg import NativeCatalog
    from .iceberg._types import TableIdentifier


class _ArrowExportable(Protocol):
    def to_arrow(self) -> pa.Table: ...


class _LazyArrowExportable(Protocol):
    def collect(self) -> _ArrowExportable: ...


_LOCK = RLock()
_DEFAULT_SESSION: Session | None = None


def _default_session() -> Session:
    global _DEFAULT_SESSION
    with _LOCK:
        if _DEFAULT_SESSION is None or _DEFAULT_SESSION._closed:
            _DEFAULT_SESSION = Session()
        return _DEFAULT_SESSION


def _close_default_session() -> None:
    global _DEFAULT_SESSION
    with _LOCK:
        if _DEFAULT_SESSION is not None and not _DEFAULT_SESSION._closed:
            _DEFAULT_SESSION.close()
        _DEFAULT_SESSION = None


atexit.register(_close_default_session)


def scan_parquet(path: str | PathLike[str], *, session: Session | None = None) -> DataFrame:
    """Lazily scan a local Parquet file using QEngine's C# engine."""
    return (session or _default_session()).read.parquet(path)


def read_parquet(path: str | PathLike[str], *, session: Session | None = None) -> pa.Table:
    """Materialize a local Parquet file as a PyArrow Table via QEngine's C# engine."""
    return scan_parquet(path, session=session).toArrow()


def scan_iceberg(
    identifier: TableIdentifier,
    *,
    catalog: NativeCatalog | None = None,
    session: Session | None = None,
    snapshot_id: int | None = None,
    ref: str | None = None,
    as_of_ms: int | None = None,
    columns: Iterable[str] | None = None,
    predicate: Column | None = None,
    metadata_table: str | None = None,
) -> DataFrame:
    """Lazily scan an Iceberg table (or metadata table) via QEngine's native C# manifest planner."""
    active = session or _default_session()
    if catalog is not None:
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        return catalog._read(
            active,
            parts,
            snapshot_id=snapshot_id,
            ref=ref,
            as_of_ms=as_of_ms,
            columns=columns,
            predicate=predicate,
            metadata_table=metadata_table,
        )
    return active.read.iceberg(
        identifier,
        snapshot_id=snapshot_id,
        ref=ref,
        as_of_ms=as_of_ms,
        columns=columns,
        predicate=predicate,
        metadata_table=metadata_table,
    )


def read_iceberg(
    identifier: TableIdentifier,
    *,
    catalog: NativeCatalog | None = None,
    session: Session | None = None,
    snapshot_id: int | None = None,
    ref: str | None = None,
    as_of_ms: int | None = None,
    columns: Iterable[str] | None = None,
    predicate: Column | None = None,
    metadata_table: str | None = None,
) -> pa.Table:
    """Materialize an Iceberg table (or metadata table) as a PyArrow Table via C#."""
    return scan_iceberg(
        identifier,
        catalog=catalog,
        session=session,
        snapshot_id=snapshot_id,
        ref=ref,
        as_of_ms=as_of_ms,
        columns=columns,
        predicate=predicate,
        metadata_table=metadata_table,
    ).toArrow()


def from_arrow(
    data: pa.Table | pa.RecordBatch | pa.RecordBatchReader | Mapping[str, object] | Iterable[Sequence[object]],
    *,
    schema: pa.Schema | Sequence[str] | None = None,
    session: Session | None = None,
) -> DataFrame:
    """Wrap an Arrow table, batch, reader, or column mapping into a lazy QEngine DataFrame."""
    return (session or _default_session()).createDataFrame(data, schema=schema)


def from_polars(df: _ArrowExportable | _LazyArrowExportable, *, session: Session | None = None) -> DataFrame:
    """Zero-copy import of a Polars DataFrame or LazyFrame into a lazy QEngine DataFrame."""
    if hasattr(df, "to_arrow"):
        table = df.to_arrow()
    else:
        table = df.collect().to_arrow()
    return from_arrow(table, session=session)


def from_pandas(df: object, *, session: Session | None = None) -> DataFrame:
    """Import a pandas DataFrame via Arrow into a lazy QEngine DataFrame."""
    return from_arrow(pa.Table.from_pandas(df, preserve_index=False), session=session)
