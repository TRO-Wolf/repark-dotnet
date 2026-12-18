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


def scan_ipc(path: str | PathLike[str], *, session: Session | None = None) -> DataFrame:
    """Lazily scan a local Arrow IPC stream or file using QEngine's C# engine."""
    return (session or _default_session()).read.arrow(path)


def read_ipc(path: str | PathLike[str], *, session: Session | None = None) -> pa.Table:
    """Materialize a local Arrow IPC stream or file as a PyArrow Table via QEngine's C# engine."""
    return scan_ipc(path, session=session).toArrow()


def scan_snapshot(
    path: str | PathLike[str], *, version: int | None = None, session: Session | None = None
) -> DataFrame:
    """Lazily scan a QEngine local Parquet table snapshot at the latest or specified version."""
    return (session or _default_session()).read.snapshot(path, version=version)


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


def _is_list_view(dtype: pa.DataType) -> bool:
    check = getattr(pa.types, "is_list_view", None)
    large_check = getattr(pa.types, "is_large_list_view", None)
    return bool((check is not None and check(dtype)) or (large_check is not None and large_check(dtype)))


def _normalize_arrow_type(dtype: pa.DataType) -> pa.DataType:
    if pa.types.is_dictionary(dtype):
        return _normalize_arrow_type(dtype.value_type)
    if pa.types.is_int8(dtype) or pa.types.is_int16(dtype) or pa.types.is_uint8(dtype) or pa.types.is_uint16(dtype):
        return pa.int32()
    if pa.types.is_uint32(dtype):
        return pa.int64()
    if pa.types.is_large_string(dtype) or pa.types.is_string_view(dtype):
        return pa.string()
    if pa.types.is_large_binary(dtype) or pa.types.is_binary_view(dtype):
        return pa.binary()
    if (
        pa.types.is_large_list(dtype)
        or pa.types.is_list(dtype)
        or pa.types.is_fixed_size_list(dtype)
        or _is_list_view(dtype)
    ):
        return pa.list_(_normalize_arrow_field(dtype.value_field))
    if pa.types.is_struct(dtype):
        return pa.struct([_normalize_arrow_field(dtype.field(i)) for i in range(dtype.num_fields)])
    if pa.types.is_map(dtype):
        return pa.map_(
            _normalize_arrow_type(dtype.key_type),
            _normalize_arrow_field(dtype.item_field),
            keys_sorted=dtype.keys_sorted,
        )
    return dtype


def _normalize_arrow_field(field: pa.Field) -> pa.Field:
    normalized = _normalize_arrow_type(field.type)
    return field if normalized == field.type else pa.field(field.name, normalized, field.nullable, field.metadata)


def from_polars(df: _ArrowExportable | _LazyArrowExportable, *, session: Session | None = None) -> DataFrame:
    """Import a Polars DataFrame or LazyFrame via Arrow into a lazy QEngine DataFrame."""
    table = df.to_arrow() if hasattr(df, "to_arrow") else df.collect().to_arrow()
    normalized = pa.schema([_normalize_arrow_field(field) for field in table.schema], metadata=table.schema.metadata)
    if normalized != table.schema:
        table = table.cast(normalized)
    return from_arrow(table, session=session)


def from_pandas(df: object, *, session: Session | None = None) -> DataFrame:
    """Import a pandas DataFrame via Arrow into a lazy QEngine DataFrame."""
    return from_arrow(pa.Table.from_pandas(df, preserve_index=False), session=session)


def from_dicts(
    rows: Sequence[Mapping[str, object]],
    *,
    schema: pa.Schema | None = None,
    session: Session | None = None,
) -> DataFrame:
    """Construct a lazy QEngine DataFrame from a sequence of row mappings via Arrow."""
    items = list(rows)
    if schema is None and items:
        keys: list[str] = []
        seen: set[str] = set()
        for row in items:
            for key in row:
                if key not in seen:
                    seen.add(key)
                    keys.append(key)
        table = pa.table({key: [row.get(key) for row in items] for key in keys})
    else:
        table = pa.Table.from_pylist(items, schema=schema)
    return from_arrow(table, session=session)


def concat(frames: Sequence[DataFrame]) -> DataFrame:
    """Vertically concatenate lazy QEngine DataFrames from the same session in C#."""
    items = list(frames)
    if not items:
        raise ValueError("concat expects at least one DataFrame")
    if not all(isinstance(frame, DataFrame) for frame in items):
        raise TypeError("concat expects a sequence of QEngine DataFrames")
    result = items[0]
    for frame in items[1:]:
        result = result.unionAll(frame)
    return result
