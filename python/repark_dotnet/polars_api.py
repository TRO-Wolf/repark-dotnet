"""Polars-ergonomic entry points backed strictly by RePark's native C# engine and Iceberg planner."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from os import PathLike
from typing import TYPE_CHECKING, Literal, Protocol, TypeAlias, overload

import pyarrow as pa
import pyarrow.compute as pc

from . import functions as F
from .dataframe import DataFrame, _arrow_cast_name, _balanced_union, _common_arrow_cast
from .session import Session

if TYPE_CHECKING:
    from .functions import Column
    from .iceberg import NativeCatalog
    from .iceberg._types import TableIdentifier
    from .spark.sql.dataframe import DataFrame as SparkDataFrame
    from .spark.sql.session import SparkSession

    _SessionArg: TypeAlias = Session | SparkSession | None


class _ArrowExportable(Protocol):
    def to_arrow(self) -> pa.Table: ...


class _LazyArrowExportable(Protocol):
    def collect(self) -> _ArrowExportable: ...


def _resolve_session(session: _SessionArg) -> Session:
    if session is None:
        from .spark.sql.session import _active_or_implicit_session

        return _active_or_implicit_session()._session
    if isinstance(session, Session):
        return session
    native = getattr(session, "_session", None)
    if isinstance(native, Session):
        return native
    raise TypeError("session must be a Session, ReparkSession, or SparkSession")


def scan_parquet(path: str | PathLike[str], *, session: _SessionArg = None) -> DataFrame:
    """Lazily scan a local Parquet file using RePark's C# engine."""
    return _resolve_session(session).read.parquet(path)


def read_parquet(path: str | PathLike[str], *, session: _SessionArg = None) -> pa.Table:
    """Materialize a local Parquet file as a PyArrow Table via RePark's C# engine."""
    return scan_parquet(path, session=session).toArrow()


def scan_ipc(path: str | PathLike[str], *, session: _SessionArg = None) -> DataFrame:
    """Lazily scan a local Arrow IPC stream or file using RePark's C# engine."""
    return _resolve_session(session).read.arrow(path)


def read_ipc(path: str | PathLike[str], *, session: _SessionArg = None) -> pa.Table:
    """Materialize a local Arrow IPC stream or file as a PyArrow Table via RePark's C# engine."""
    return scan_ipc(path, session=session).toArrow()


def scan_csv(
    path: str | PathLike[str],
    *,
    has_header: bool = True,
    separator: str = ",",
    schema: pa.Schema | None = None,
    session: _SessionArg = None,
) -> DataFrame:
    """Read a local CSV file into a lazy RePark DataFrame."""
    return _resolve_session(session).read.csv(path, header=has_header, separator=separator, schema=schema)


def read_csv(
    path: str | PathLike[str],
    *,
    has_header: bool = True,
    separator: str = ",",
    schema: pa.Schema | None = None,
    session: _SessionArg = None,
) -> pa.Table:
    """Materialize a local CSV file as a PyArrow Table."""
    return scan_csv(path, has_header=has_header, separator=separator, schema=schema, session=session).toArrow()


def scan_ndjson(
    path: str | PathLike[str],
    *,
    schema: pa.Schema | None = None,
    session: _SessionArg = None,
) -> DataFrame:
    """Read a local NDJSON or JSON array file into a lazy RePark DataFrame."""
    return _resolve_session(session).read.json(path, schema=schema)


def read_ndjson(
    path: str | PathLike[str],
    *,
    schema: pa.Schema | None = None,
    session: _SessionArg = None,
) -> pa.Table:
    """Materialize a local NDJSON or JSON array file as a PyArrow Table."""
    return scan_ndjson(path, schema=schema, session=session).toArrow()


read_json = read_ndjson


def scan_snapshot(path: str | PathLike[str], *, version: int | None = None, session: _SessionArg = None) -> DataFrame:
    """Lazily scan a RePark local Parquet table snapshot at the latest or specified version."""
    return _resolve_session(session).read.snapshot(path, version=version)


def scan_iceberg(
    identifier: TableIdentifier,
    *,
    catalog: NativeCatalog | None = None,
    session: _SessionArg = None,
    snapshot_id: int | None = None,
    ref: str | None = None,
    as_of_ms: int | None = None,
    start_snapshot_id: int | None = None,
    end_snapshot_id: int | None = None,
    columns: Iterable[str] | None = None,
    predicate: Column | None = None,
    metadata_table: str | None = None,
) -> DataFrame:
    """Lazily scan an Iceberg table (or metadata table) via RePark's native C# manifest planner."""
    active = _resolve_session(session)
    if catalog is not None:
        parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
        return catalog._read(
            active,
            parts,
            snapshot_id=snapshot_id,
            ref=ref,
            as_of_ms=as_of_ms,
            start_snapshot_id=start_snapshot_id,
            end_snapshot_id=end_snapshot_id,
            columns=columns,
            predicate=predicate,
            metadata_table=metadata_table,
        )
    return active.read.iceberg(
        identifier,
        snapshot_id=snapshot_id,
        ref=ref,
        as_of_ms=as_of_ms,
        start_snapshot_id=start_snapshot_id,
        end_snapshot_id=end_snapshot_id,
        columns=columns,
        predicate=predicate,
        metadata_table=metadata_table,
    )


def read_iceberg(
    identifier: TableIdentifier,
    *,
    catalog: NativeCatalog | None = None,
    session: _SessionArg = None,
    snapshot_id: int | None = None,
    ref: str | None = None,
    as_of_ms: int | None = None,
    start_snapshot_id: int | None = None,
    end_snapshot_id: int | None = None,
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
        start_snapshot_id=start_snapshot_id,
        end_snapshot_id=end_snapshot_id,
        columns=columns,
        predicate=predicate,
        metadata_table=metadata_table,
    ).toArrow()


def from_arrow(
    data: pa.Table | pa.RecordBatch | pa.RecordBatchReader | Mapping[str, object] | Iterable[Sequence[object]],
    *,
    schema: pa.Schema | Sequence[str] | None = None,
    session: _SessionArg = None,
) -> DataFrame:
    """Wrap an Arrow table, batch, reader, or column mapping into a lazy RePark DataFrame."""
    return _resolve_session(session).createDataFrame(data, schema=schema)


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


def _normalize_array(array: pa.Array, target: pa.DataType) -> pa.Array:
    if array.type == target:
        return array
    if pa.types.is_dictionary(array.type):
        dict_target = _normalize_arrow_type(array.type.value_type)
        norm_dict = _normalize_array(array.dictionary, dict_target)
        decoded = pa.DictionaryArray.from_arrays(array.indices, norm_dict).dictionary_decode()
        return decoded if decoded.type == target else _normalize_array(decoded, target)
    if _is_list_view(array.type):
        assert pa.types.is_list(target)
        offsets = [0]
        values: list[object] = []
        for idx in range(len(array)):
            item = array[idx]
            if item.is_valid:
                values.extend(item.as_py())
            offsets.append(len(values))
        return pa.ListArray.from_arrays(
            pa.array(offsets, type=pa.int32()),
            pa.array(values, type=target.value_type),
            mask=array.is_null(),
        )
    if pa.types.is_struct(array.type) and pa.types.is_struct(target):
        children = [_normalize_array(array.field(i), target.field(i).type) for i in range(target.num_fields)]
        return pa.StructArray.from_arrays(children, fields=list(target), mask=array.is_null())
    if pa.types.is_list(array.type) and pa.types.is_list(target):
        norm_values = _normalize_array(array.values, target.value_type)
        return pa.Array.from_buffers(
            target,
            len(array),
            [array.buffers()[0], array.buffers()[1]],
            null_count=array.null_count,
            offset=array.offset,
            children=[norm_values],
        )
    if pa.types.is_large_list(array.type) and pa.types.is_list(target):
        base = array.offsets[0].as_py() or 0
        end = array.offsets[-1].as_py() or 0
        shifted = pc.subtract(array.offsets, pa.scalar(base, type=array.offsets.type)).cast(pa.int32())
        norm_values = _normalize_array(array.values.slice(base, end - base), target.value_type)
        return pa.ListArray.from_arrays(shifted, norm_values, mask=array.is_null())
    if pa.types.is_fixed_size_list(array.type) and pa.types.is_list(target):
        step = array.type.list_size
        offsets_arr = pa.array(range(0, (len(array) + 1) * step, step), type=pa.int32())
        sliced_vals = array.values.slice(array.offset * step, len(array) * step)
        return pa.ListArray.from_arrays(
            offsets_arr,
            _normalize_array(sliced_vals, target.value_type),
            mask=array.is_null(),
        )
    if pa.types.is_map(array.type) and pa.types.is_map(target):
        norm_keys = _normalize_array(array.keys, target.key_type)
        norm_items = _normalize_array(array.items, target.item_type)
        entries_type = pa.struct(
            [
                pa.field(target.key_field.name, target.key_type, nullable=False),
                target.item_field,
            ]
        )
        entries = pa.StructArray.from_arrays([norm_keys, norm_items], fields=list(entries_type))
        return pa.Array.from_buffers(
            target,
            len(array),
            [array.buffers()[0], array.buffers()[1]],
            null_count=array.null_count,
            offset=array.offset,
            children=[entries],
        )
    return array.cast(target)


def from_polars(df: _ArrowExportable | _LazyArrowExportable, *, session: _SessionArg = None) -> DataFrame:
    """Import a Polars DataFrame or LazyFrame via Arrow into a lazy RePark DataFrame."""
    table = df.to_arrow() if hasattr(df, "to_arrow") else df.collect().to_arrow()
    normalized = pa.schema([_normalize_arrow_field(field) for field in table.schema], metadata=table.schema.metadata)
    if normalized != table.schema:
        columns = [
            pa.chunked_array([_normalize_array(chunk, field.type) for chunk in col.chunks], type=field.type)
            for col, field in zip(table.columns, normalized)
        ]
        table = pa.Table.from_arrays(columns, schema=normalized)
    return from_arrow(table, session=session)


def from_pandas(df: object, *, session: _SessionArg = None) -> DataFrame:
    """Import a pandas DataFrame via Arrow into a lazy RePark DataFrame."""
    return from_arrow(pa.Table.from_pandas(df, preserve_index=False), session=session)


def from_dicts(
    rows: Sequence[Mapping[str, object]],
    *,
    schema: pa.Schema | None = None,
    session: _SessionArg = None,
) -> DataFrame:
    """Construct a lazy RePark DataFrame from a sequence of row mappings via Arrow."""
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


@overload
def concat(
    frames: Sequence[DataFrame],
    *,
    how: Literal["vertical", "vertical_relaxed", "diagonal", "diagonal_relaxed"] = "vertical",
) -> DataFrame: ...


@overload
def concat(
    frames: Sequence[SparkDataFrame],
    *,
    how: Literal["vertical", "vertical_relaxed", "diagonal", "diagonal_relaxed"] = "vertical",
) -> SparkDataFrame: ...


def concat(
    frames: Sequence[DataFrame | SparkDataFrame],
    *,
    how: Literal["vertical", "vertical_relaxed", "diagonal", "diagonal_relaxed"] = "vertical",
) -> DataFrame | SparkDataFrame:
    """Concatenate lazy RePark or Spark DataFrames from the same session in C#.

    Supports ``vertical``, ``vertical_relaxed``, ``diagonal``, and ``diagonal_relaxed``.
    """
    raw_items = list(frames)
    if not raw_items:
        raise ValueError("concat expects at least one DataFrame")
    if how not in ("vertical", "vertical_relaxed", "diagonal", "diagonal_relaxed"):
        raise ValueError(
            f"Unsupported concat mode {how!r}; expected vertical, vertical_relaxed, diagonal, or diagonal_relaxed"
        )
    if all(isinstance(frame, DataFrame) for frame in raw_items):
        spark_session: SparkSession | None = None
        items: list[DataFrame] = [frame for frame in raw_items if isinstance(frame, DataFrame)]
    else:
        from .spark.sql.dataframe import DataFrame as SparkDF

        if all(isinstance(frame, SparkDF) for frame in raw_items):
            spark_frames = [frame for frame in raw_items if isinstance(frame, SparkDF)]
            spark_session = spark_frames[0].sparkSession
            if any(frame.sparkSession is not spark_session for frame in spark_frames[1:]):
                raise ValueError("All DataFrames in concat must belong to the same session")
            items = [frame._frame for frame in spark_frames]
        else:
            raise TypeError("concat expects a sequence of RePark DataFrames (all native or all Spark)")

    owner = items[0]._session
    if any(frame._session is not owner for frame in items[1:]):
        raise ValueError("All DataFrames in concat must belong to the same session")

    def _finish(result: DataFrame) -> DataFrame | SparkDataFrame:
        if spark_session is not None:
            from .spark.sql.dataframe import DataFrame as SparkDF

            return SparkDF(spark_session, result)
        return result

    if len(items) == 1:
        return _finish(items[0])

    schemas = [frame.schema for frame in items]
    if how == "vertical":
        base_names = list(schemas[0].names)
        for schema in schemas[1:]:
            if list(schema.names) != base_names:
                raise ValueError("vertical concat requires identical column names and order")
        return _finish(_balanced_union(items))

    if how == "vertical_relaxed":
        base_names = list(schemas[0].names)
        for schema in schemas[1:]:
            if list(schema.names) != base_names:
                raise ValueError("vertical_relaxed concat requires identical column names and order")
        casts: dict[str, str | None] = {}
        null_fills: dict[str, str | None] = {}
        for name in base_names:
            col_types = [schema.field(name).type for schema in schemas]
            non_null = [t for t in col_types if not pa.types.is_null(t)]
            distinct: list[pa.DataType] = []
            for t in non_null:
                if not any(t == prev for prev in distinct):
                    distinct.append(t)
            if len(distinct) > 1:
                cast_to = _common_arrow_cast(distinct)
                casts[name] = cast_to
                null_fills[name] = cast_to
            elif len(distinct) == 1 and any(pa.types.is_null(t) for t in col_types):
                casts[name] = None
                null_fills[name] = _arrow_cast_name(distinct[0])
            else:
                casts[name] = None
                null_fills[name] = None
        aligned: list[DataFrame] = []
        for frame, schema in zip(items, schemas):
            cols: list[F.Column] = []
            for name in base_names:
                cast_to = casts[name]
                if cast_to is not None:
                    cols.append(F.col(name).cast(cast_to).alias(name))
                elif pa.types.is_null(schema.field(name).type) and (null_fill := null_fills[name]) is not None:
                    cols.append(F.col(name).cast(null_fill).alias(name))
                else:
                    cols.append(F.col(name))
            aligned.append(frame.select(*cols))
        return _finish(_balanced_union(aligned))

    relaxed = how == "diagonal_relaxed"
    all_names: list[str] = []
    types_by_col: dict[str, list[pa.DataType]] = {}
    for schema in schemas:
        for field in schema:
            if field.name not in types_by_col:
                all_names.append(field.name)
                types_by_col[field.name] = []
            types_by_col[field.name].append(field.type)

    target_casts: dict[str, str | None] = {}
    fill_casts: dict[str, str] = {}
    for name in all_names:
        col_types = types_by_col[name]
        non_null = [t for t in col_types if not pa.types.is_null(t)]
        distinct = []
        for t in non_null:
            if not any(t == prev for prev in distinct):
                distinct.append(t)
        if len(distinct) > 1:
            if not relaxed:
                raise ValueError(f"diagonal concat column {name!r} has conflicting types: {distinct!r}")
            cast_name = _common_arrow_cast(distinct)
            target_casts[name] = cast_name
            fill_casts[name] = cast_name or _arrow_cast_name(distinct[0])
        elif len(distinct) == 1:
            target_casts[name] = None
            fill_casts[name] = _arrow_cast_name(distinct[0])
        else:
            target_casts[name] = None
            fill_casts[name] = "string"

    aligned_diag: list[DataFrame] = []
    for frame, schema in zip(items, schemas):
        present = {field.name: field.type for field in schema}
        diag_cols: list[F.Column] = []
        for name in all_names:
            if name in present:
                cast_to = target_casts[name]
                if cast_to is not None:
                    diag_cols.append(F.col(name).cast(cast_to).alias(name))
                elif pa.types.is_null(present[name]) and fill_casts[name]:
                    diag_cols.append(F.col(name).cast(fill_casts[name]).alias(name))
                else:
                    diag_cols.append(F.col(name))
            else:
                diag_cols.append(F.lit(None).cast(fill_casts[name]).alias(name))
        aligned_diag.append(frame.select(*diag_cols))
    return _finish(_balanced_union(aligned_diag))
