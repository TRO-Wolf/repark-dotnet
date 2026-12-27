"""Lazy DataFrame transformations and actions."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from os import PathLike
from typing import TYPE_CHECKING, Any, Concatenate, Literal, ParamSpec, TypeAlias, TypeVar, cast
from uuid import UUID

import pyarrow as pa

from . import _display
from . import functions as F
from ._transport import BatchStream, QueryError

if TYPE_CHECKING:
    from ._hive_parquet import _HiveDataset
    from .iceberg._types import TableIdentifier, WriteReceipt
    from .session import Session
    from .storage import DataFrameWriter
    from .streaming import DataStreamWriter


_T = TypeVar("_T")
_P = ParamSpec("_P")
_Ascending: TypeAlias = bool | list[bool] | list[None] | list[bool | None] | tuple[bool | None, ...] | None
_Column = str | F.Column
_SelectColumn = str | F.Column | F._AllSelector | F._ExcludeSelector
_SortColumn = _Column | F._SortKey
_Argument: TypeAlias = _T | Sequence[_T]
_JOIN_KINDS = {
    "inner": "inner",
    "left": "left",
    "left_outer": "left",
    "leftouter": "left",
    "right": "right",
    "right_outer": "right",
    "rightouter": "right",
    "full": "full",
    "outer": "full",
    "full_outer": "full",
    "fullouter": "full",
    "left_semi": "left_semi",
    "leftsemi": "left_semi",
    "semi": "left_semi",
    "left_anti": "left_anti",
    "leftanti": "left_anti",
    "anti": "left_anti",
    "cross": "cross",
}


class _UnsetType:
    pass


_UNSET = _UnsetType()
_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1


def _balanced_and(predicates: Sequence[F.Column]) -> F.Column:
    current = list(predicates)
    while len(current) > 1:
        current = [
            current[i] & current[i + 1] if i + 1 < len(current) else current[i] for i in range(0, len(current), 2)
        ]
    return current[0]


def _common_arrow_cast(types: Sequence[pa.DataType]) -> str | None:
    unique: list[pa.DataType] = []
    for dtype in types:
        if pa.types.is_null(dtype):
            continue
        if not any(dtype == existing for existing in unique):
            unique.append(dtype)
    if len(unique) <= 1:
        return None
    if any(pa.types.is_float16(t) for t in unique):
        raise TypeError(f"Unsupported relaxed coercion involving float16: {unique!r}")
    if all(pa.types.is_integer(t) for t in unique):
        return "long"
    if all(
        pa.types.is_integer(t) or pa.types.is_float32(t) or pa.types.is_float64(t) or pa.types.is_decimal(t)
        for t in unique
    ):
        if any(pa.types.is_float32(t) or pa.types.is_float64(t) for t in unique):
            return "double"
        max_integral = 0
        max_scale = 0
        for t in unique:
            if pa.types.is_decimal(t):
                max_integral = max(max_integral, t.precision - t.scale)
                max_scale = max(max_scale, t.scale)
            else:
                max_integral = max(
                    max_integral, 10 if pa.types.is_int32(t) or pa.types.is_int16(t) or pa.types.is_int8(t) else 20
                )
        if max_integral > 38:
            raise TypeError(f"Decimal widening overflow across {unique!r}")
        scale = min(max_scale, 38 - max_integral)
        return f"decimal({max_integral + scale},{scale})"
    if all(pa.types.is_string(t) or pa.types.is_large_string(t) for t in unique):
        return "string"
    if all(pa.types.is_binary(t) or pa.types.is_large_binary(t) for t in unique):
        return "binary"
    raise TypeError(f"Unsupported relaxed coercion across incompatible types: {unique!r}")


def _arrow_cast_name(dtype: pa.DataType) -> str:
    if pa.types.is_int32(dtype):
        return "int"
    if pa.types.is_int64(dtype):
        return "long"
    if pa.types.is_float32(dtype):
        return "float"
    if pa.types.is_float64(dtype):
        return "double"
    if pa.types.is_boolean(dtype):
        return "boolean"
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "string"
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
        return "binary"
    if pa.types.is_date(dtype):
        return "date"
    if pa.types.is_timestamp(dtype):
        if dtype.unit != "us":
            raise TypeError(f"Unsupported timestamp unit for cast/fill: {dtype!r}")
        return "timestamp" if dtype.tz is not None else "timestamp_ntz"
    if pa.types.is_decimal128(dtype):
        return f"decimal({dtype.precision},{dtype.scale})"
    raise TypeError(f"Unsupported type for cast/fill: {dtype!r}")


def _balanced_union(frames: Sequence[DataFrame]) -> DataFrame:
    current = list(frames)
    while len(current) > 1:
        current = [
            current[i].unionAll(current[i + 1]) if i + 1 < len(current) else current[i]
            for i in range(0, len(current), 2)
        ]
    return current[0]


def _arguments(items: Sequence[_Argument[_T]]) -> Sequence[_T]:
    if len(items) == 1 and isinstance(items[0], (tuple, list)):
        return items[0]
    return cast(Sequence[_T], items)


@dataclass(frozen=True, eq=False)
class DataFrame:
    _session: Session
    _plan: dict[str, Any]
    _hive: _HiveDataset | None = None
    _hive_filters: tuple[dict[str, Any], ...] = ()

    def _transform(self, operation: str, **fields: object) -> DataFrame:
        return DataFrame(self._session, {"op": operation, "input": self._plan, **fields})

    def __getitem__(self, name: str) -> F.Column:
        return F.col(name)

    def select(self, *columns: _Argument[_SelectColumn]) -> DataFrame:
        selected: Sequence[_SelectColumn] = _arguments(columns)
        if not selected:
            raise ValueError("Select at least one column")
        if len(selected) == 1 and (
            (isinstance(selected[0], str) and selected[0] == "*") or isinstance(selected[0], F._AllSelector)
        ):
            return self
        projection: list[dict[str, object]] = []
        for value in selected:
            if isinstance(value, F._AllSelector) or (isinstance(value, str) and value == "*"):
                projection.append({"star": True})
                continue
            if isinstance(value, F._ExcludeSelector):
                excluded = set(value.names)
                kept = [name for name in self.columns if name not in excluded]
                if not kept:
                    raise ValueError("exclude() removed every column")
                for name in kept:
                    projection.append({"name": name, "expr": F.col(name)._expr})
                continue
            column = F.col(value) if isinstance(value, str) else value
            if not isinstance(column, F.Column):
                raise TypeError("select expects column names or Column expressions")
            projection.append({"name": column._name, "expr": column._expr})
        return self._transform("project", columns=projection)

    def select_expr(self, *exprs: str | Sequence[str]) -> DataFrame:
        """Project SQL expressions evaluated over this DataFrame in C#."""
        items: Sequence[str] = _arguments(exprs)
        if not items or not all(isinstance(item, str) and item.strip() for item in items):
            raise ValueError("select_expr expects one or more nonempty SQL expressions")
        plan: dict[str, Any] = {
            "op": "sql",
            "text": f"SELECT {', '.join(items)} FROM input",
            "views": {"input": self._plan},
        }
        return DataFrame(self._session, plan)

    selectExpr = select_expr

    def withColumn(self, name: str, expression: F.Column) -> DataFrame:
        if not isinstance(expression, F.Column):
            raise TypeError("withColumn expects a Column expression")
        return self._transform("withColumn", name=F._name(name), expr=expression._expr)

    def with_columns(self, *expressions: F.Column, **named: F.Column) -> DataFrame:
        """Polars-style multi-column projection preserving existing columns."""
        items: list[tuple[str, F.Column]] = []
        for expr in expressions:
            if not isinstance(expr, F.Column):
                raise TypeError("with_columns expects Column expressions")
            items.append((F._name(expr._name), expr))
        for name, expr in named.items():
            if not isinstance(expr, F.Column):
                raise TypeError("with_columns expects Column expressions")
            items.append((F._name(name), expr))
        if not items:
            return self
        if len(items) == 1:
            return self.withColumn(items[0][0], items[0][1])

        # Fuse into one project node unless any expression contains a generator,
        # overwrites an earlier target in the same call, or references a column
        # introduced or overwritten earlier in the same call.
        introduced: set[str] = set()
        can_fuse = True
        for name, expr in items:
            if (
                name in introduced
                or _expr_has_generator(expr._expr)
                or (introduced and _expr_column_refs(expr._expr) & introduced)
            ):
                can_fuse = False
                break
            introduced.add(name)

        if can_fuse:
            current = self.columns
            by_name: dict[str, F.Column] = {}
            new_order: list[str] = []
            current_set = set(current)
            for name, expr in items:
                if name not in current_set and name not in by_name:
                    new_order.append(name)
                by_name[name] = expr
            projected = [by_name[c].alias(c) if c in by_name else F.col(c) for c in current]
            projected.extend(by_name[c].alias(c) for c in new_order)
            return self.select(*projected)

        frame = self
        for name, expr in items:
            frame = frame.withColumn(name, expr)
        return frame

    def rename(self, mapping: Mapping[str, str]) -> DataFrame:
        """Rename columns via a lazy C# projection plan."""
        if not isinstance(mapping, Mapping):
            raise TypeError("rename expects a mapping of {old_name: new_name}")
        existing = self.columns
        unknown = set(mapping) - set(existing)
        if unknown:
            raise ValueError(f"Unknown column(s) in rename: {sorted(unknown)}")
        projected = [F.col(c).alias(mapping[c]) if c in mapping else F.col(c) for c in existing]
        return self.select(*projected)

    def drop_nulls(self, subset: str | Sequence[str] | None = None) -> DataFrame:
        """Filter out rows containing nulls in all or selected columns."""
        existing = self.columns
        if subset is None:
            targets = existing
        else:
            raw = [subset] if isinstance(subset, str) else list(subset)
            existing_set = set(existing)
            targets = []
            for col_name in raw:
                name = F._name(col_name)
                if name not in existing_set:
                    raise ValueError(f"Unknown column {name!r}")
                targets.append(name)
        if not targets:
            return self
        return self.filter(_balanced_and([F.col(col_name).isNotNull() for col_name in targets]))

    def fill_null(self, value: object, subset: str | Sequence[str] | None = None) -> DataFrame:
        """Replace nulls in selected columns with a scalar expression in C#."""
        schema = self.schema
        fields = {field.name: field.type for field in schema}
        if subset is None:
            target_set = set(fields)
        else:
            raw = [subset] if isinstance(subset, str) else list(subset)
            target_set = set()
            for col_name in raw:
                name = F._name(col_name)
                if name not in fields:
                    raise ValueError(f"Unknown column {name!r}")
                target_set.add(name)
        if not target_set:
            return self
        replacement = F.lit(value)
        projected = [
            F.when(
                F.col(field.name).isNull(),
                replacement.cast("float") if pa.types.is_float32(field.type) else replacement,
            )
            .otherwise(F.col(field.name))
            .alias(field.name)
            if field.name in target_set
            else F.col(field.name)
            for field in schema
        ]
        return self.select(*projected)

    def drop_nans(self, subset: str | Sequence[str] | None = None) -> DataFrame:
        """Filter out rows where selected (or all floating) columns are NaN while keeping NULLs."""
        fields = {field.name: field.type for field in self.schema}
        if subset is None:
            candidate_names = list(fields)
        else:
            raw = [subset] if isinstance(subset, str) else list(subset)
            candidate_names = []
            for col_name in raw:
                name = F._name(col_name)
                if name not in fields:
                    raise ValueError(f"Unknown column {name!r}")
                candidate_names.append(name)
        targets: list[str] = []
        for name in candidate_names:
            dtype = fields[name]
            if pa.types.is_float16(dtype):
                raise NotImplementedError(f"drop_nans does not support {dtype} column {name!r}; cast to float64 first")
            if pa.types.is_float32(dtype) or pa.types.is_float64(dtype):
                targets.append(name)
        if not targets:
            return self
        return self.filter(_balanced_and([~F.isnan(col_name) for col_name in targets]))

    def fill_nan(self, value: object, subset: str | Sequence[str] | None = None) -> DataFrame:
        """Replace NaN values in selected (or all floating) columns with a scalar expression while preserving NULLs."""
        schema = self.schema
        fields = {field.name: field.type for field in schema}
        if subset is None:
            candidate_names = list(fields)
        else:
            raw = [subset] if isinstance(subset, str) else list(subset)
            candidate_names = []
            for col_name in raw:
                name = F._name(col_name)
                if name not in fields:
                    raise ValueError(f"Unknown column {name!r}")
                candidate_names.append(name)
        target_set: set[str] = set()
        for name in candidate_names:
            dtype = fields[name]
            if pa.types.is_float16(dtype):
                raise NotImplementedError(f"fill_nan does not support {dtype} column {name!r}; cast to float64 first")
            if pa.types.is_float32(dtype) or pa.types.is_float64(dtype):
                target_set.add(name)
        if not target_set:
            return self
        replacement = F.lit(value)
        projected = [
            F.when(
                F.isnan(F.col(field.name)),
                replacement.cast("float") if pa.types.is_float32(field.type) else replacement,
            )
            .otherwise(F.col(field.name))
            .alias(field.name)
            if field.name in target_set
            else F.col(field.name)
            for field in schema
        ]
        return self.select(*projected)

    def unnest(self, *columns: _Argument[str]) -> DataFrame:
        """Expand one or more struct columns in place into their child fields lazily in C#."""
        raw_cols: Sequence[str] = _arguments(columns)
        targets = [F._name(c) for c in raw_cols]
        if not targets:
            raise ValueError("unnest expects at least one struct column name")
        schema = self.schema
        fields = {field.name: field.type for field in schema}
        target_set = set(targets)
        for name in targets:
            if name not in fields:
                raise ValueError(f"Unknown column {name!r}")
            if not pa.types.is_struct(fields[name]):
                raise TypeError(f"Column {name!r} is not a struct (got {fields[name]})")
        projected: list[F.Column] = []
        seen: set[str] = set()
        for field in schema:
            if field.name in target_set:
                struct_type = cast(pa.StructType, field.type)
                for idx in range(struct_type.num_fields):
                    child_name = struct_type.field(idx).name
                    if child_name in seen:
                        raise ValueError(f"unnest produced duplicate column name {child_name!r}")
                    seen.add(child_name)
                    projected.append(F.col(field.name).getField(child_name).alias(child_name))
            else:
                if field.name in seen:
                    raise ValueError(f"unnest produced duplicate column name {field.name!r}")
                seen.add(field.name)
                projected.append(F.col(field.name))
        return self.select(*projected)

    def with_row_index(self, name: str = "index", offset: int = 0) -> DataFrame:
        """Prepend a sequential int64 row index column starting at offset lazily in C#."""
        col_name = F._name(name)
        if type(offset) is not int:
            raise TypeError("offset must be an integer")
        if not _INT64_MIN <= offset <= _INT64_MAX:
            raise ValueError("offset must be a signed 64-bit integer")
        if col_name in self.columns:
            raise ValueError(f"Column {col_name!r} already exists")
        return self._transform("withRowIndex", name=col_name, offset=offset)

    def is_empty(self) -> bool:
        """Return True if this DataFrame contains zero rows (stops after 1 row in C#)."""
        return self.limit(1).toArrow().num_rows == 0

    def item(self, row: int | None = None, column: int | str | None = None) -> object:
        """Return a single scalar value from a 1x1 DataFrame or at the given (row, column)."""
        if row is None and column is None:
            names = self.columns
            if len(names) != 1:
                raise ValueError(f"item() without indices requires a 1-column DataFrame (got {len(names)} columns)")
            table = self.limit(2).toArrow()
            if table.num_rows != 1:
                detail = "0 rows" if table.num_rows == 0 else "more than 1 row"
                raise ValueError(f"item() without indices requires a 1-row DataFrame (got {detail})")
            return table.column(0)[0].as_py()
        if row is None or column is None:
            raise ValueError("Specify both row and column, or neither for a 1x1 DataFrame")
        if type(row) is not int or row < 0:
            raise ValueError("row must be a nonnegative integer")
        names = self.columns
        if type(column) is int:
            if column < -len(names) or column >= len(names):
                raise IndexError(f"column index {column} out of range for {len(names)} columns")
            col_name = names[column]
        elif isinstance(column, str):
            col_name = F._name(column)
            if col_name not in names:
                raise ValueError(f"Unknown column {col_name!r}")
        else:
            raise TypeError("column must be an int index or str column name")
        table = self.select(col_name).slice(row, 1).toArrow()
        if table.num_rows == 0:
            raise IndexError(f"row index {row} out of range")
        return table.column(0)[0].as_py()

    def cast(self, dtypes: Mapping[str, str]) -> DataFrame:
        """Cast selected columns via C# expressions."""
        frame = self
        for col_name, dtype in dtypes.items():
            frame = frame.withColumn(col_name, F.col(col_name).cast(dtype))
        return frame

    def head(self, n: int = 5) -> DataFrame:
        return self.limit(n)

    def drop(self, *names: _Argument[str]) -> DataFrame:
        arguments: Sequence[str] = _arguments(names)
        columns = [F._name(name) for name in arguments]
        return self._transform("drop", columns=columns) if columns else self

    def with_column_renamed(self, existing: str, new: str) -> DataFrame:
        return self.rename({existing: new})

    withColumnRenamed = with_column_renamed

    def to_df(self, *names: str) -> DataFrame:
        existing = self.columns
        if len(names) != len(existing):
            raise ValueError("Provide one name per DataFrame column")
        return self.select(*[F.col(old).alias(new) for old, new in zip(existing, names)])

    toDF = to_df

    def explode(self, *columns: str | Sequence[str]) -> DataFrame:
        """Explode one list/map column in place while preserving other columns."""
        targets: Sequence[str] = _arguments(columns)
        if len(targets) != 1 or not isinstance(targets[0], str):
            raise ValueError("explode expects a single column name")
        target = F._name(targets[0])
        existing = self.columns
        if target not in existing:
            raise ValueError(f"Unknown column {target!r}")
        projected = [F.explode(name).alias(name) if name == target else F.col(name) for name in existing]
        return self.select(*projected)

    def drop_duplicates(self, subset: Sequence[str] | str | None = None) -> DataFrame:
        """Remove duplicate rows globally or by a subset of key columns in C#."""
        if self.is_streaming:
            if subset is None:
                return self._transform("streamingDeduplicate", keys=[], withinWatermark=False)
            keys = [F._name(subset)] if isinstance(subset, str) else list(dict.fromkeys(F._name(c) for c in subset))
            if not keys:
                return self._transform("streamingDeduplicate", keys=[], withinWatermark=False)
            columns = self.columns
            missing = [name for name in keys if name not in columns]
            if missing:
                raise ValueError(f"Unknown deduplication columns: {missing!r}")
            return self._transform("streamingDeduplicate", keys=keys, withinWatermark=False)
        if subset is None:
            return self.distinct()
        keys = [F._name(subset)] if isinstance(subset, str) else list(dict.fromkeys(F._name(c) for c in subset))
        if not keys:
            return self.limit(1)
        columns = self.columns
        missing = [name for name in keys if name not in columns]
        if missing:
            raise ValueError(f"Unknown deduplication columns: {missing!r}")
        if len(keys) == len(columns):
            return self.distinct()
        from .window import Window

        rank_name = "__repark_dedup_rank"
        while rank_name in columns:
            rank_name += "_"
        window = Window.partitionBy(*keys).orderBy(keys[0])
        return self.withColumn(rank_name, F.row_number().over(window)).filter(F.col(rank_name) == 1).drop(rank_name)

    dropDuplicates = drop_duplicates

    def dropDuplicatesWithinWatermark(self, subset: Sequence[str] | str | None = None) -> DataFrame:
        """Deduplicate streaming rows within the configured event-time watermark delay."""
        if not self.is_streaming:
            raise ValueError("dropDuplicatesWithinWatermark is only supported on streaming DataFrames")
        if subset is None:
            keys: list[str] = []
        else:
            keys = [F._name(subset)] if isinstance(subset, str) else list(dict.fromkeys(F._name(c) for c in subset))
            columns = self.columns
            missing = [name for name in keys if name not in columns]
            if missing:
                raise ValueError(f"Unknown deduplication columns: {missing!r}")
        return self._transform("streamingDeduplicate", keys=keys, withinWatermark=True)

    drop_duplicates_within_watermark = dropDuplicatesWithinWatermark

    def distinct(self) -> DataFrame:
        if self.is_streaming:
            return self._transform("streamingDeduplicate", keys=[], withinWatermark=False)
        return self._transform("distinct")

    unique = distinct

    def filter(self, condition: F.Column) -> DataFrame:
        if not isinstance(condition, F.Column):
            raise TypeError("filter expects a Column predicate")
        if self._hive is not None:
            from ._hive_parquet import build_hive_frame, prune_hive_dataset

            pruned = prune_hive_dataset(self._hive, condition._expr)
            filters = (*self._hive_filters, condition._expr)
            plan = build_hive_frame(self._session, pruned)._plan
            for pred in filters:
                plan = {"op": "filter", "input": plan, "predicate": pred}
            return DataFrame(self._session, plan, _hive=pruned, _hive_filters=filters)
        return self._transform("filter", predicate=condition._expr)

    where = filter

    def limit(self, count: int) -> DataFrame:
        if type(count) is not int or count < 0:
            raise ValueError("limit expects a nonnegative integer")
        return self._transform("limit", count=count)

    def groupBy(self, *columns: _Argument[str | F.Column]) -> GroupedData:
        arguments: Sequence[str | F.Column] = _arguments(columns)
        frame = self
        keys: list[str] = []
        for item in arguments:
            if isinstance(item, str):
                keys.append(F._name(item))
            elif isinstance(item, F.Column):
                if set(item._expr) == {"col"} and item._expr["col"] == item._name:
                    keys.append(item._name)
                else:
                    frame = frame.withColumn(item._name, item)
                    keys.append(item._name)
            else:
                raise TypeError("groupBy expects column names or Column expressions")
        return GroupedData(frame, tuple(keys))

    group_by = groupBy

    def withWatermark(self, eventTime: str, delayThreshold: str) -> DataFrame:
        """Define an event-time watermark for late-data dropping and stateful window eviction."""
        event_col = F._name(eventTime)
        delay_us = F._parse_duration_us(delayThreshold, allow_zero=True)
        return self._transform("withWatermark", eventTime=event_col, delayThresholdUs=delay_us)

    with_watermark = withWatermark

    def agg(self, *metrics: _Argument[F._Metric]) -> DataFrame:
        return self.groupBy().agg(*metrics)

    def orderBy(
        self,
        *columns: _Argument[_SortColumn],
        ascending: _Ascending = None,
    ) -> DataFrame:
        sort_columns: Sequence[_SortColumn] = _arguments(columns)
        if not sort_columns:
            raise ValueError("orderBy expects at least one column")
        directions: Sequence[bool | None]
        if isinstance(ascending, (tuple, list)):
            directions = ascending
            if len(directions) != len(sort_columns):
                raise ValueError("Supply one ascending flag per sort column")
        else:
            directions = [ascending] * len(sort_columns)
        keys = []
        for value, direction in zip(sort_columns, directions):
            if direction is not None and type(direction) is not bool:
                raise ValueError("ascending must contain booleans")
            if isinstance(value, F._SortKey):
                if direction is not None:
                    raise ValueError("Specify sort direction only once per column")
                keys.append(value._wire())
            else:
                keys.append(F._SortKey(F._column_name(value), direction is False)._wire())
        return self._transform("sort", keys=keys)

    def sort(
        self,
        *by: _Argument[_SortColumn],
        ascending: _Ascending = None,
        descending: bool | Sequence[bool] | None = None,
        nulls_last: bool | Sequence[bool] | None = None,
    ) -> DataFrame:
        """Sort rows lazily in C#, accepting either PySpark ascending= or Polars descending=/nulls_last=."""
        if ascending is not None and descending is not None:
            raise ValueError("Specify either ascending or descending, not both")
        if descending is None and nulls_last is None:
            return self.orderBy(*by, ascending=ascending)
        sort_columns: Sequence[_SortColumn] = _arguments(by)
        if not sort_columns:
            raise ValueError("sort expects at least one column")
        n = len(sort_columns)
        if descending is None:
            if isinstance(ascending, (tuple, list)):
                if len(ascending) != n:
                    raise ValueError("Supply one ascending flag per sort column")
                desc_flags: Sequence[bool | None] = []
                parsed_asc: list[bool | None] = []
                for flag in ascending:
                    if flag is not None and type(flag) is not bool:
                        raise ValueError("ascending must contain booleans")
                    parsed_asc.append(None if flag is None else not flag)
                desc_flags = parsed_asc
            else:
                if ascending is not None and type(ascending) is not bool:
                    raise ValueError("ascending must contain booleans")
                desc_flags = [None if ascending is None else not ascending] * n
        elif type(descending) is bool:
            desc_flags = [descending] * n
        elif isinstance(descending, (tuple, list)):
            desc_list = list(descending)
            if len(desc_list) != n:
                raise ValueError("Supply one descending flag per sort column")
            desc_flags = desc_list
        else:
            raise ValueError("descending must be a boolean or sequence of booleans")
        if nulls_last is None:
            nulls_last_flags: Sequence[bool | None] = [None] * n
        elif type(nulls_last) is bool:
            nulls_last_flags = [nulls_last] * n
        elif isinstance(nulls_last, (tuple, list)):
            nl_list = list(nulls_last)
            if len(nl_list) != n:
                raise ValueError("Supply one nulls_last flag per sort column")
            nulls_last_flags = nl_list
        else:
            raise ValueError("nulls_last must be a boolean or sequence of booleans")
        keys = []
        for value, desc, nl in zip(sort_columns, desc_flags, nulls_last_flags):
            if desc is not None and type(desc) is not bool:
                raise ValueError("descending must contain booleans")
            if nl is not None and type(nl) is not bool:
                raise ValueError("nulls_last must contain booleans")
            if isinstance(value, F._SortKey):
                if desc is not None:
                    raise ValueError("Specify sort direction only once per column")
                nf = value.nulls_first if nl is None else (not nl)
                keys.append(F._SortKey(value.column, value.descending, nf)._wire())
            else:
                nf = None if nl is None else (not nl)
                keys.append(F._SortKey(F._column_name(value), desc is True, nf)._wire())
        return self._transform("sort", keys=keys)

    def top_k(
        self,
        k: int,
        by: _Argument[_SortColumn],
        *,
        descending: bool | Sequence[bool] | _UnsetType = _UNSET,
        reverse: bool | Sequence[bool] | None = None,
    ) -> DataFrame:
        """Return the top k rows ordered by the given columns using C# Top-K."""
        if type(k) is not int or k < 0:
            raise ValueError("top_k expects a nonnegative integer k")
        cols: Sequence[_SortColumn] = _arguments((by,))
        if not cols:
            raise ValueError("top_k expects at least one sort column")
        if reverse is not None and not isinstance(descending, _UnsetType):
            raise ValueError("Specify either descending or reverse, not both")
        desc: bool | Sequence[bool] | None
        if reverse is not None:
            if type(reverse) is bool:
                desc = not reverse
            elif isinstance(reverse, (tuple, list)):
                if any(type(flag) is not bool for flag in reverse):
                    raise ValueError("reverse must contain booleans")
                desc = [not flag for flag in reverse]
            else:
                raise ValueError("reverse must be a boolean or sequence of booleans")
        elif isinstance(descending, _UnsetType):
            if any(isinstance(c, F._SortKey) for c in cols):
                if not all(isinstance(c, F._SortKey) for c in cols):
                    cols = [
                        c if isinstance(c, F._SortKey) else F._SortKey(F._column_name(c), True, False) for c in cols
                    ]
                desc = None
            else:
                desc = True
        else:
            desc = descending
        return self.sort(*cols, descending=desc, nulls_last=True).limit(k)

    def bottom_k(
        self,
        k: int,
        by: _Argument[_SortColumn],
        *,
        descending: bool | Sequence[bool] | _UnsetType = _UNSET,
        reverse: bool | Sequence[bool] | None = None,
    ) -> DataFrame:
        """Return the bottom k rows ordered by the given columns using C# Top-K."""
        if type(k) is not int or k < 0:
            raise ValueError("bottom_k expects a nonnegative integer k")
        cols: Sequence[_SortColumn] = _arguments((by,))
        if not cols:
            raise ValueError("bottom_k expects at least one sort column")
        if reverse is not None and not isinstance(descending, _UnsetType):
            raise ValueError("Specify either descending or reverse, not both")
        desc: bool | Sequence[bool] | None
        if reverse is not None:
            if type(reverse) is bool:
                desc = reverse
            elif isinstance(reverse, (tuple, list)):
                if any(type(flag) is not bool for flag in reverse):
                    raise ValueError("reverse must contain booleans")
                desc = list(reverse)
            else:
                raise ValueError("reverse must be a boolean or sequence of booleans")
        elif isinstance(descending, _UnsetType):
            if any(isinstance(c, F._SortKey) for c in cols):
                if not all(isinstance(c, F._SortKey) for c in cols):
                    cols = [
                        c if isinstance(c, F._SortKey) else F._SortKey(F._column_name(c), False, False) for c in cols
                    ]
                desc = None
            else:
                desc = False
        else:
            desc = descending
        return self.sort(*cols, descending=desc, nulls_last=True).limit(k)

    def _combine(self, op: str, other: DataFrame, **fields: object) -> DataFrame:
        if not isinstance(other, DataFrame) or self._session is not other._session:
            raise ValueError("Both DataFrames must belong to the same session")
        return DataFrame(self._session, {"op": op, "left": self._plan, "right": other._plan, **fields})

    def join(
        self,
        other: DataFrame,
        on: _Argument[str | F.Column] | None = None,
        how: str = "inner",
        *,
        left_on: _Argument[str | F.Column] | None = None,
        right_on: _Argument[str | F.Column] | None = None,
        suffix: str = "_right",
    ) -> DataFrame:
        if not isinstance(how, str) or how.lower() not in _JOIN_KINDS:
            raise ValueError("join supports inner, left, right, full/outer, left_semi, left_anti, and cross joins")
        normalized_how = _JOIN_KINDS[how.lower()]
        if normalized_how == "cross":
            if on is not None or left_on is not None or right_on is not None:
                raise ValueError("cross join does not accept on, left_on, or right_on")
            return self._combine("join", other, keys=[], how="cross")
        if left_on is not None or right_on is not None:
            if on is not None or left_on is None or right_on is None:
                raise ValueError("Provide either on or both left_on and right_on")
            left_seq: Sequence[str | F.Column] = _arguments((left_on,))
            right_seq: Sequence[str | F.Column] = _arguments((right_on,))
            left_keys = [F._column_name(c) for c in left_seq]
            right_keys = [F._column_name(c) for c in right_seq]
            if not left_keys or len(left_keys) != len(right_keys):
                raise ValueError("left_on and right_on must have the same nonzero number of columns")
            if len(left_keys) != len(set(left_keys)) or len(right_keys) != len(set(right_keys)):
                raise ValueError("Join key columns must be distinct on each side")
            if not isinstance(other, DataFrame) or self._session is not other._session:
                raise ValueError("Both DataFrames must belong to the same session")
            left_cols = set(self.columns)
            right_cols = other.columns
            right_key_map = dict(zip(right_keys, left_keys))
            used = set(left_cols)
            projected_right: list[F.Column] = []
            for col_name in right_cols:
                if col_name in right_key_map:
                    projected_right.append(F.col(col_name).alias(right_key_map[col_name]))
                else:
                    target = col_name
                    while target in used:
                        target = f"{target}{suffix}"
                    used.add(target)
                    projected_right.append(F.col(col_name).alias(target) if target != col_name else F.col(col_name))
            return self._combine("join", other.select(*projected_right), keys=left_keys, how=normalized_how)
        if on is None:
            raise ValueError("join requires on or left_on/right_on unless how='cross'")
        arguments: Sequence[str | F.Column] = _arguments((on,))
        keys = [F._column_name(c) for c in arguments]
        if not keys or len(keys) != len(set(keys)):
            raise ValueError("join expects one or more distinct shared column names")
        return self._combine("join", other, keys=keys, how=normalized_how)

    def cross_join(self, other: DataFrame) -> DataFrame:
        return self.join(other, how="cross")

    crossJoin = cross_join

    def union_by_name(self, other: DataFrame, *, allow_missing_columns: bool = False) -> DataFrame:
        if not isinstance(other, DataFrame) or self._session is not other._session:
            raise ValueError("Both DataFrames must belong to the same session")
        if type(allow_missing_columns) is not bool:
            raise TypeError("allow_missing_columns must be a boolean")
        left_fields = {field.name: field.type for field in self.schema}
        right_fields = {field.name: field.type for field in other.schema}
        if not allow_missing_columns and left_fields.keys() != right_fields.keys():
            raise ValueError("union_by_name requires the same column names in both frames")
        all_names = list(dict.fromkeys([*left_fields, *right_fields]))

        target_casts: dict[str, str | None] = {}
        fill_casts: dict[str, str] = {}
        for name in all_names:
            types = [src[name] for src in (left_fields, right_fields) if name in src]
            non_null = [t for t in types if not pa.types.is_null(t)]
            distinct: list[pa.DataType] = []
            for t in non_null:
                if not any(t == prev for prev in distinct):
                    distinct.append(t)
            if len(distinct) > 1:
                cast_name = _common_arrow_cast(distinct)
                target_casts[name] = cast_name
                fill_casts[name] = cast_name or _arrow_cast_name(distinct[0])
            elif len(distinct) == 1:
                target_casts[name] = None
                fill_casts[name] = _arrow_cast_name(distinct[0])
            else:
                target_casts[name] = None
                fill_casts[name] = "string"

        def align(frame: DataFrame, existing: Mapping[str, pa.DataType]) -> DataFrame:
            cols: list[F.Column] = []
            for name in all_names:
                if name in existing:
                    cast_to = target_casts[name]
                    if cast_to is not None:
                        cols.append(F.col(name).cast(cast_to).alias(name))
                    elif pa.types.is_null(existing[name]) and fill_casts[name]:
                        cols.append(F.col(name).cast(fill_casts[name]).alias(name))
                    else:
                        cols.append(F.col(name))
                else:
                    cols.append(F.lit(None).cast(fill_casts[name]).alias(name))
            return frame.select(*cols)

        return align(self, left_fields).unionAll(align(other, right_fields))

    unionByName = union_by_name

    def unpivot(
        self,
        index: str | Sequence[str] | None = None,
        on: str | Sequence[str] | None = None,
        *,
        variable_name: str = "variable",
        value_name: str = "value",
    ) -> DataFrame:
        """Unpivot wide columns into (index..., variable, value) rows lazily in C#."""
        fields = {field.name: field.type for field in self.schema}
        id_cols = [] if index is None else [F._name(index)] if isinstance(index, str) else [F._name(c) for c in index]
        if on is None:
            val_cols = [name for name in fields if name not in id_cols]
        else:
            val_cols = [F._name(on)] if isinstance(on, str) else [F._name(c) for c in on]
        for col_name in (*id_cols, *val_cols):
            if col_name not in fields:
                raise ValueError(f"Unknown column {col_name!r}")
        if not val_cols:
            raise ValueError("unpivot requires at least one value column")
        target_cast = _common_arrow_cast([fields[name] for name in val_cols])
        branches: list[DataFrame] = []
        for col_name in val_cols:
            val_expr = F.col(col_name).cast(target_cast) if target_cast is not None else F.col(col_name)
            branches.append(
                self.select(
                    *[F.col(i) for i in id_cols],
                    F.lit(col_name).alias(variable_name),
                    val_expr.alias(value_name),
                )
            )
        return _balanced_union(branches)

    melt = unpivot

    def describe(self, *cols: str) -> DataFrame:
        """Compute summary statistics (count, mean, stddev, min, max) in C#."""
        fields = {field.name: field.type for field in self.schema}
        targets = list(fields) if not cols else [F._name(c) for c in cols]
        for name in targets:
            if name not in fields:
                raise ValueError(f"Unknown column {name!r}")
        numeric = {
            name
            for name in targets
            if pa.types.is_integer(fields[name])
            or pa.types.is_floating(fields[name])
            or pa.types.is_decimal(fields[name])
        }
        metrics: list[F._Metric] = []
        for name in targets:
            metrics.append(F.count(name).alias(f"__cnt_{name}"))
            metrics.append(F.min(name).alias(f"__min_{name}"))
            metrics.append(F.max(name).alias(f"__max_{name}"))
            if name in numeric:
                metrics.append(F.avg(name).alias(f"__mean_{name}"))
                metrics.append(F.stddev(name).alias(f"__std_{name}"))
        row = self.agg(*metrics).collect()[0] if metrics else {}
        stats: list[str | None] = ["count", "mean", "stddev", "min", "max"]
        data: dict[str, list[str | None]] = {"statistic": stats}
        for name in targets:
            mean_val = row.get(f"__mean_{name}") if name in numeric else None
            std_val = row.get(f"__std_{name}") if name in numeric else None
            min_val = row.get(f"__min_{name}")
            max_val = row.get(f"__max_{name}")
            data[name] = [
                str(row[f"__cnt_{name}"]),
                None if mean_val is None else str(mean_val),
                None if std_val is None else str(std_val),
                None if min_val is None else str(min_val),
                None if max_val is None else str(max_val),
            ]
        return self._session.createDataFrame(data)

    def null_count(self) -> DataFrame:
        """Return a one-row DataFrame containing the null count for each column."""
        names = self.columns
        metrics = [F.count().alias("__total"), *(F.count(name).alias(f"__present_{name}") for name in names)]
        row = self.agg(*metrics).collect()[0]
        total = int(row["__total"])
        return self._session.createDataFrame({name: [total - int(row[f"__present_{name}"])] for name in names})

    def tail(self, n: int = 5) -> DataFrame:
        """Return the last n rows as a DataFrame via streaming batches."""
        if type(n) is not int or n < 0:
            raise ValueError("tail expects a nonnegative integer")
        if n == 0:
            return self.limit(0)
        buf: deque[dict[str, Any]] = deque(maxlen=n)
        with self.iter_batches() as batches:
            schema = batches.schema
            for batch in batches:
                buf.extend(batch.to_pylist())
        return self._session.createDataFrame(pa.Table.from_pylist(list(buf), schema=schema))

    def slice(self, offset: int, length: int | None = None) -> DataFrame:
        """Slice rows starting at offset for up to length rows lazily in C#."""
        if type(offset) is not int or offset < 0 or offset > _INT64_MAX:
            raise ValueError("slice offset must be a nonnegative 64-bit integer")
        if length is not None and (type(length) is not int or length < 0 or length > _INT64_MAX):
            raise ValueError("slice length must be a nonnegative 64-bit integer or None")
        if offset == 0 and length is None:
            return self
        if offset == 0 and length is not None:
            return self.limit(length)
        if length == 0:
            return self.limit(0)
        return self._transform("slice", offset=offset, length=length)

    def iter_rows(self, *, named: bool = False) -> Iterator[Any]:
        """Stream rows as tuples (or dicts when named=True) without materializing the full table."""
        with self.iter_batches() as batches:
            for batch in batches:
                if named:
                    yield from batch.to_pylist()
                else:
                    cols = [col.to_pylist() for col in batch.columns]
                    yield from zip(*cols) if cols else (tuple() for _ in range(batch.num_rows))

    @property
    def width(self) -> int:
        return len(self.columns)

    @property
    def height(self) -> int:
        return self.count()

    @property
    def shape(self) -> tuple[int, int]:
        return (self.count(), len(self.columns))

    def unionAll(self, other: DataFrame) -> DataFrame:
        return self._combine("union", other)

    def sample(
        self,
        fraction: float | None = None,
        *,
        n: int | None = None,
        with_replacement: bool = False,
        seed: int | None = None,
    ) -> DataFrame:
        """Deterministically sample rows by fraction or exact count n."""
        from ._sampling_asof import sample_frame

        return sample_frame(self, fraction=fraction, n=n, with_replacement=with_replacement, seed=seed)

    def random_split(self, weights: Sequence[float], seed: int | None = None) -> list[DataFrame]:
        """Deterministically partition rows into disjoint DataFrames proportional to weights."""
        from ._sampling_asof import random_split_frame

        return random_split_frame(self, weights, seed=seed)

    randomSplit = random_split

    def join_asof(
        self,
        other: DataFrame,
        *,
        on: str | None = None,
        left_on: str | None = None,
        right_on: str | None = None,
        by: str | Sequence[str] | None = None,
        by_left: str | Sequence[str] | None = None,
        by_right: str | Sequence[str] | None = None,
        strategy: Literal["backward", "forward", "nearest"] = "backward",
        suffix: str = "_right",
        tolerance: int | float | timedelta | None = None,
        allow_exact_matches: bool = True,
    ) -> DataFrame:
        """Polars-style as-of join aligning ordered keys with optional exact by-groups and tolerance."""
        from ._sampling_asof import join_asof_frames

        return join_asof_frames(
            self,
            other,
            on=on,
            left_on=left_on,
            right_on=right_on,
            by=by,
            by_left=by_left,
            by_right=by_right,
            strategy=strategy,
            suffix=suffix,
            tolerance=tolerance,
            allow_exact_matches=allow_exact_matches,
        )

    union = unionAll

    def intersect(self, other: DataFrame) -> DataFrame:
        return self._combine("intersect", other, all=False)

    def intersectAll(self, other: DataFrame) -> DataFrame:
        return self._combine("intersect", other, all=True)

    def subtract(self, other: DataFrame) -> DataFrame:
        return self._combine("except", other, all=False)

    def exceptAll(self, other: DataFrame) -> DataFrame:
        return self._combine("except", other, all=True)

    def createOrReplaceTempView(self, name: str) -> None:
        self._session._register_view(name, self)

    create_or_replace_temp_view = createOrReplaceTempView

    @property
    def is_streaming(self) -> bool:
        if not getattr(self._session, "_had_stream_sources", False):
            return False
        from .streaming import has_stream_source

        return has_stream_source(self._plan)

    def _require_batch(self) -> None:
        if self.is_streaming:
            raise ValueError("Queries with streaming sources must be executed with write_stream.start()")

    def iter_batches(self) -> BatchStream:
        """Start the host. Use a with block when stopping iteration early."""
        self._require_batch()
        return self._session._execute(self._plan)

    @property
    def schema(self) -> pa.Schema:
        return self._session._analyze(self._plan)

    @property
    def columns(self) -> list[str]:
        return list(self.schema.names)

    @property
    def dtypes(self) -> list[tuple[str, str]]:
        return [(field.name, str(field.type)) for field in self.schema]

    def pipe(self, function: Callable[Concatenate[DataFrame, _P], _T], *args: _P.args, **kwargs: _P.kwargs) -> _T:
        """Apply a callable to this DataFrame and return its result."""
        return function(self, *args, **kwargs)

    def toArrow(self) -> pa.Table:
        with self.iter_batches() as batches:
            return pa.Table.from_batches(batches, schema=batches.schema)

    to_arrow = toArrow

    def collect(self) -> list[dict[str, Any]]:
        return self.toArrow().to_pylist()

    to_dicts = collect

    def to_polars(self) -> object:
        """Zero-copy conversion to a Polars DataFrame via Arrow."""
        import polars as pl

        return pl.from_arrow(self.toArrow(), rechunk=False)

    def to_pandas(self) -> object:
        """Convert the Arrow result table to a pandas DataFrame."""
        return self.toArrow().to_pandas()

    def sink_parquet(self, path: str | PathLike[str], *, overwrite: bool = False) -> None:
        writer = self.write.mode("overwrite") if overwrite else self.write
        writer.parquet(path)

    write_parquet = sink_parquet

    def sink_csv(
        self, path: str | PathLike[str], *, overwrite: bool = False, header: bool = True, separator: str = ","
    ) -> None:
        writer = self.write.mode("overwrite") if overwrite else self.write
        writer.csv(path, header=header, separator=separator)

    write_csv = sink_csv

    def sink_ndjson(self, path: str | PathLike[str], *, overwrite: bool = False) -> None:
        writer = self.write.mode("overwrite") if overwrite else self.write
        writer.ndjson(path)

    write_ndjson = sink_ndjson
    write_json = sink_ndjson

    def write_iceberg(
        self,
        identifier: TableIdentifier,
        *,
        mode: str = "append",
        expected_snapshot_id: int | None = None,
        commit_id: str | UUID | None = None,
        expected_table_uuid: str | UUID | None = None,
        format_version: int = 2,
        branch: str | None = None,
        partition_by: Sequence[str] | str | None = None,
        table_properties: Mapping[str, str] | None = None,
    ) -> WriteReceipt:
        """Write this DataFrame to an Iceberg table (supports auto commit_id, remote CAS head lookup, and partitioning)."""
        from uuid import uuid4

        from .iceberg._catalog import resolve_catalog
        from .spark.sql._partition import _partition_fields

        initial_partition: tuple[dict[str, str], ...] | None = None
        if partition_by is not None:
            cols = (partition_by,) if isinstance(partition_by, str) else tuple(partition_by)
            if cols:
                initial_partition = _partition_fields(tuple((c, "identity") for c in cols))
        eff_commit_id = uuid4() if commit_id is None else commit_id
        eff_uuid = expected_table_uuid
        eff_snap = expected_snapshot_id
        require_snap = True
        if mode in ("append", "overwrite", "overwritePartitions") and eff_uuid is None and eff_snap is None:
            catalog, parts = resolve_catalog(self._session, identifier)
            head = catalog.inspect(parts)
            eff_uuid = head["uuid"]
            if branch is not None and branch != "main":
                ref_entry = head.get("refs", {}).get(branch)
                if ref_entry is not None:
                    if ref_entry.type != "branch":
                        from .iceberg._types import IcebergConflict

                        raise IcebergConflict(f"Iceberg reference {branch!r} is a tag, not a branch.")
                    eff_snap = ref_entry.snapshot_id
                else:
                    eff_snap = None
            else:
                eff_snap = head["snapshot_id"]
        elif mode == "create":
            require_snap = False
        return self.write.iceberg(
            identifier,
            mode=mode,
            expected_snapshot_id=eff_snap,
            commit_id=eff_commit_id,
            expected_table_uuid=eff_uuid,
            format_version=format_version,
            branch=branch,
            initial_partition=initial_partition,
            table_properties=table_properties,
            require_expected_snapshot=require_snap,
        )

    sink_iceberg = write_iceberg

    def count(self) -> int:
        return self.agg(F.count().alias("count")).collect()[0]["count"]

    def take(self, count: int) -> list[dict[str, Any]]:
        return self.limit(count).collect()

    def show(self, n: int = 20, truncate: bool | int = True, vertical: bool = False) -> None:
        if type(n) is not int or n < 0:
            raise ValueError("n must be a nonnegative integer")
        if type(truncate) not in (bool, int) or int(truncate) < 0:
            raise ValueError("truncate must be a boolean or a nonnegative integer")
        if type(vertical) is not bool:
            raise TypeError("vertical must be a boolean")
        width = 20 if truncate is True else int(truncate)
        table = self.limit(n + 1).toArrow()
        has_more = table.num_rows > n
        shown = table.slice(0, n)
        columns = list(shown.schema.names)
        rows = (
            list(zip(*(col.to_pylist() for col in shown.columns))) if columns else [() for _ in range(shown.num_rows)]
        )
        if vertical:
            print(_display.format_vertical_table(columns, rows, truncate=width, has_more=has_more, max_rows=n))
        else:
            print(_display.format_text_table(columns, rows, truncate=width, has_more=has_more, max_rows=n))

    def printSchema(self) -> None:
        print(_display.format_arrow_schema_tree(self.schema))

    print_schema = printSchema

    def __repr__(self) -> str:
        if self._session._closed:
            return "DataFrame[<closed session>]"
        try:
            prefix = "StreamingDataFrame" if self.is_streaming else "DataFrame"
            return (
                f"{prefix}[{', '.join(f'{name}: {dtype}' for name, dtype in self.dtypes)}]"
                if self.is_streaming
                else _display.format_repr_schema(self.dtypes)
            )
        except (QueryError, RuntimeError):
            return "DataFrame[<unresolved>]"

    def _repr_html_(self) -> str:
        if self._session._closed:
            return _display.format_html_notice("DataFrame[<closed session>]")
        if self.is_streaming:
            try:
                cols = ", ".join(f"{name}: {dtype}" for name, dtype in self.dtypes)
                return _display.format_html_notice(f"StreamingDataFrame[{cols}]")
            except (QueryError, RuntimeError):
                return _display.format_html_notice("StreamingDataFrame[<unresolved>]")
        max_rows = 20
        try:
            table = self.limit(max_rows + 1).toArrow()
        except (QueryError, RuntimeError) as error:
            return _display.format_html_notice(f"DataFrame[<error>: {error}]")
        has_more = table.num_rows > max_rows
        shown = table.slice(0, max_rows)
        columns = list(shown.schema.names)
        types = [str(field.type) for field in shown.schema]
        rows = (
            list(zip(*(col.to_pylist() for col in shown.columns))) if columns else [() for _ in range(shown.num_rows)]
        )
        return _display.format_html_table(columns, types, rows, has_more=has_more, max_rows=max_rows)

    def explain(self) -> str:
        return self._session._explain(self._plan)

    def profile(self) -> dict[str, Any]:
        """Execute and report resource counters and per-operator costs.

        Sort operators by selfMilliseconds for bottlenecks. Operator allocations
        cover the driving thread. workerGc measures the entire .NET process
        during enumeration, including parallel work and unrelated activity.
        """
        return self._session._profile(self._plan)

    @property
    def write(self) -> DataFrameWriter:
        from .storage import DataFrameWriter

        self._require_batch()
        return DataFrameWriter(self)

    @property
    def write_stream(self) -> DataStreamWriter:
        from .streaming import DataStreamWriter

        if not self.is_streaming:
            raise ValueError("write_stream can be called only on a streaming DataFrame")
        return DataStreamWriter(self)


@dataclass(frozen=True)
class GroupedData:
    _frame: DataFrame
    _keys: tuple[str, ...]

    def agg(self, *metrics: _Argument[F._Metric]) -> DataFrame:
        aggregates = _arguments(metrics)
        if not aggregates or not all(isinstance(metric, F._Metric) for metric in aggregates):
            raise TypeError("agg expects aggregate expressions, such as functions.sum('price')")
        return self._frame._transform("aggregate", keys=list(self._keys), metrics=[m._wire() for m in aggregates])

    def count(self) -> DataFrame:
        return self.agg(F.count().alias("count"))

    def _numeric_agg(self, fn: Callable[[str], F._Metric], columns: Sequence[str]) -> DataFrame:
        fields = {field.name: field.type for field in self._frame.schema}
        if columns:
            names = [F._name(c) for c in columns]
        else:
            names = [
                name
                for name, dtype in fields.items()
                if name not in self._keys
                and (pa.types.is_integer(dtype) or pa.types.is_floating(dtype) or pa.types.is_decimal(dtype))
            ]
        if not names:
            raise ValueError("No numeric columns available for aggregation")
        return self.agg(*(fn(name) for name in names))

    def sum(self, *columns: str) -> DataFrame:
        return self._numeric_agg(F.sum, columns)

    def mean(self, *columns: str) -> DataFrame:
        return self._numeric_agg(F.avg, columns)

    avg = mean

    def min(self, *columns: str) -> DataFrame:
        return self._numeric_agg(F.min, columns)

    def max(self, *columns: str) -> DataFrame:
        return self._numeric_agg(F.max, columns)

    def pivot(self, pivot_col: str, values: Sequence[F.Scalar] | None = None) -> PivotData:
        col_name = F._name(pivot_col)
        if col_name not in self._frame.columns:
            raise ValueError(f"Unknown pivot column {col_name!r}")
        if values is None:
            rows = (
                self._frame.select(col_name)
                .filter(F.col(col_name).isNotNull())
                .distinct()
                .orderBy(col_name)
                .limit(1001)
                .collect()
            )
            if len(rows) > 1000:
                raise ValueError("pivot exceeded 1000 distinct values; pass explicit values=")
            resolved: tuple[F.Scalar, ...] = tuple(row[col_name] for row in rows)
        else:
            resolved = tuple(dict.fromkeys(values))
        return PivotData(self._frame, self._keys, col_name, resolved)


@dataclass(frozen=True)
class PivotData:
    _frame: DataFrame
    _keys: tuple[str, ...]
    _pivot_col: str
    _values: tuple[F.Scalar, ...]

    def agg(self, *metrics: _Argument[F._Metric]) -> DataFrame:
        aggregates = _arguments(metrics)
        if not aggregates or not all(isinstance(metric, F._Metric) for metric in aggregates):
            raise TypeError("pivot.agg expects aggregate expressions")
        if not self._values:
            return self._frame.select(*self._keys).distinct() if self._keys else self._frame.limit(0)
        expanded: list[F._Metric] = []
        multi = len(aggregates) > 1
        for pivot_val in self._values:
            cond = F.col(self._pivot_col) == F.lit(pivot_val)
            label = "null" if pivot_val is None else str(pivot_val)
            for metric in aggregates:
                if metric.fn == "count_distinct":
                    raise NotImplementedError("pivot does not support count_distinct")
                if metric.fn == "count" and metric.column is None:
                    guarded = F.when(cond, F.lit(1))
                else:
                    assert metric.column is not None
                    src = F.col(metric.column) if isinstance(metric.column, str) else metric.column
                    guarded = F.when(cond, src)
                out_name = f"{label}_{metric.name}" if multi else label
                expanded.append(F._Metric(metric.fn, guarded, out_name, metric.order_by))
        return self._frame._transform("aggregate", keys=list(self._keys), metrics=[m._wire() for m in expanded])

    def count(self) -> DataFrame:
        return self.agg(F.count().alias("count"))

    def sum(self, *columns: str) -> DataFrame:
        return self.agg(*(F.sum(F._name(c)) for c in columns)) if columns else self._numeric(F.sum)

    def mean(self, *columns: str) -> DataFrame:
        return self.agg(*(F.avg(F._name(c)) for c in columns)) if columns else self._numeric(F.avg)

    avg = mean

    def min(self, *columns: str) -> DataFrame:
        return self.agg(*(F.min(F._name(c)) for c in columns)) if columns else self._numeric(F.min)

    def max(self, *columns: str) -> DataFrame:
        return self.agg(*(F.max(F._name(c)) for c in columns)) if columns else self._numeric(F.max)

    def _numeric(self, fn: Callable[[str], F._Metric]) -> DataFrame:
        fields = {field.name: field.type for field in self._frame.schema}
        names = [
            name
            for name, dtype in fields.items()
            if name not in self._keys
            and name != self._pivot_col
            and (pa.types.is_integer(dtype) or pa.types.is_floating(dtype) or pa.types.is_decimal(dtype))
        ]
        if not names:
            raise ValueError("No numeric columns available for pivot aggregation")
        return self.agg(*(fn(name) for name in names))


_GENERATOR_OPS = frozenset(
    {
        "explode",
        "explode_outer",
        "posexplode",
        "posexplode_outer",
        "inline",
        "inline_outer",
    }
)


def _expr_has_generator(node: object) -> bool:
    if isinstance(node, dict):
        if node.get("op") in _GENERATOR_OPS:
            return True
        return any(_expr_has_generator(v) for k, v in node.items() if k not in ("col", "lit"))
    if isinstance(node, (list, tuple)):
        return any(_expr_has_generator(item) for item in node)
    return False


def _expr_column_refs(node: object) -> set[str]:
    refs: set[str] = set()

    def walk(value: object) -> None:
        if isinstance(value, dict):
            col = value.get("col")
            if isinstance(col, str):
                refs.add(col)
            win = value.get("window")
            if isinstance(win, dict):
                wcol = win.get("column")
                if isinstance(wcol, str):
                    refs.add(wcol)
                wcols = win.get("columns")
                if isinstance(wcols, list):
                    for item in wcols:
                        if isinstance(item, str):
                            refs.add(item)
                for part in win.get("partition", ()):
                    if isinstance(part, str):
                        refs.add(part)
                for order in win.get("order", ()):
                    if isinstance(order, dict) and isinstance(order.get("column"), str):
                        refs.add(order["column"])
            for k, v in value.items():
                if k not in ("col", "lit", "window"):
                    walk(v)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    walk(node)
    return refs
