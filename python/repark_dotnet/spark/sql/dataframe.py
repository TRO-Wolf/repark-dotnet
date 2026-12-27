"""Lazy Spark-shaped DataFrames backed by native RePark plans."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from datetime import datetime, timezone
from functools import cached_property
from typing import TYPE_CHECKING, Any, Concatenate, ParamSpec, TypeVar, cast, overload

import pyarrow as pa

from ... import _display, _transport
from ... import functions as _core
from ...dataframe import _Argument, _arguments, _Ascending
from . import functions as F
from . import types as T
from .errors import AnalysisException, ParseException, translate_query_error
from .missing import DataFrameNaFunctions, _FillValue, _Subset
from .row import Row
from .types import _from_arrow
from .window import Window

if TYPE_CHECKING:
    import pandas
    import polars

    from ...dataframe import DataFrame as NativeDataFrame
    from ...dataframe import GroupedData as NativeGroupedData
    from ...dataframe import PivotData as NativePivotData
    from ._merge_into import MergeIntoWriter
    from .session import SparkSession
    from .storage import DataFrameWriter, DataFrameWriterV2
    from .streaming import DataStreamWriter


def _row_converter(dtype: pa.DataType) -> Callable[[object], object] | None:
    """Precompute conversions once per result schema, outside the row loop."""
    if pa.types.is_timestamp(dtype) and dtype.tz is not None:
        return lambda value: (
            None if value is None else cast(datetime, value).astimezone(timezone.utc).replace(tzinfo=None)
        )
    if pa.types.is_list(dtype):
        element = _row_converter(dtype.value_type)
        if element is None:
            return None

        def convert_list(value: object) -> list[object] | None:
            return None if value is None else [element(item) for item in cast(list[object], value)]

        return convert_list
    if pa.types.is_map(dtype):
        key_converter = _row_converter(dtype.key_type)
        value_converter = _row_converter(dtype.item_type)

        def convert_map(value: object) -> dict[object, object] | None:
            if value is None:
                return None
            result: dict[object, object] = {}
            for key, item in cast(list[tuple[object, object]], value):
                key = key if key_converter is None else key_converter(key)
                if key is None:
                    raise ValueError("Spark map conversion rejects null keys; use toArrow() to preserve entries")
                try:
                    duplicate = key in result
                except TypeError:
                    raise ValueError(
                        "Spark map conversion requires hashable keys; use toArrow() to preserve entries"
                    ) from None
                if duplicate:
                    raise ValueError("Spark map conversion rejects duplicate keys; use toArrow() to preserve entries")
                result[key] = item if value_converter is None else value_converter(item)
            return result

        return convert_map
    if not pa.types.is_struct(dtype):
        return None
    names = tuple(field.name for field in dtype)
    children = tuple(_row_converter(field.type) for field in dtype)

    def convert(value: object) -> Row | None:
        if value is None:
            return None
        fields = cast(dict[str, object], value)
        return Row._named(
            names,
            (fields[name] if child is None else child(fields[name]) for name, child in zip(names, children)),
        )

    return convert


_Selection = str | _core.Column
_SelectedColumn = TypeVar("_SelectedColumn", bound=_Selection)
_SortColumn = _Selection | _core._SortKey
_Metrics = _Argument[_core._Metric]
_P = ParamSpec("_P")
_JOIN_ALIASES = {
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
    "leftsemi": "left_semi",
    "left_semi": "left_semi",
    "semi": "left_semi",
    "leftanti": "left_anti",
    "left_anti": "left_anti",
    "anti": "left_anti",
    "cross": "cross",
}


def _expr_columns(node: Mapping[str, object]) -> set[str]:
    names: set[str] = set()
    stack: list[object] = [node]
    while stack:
        cur = stack.pop()
        if isinstance(cur, Mapping):
            col_name = cur.get("col")
            if isinstance(col_name, str):
                names.add(col_name)
            for key, val in cur.items():
                if key != "col" and isinstance(val, (Mapping, list, tuple)):
                    stack.append(val)
        elif isinstance(cur, (list, tuple)):
            stack.extend(cur)
    return names


def _extract_equi_pairs(expr: Mapping[str, object]) -> list[tuple[Mapping[str, object], Mapping[str, object]]]:
    op = expr.get("op")
    if op == "and":
        left = expr.get("left")
        right = expr.get("right")
        if isinstance(left, Mapping) and isinstance(right, Mapping):
            return [*_extract_equi_pairs(left), *_extract_equi_pairs(right)]
    if op == "eq":
        left = expr.get("left")
        right = expr.get("right")
        if isinstance(left, Mapping) and isinstance(right, Mapping):
            return [(left, right)]
    raise NotImplementedError("Expression join conditions currently support conjunctive equality predicates (a == b)")


def _union_type(left: T.DataType, right: T.DataType) -> T.DataType:
    if left == right:
        return left
    if isinstance(left, T._NUMERIC_TYPES) and isinstance(right, T._NUMERIC_TYPES):
        if isinstance(left, (T.FloatType, T.DoubleType)) or isinstance(right, (T.FloatType, T.DoubleType)):
            return T.DoubleType()
        if isinstance(left, T.DecimalType) or isinstance(right, T.DecimalType):
            left_decimal, right_decimal = [
                dtype
                if isinstance(dtype, T.DecimalType)
                else T.DecimalType(10 if isinstance(dtype, T.IntegerType) else 20, 0)
                for dtype in (left, right)
            ]
            integral = max(left_decimal.precision - left_decimal.scale, right_decimal.precision - right_decimal.scale)
            scale = min(max(left_decimal.scale, right_decimal.scale), 38 - integral)
            return T.DecimalType(integral + scale, scale)
        return T.LongType()
    raise TypeError(f"Unsupported union coercion from {left.simpleString()} and {right.simpleString()}")


class DataFrame:
    def __init__(self, session: SparkSession, frame: NativeDataFrame) -> None:
        self.sparkSession = session
        self._frame = frame

    def _wrap(self, frame: NativeDataFrame) -> DataFrame:
        return DataFrame(self.sparkSession, frame)

    def _other(self, frame: DataFrame) -> NativeDataFrame:
        if not isinstance(frame, DataFrame) or frame.sparkSession is not self.sparkSession:
            raise ValueError("Both DataFrames must belong to the same native SparkSession")
        return frame._frame

    @cached_property
    def _schema(self) -> pa.Schema:
        try:
            return self._frame._session._analyze(self._frame._plan)
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    @property
    def schema(self) -> T.StructType:
        return _from_arrow(self._schema, read_schema=True)

    @property
    def columns(self) -> list[str]:
        return self._schema.names

    @property
    def dtypes(self) -> list[tuple[str, str]]:
        return [(item.name, item.dataType.simpleString()) for item in self.schema]

    @property
    def isStreaming(self) -> bool:
        return bool(getattr(self._frame, "is_streaming", False))

    is_streaming = isStreaming

    def _require_batch(self) -> None:
        if self.isStreaming:
            raise AnalysisException(
                "invalid_query",
                "Queries with streaming sources must be executed with writeStream.start()",
            )

    @overload
    def __getitem__(self, item: str | int) -> F.Column: ...

    @overload
    def __getitem__(self, item: _core.Column | list[_SelectedColumn] | tuple[_Selection, ...]) -> DataFrame: ...

    def __getitem__(self, item: str | int | _core.Column | Sequence[_Selection]) -> DataFrame | F.Column:
        if isinstance(item, str):
            return F.col(item)
        if isinstance(item, _core.Column):
            return self.filter(item)
        if type(item) is int:
            return F._wrap(_core.col(self.columns[item]))
        if isinstance(item, (list, tuple)):
            return self.select(*item)
        raise TypeError("Index a DataFrame with a column name, index, projection, or predicate")

    def __getattr__(self, name: str) -> F.Column:
        if not name.startswith("_") and name in self.columns:
            return F._wrap(_core.col(name))
        raise AttributeError(name)

    def select(self, *columns: _Argument[_Selection]) -> DataFrame:
        selected: Sequence[_Selection] = _arguments(columns)
        values = [F.col(item) if isinstance(item, str) and item != "*" else item for item in selected]
        return self._wrap(self._frame.select(*values))

    def selectExpr(self, *exprs: str | Sequence[str]) -> DataFrame:
        return self._wrap(self._frame.select_expr(*exprs))

    select_expr = selectExpr

    def withColumn(self, name: str, col: _core.Column) -> DataFrame:
        return self._wrap(self._frame.withColumn(name, col))

    def withColumns(self, columns: Mapping[str, _core.Column]) -> DataFrame:
        if not isinstance(columns, Mapping) or any(not isinstance(value, _core.Column) for value in columns.values()):
            raise TypeError("withColumns expects a mapping from names to Column expressions")
        if not columns:
            return self
        current = self.columns
        values = [columns[name].alias(name) if name in columns else _core.col(name) for name in current]
        values.extend(value.alias(name) for name, value in columns.items() if name not in current)
        return self._wrap(self._frame.select(*values))

    def withColumnsRenamed(self, columns: Mapping[str, str]) -> DataFrame:
        if not isinstance(columns, Mapping):
            raise TypeError("withColumnsRenamed expects a mapping of column names")
        for old, new in columns.items():
            _core._name(old)
            _core._name(new)
        if not columns:
            return self
        return self._wrap(
            self._frame.select(*[_core.col(name).alias(columns.get(name, name)) for name in self.columns])
        )

    def withColumnRenamed(self, existing: str, new: str) -> DataFrame:
        return self.withColumnsRenamed({existing: new})

    def toDF(self, *names: str) -> DataFrame:
        if len(names) != len(self.columns):
            raise ValueError("Provide one name per DataFrame column")
        return self._wrap(self._frame.select(*[_core.col(old).alias(new) for old, new in zip(self.columns, names)]))

    def transform(
        self,
        func: Callable[Concatenate[DataFrame, _P], DataFrame],
        *args: _P.args,
        **kwargs: _P.kwargs,
    ) -> DataFrame:
        result = func(self, *args, **kwargs)
        self._other(result)
        return result

    def filter(self, condition: str | _core.Column) -> DataFrame:
        if isinstance(condition, str):
            if not condition.strip():
                raise ParseException("invalid_query", "Filter SQL must be nonempty")
            plan = {
                "op": "sql",
                "text": f"SELECT * FROM input WHERE ({condition})",
                "views": {"input": self._frame._plan},
            }
            return self._wrap(type(self._frame)(self._frame._session, plan))
        return self._wrap(self._frame.filter(condition))

    where = filter

    def drop(self, *columns: _Argument[str]) -> DataFrame:
        return self._wrap(self._frame.drop(*columns))

    def limit(self, count: int) -> DataFrame:
        return self._wrap(self._frame.limit(count))

    def offset(self, num: int) -> DataFrame:
        self._require_batch()
        if type(num) is not int or num < 0:
            raise ValueError("offset expects a nonnegative integer")
        try:
            return self._wrap(self._frame.slice(num, None))
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    def unnest(self, *columns: _Argument[str]) -> DataFrame:
        try:
            return self._wrap(self._frame.unnest(*columns))
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    def distinct(self) -> DataFrame:
        return self._wrap(self._frame.distinct())

    def dropDuplicates(self, subset: Iterable[str] | None = None) -> DataFrame:
        if self.isStreaming:
            if subset is None:
                return self._wrap(self._frame.drop_duplicates(None))
            if isinstance(subset, str):
                raise TypeError("dropDuplicates expects an iterable of column names")
            keys = list(dict.fromkeys(_core._name(name) for name in subset))
            return self._wrap(self._frame.drop_duplicates(keys))
        if subset is None:
            return self.distinct()
        if isinstance(subset, str):
            raise TypeError("dropDuplicates expects an iterable of column names")
        keys = list(dict.fromkeys(_core._name(name) for name in subset))
        if not keys:
            return self.limit(1)
        columns = self.columns
        missing = [name for name in keys if name not in columns]
        if missing:
            raise ValueError(f"Unknown deduplication columns: {missing!r}")
        if len(keys) == len(columns):
            return self.distinct()
        rank_name = "__repark_dedup_rank"
        while rank_name in columns:
            rank_name += "_"
        window = Window.partitionBy(*keys).orderBy(keys[0])
        ranked = self.withColumn(rank_name, F.row_number().over(window))
        return ranked.filter(_core.col(rank_name) == 1).drop(rank_name)

    def dropDuplicatesWithinWatermark(self, subset: Iterable[str] | None = None) -> DataFrame:
        if subset is None:
            return self._wrap(self._frame.dropDuplicatesWithinWatermark(None))
        if isinstance(subset, str):
            raise TypeError("dropDuplicatesWithinWatermark expects an iterable of column names")
        keys = list(dict.fromkeys(_core._name(name) for name in subset))
        return self._wrap(self._frame.dropDuplicatesWithinWatermark(keys))

    drop_duplicates_within_watermark = dropDuplicatesWithinWatermark

    def orderBy(
        self,
        *columns: _Argument[_SortColumn],
        ascending: _Ascending = None,
    ) -> DataFrame:
        selected: Sequence[_SortColumn] = _arguments(columns)
        values = [F.col(item) if isinstance(item, str) else item for item in selected]
        return self._wrap(self._frame.orderBy(*values, ascending=ascending))

    sort = orderBy

    def groupBy(self, *columns: _Argument[_Selection]) -> GroupedData:
        selected: Sequence[_Selection] = _arguments(columns)
        return GroupedData(self, self._frame.groupBy(*map(F._argument, selected)))

    groupby = groupBy

    def withWatermark(self, eventTime: str, delayThreshold: str) -> DataFrame:
        return self._wrap(self._frame.withWatermark(F._identifier(eventTime), delayThreshold))

    with_watermark = withWatermark

    def agg(self, *metrics: _Metrics | Mapping[str, str]) -> DataFrame:
        return self.groupBy().agg(*metrics)

    def join(
        self,
        other: DataFrame,
        on: _Argument[_Selection] | None = None,
        how: str | None = None,
    ) -> DataFrame:
        right_native = self._other(other)
        mode = "inner" if how is None else _JOIN_ALIASES.get(how.lower(), how) if isinstance(how, str) else how
        if mode == "cross":
            if on is not None:
                raise ValueError("cross join does not accept a join condition")
            return self._wrap(self._frame.cross_join(right_native))
        if on is None:
            return self._wrap(self._frame.cross_join(right_native))
        expr_on: _core.Column | None = None
        if isinstance(on, _core.Column) and "col" not in on._expr:
            expr_on = on
        elif (
            isinstance(on, (list, tuple))
            and on
            and any(isinstance(item, _core.Column) and "col" not in item._expr for item in on)
        ):
            if not all(isinstance(item, _core.Column) and "col" not in item._expr for item in on):
                raise ValueError("Cannot mix column names and join expression predicates in join(on=[...])")
            combined = cast(_core.Column, on[0])
            for item in on[1:]:
                combined = combined & cast(_core.Column, item)
            expr_on = combined
        if expr_on is not None:
            pairs = _extract_equi_pairs(expr_on._expr)
            left_cols = set(self.columns)
            right_cols = set(other.columns)
            left_frame = self._frame
            right_frame = right_native
            temp_keys: list[str] = []
            shared_names: list[str] = []
            for idx, (lhs, rhs) in enumerate(pairs):
                l_refs = _expr_columns(lhs)
                r_refs = _expr_columns(rhs)
                if l_refs <= left_cols and r_refs <= right_cols and not (l_refs <= right_cols and r_refs <= left_cols):
                    l_expr, r_expr = lhs, rhs
                elif (
                    r_refs <= left_cols and l_refs <= right_cols and not (l_refs <= left_cols and r_refs <= right_cols)
                ):
                    l_expr, r_expr = rhs, lhs
                elif l_refs <= left_cols and r_refs <= right_cols:
                    l_expr, r_expr = lhs, rhs
                else:
                    raise ValueError("Join expression columns must resolve unambiguously to left and right DataFrames")
                if l_expr.get("col") == r_expr.get("col") and isinstance(l_expr.get("col"), str):
                    shared_names.append(cast(str, l_expr["col"]))
                else:
                    key_name = f"__repark_jk_{idx}"
                    while key_name in left_cols or key_name in right_cols:
                        key_name += "_"
                    left_frame = left_frame.withColumn(key_name, _core.Column(dict(l_expr), key_name))
                    right_frame = right_frame.withColumn(key_name, _core.Column(dict(r_expr), key_name))
                    temp_keys.append(key_name)
            all_keys = [*shared_names, *temp_keys]
            joined = left_frame.join(right_frame, on=all_keys, how=mode)
            if temp_keys:
                joined = joined.drop(*temp_keys)
            return self._wrap(joined)
        return self._wrap(self._frame.join(right_native, on=on, how=mode))

    def crossJoin(self, other: DataFrame) -> DataFrame:
        return self._wrap(self._frame.cross_join(self._other(other)))

    cross_join = crossJoin

    def union(self, other: DataFrame) -> DataFrame:
        return self._wrap(self._frame.union(self._other(other)))

    unionAll = union

    def intersect(self, other: DataFrame) -> DataFrame:
        return self._wrap(self._frame.intersect(self._other(other)))

    def intersectAll(self, other: DataFrame) -> DataFrame:
        return self._wrap(self._frame.intersectAll(self._other(other)))

    def subtract(self, other: DataFrame) -> DataFrame:
        return self._wrap(self._frame.subtract(self._other(other)))

    def exceptAll(self, other: DataFrame) -> DataFrame:
        return self._wrap(self._frame.exceptAll(self._other(other)))

    def unionByName(self, other: DataFrame, allowMissingColumns: bool = False) -> DataFrame:
        right_frame = self._other(other)
        if type(allowMissingColumns) is not bool:
            raise TypeError("allowMissingColumns must be a boolean")
        left = {field.name: field.dataType for field in self.schema}
        right = {field.name: field.dataType for field in other.schema}
        if not allowMissingColumns and left.keys() != right.keys():
            raise ValueError("unionByName requires the same column names in both frames")
        targets = left | right
        for name in left:
            if name in right:
                targets[name] = _union_type(left[name], right[name])

        def align(frame: NativeDataFrame, source: Mapping[str, T.DataType]) -> NativeDataFrame:
            columns = []
            for name, target in targets.items():
                if name not in source:
                    column = F.lit(None).cast(target).alias(name)
                else:
                    column = F._wrap(_core.col(name))
                    if source[name] != target:
                        column = column.cast(target).alias(name)
                columns.append(column)
            return frame.select(*columns)

        return self._wrap(align(self._frame, left).union(align(right_frame, right)))

    @property
    def na(self) -> DataFrameNaFunctions:
        return DataFrameNaFunctions(self)

    def dropna(self, how: str | None = "any", thresh: int | None = None, subset: _Subset = None) -> DataFrame:
        return self.na.drop(how, thresh, subset)

    def fillna(self, value: _FillValue | Mapping[str, _FillValue], subset: _Subset = None) -> DataFrame:
        return self.na.fill(value, subset)

    def replace(
        self,
        to_replace: _FillValue | Sequence[_FillValue] | Mapping[_FillValue, _FillValue | None],
        value: _FillValue | Sequence[_FillValue | None] | None = None,
        subset: _Subset = None,
    ) -> DataFrame:
        return self.na.replace(to_replace, value=value, subset=subset)

    def unpivot(
        self,
        ids: str | Sequence[str] | None,
        values: str | Sequence[str] | None,
        variableColumnName: str,
        valueColumnName: str,
    ) -> DataFrame:
        return self._wrap(
            self._frame.unpivot(index=ids, on=values, variable_name=variableColumnName, value_name=valueColumnName)
        )

    melt = unpivot

    def describe(self, *cols: str) -> DataFrame:
        self._require_batch()
        summary_df = self._frame.describe(*cols).rename({"statistic": "summary"})
        return self._wrap(summary_df)

    def summary(self, *statistics: str) -> DataFrame:
        self._require_batch()
        requested = list(statistics) if statistics else ["count", "mean", "stddev", "min", "max"]
        supported = {"count", "mean", "stddev", "min", "max"}
        unknown = [s for s in requested if s not in supported]
        if unknown:
            raise NotImplementedError(f"Unsupported summary statistics {unknown!r}; supported: {sorted(supported)}")
        full = self.describe()
        if requested == ["count", "mean", "stddev", "min", "max"]:
            return full
        return full.filter(F.col("summary").isin(requested))

    def sample(
        self,
        withReplacement: bool | float | None = None,
        fraction: float | int | None = None,
        seed: int | None = None,
    ) -> DataFrame:
        self._require_batch()
        if isinstance(withReplacement, bool):
            with_rep = withReplacement
            frac = fraction
            actual_seed = seed
        elif withReplacement is not None and fraction is None:
            # PySpark shorthand: df.sample(0.5) or df.sample(0.5, seed=7)
            with_rep = False
            frac = withReplacement
            actual_seed = seed
        elif withReplacement is not None and isinstance(fraction, int) and seed is None:
            # PySpark shorthand: df.sample(0.5, 42)
            with_rep = False
            frac = withReplacement
            actual_seed = fraction
        else:
            with_rep = False if withReplacement is None else bool(withReplacement)
            frac = fraction
            actual_seed = seed
        if frac is None:
            raise ValueError("sample requires a fraction")
        return self._wrap(self._frame.sample(float(frac), with_replacement=with_rep, seed=actual_seed))

    def randomSplit(self, weights: Sequence[float], seed: int | None = None) -> list[DataFrame]:
        self._require_batch()
        return [self._wrap(part) for part in self._frame.random_split(weights, seed=seed)]

    def createOrReplaceTempView(self, name: str) -> None:
        self._frame.createOrReplaceTempView(name)

    def createTempView(self, name: str) -> None:
        owner = self._frame._session
        with owner._lock:
            if name in owner._views:
                raise ValueError(f"Temporary view {name!r} already exists")
            self.createOrReplaceTempView(name)

    def iter_batches(self) -> _transport.BatchStream:
        self._require_batch()
        try:
            return self._frame.iter_batches()
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    def toArrow(self) -> pa.Table:
        self._require_batch()
        try:
            return self._frame.toArrow()
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    def toPolars(self) -> polars.DataFrame:
        """Collect as a Polars DataFrame without first materializing Python rows."""
        import polars

        result = polars.from_arrow(self.toArrow(), rechunk=False)
        if not isinstance(result, polars.DataFrame):
            raise TypeError("Expected a Polars DataFrame from an Arrow table")
        return result

    def toPandas(self) -> pandas.DataFrame:
        return self.toArrow().to_pandas()

    def toLocalIterator(self, prefetchPartitions: bool = False) -> Generator[Row, None, None]:
        if prefetchPartitions:
            raise NotImplementedError("Prefetching partitions is unsupported")
        with self.iter_batches() as batches:
            names = tuple(batches.schema.names)
            converters = [_row_converter(dtype) for dtype in batches.schema.types]
            for batch in batches:
                columns = [column.to_pylist() for column in batch.columns]
                for index, convert in enumerate(converters):
                    if convert is not None:
                        columns[index] = [convert(value) for value in columns[index]]
                rows_iter = zip(*columns) if columns else (() for _ in range(batch.num_rows))
                for values in rows_iter:
                    yield Row._named(names, values)

    def collect(self) -> list[Row]:
        return list(self.toLocalIterator())

    def count(self) -> int:
        self._require_batch()
        try:
            return self._frame.count()
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    def isEmpty(self) -> bool:
        self._require_batch()
        try:
            return self._frame.is_empty()
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    def take(self, count: int) -> list[Row]:
        return self.limit(count).collect()

    def first(self) -> Row | None:
        rows = self.take(1)
        return rows[0] if rows else None

    @overload
    def head(self, n: None = None) -> Row | None: ...

    @overload
    def head(self, n: int) -> list[Row]: ...

    def head(self, n: int | None = None) -> Row | list[Row] | None:
        return self.first() if n is None else self.take(n)

    def tail(self, num: int) -> list[Row]:
        if type(num) is not int or num < 0:
            raise ValueError("tail expects a nonnegative integer")
        if num == 0:
            return []
        buf: deque[Row] = deque(maxlen=num)
        for row in self.toLocalIterator():
            buf.append(row)
        return list(buf)

    def _preview(self, max_rows: int) -> tuple[list[tuple[str, str]], list[Row], bool]:
        limited = self.limit(max_rows + 1)
        rows: list[Row] = []
        try:
            with limited.iter_batches() as batches:
                schema = batches.schema
                self.__dict__.setdefault("_schema", schema)
                fields = [
                    (field.name, field.dataType.simpleString()) for field in _from_arrow(schema, read_schema=True)
                ]
                names = tuple(schema.names)
                converters = [_row_converter(dtype) for dtype in schema.types]
                for batch in batches:
                    columns = [column.to_pylist() for column in batch.columns]
                    for index, convert in enumerate(converters):
                        if convert is not None:
                            columns[index] = [convert(value) for value in columns[index]]
                    rows_iter = zip(*columns) if columns else (() for _ in range(batch.num_rows))
                    for values in rows_iter:
                        rows.append(Row._named(names, values))
        except _transport.QueryError as error:
            raise translate_query_error(error) from error
        return fields, rows[:max_rows], len(rows) > max_rows

    def show(self, n: int = 20, truncate: bool | int = True, vertical: bool = False) -> None:
        self._require_batch()
        if type(n) is not int or n < 0:
            raise ValueError("n must be a nonnegative integer")
        if type(truncate) not in (bool, int) or int(truncate) < 0:
            raise ValueError("truncate must be a boolean or a nonnegative integer")
        if type(vertical) is not bool:
            raise TypeError("vertical must be a boolean")
        width = 20 if truncate is True else int(truncate)
        fields, shown, has_more = self._preview(n)
        columns = [name for name, _ in fields]
        if vertical:
            print(_display.format_vertical_table(columns, shown, truncate=width, has_more=has_more, max_rows=n))
        else:
            print(_display.format_text_table(columns, shown, truncate=width, has_more=has_more, max_rows=n))

    def printSchema(self) -> None:
        print(_display.format_spark_schema_tree(self.schema))

    def __repr__(self) -> str:
        if self.sparkSession._session._closed:
            return "DataFrame[<closed session>]"
        if self.isStreaming:
            try:
                return _display.format_repr_schema(self.dtypes)
            except (_transport.QueryError, RuntimeError):
                return "DataFrame[<streaming>]"
        mode = self.sparkSession.conf.get("spark.sql.repl.eagerEval.enabled", "auto")
        if mode == "true":
            max_rows = int(self.sparkSession.conf.get("spark.sql.repl.eagerEval.maxNumRows", "20"))
            truncate = int(self.sparkSession.conf.get("spark.sql.repl.eagerEval.truncate", "20"))
            try:
                fields, shown, has_more = self._preview(max_rows)
                return _display.format_text_table(
                    [name for name, _ in fields],
                    shown,
                    truncate=truncate,
                    has_more=has_more,
                    max_rows=max_rows,
                )
            except (_transport.QueryError, RuntimeError) as error:
                return f"DataFrame[<error>: {error}]"
        try:
            return _display.format_repr_schema(self.dtypes)
        except (_transport.QueryError, RuntimeError):
            return "DataFrame[<unresolved>]"

    def _repr_html_(self) -> str | None:
        if self.sparkSession._session._closed:
            return _display.format_html_notice("DataFrame[<closed session>]")
        if self.isStreaming:
            try:
                cols = ", ".join(f"{name}: {dtype}" for name, dtype in self.dtypes)
                return _display.format_html_notice(f"StreamingDataFrame[{cols}]")
            except (_transport.QueryError, RuntimeError):
                return _display.format_html_notice("StreamingDataFrame[<unresolved>]")
        mode = self.sparkSession.conf.get("spark.sql.repl.eagerEval.enabled", "auto")
        if mode == "false":
            return None
        max_rows = int(self.sparkSession.conf.get("spark.sql.repl.eagerEval.maxNumRows", "20"))
        truncate = int(self.sparkSession.conf.get("spark.sql.repl.eagerEval.truncate", "20"))
        try:
            fields, shown, has_more = self._preview(max_rows)
        except (_transport.QueryError, RuntimeError) as error:
            return _display.format_html_notice(f"DataFrame[<error>: {error}]")
        columns = [name for name, _ in fields]
        types = [dtype for _, dtype in fields]
        return _display.format_html_table(
            columns,
            types,
            shown,
            truncate=truncate,
            has_more=has_more,
            max_rows=max_rows,
        )

    def profile(self) -> dict[str, Any]:
        """Execute this plan once and return native execution and worker counters."""
        self._require_batch()
        try:
            return self._frame.profile()
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    def explain(self, extended: bool | None = None, mode: str | None = None) -> None:
        if extended not in (None, False) or mode not in (None, "simple"):
            raise NotImplementedError("The native façade supports simple explain output")
        try:
            print(self._frame.explain())
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    def writeTo(self, table: str) -> DataFrameWriterV2:
        from .storage import DataFrameWriterV2

        self._require_batch()
        return DataFrameWriterV2(self, table)

    def mergeInto(self, table: str, condition: F.Column | _core.Column | str) -> MergeIntoWriter:
        """Build a fluent Iceberg MERGE INTO operation targeting an Iceberg table."""
        from ._merge_into import MergeIntoWriter

        self._require_batch()
        return MergeIntoWriter(self, table, condition)

    def write_iceberg(
        self,
        identifier: str | Sequence[str],
        *,
        mode: str = "append",
        expected_snapshot_id: int | None = None,
        commit_id: object | None = None,
        expected_table_uuid: object | None = None,
        format_version: int = 2,
        branch: str | None = None,
        partition_by: Sequence[str] | str | None = None,
        table_properties: Mapping[str, str] | None = None,
    ) -> object:
        """Write this DataFrame to an Iceberg table using RePark's native C# writer."""
        self._require_batch()
        eff_branch = branch
        if eff_branch is None:
            wap = self.sparkSession.conf.get("spark.wap.branch", "").strip()
            eff_branch = wap or None
        try:
            return self._frame.write_iceberg(
                identifier if isinstance(identifier, str) else tuple(identifier),
                mode=mode,
                expected_snapshot_id=expected_snapshot_id,
                commit_id=cast("str | None", commit_id),
                expected_table_uuid=cast("str | None", expected_table_uuid),
                format_version=format_version,
                branch=eff_branch,
                partition_by=partition_by,
                table_properties=table_properties,
            )
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    sink_iceberg = write_iceberg

    @property
    def write(self) -> DataFrameWriter:
        from .storage import DataFrameWriter

        self._require_batch()
        return DataFrameWriter(self)

    @property
    def writeStream(self) -> DataStreamWriter:
        from .streaming import DataStreamWriter

        if not self.isStreaming:
            raise AnalysisException("invalid_query", "'writeStream' can be called only on streaming Dataset/DataFrame")
        return DataStreamWriter(self)

    write_stream = writeStream

    # Aliases use the same bound function and preserve its signature.
    create_or_replace_temp_view = createOrReplaceTempView
    create_temp_view = createTempView
    drop_duplicates = dropDuplicates
    group_by = groupBy
    is_empty = isEmpty
    merge_into = mergeInto
    order_by = orderBy
    print_schema = printSchema
    to_arrow = toArrow
    to_local_iterator = toLocalIterator
    to_pandas = toPandas
    to_polars = toPolars
    union_by_name = unionByName
    with_column = withColumn
    with_column_renamed = withColumnRenamed
    with_columns = withColumns
    with_columns_renamed = withColumnsRenamed


class GroupedData:
    def __init__(self, owner: DataFrame, grouped: NativeGroupedData) -> None:
        self._owner = owner
        self._grouped = grouped

    def agg(self, *metrics: _Metrics | Mapping[str, str]) -> DataFrame:
        if len(metrics) == 1 and isinstance(metrics[0], Mapping):
            values = [self._named_metric(column, function) for column, function in metrics[0].items()]
            return self._owner._wrap(self._grouped.agg(*values))
        return self._owner._wrap(self._grouped.agg(*cast(tuple[_Metrics, ...], metrics)))

    def count(self) -> DataFrame:
        return self._owner._wrap(self._grouped.count())

    @staticmethod
    def _named_metric(column: str, function: str) -> _core._Metric:
        if not isinstance(function, str):
            raise TypeError("Aggregate names must be strings")
        aggregate = {"count": F.count, "sum": F.sum, "min": F.min, "max": F.max, "avg": F.avg, "mean": F.avg}.get(
            function.lower()
        )
        if aggregate is None:
            raise NotImplementedError(f"Unsupported aggregate {function!r}")
        return aggregate(column)

    def _numeric(self, aggregate: Callable[[_core.Column], _core._Metric], columns: Sequence[str]) -> DataFrame:
        fields = {field.name: field.dataType for field in self._owner.schema}
        if columns:
            names = [F._identifier(name) for name in columns]
            for name in names:
                if name not in fields:
                    raise ValueError(f"Unknown aggregate column {name!r}")
                if not isinstance(fields[name], T._NUMERIC_TYPES):
                    raise TypeError(f"{aggregate.__name__} requires numeric columns, got {name!r}")
        else:
            names = [name for name, dtype in fields.items() if isinstance(dtype, T._NUMERIC_TYPES)]
        if not names:
            if self._grouped._keys:
                return self._owner._wrap(self._owner._frame.select(*map(_core.col, self._grouped._keys)).distinct())
            raise NotImplementedError("A global aggregate needs at least one output column")
        return self.agg(*(aggregate(_core.col(name)) for name in names))

    def avg(self, *columns: str) -> DataFrame:
        return self._numeric(F.avg, columns)

    mean = avg

    def min(self, *columns: str) -> DataFrame:
        return self._numeric(F.min, columns)

    def max(self, *columns: str) -> DataFrame:
        return self._numeric(F.max, columns)

    def sum(self, *columns: str) -> DataFrame:
        return self._numeric(F.sum, columns)

    def pivot(self, pivot_col: str, values: Sequence[_core.Scalar] | None = None) -> PivotGroupedData:
        if values is None:
            self._owner._require_batch()
        return PivotGroupedData(self._owner, self._grouped.pivot(pivot_col, values=values))


class PivotGroupedData:
    def __init__(self, owner: DataFrame, pivot_data: NativePivotData) -> None:
        self._owner = owner
        self._pivot = pivot_data

    def agg(self, *metrics: _Metrics | Mapping[str, str]) -> DataFrame:
        if len(metrics) == 1 and isinstance(metrics[0], Mapping):
            values = [GroupedData._named_metric(col, fn) for col, fn in metrics[0].items()]
            return self._owner._wrap(self._pivot.agg(*values))
        return self._owner._wrap(self._pivot.agg(*cast(tuple[_Metrics, ...], metrics)))

    def count(self) -> DataFrame:
        return self._owner._wrap(self._pivot.count())

    def sum(self, *columns: str) -> DataFrame:
        return self._owner._wrap(self._pivot.sum(*columns))

    def avg(self, *columns: str) -> DataFrame:
        return self._owner._wrap(self._pivot.avg(*columns))

    mean = avg

    def min(self, *columns: str) -> DataFrame:
        return self._owner._wrap(self._pivot.min(*columns))

    def max(self, *columns: str) -> DataFrame:
        return self._owner._wrap(self._pivot.max(*columns))
