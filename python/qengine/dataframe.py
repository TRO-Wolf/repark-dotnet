"""Lazy DataFrame transformations and actions."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from os import PathLike
from typing import TYPE_CHECKING, Any, Concatenate, ParamSpec, TypeAlias, TypeVar, cast
from uuid import UUID

import pyarrow as pa

from . import _display
from . import functions as F
from ._transport import BatchStream, QueryError

if TYPE_CHECKING:
    from .iceberg._types import TableIdentifier, WriteReceipt
    from .session import Session
    from .storage import DataFrameWriter


_T = TypeVar("_T")
_P = ParamSpec("_P")
_Ascending: TypeAlias = bool | list[bool] | list[None] | list[bool | None] | tuple[bool | None, ...] | None
_Column = str | F.Column
_SortColumn = _Column | F._SortKey
_Argument: TypeAlias = _T | Sequence[_T]


def _arguments(items: Sequence[_Argument[_T]]) -> Sequence[_T]:
    if len(items) == 1 and isinstance(items[0], (tuple, list)):
        return items[0]
    return cast(Sequence[_T], items)


@dataclass(frozen=True, eq=False)
class DataFrame:
    _session: Session
    _plan: dict[str, Any]

    def _transform(self, operation: str, **fields: object) -> DataFrame:
        return DataFrame(self._session, {"op": operation, "input": self._plan, **fields})

    def __getitem__(self, name: str) -> F.Column:
        return F.col(name)

    def select(self, *columns: _Argument[_Column]) -> DataFrame:
        selected: Sequence[_Column] = _arguments(columns)
        if not selected:
            raise ValueError("Select at least one column")
        if len(selected) == 1 and isinstance(selected[0], str) and selected[0] == "*":
            return self
        projection: list[dict[str, object]] = []
        for value in selected:
            if isinstance(value, str) and value == "*":
                projection.append({"star": True})
                continue
            column = F.col(value) if isinstance(value, str) else value
            if not isinstance(column, F.Column):
                raise TypeError("select expects column names or Column expressions")
            projection.append({"name": column._name, "expr": column._expr})
        return self._transform("project", columns=projection)

    def withColumn(self, name: str, expression: F.Column) -> DataFrame:
        if not isinstance(expression, F.Column):
            raise TypeError("withColumn expects a Column expression")
        return self._transform("withColumn", name=F._name(name), expr=expression._expr)

    def with_columns(self, *expressions: F.Column, **named: F.Column) -> DataFrame:
        """Polars-style multi-column projection preserving existing columns."""
        frame = self
        for expr in expressions:
            if not isinstance(expr, F.Column):
                raise TypeError("with_columns expects Column expressions")
            frame = frame.withColumn(expr._name, expr)
        for name, expr in named.items():
            if not isinstance(expr, F.Column):
                raise TypeError("with_columns expects Column expressions")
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
        targets = self.columns if subset is None else [subset] if isinstance(subset, str) else list(subset)
        if not targets:
            return self
        predicate = F.col(targets[0]).isNotNull()
        for col_name in targets[1:]:
            predicate = predicate & F.col(col_name).isNotNull()
        return self.filter(predicate)

    def fill_null(self, value: object, subset: str | Sequence[str] | None = None) -> DataFrame:
        """Replace nulls in selected columns with a scalar expression in C#."""
        targets = self.columns if subset is None else [subset] if isinstance(subset, str) else list(subset)
        frame = self
        replacement = F.lit(value)
        for col_name in targets:
            c = F.col(col_name)
            frame = frame.withColumn(col_name, F.when(c.isNull(), replacement).otherwise(c))
        return frame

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

    def distinct(self) -> DataFrame:
        return self._transform("distinct")

    unique = distinct

    def filter(self, condition: F.Column) -> DataFrame:
        if not isinstance(condition, F.Column):
            raise TypeError("filter expects a Column predicate")
        return self._transform("filter", predicate=condition._expr)

    where = filter

    def limit(self, count: int) -> DataFrame:
        if type(count) is not int or count < 0:
            raise ValueError("limit expects a nonnegative integer")
        return self._transform("limit", count=count)

    def groupBy(self, *columns: _Argument[_Column]) -> GroupedData:
        arguments: Sequence[_Column] = _arguments(columns)
        return GroupedData(self, tuple(F._column_name(c) for c in arguments))

    group_by = groupBy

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

    sort = orderBy

    def _combine(self, op: str, other: DataFrame, **fields: object) -> DataFrame:
        if not isinstance(other, DataFrame) or self._session is not other._session:
            raise ValueError("Both DataFrames must belong to the same session")
        return DataFrame(self._session, {"op": op, "left": self._plan, "right": other._plan, **fields})

    def join(self, other: DataFrame, on: _Argument[_Column], how: str = "inner") -> DataFrame:
        if how not in ("inner", "left", "left_semi", "left_anti"):
            raise ValueError("join supports inner, left, left_semi and left_anti joins")
        arguments: Sequence[_Column] = _arguments((on,))
        keys = [F._column_name(c) for c in arguments]
        if not keys or len(keys) != len(set(keys)):
            raise ValueError("join expects one or more distinct shared column names")
        return self._combine("join", other, keys=keys, how=how)

    def unionAll(self, other: DataFrame) -> DataFrame:
        return self._combine("union", other)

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

    def iter_batches(self) -> BatchStream:
        """Start the host. Use a with block when stopping iteration early."""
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

    def write_iceberg(
        self,
        identifier: TableIdentifier,
        *,
        mode: str = "append",
        expected_snapshot_id: int | None = None,
        commit_id: str | UUID,
        expected_table_uuid: str | UUID | None = None,
        format_version: int = 2,
        branch: str | None = None,
    ) -> WriteReceipt:
        return self.write.iceberg(
            identifier,
            mode=mode,
            expected_snapshot_id=expected_snapshot_id,
            commit_id=commit_id,
            expected_table_uuid=expected_table_uuid,
            format_version=format_version,
            branch=branch,
        )

    def count(self) -> int:
        return self.agg(F.count().alias("count")).collect()[0]["count"]

    def take(self, count: int) -> list[dict[str, Any]]:
        return self.limit(count).collect()

    def show(self, n: int = 20, truncate: bool | int = True) -> None:
        if type(n) is not int or n < 0:
            raise ValueError("n must be a nonnegative integer")
        if type(truncate) not in (bool, int) or int(truncate) < 0:
            raise ValueError("truncate must be a boolean or a nonnegative integer")
        width = 20 if truncate is True else int(truncate)
        table = self.limit(n + 1).toArrow()
        has_more = table.num_rows > n
        shown = table.slice(0, n)
        columns = list(shown.schema.names)
        rows = (
            list(zip(*(col.to_pylist() for col in shown.columns))) if columns else [() for _ in range(shown.num_rows)]
        )
        print(_display.format_text_table(columns, rows, truncate=width, has_more=has_more, max_rows=n))

    def printSchema(self) -> None:
        print(_display.format_arrow_schema_tree(self.schema))

    print_schema = printSchema

    def __repr__(self) -> str:
        if self._session._closed:
            return "DataFrame[<closed session>]"
        try:
            return _display.format_repr_schema(self.dtypes)
        except (QueryError, RuntimeError):
            return "DataFrame[<unresolved>]"

    def _repr_html_(self) -> str:
        if self._session._closed:
            return _display.format_html_notice("DataFrame[<closed session>]")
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

        return DataFrameWriter(self)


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
