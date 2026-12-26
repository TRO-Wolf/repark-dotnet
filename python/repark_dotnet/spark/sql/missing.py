"""Lower Spark's missing-value operations to native filters and projections."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from operator import add, and_, or_
from typing import TYPE_CHECKING, cast

from ... import functions as _core
from . import functions as F
from . import types as T

if TYPE_CHECKING:
    from .dataframe import DataFrame


_VALUES = (bool, str, int, float)
_FillValue = bool | str | int | float
_Subset = str | list[str] | tuple[str, ...] | None


def _combine(
    expressions: Sequence[_core.Column],
    operator: Callable[[_core.Column, _core.Column], _core.Column],
) -> _core.Column:
    # A balanced tree keeps wide DataFrame predicates within the native plan depth.
    while len(expressions) > 1:
        pairs = zip(expressions[::2], expressions[1::2])
        combined = [operator(left, right) for left, right in pairs]
        if len(expressions) % 2:
            combined.append(expressions[-1])
        expressions = combined
    return expressions[0]


class DataFrameNaFunctions:
    def __init__(self, frame: DataFrame) -> None:
        self._frame = frame

    @staticmethod
    def _columns(fields: Mapping[str, T.DataType], subset: _Subset) -> list[str]:
        if subset is None:
            return list(fields)
        if isinstance(subset, str):
            subset = [subset]
        if not isinstance(subset, (list, tuple)):
            raise TypeError("subset must be a column name, list or tuple")
        names = [F._identifier(name) for name in subset]
        for name in names:
            if name not in fields:
                raise ValueError(f"Unknown column {name!r}")
        return names

    def drop(self, how: str | None = "any", thresh: int | None = None, subset: _Subset = None) -> DataFrame:
        if how not in ("any", "all", None):
            raise ValueError("how must be 'any' or 'all'")
        if thresh is not None and type(thresh) is not int:
            raise TypeError("thresh must be an integer")

        frame = self._frame
        fields = {field.name: field.dataType for field in frame.schema}
        names = self._columns(fields, subset)
        if thresh is None:
            thresh = len(names) if how == "any" else 1
        if thresh <= 0:
            return frame
        if thresh > len(names):
            return frame.limit(0)

        present: list[F.Column] = []
        for name in names:
            column = F._wrap(_core.col(name))
            valid = column.isNotNull()
            if isinstance(fields[name], (T.FloatType, T.DoubleType)):
                valid = cast(F.Column, valid & ~F.isnan(column))
            present.append(valid)
        if thresh == len(names):
            predicate = _combine(present, and_)
        elif thresh == 1:
            predicate = _combine(present, or_)
        else:
            count = _combine([column.cast(T.IntegerType()) for column in present], add)
            predicate = count >= thresh
        return frame.filter(predicate)

    def fill(self, value: _FillValue | Mapping[str, _FillValue], subset: _Subset = None) -> DataFrame:
        frame = self._frame
        fields = {field.name: field.dataType for field in frame.schema}
        if isinstance(value, Mapping):
            replacements = {self._columns(fields, [name])[0]: item for name, item in value.items()}
        else:
            if not isinstance(value, _VALUES):
                raise TypeError("fill expects a bool, str, int, float or a column-to-value mapping")
            eligible: tuple[type[T.DataType], ...]
            if isinstance(value, bool):
                eligible = (T.BooleanType,)
            elif isinstance(value, str):
                eligible = (T.StringType,)
            else:
                eligible = T._NUMERIC_TYPES
                # PySpark passes scalar integers to the JVM's double overload.
                value = float(value)
            replacements = {name: value for name in self._columns(fields, subset) if isinstance(fields[name], eligible)}
        if not replacements:
            return frame

        columns = []
        for name in fields:
            column = _core.col(name)
            if name in replacements:
                item = replacements[name]
                if not isinstance(item, _VALUES):
                    raise TypeError(f"Unsupported fill value for column {name!r}")
                column = F.Column({"op": "fillNa", "arg": column._expr, "value": F.lit(item)._expr}, name)
            columns.append(column)
        return frame._wrap(frame._frame.select(*columns))

    def replace(
        self,
        to_replace: _FillValue | Sequence[_FillValue] | Mapping[_FillValue, _FillValue | None],
        value: _FillValue | Sequence[_FillValue | None] | None = None,
        subset: _Subset = None,
    ) -> DataFrame:
        frame = self._frame
        fields = {field.name: field.dataType for field in frame.schema}
        mapping: dict[_FillValue, _FillValue | None]
        if isinstance(to_replace, Mapping):
            mapping = dict(to_replace)
        elif isinstance(to_replace, Sequence) and not isinstance(to_replace, str):
            if isinstance(value, Sequence) and not isinstance(value, str):
                if len(to_replace) != len(value):
                    raise ValueError("to_replace and value sequences must have the same length")
                mapping = dict(zip(to_replace, value))
            else:
                mapping = {item: value for item in to_replace}
        else:
            mapping = {to_replace: cast(_FillValue | None, value)}
        if not mapping:
            return frame

        targets = self._columns(fields, subset)
        first_key = next(iter(mapping))
        if isinstance(first_key, bool):
            eligible: tuple[type[T.DataType], ...] = (T.BooleanType,)
        elif isinstance(first_key, str):
            eligible = (T.StringType,)
        else:
            eligible = T._NUMERIC_TYPES

        selected = {name for name in targets if isinstance(fields[name], eligible)}
        if not selected:
            return frame

        columns = []
        for name in fields:
            col_expr = _core.col(name)
            if name in selected:
                is_float32 = isinstance(fields[name], T.FloatType)
                expr: _core.Column | None = None
                for old_val, new_val in mapping.items():
                    replacement = F.lit(new_val)
                    target = F.lit(old_val)
                    if is_float32:
                        replacement = replacement.cast("float")
                        target = target.cast("float")
                    cond = col_expr == target
                    expr = F.when(cond, replacement) if expr is None else expr.when(cond, replacement)
                assert expr is not None
                col_expr = expr.otherwise(col_expr).alias(name)
            columns.append(col_expr)
        return frame._wrap(frame._frame.select(*columns))
