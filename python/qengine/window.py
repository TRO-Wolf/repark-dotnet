"""Named-column specifications for SQL ranking, aggregate and offset windows."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import ClassVar

from . import functions as F
from .dataframe import _Argument, _arguments, _Column, _SortColumn


@dataclass(frozen=True)
class WindowSpec:
    _partition: tuple[str, ...] = ()
    _order: tuple[F._SortKey, ...] = ()
    _frame: tuple[str, int, int] | None = None

    def partitionBy(self, *columns: _Argument[_Column]) -> WindowSpec:
        arguments: Sequence[_Column] = _arguments(columns)
        names = tuple(F._column_name(c) for c in arguments)
        if len(names) != len(set(names)):
            raise ValueError("Window partition columns must be unique")
        return WindowSpec(names, self._order, self._frame)

    def orderBy(self, *columns: _Argument[_SortColumn]) -> WindowSpec:
        arguments: Sequence[_SortColumn] = _arguments(columns)
        keys = tuple(c if isinstance(c, F._SortKey) else F._SortKey(F._column_name(c), False) for c in arguments)
        if not keys:
            raise ValueError("Ranking windows require ORDER BY")
        return WindowSpec(self._partition, keys, self._frame)

    def rowsBetween(self, start: int, end: int) -> WindowSpec:
        return self._with_frame("rows", start, end)

    def rangeBetween(self, start: int, end: int) -> WindowSpec:
        return self._with_frame("range", start, end)

    def _with_frame(self, unit: str, start: int, end: int) -> WindowSpec:
        if type(start) is not int or type(end) is not int:
            raise TypeError("Window boundaries must be integers")
        if not Window.unboundedPreceding <= start <= end <= Window.unboundedFollowing:
            raise ValueError("Invalid window frame bounds")
        if start == Window.unboundedFollowing or end == Window.unboundedPreceding:
            raise ValueError("Invalid unbounded direction")
        return WindowSpec(self._partition, self._order, (unit, start, end))

    def _aggregate_expression(self, function: str, column: str | None, name: str) -> F.Column:
        definition = self._definition(function)
        if column is not None:
            definition["column"] = column
        if self._frame is not None:
            unit, start, end = self._frame
            definition["frame"] = {"unit": unit, "start": start, "end": end}
        return F.Column({"window": definition}, name)

    def _definition(self, function: str) -> dict[str, object]:
        is_aggregate = function in ("sum", "count", "min", "max", "avg")
        if not self._order:
            if is_aggregate:
                if self._frame is not None:
                    raise ValueError("Explicit window frames require ORDER BY")
                return {"fn": function, "partition": list(self._partition), "order": []}
            subject = "Offset" if function in ("lag", "lead") else "Ranking"
            raise ValueError(f"{subject} windows require ORDER BY")
        return {"fn": function, "partition": list(self._partition), "order": [k._wire() for k in self._order]}

    def _expression(self, function: str) -> F.Column:
        if self._frame not in (None, ("rows", Window.unboundedPreceding, Window.currentRow)):
            raise ValueError("Ranking supports only ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW")
        return F.Column({"window": self._definition(function)}, function + "()")

    def _distribution_expression(self, function: str, buckets: int | None = None) -> F.Column:
        if self._frame is not None:
            raise ValueError(f"{function} does not accept an explicit window frame")
        definition = self._definition(function)
        if buckets is not None:
            definition["buckets"] = buckets
            return F.Column({"window": definition}, f"{function}({buckets})")
        return F.Column({"window": definition}, function + "()")

    def _offset_expression(self, function: str, column: str, offset: int, default: F.Column) -> F.Column:
        if self._frame:
            raise ValueError("lead/lag do not accept an explicit window frame")
        definition = self._definition(function)
        definition.update(column=column, offset=offset, default=default._expr)
        return F.Column({"window": definition}, f"{function}({column}, {offset}, {default._name})")


class Window:
    unboundedPreceding: ClassVar[int] = -(2**63)
    currentRow: ClassVar[int] = 0
    unboundedFollowing: ClassVar[int] = 2**63 - 1

    @staticmethod
    def partitionBy(*columns: _Argument[_Column]) -> WindowSpec:
        return WindowSpec().partitionBy(*columns)

    @staticmethod
    def orderBy(*columns: _Argument[_SortColumn]) -> WindowSpec:
        return WindowSpec().orderBy(*columns)
