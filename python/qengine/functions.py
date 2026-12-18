"""Build lazy column and aggregate expressions."""

from __future__ import annotations

import builtins
import math
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import TYPE_CHECKING, NoReturn, cast

if TYPE_CHECKING:
    from .window import WindowSpec


Scalar = date | Decimal | bool | int | float | str | None


def _name(value: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("Column names must be nonempty strings")
    return value


@dataclass(frozen=True)
class _SortKey:
    column: str
    descending: bool
    nulls_first: bool | None = None

    def _wire(self) -> dict[str, object]:
        key: dict[str, object] = {"column": self.column, "descending": self.descending}
        if self.nulls_first is not None:
            key["nullsFirst"] = self.nulls_first
        return key


@dataclass(frozen=True, eq=False)
class Column:
    _expr: dict[str, object]
    _name: str
    _when_branches: tuple[tuple[Column, Column], ...] = field(default=(), repr=False)

    def alias(self, name: str, *additional: str) -> Column:
        op = self._expr.get("op")
        if op in ("explode", "explode_outer", "posexplode", "posexplode_outer", "inline", "inline_outer"):
            aliases = [_name(name), *(_name(item) for item in additional)]
            maximum = (
                2 if op in ("explode", "explode_outer") else 3 if op in ("posexplode", "posexplode_outer") else None
            )
            if len(set(aliases)) != len(aliases) or (maximum is not None and len(aliases) > maximum):
                raise ValueError("Expansion needs distinct names matching the generated columns")
            return Column({**self._expr, "aliases": aliases}, aliases[0])
        if additional:
            raise TypeError("Only generators accept multiple output names")
        return Column(self._expr, _name(name))

    def getField(self, name: str) -> Column:
        """Select an exact child name from a struct, respecting all parent nulls."""
        return Column({"op": "getField", "arg": self._expr, "field": _name(name)}, f"{self._name}.{name}")

    def __getitem__(self, key: Column | Scalar) -> Column:
        """Select a zero-based array item, map value, or literal struct child."""
        return self.getItem(key)

    def getItem(self, key: Column | Scalar) -> Column:
        """Select an item; invalid array indices raise and missing map keys return null."""
        return _collection_access("getItem", self, lit(key))

    def __iter__(self) -> NoReturn:
        raise TypeError("Column is not iterable")

    def _reference(self) -> str:
        if "col" not in self._expr:
            raise TypeError("A source column is required here")
        return cast(str, self._expr["col"])

    def asc(self) -> _SortKey:
        return _SortKey(self._reference(), False)

    def desc(self) -> _SortKey:
        return _SortKey(self._reference(), True)

    def asc_nulls_first(self) -> _SortKey:
        return _SortKey(self._reference(), False, True)

    def asc_nulls_last(self) -> _SortKey:
        return _SortKey(self._reference(), False, False)

    def desc_nulls_first(self) -> _SortKey:
        return _SortKey(self._reference(), True, True)

    def desc_nulls_last(self) -> _SortKey:
        return _SortKey(self._reference(), True, False)

    def _binary(self, op: str, other: object, symbol: str) -> Column:
        right = lit(other)
        return Column(
            {"op": op, "left": self._expr, "right": right._expr},
            f"({self._name} {symbol} {right._name})",
        )

    def __eq__(self, other: object) -> Column:  # type: ignore[override]
        return self._binary("eq", other, "=")

    def __ne__(self, other: object) -> Column:  # type: ignore[override]
        return self._binary("ne", other, "!=")

    def __lt__(self, other: Column | Scalar) -> Column:
        return self._binary("lt", other, "<")

    def __le__(self, other: Column | Scalar) -> Column:
        return self._binary("le", other, "<=")

    def __gt__(self, other: Column | Scalar) -> Column:
        return self._binary("gt", other, ">")

    def __ge__(self, other: Column | Scalar) -> Column:
        return self._binary("ge", other, ">=")

    def __add__(self, other: Column | Scalar) -> Column:
        return self._binary("add", other, "+")

    def __radd__(self, other: Scalar) -> Column:
        return lit(other)._binary("add", self, "+")

    def __sub__(self, other: Column | Scalar) -> Column:
        return self._binary("sub", other, "-")

    def __rsub__(self, other: Scalar) -> Column:
        return lit(other)._binary("sub", self, "-")

    def __neg__(self) -> Column:
        return Column({"op": "negate", "arg": self._expr}, f"(-{self._name})")

    def __mul__(self, other: Column | Scalar) -> Column:
        return self._binary("mul", other, "*")

    def __rmul__(self, other: Scalar) -> Column:
        return lit(other)._binary("mul", self, "*")

    def __truediv__(self, other: Column | Scalar) -> Column:
        return self._binary("div", other, "/")

    def __rtruediv__(self, other: Scalar) -> Column:
        return lit(other)._binary("div", self, "/")

    def __and__(self, other: Column | Scalar) -> Column:
        return self._binary("and", other, "AND")

    def __rand__(self, other: Scalar) -> Column:
        return lit(other)._binary("and", self, "AND")

    def __or__(self, other: Column | Scalar) -> Column:
        return self._binary("or", other, "OR")

    def __ror__(self, other: Scalar) -> Column:
        return lit(other)._binary("or", self, "OR")

    def __invert__(self) -> Column:
        return Column({"op": "not", "arg": self._expr}, f"(NOT {self._name})")

    def __bool__(self) -> bool:
        raise TypeError("Use &, | or ~ to combine lazy column predicates")

    def isNull(self) -> Column:
        return Column({"op": "isnull", "arg": self._expr}, f"({self._name} IS NULL)")

    is_null = isNull

    def isNotNull(self) -> Column:
        return Column({"op": "isnotnull", "arg": self._expr}, f"({self._name} IS NOT NULL)")

    is_not_null = isNotNull

    def cast(self, data_type: str) -> Column:
        normalized = data_type.strip().lower()
        aliases = {
            "int32": "int",
            "integer": "int",
            "int64": "long",
            "bigint": "long",
            "float64": "double",
            "bool": "boolean",
            "utf8": "string",
            "str": "string",
        }
        target = aliases.get(normalized, normalized)
        if target not in {"int", "long", "double", "boolean", "string", "date", "timestamp", "timestamp_ntz"}:
            raise ValueError(f"Unsupported cast target {data_type!r}")
        return Column({"op": "cast", "arg": self._expr, "type": target}, f"cast({self._name} AS {target})")

    def isin(self, *values: object) -> Column:
        """Test membership in literal values or Columns, including a single list, tuple or set."""
        arguments = [lit(value) for value in _in_values(values)]
        return Column(
            {"op": "in", "arg": self._expr, "args": [value._expr for value in arguments]},
            f"({self._name} IN ({', '.join(value._name for value in arguments)}))",
        )

    def between(self, lowerBound: Column | Scalar, upperBound: Column | Scalar) -> Column:
        """Test inclusive lower and upper bounds."""
        lower, upper = lit(lowerBound), lit(upperBound)
        return Column(
            {"op": "between", "arg": self._expr, "left": lower._expr, "right": upper._expr},
            f"({self._name} BETWEEN {lower._name} AND {upper._name})",
        )

    def contains(self, other: Column | Scalar) -> Column:
        return self._binary("contains", other, "CONTAINS")

    def startswith(self, other: Column | Scalar) -> Column:
        return self._binary("startsWith", other, "STARTS WITH")

    def endswith(self, other: Column | Scalar) -> Column:
        return self._binary("endsWith", other, "ENDS WITH")

    def like(self, pattern: str) -> Column:
        """Match a literal SQL LIKE pattern with % and _ wildcards."""
        if not isinstance(pattern, str):
            raise TypeError("like() requires a literal string pattern")
        return self._binary("like", pattern, "LIKE")

    def when(self, condition: Column, value: Column | Scalar) -> Column:
        if not self._when_branches:
            raise TypeError("when() requires an open conditional created by functions.when()")
        return _when(self._when_branches, condition, value)

    def otherwise(self, value: Column | Scalar) -> Column:
        if not self._when_branches:
            raise TypeError("otherwise() requires an open conditional created by functions.when()")
        return _conditional(self._when_branches, lit(value))


def col(name: str) -> Column:
    return Column({"col": _name(name)}, name)


def _in_values(values: tuple[object, ...]) -> tuple[object, ...]:
    if len(values) == 1 and isinstance(values[0], (list, tuple, set)):
        return tuple(values[0])
    return values


def lit(value: object) -> Column:
    if isinstance(value, Column):
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Decimal literals must be finite")
        sign, digits, exponent = value.as_tuple()
        exponent = cast(int, exponent)  # Nonfinite Decimal exponents were rejected above.
        scale = builtins.max(0, -exponent)
        precision = builtins.max(scale, len(digits) + builtins.max(0, exponent))
        if precision > 38:
            raise ValueError("Decimal128 literals support at most 38 digits of precision")
        coefficient = ("-" if sign else "") + "".join(map(str, digits)) + "0" * builtins.max(0, exponent)
        return Column(
            {"lit": {"type": "decimal128", "precision": precision, "scale": scale, "unscaled": coefficient}}, str(value)
        )
    if isinstance(value, datetime):
        aware = value.utcoffset() is not None
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc) if aware else datetime(1970, 1, 1)
        delta = (value.astimezone(timezone.utc) if aware else value.replace(tzinfo=None)) - epoch
        epoch_us = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
        return Column(
            {"lit": {"type": "timestamp", "unit": "us", "timezone": "UTC" if aware else "", "value": epoch_us}},
            value.isoformat(),
        )
    if isinstance(value, date):
        return Column({"lit": {"type": "date32", "days": (value - date(1970, 1, 1)).days}}, value.isoformat())
    if value is not None and not isinstance(value, (bool, int, float, str)):
        raise TypeError(f"Unsupported literal type {type(value).__name__}")
    if isinstance(value, int) and not -(2**63) <= value < 2**63:
        raise ValueError("Integer literals must fit in a signed 64-bit value")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("Floating-point literals must be finite numbers")
    return Column({"lit": value}, repr(value))


def _conditional(branches: tuple[tuple[Column, Column], ...], otherwise: Column | None = None) -> Column:
    expression = lit(None)._expr if otherwise is None else otherwise._expr
    for condition, value in reversed(branches):
        expression = {"op": "if", "arg": condition._expr, "left": value._expr, "right": expression}
    clauses = [f"WHEN {condition._name} THEN {value._name}" for condition, value in branches]
    if otherwise is not None:
        clauses.append(f"ELSE {otherwise._name}")
    return Column(expression, f"CASE {' '.join(clauses)} END", branches if otherwise is None else ())


def _when(branches: tuple[tuple[Column, Column], ...], condition: Column, value: Column | Scalar) -> Column:
    if not isinstance(condition, Column):
        raise TypeError("when() expects a Column predicate")
    return _conditional((*branches, (condition, lit(value))))


def when(condition: Column, value: Column | Scalar) -> Column:
    """Choose the value for a true condition. Unmatched rows return null unless otherwise() is set."""
    return _when((), condition, value)


def _unary(op: str, column: str | Column) -> Column:
    value = col(column) if isinstance(column, str) else column
    if not isinstance(value, Column):
        raise TypeError("Use a Column or a column name")
    return Column({"op": op, "arg": value._expr}, f"{op}({value._name})")


def _source(value: str | Column) -> Column:
    if isinstance(value, str):
        return col(value)
    if isinstance(value, Column):
        return value
    raise TypeError("Use a Column or a column name")


def _integer_arg(value: int | str | Column) -> Column:
    if isinstance(value, int) and not isinstance(value, bool):
        return lit(value)
    if isinstance(value, str | Column):
        return _source(value)
    raise TypeError("Expected an integer, column name or Column")


def _collection_access(op: str, column: Column, key: Column) -> Column:
    name = f"{column._name}[{key._name}]" if op == "getItem" else f"{op}({column._name}, {key._name})"
    return Column({"op": op, "arg": column._expr, "key": key._expr}, name)


def size(col: str | Column) -> Column:
    """Count array elements or map entries. A null collection returns null."""
    return _unary("size", col)


def cardinality(col: str | Column) -> Column:
    """Count array elements or map entries, preserving nulls."""
    return _unary("cardinality", col)


def array_size(col: str | Column) -> Column:
    """Count array elements, including null elements."""
    return _unary("array_size", col)


def map_keys(col: str | Column) -> Column:
    """Return the keys of a map as an array."""
    return _unary("map_keys", col)


def map_values(col: str | Column) -> Column:
    """Return the values of a map as an array, preserving null values."""
    return _unary("map_values", col)


def explode(col: str | Column) -> Column:
    """Emit one row per array item or map entry in a projection."""
    return _unary("explode", col)


def explode_outer(col: str | Column) -> Column:
    """Expand a collection, emitting one null row for an empty or null collection."""
    return _unary("explode_outer", col)


def posexplode(col: str | Column) -> Column:
    """Emit zero-based positions and array items or map entries."""
    return _unary("posexplode", col)


def posexplode_outer(col: str | Column) -> Column:
    """Include a null position and null values for a null or empty collection."""
    return _unary("posexplode_outer", col)


def inline(col: str | Column) -> Column:
    """Expand an array of structs into one column per struct field."""
    return _unary("inline", col)


def inline_outer(col: str | Column) -> Column:
    """Expand struct fields, keeping a null row for a null or empty array."""
    return _unary("inline_outer", col)


def get(col: str | Column, index: int | str | Column) -> Column:
    """Select a zero-based array item, returning null for an invalid index."""
    return _collection_access("get", _source(col), _integer_arg(index))


def element_at(col: str | Column, extraction: Column | Scalar) -> Column:
    """Select a one-based or end-relative array item, or a literal map key."""
    return _collection_access("element_at", _source(col), lit(extraction))


def try_element_at(col: str | Column, extraction: str | Column) -> Column:
    """Select an item with null on array bounds errors; use lit() for literal keys."""
    return _collection_access("try_element_at", _source(col), _source(extraction))


def _call(op: str, *arguments: Column) -> Column:
    return Column(
        {"op": op, "args": [arg._expr for arg in arguments]},
        f"{op}({', '.join(arg._name for arg in arguments)})",
    )


def try_divide(left: str | Column, right: str | Column) -> Column:
    """Divide numeric columns, returning null for a zero divisor or decimal overflow."""
    numerator, denominator = _source(left), _source(right)
    return Column(
        {"op": "tryDivide", "left": numerator._expr, "right": denominator._expr},
        f"try_divide({numerator._name}, {denominator._name})",
    )


def substring(column: str | Column, pos: int | str | Column, len: int | str | Column) -> Column:
    """Slice Unicode characters from a one-based or end-relative start position."""
    return _call("substring", _source(column), _integer_arg(pos), _integer_arg(len))


def substr(column: str | Column, pos: int | str | Column, len: int | str | Column | None = None) -> Column:
    if len is None:
        return _call("substring", _source(column), _integer_arg(pos))
    return substring(column, pos, len)


def concat_ws(sep: str | Column, *cols: str | Column) -> Column:
    """Join non-null input strings with a literal separator or separator expression."""
    if not isinstance(sep, str | Column):
        raise TypeError("Expected a string or Column separator")
    return _call("concat_ws", lit(sep), *(_source(c) for c in cols))


def _pad(op: str, column: str | Column, width: int | str | Column, pad: str | Column) -> Column:
    if not isinstance(pad, str | Column):
        raise TypeError("Expected a string or Column pad")
    return _call(op, _source(column), _integer_arg(width), lit(pad))


def lpad(column: str | Column, len: int | str | Column, pad: str | Column) -> Column:
    return _pad("lpad", column, len, pad)


def rpad(column: str | Column, len: int | str | Column, pad: str | Column) -> Column:
    return _pad("rpad", column, len, pad)


def date_add(start: str | Column, days: int | str | Column) -> Column:
    return _call("date_add", _source(start), _integer_arg(days))


def date_sub(start: str | Column, days: int | str | Column) -> Column:
    return _call("date_sub", _source(start), _integer_arg(days))


def add_months(start: str | Column, months: int | str | Column) -> Column:
    return _call("add_months", _source(start), _integer_arg(months))


def datediff(end: str | Column, start: str | Column) -> Column:
    return _call("datediff", _source(end), _source(start))


def last_day(date: str | Column) -> Column:
    return _call("last_day", _source(date))


def length(column: str | Column) -> Column:
    return _unary("length", column)


def upper(column: str | Column) -> Column:
    return _unary("upper", column)


def lower(column: str | Column) -> Column:
    return _unary("lower", column)


def trim(column: str | Column) -> Column:
    return _unary("trim", column)


def year(column: str | Column) -> Column:
    return _unary("year", column)


def month(column: str | Column) -> Column:
    return _unary("month", column)


def dayofmonth(column: str | Column) -> Column:
    return _unary("dayofmonth", column)


def _column_name(column: str | Column) -> str:
    return column._reference() if isinstance(column, Column) else _name(column)


def asc_nulls_first(column: str | Column) -> _SortKey:
    return col(_column_name(column)).asc_nulls_first()


def asc_nulls_last(column: str | Column) -> _SortKey:
    return col(_column_name(column)).asc_nulls_last()


def desc_nulls_first(column: str | Column) -> _SortKey:
    return col(_column_name(column)).desc_nulls_first()


def desc_nulls_last(column: str | Column) -> _SortKey:
    return col(_column_name(column)).desc_nulls_last()


@dataclass(frozen=True)
class _Metric:
    fn: str
    column: str | Column | None
    name: str
    order_by: str | Column | None = None

    def over(self, window: WindowSpec) -> Column:
        if self.fn not in ("count", "sum", "min", "max", "avg") or isinstance(self.column, Column):
            raise ValueError("Aggregate windows require SUM, AVG, MIN, MAX or COUNT of a named column, or COUNT(*)")
        return window._aggregate_expression(self.fn, self.column, self.name)

    def alias(self, name: str) -> _Metric:
        return _Metric(self.fn, self.column, _name(name), self.order_by)

    def _wire(self) -> dict[str, object]:
        metric: dict[str, object] = {"fn": self.fn, "name": self.name}
        if isinstance(self.column, Column):
            metric["expr"] = self.column._expr
        elif self.column is not None:
            metric["column"] = self.column
        if isinstance(self.order_by, Column):
            metric["orderExpr"] = self.order_by._expr
        elif self.order_by is not None:
            metric["orderBy"] = self.order_by
        return metric


def _metric(fn: str, column: str | Column) -> _Metric:
    if isinstance(column, Column) and "col" not in column._expr:
        return _Metric(fn, column, f"{fn}({column._name})")
    name = _column_name(column)
    return _Metric(fn, name, f"{fn}({name})")


def count(column: str | Column = "*") -> _Metric:
    if isinstance(column, str) and column == "*":
        return _Metric("count", None, "count(*)")
    return _metric("count", column)


def count_distinct(column: str | Column) -> _Metric:
    """Count unique non-null values of a named column."""
    name = _column_name(column)
    if name == "*":
        raise ValueError("count_distinct requires a named column")
    return _Metric("count_distinct", name, f"count(DISTINCT {name})")


countDistinct = count_distinct


def sum(column: str | Column) -> _Metric:
    return _metric("sum", column)


def min(column: str | Column) -> _Metric:
    return _metric("min", column)


def max(column: str | Column) -> _Metric:
    return _metric("max", column)


def avg(column: str | Column) -> _Metric:
    return _metric("avg", column)


def _ordered_metric(fn: str, value: str | Column, order: str | Column) -> _Metric:
    value, order = (_column_name(c) if not isinstance(c, Column) or "col" in c._expr else c for c in (value, order))
    value_name = value._name if isinstance(value, Column) else value
    order_name = order._name if isinstance(order, Column) else order
    return _Metric(fn, value, f"{fn}({value_name}, {order_name})", order)


def min_by(value: str | Column, order: str | Column) -> _Metric:
    """Return the value from the row with the smallest non-null order (first on ties)."""
    return _ordered_metric("min_by", value, order)


def max_by(value: str | Column, order: str | Column) -> _Metric:
    """Return the value from the row with the largest non-null order (first on ties)."""
    return _ordered_metric("max_by", value, order)


@dataclass(frozen=True)
class _RankingFunction:
    name: str

    def over(self, window: WindowSpec) -> Column:
        from .window import WindowSpec

        if not isinstance(window, WindowSpec):
            raise TypeError("over expects a Window specification")
        return window._expression(self.name)


def row_number() -> _RankingFunction:
    return _RankingFunction("row_number")


def rank() -> _RankingFunction:
    return _RankingFunction("rank")


def dense_rank() -> _RankingFunction:
    return _RankingFunction("dense_rank")


@dataclass(frozen=True)
class _OffsetFunction:
    name: str
    column: str
    offset: int
    default: Column

    def over(self, window: WindowSpec) -> Column:
        from .window import WindowSpec

        if not isinstance(window, WindowSpec):
            raise TypeError("over expects a Window specification")
        return window._offset_expression(self.name, self.column, self.offset, self.default)


def _offset_function(function: str, column: str | Column, offset: int, default: Column) -> _OffsetFunction:
    if type(offset) is not int:
        raise TypeError("Window offset must be an integer literal")
    if not -(2**31 - 1) <= offset <= 2**31 - 1:
        raise ValueError("Window offset must be between -2147483647 and 2147483647")
    return _OffsetFunction(function, _column_name(column), offset, default)


def _offset(function: str, column: str | Column, offset: int, default: Scalar) -> _OffsetFunction:
    if isinstance(default, Column):
        raise TypeError("Window default must be a literal value")
    return _offset_function(function, column, offset, lit(default))


def lag(col: str | Column, offset: int = 1, default: Scalar = None) -> _OffsetFunction:
    """Return the value offset rows before the current row within its ordered partition."""
    return _offset("lag", col, offset, default)


def lead(col: str | Column, offset: int = 1, default: Scalar = None) -> _OffsetFunction:
    """Return the value offset rows after the current row within its ordered partition."""
    return _offset("lead", col, offset, default)
