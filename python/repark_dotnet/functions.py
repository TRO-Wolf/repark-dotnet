"""Build lazy column and aggregate expressions."""

from __future__ import annotations

import base64
import builtins
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import TYPE_CHECKING, NoReturn, cast

if TYPE_CHECKING:
    from .ta import _TaNamespace
    from .window import WindowSpec


Scalar = bytes | bytearray | date | Decimal | bool | int | float | str | None


@dataclass(frozen=True)
class _AllSelector:
    pass


@dataclass(frozen=True)
class _ExcludeSelector:
    names: tuple[str, ...]


def all() -> _AllSelector:
    """Select all columns in a DataFrame projection (Polars-style)."""
    return _AllSelector()


def exclude(*names: str) -> _ExcludeSelector:
    """Select all columns except the given names in a DataFrame projection."""
    return _ExcludeSelector(tuple(_name(n) for n in names))


_POLARS_TRUNC_UNITS = {
    "1y": "year",
    "1q": "quarter",
    "1mo": "month",
    "1w": "week",
    "1d": "day",
    "1h": "hour",
    "1m": "minute",
    "1s": "second",
}

_STRFTIME_MAP = (
    ("%Y", "yyyy"),
    ("%y", "yy"),
    ("%m", "MM"),
    ("%d", "dd"),
    ("%H", "HH"),
    ("%M", "mm"),
    ("%S", "ss"),
    ("%f", "ffffff"),
)


def _strftime_to_dotnet(fmt: str) -> str:
    out = fmt
    for src, dst in _STRFTIME_MAP:
        out = out.replace(src, dst)
    return out


class _StringNamespace:
    def __init__(self, column: Column) -> None:
        self._col = column

    def to_lowercase(self) -> Column:
        return lower(self._col)

    def to_uppercase(self) -> Column:
        return upper(self._col)

    def to_titlecase(self) -> Column:
        return initcap(self._col)

    def strip_chars(self) -> Column:
        return trim(self._col)

    def strip_chars_start(self) -> Column:
        return ltrim(self._col)

    def strip_chars_end(self) -> Column:
        return rtrim(self._col)

    def len_chars(self) -> Column:
        return length(self._col)

    def contains(self, pattern: str | Column, *, literal: bool = False) -> Column:
        if literal:
            return self._col.contains(pattern)
        return rlike(self._col, pattern)

    def starts_with(self, prefix: str | Column) -> Column:
        return self._col.startswith(prefix)

    def ends_with(self, suffix: str | Column) -> Column:
        return self._col.endswith(suffix)

    def slice(self, offset: int, length: int | None = None) -> Column:
        pos = offset + 1 if offset >= 0 else offset
        return substr(self._col, pos, length)

    def replace_all(self, pattern: str | Column, value: str | Column, *, literal: bool = False) -> Column:
        if literal:
            return replace(self._col, pattern, value)
        return regexp_replace(self._col, pattern, value)

    def extract(self, pattern: str | Column, group_index: int = 1) -> Column:
        return regexp_extract(self._col, pattern, group_index)

    def split(self, by: str) -> Column:
        if not isinstance(by, str):
            raise TypeError("str.split expects a literal string delimiter")
        return split(self._col, re.escape(by))

    def reverse(self) -> Column:
        return reverse(self._col)

    def pad_start(self, width: int | str | Column, fill_char: str = " ") -> Column:
        return lpad(self._col, width, fill_char)

    def pad_end(self, width: int | str | Column, fill_char: str = " ") -> Column:
        return rpad(self._col, width, fill_char)


class _DateNamespace:
    def __init__(self, column: Column) -> None:
        self._col = column

    def year(self) -> Column:
        return year(self._col)

    def month(self) -> Column:
        return month(self._col)

    def day(self) -> Column:
        return dayofmonth(self._col)

    def weekday(self) -> Column:
        # Polars ISO weekday: 1=Monday .. 7=Sunday.
        dow = dayofweek(self._col)
        return when(dow == 1, 7).otherwise(dow - 1).alias(f"{self._col._name}_weekday")

    def dayofweek(self) -> Column:
        return dayofweek(self._col)

    def ordinal_day(self) -> Column:
        return dayofyear(self._col)

    def quarter(self) -> Column:
        return quarter(self._col)

    def week(self) -> Column:
        return weekofyear(self._col)

    def hour(self) -> Column:
        return hour(self._col)

    def minute(self) -> Column:
        return minute(self._col)

    def second(self) -> Column:
        return second(self._col)

    def truncate(self, every: str) -> Column:
        unit = _POLARS_TRUNC_UNITS.get(every.strip().lower(), every)
        return date_trunc(unit, self._col)

    def strftime(self, fmt: str) -> Column:
        return date_format(self._col, _strftime_to_dotnet(fmt))

    def month_end(self) -> Column:
        return last_day(self._col)

    def date(self) -> Column:
        return to_date(self._col)


class _ListNamespace:
    def __init__(self, column: Column) -> None:
        self._col = column

    def len(self) -> Column:
        return array_size(self._col)

    def get(self, index: int | str | Column) -> Column:
        return get(self._col, index)

    def first(self) -> Column:
        return get(self._col, 0)

    def last(self) -> Column:
        return try_element_at(self._col, lit(-1))

    def explode(self) -> Column:
        return explode(self._col)


class _StructNamespace:
    def __init__(self, column: Column) -> None:
        self._col = column

    def field(self, name: str) -> Column:
        return self._col.getField(name)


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

    def __mod__(self, other: Column | Scalar) -> Column:
        return self._binary("mod", other, "%")

    def __rmod__(self, other: Scalar) -> Column:
        return lit(other)._binary("mod", self, "%")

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
        return self._cast_op(data_type, "cast")

    def try_cast(self, data_type: str) -> Column:
        return self._cast_op(data_type, "tryCast")

    def _cast_op(self, data_type: str, op: str) -> Column:
        normalized = data_type.strip().lower()
        aliases = {
            "int32": "int",
            "integer": "int",
            "int64": "long",
            "bigint": "long",
            "float32": "float",
            "real": "float",
            "float64": "double",
            "bool": "boolean",
            "utf8": "string",
            "str": "string",
            "bytes": "binary",
        }
        target = aliases.get(normalized, normalized)
        decimal_match = re.fullmatch(r"decimal\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)", target)
        if decimal_match is not None:
            precision, scale = int(decimal_match.group(1)), int(decimal_match.group(2))
            return Column(
                {"op": op, "arg": self._expr, "type": "decimal", "precision": precision, "scale": scale},
                f"{op}({self._name} AS decimal({precision},{scale}))",
            )
        if target not in {
            "int",
            "long",
            "float",
            "double",
            "boolean",
            "string",
            "binary",
            "date",
            "timestamp",
            "timestamp_ntz",
        }:
            raise ValueError(f"Unsupported cast target {data_type!r}")
        return Column({"op": op, "arg": self._expr, "type": target}, f"{op}({self._name} AS {target})")

    def fill_null(self, value: Column | Scalar) -> Column:
        return coalesce(self, lit(value)).alias(self._name)

    def is_nan(self) -> Column:
        return isnan(self)

    def abs(self) -> Column:
        return abs(self)

    def round(self, decimals: int = 0) -> Column:
        return round(self, decimals)

    def floor(self) -> Column:
        return floor(self)

    def ceil(self) -> Column:
        return ceil(self)

    def sqrt(self) -> Column:
        return sqrt(self)

    def pow(self, exponent: Column | Scalar) -> Column:
        return pow(self, exponent)

    def rlike(self, pattern: str | Column) -> Column:
        return rlike(self, pattern)

    def sum(self) -> _Metric:
        return sum(self)

    def mean(self) -> _Metric:
        return avg(self)

    avg = mean

    def min(self) -> _Metric:
        return min(self)

    def max(self) -> _Metric:
        return max(self)

    def count(self) -> _Metric:
        return count(self)

    def n_unique(self) -> _Metric:
        return count_distinct(self)

    def std(self) -> _Metric:
        return stddev(self)

    def var(self) -> _Metric:
        return variance(self)

    def first(self) -> _Metric:
        return first(self)

    def last(self) -> _Metric:
        return last(self)

    def median(self) -> _Metric:
        return median(self)

    def implode(self) -> _Metric:
        return collect_list(self)

    def sign(self) -> Column:
        return sign(self)

    def log2(self) -> Column:
        return log2(self)

    def sin(self) -> Column:
        return sin(self)

    def cos(self) -> Column:
        return cos(self)

    def tan(self) -> Column:
        return tan(self)

    def shift(self, n: int = 1, *, fill_value: Scalar = None) -> _OffsetFunction:
        if type(n) is not int:
            raise TypeError("shift offset must be an integer")
        return lag(self, n, fill_value) if n >= 0 else lead(self, -n, fill_value)

    @property
    def str(self) -> _StringNamespace:
        return _StringNamespace(self)

    @property
    def dt(self) -> _DateNamespace:
        return _DateNamespace(self)

    @property
    def list(self) -> _ListNamespace:
        return _ListNamespace(self)

    @property
    def struct(self) -> _StructNamespace:
        return _StructNamespace(self)

    @property
    def ta(self) -> _TaNamespace[Column]:
        from .ta import _TaNamespace

        return _TaNamespace(self, lambda col: col)

    def over(self, window: WindowSpec) -> Column:
        """Bind a TA-Lib indicator Column expression to a WindowSpec."""
        win = self._expr.get("window")
        if not isinstance(win, dict) or win.get("fn") != "ta":
            raise TypeError("over() on Column is supported only for TA-Lib indicator expressions")
        if window._frame is not None:
            raise ValueError("TA-Lib indicator windows do not accept an explicit ROWS/RANGE frame")
        updated = dict(win)
        updated["partition"] = list(window._partition)
        updated["order"] = [k._wire() for k in window._order]
        return Column({"window": updated}, self._name)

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

    def like(self, pattern: builtins.str) -> Column:
        """Match a literal SQL LIKE pattern with % and _ wildcards."""
        if not isinstance(pattern, builtins.str):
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
    if isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
        return Column({"lit": {"type": "binary", "base64": base64.b64encode(raw).decode("ascii")}}, repr(raw))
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


def octet_length(column: str | Column) -> Column:
    return _unary("octet_length", column)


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


def dayofweek(column: str | Column) -> Column:
    return _call("dayofweek", _source(column))


def dayofyear(column: str | Column) -> Column:
    return _call("dayofyear", _source(column))


def quarter(column: str | Column) -> Column:
    return _call("quarter", _source(column))


def weekofyear(column: str | Column) -> Column:
    return _call("weekofyear", _source(column))


def hour(column: str | Column) -> Column:
    return _call("hour", _source(column))


def minute(column: str | Column) -> Column:
    return _call("minute", _source(column))


def second(column: str | Column) -> Column:
    return _call("second", _source(column))


def date_trunc(unit: str | Column, column: str | Column) -> Column:
    return _call("date_trunc", lit(unit), _source(column))


def date_format(column: str | Column, format: str | Column) -> Column:
    return _call("date_format", _source(column), lit(format))


def to_date(column: str | Column) -> Column:
    return _call("to_date", _source(column))


def to_timestamp(column: str | Column) -> Column:
    return _call("to_timestamp", _source(column))


def current_date() -> Column:
    return Column({"op": "current_date"}, "current_date()")


def current_timestamp() -> Column:
    return Column({"op": "currentTimestamp"}, "current_timestamp()")


def coalesce(*columns: str | Column) -> Column:
    if not columns:
        raise ValueError("coalesce requires at least one argument")
    return _call("coalesce", *(_source(c) for c in columns))


def concat(*columns: str | Column) -> Column:
    if not columns:
        raise ValueError("concat requires at least one argument")
    return _call("concat", *(_source(c) for c in columns))


def isnan(column: str | Column) -> Column:
    return _unary("isnan", column)


def abs(column: str | Column) -> Column:
    return _call("abs", _source(column))


def ceil(column: str | Column) -> Column:
    return _call("ceil", _source(column))


ceiling = ceil


def floor(column: str | Column) -> Column:
    return _call("floor", _source(column))


def round(column: str | Column, scale: int | str | Column = 0) -> Column:
    return _call("round", _source(column), _integer_arg(scale))


def sqrt(column: str | Column) -> Column:
    return _call("sqrt", _source(column))


def exp(column: str | Column) -> Column:
    return _call("exp", _source(column))


def ln(column: str | Column) -> Column:
    return _call("ln", _source(column))


log = ln


def log10(column: str | Column) -> Column:
    return _call("log10", _source(column))


def log2(column: str | Column) -> Column:
    return _call("log2", _source(column))


def sin(column: str | Column) -> Column:
    return _call("sin", _source(column))


def cos(column: str | Column) -> Column:
    return _call("cos", _source(column))


def tan(column: str | Column) -> Column:
    return _call("tan", _source(column))


def sign(column: str | Column) -> Column:
    return _call("sign", _source(column))


signum = sign


def nullif(left: str | Column, right: str | Column) -> Column:
    return _call("nullif", _source(left), _source(right))


def ifnull(left: str | Column, right: str | Column) -> Column:
    return _call("ifnull", _source(left), _source(right))


nvl = ifnull


def pow(base: str | Column | Scalar, exponent: str | Column | Scalar) -> Column:
    left = _source(base) if isinstance(base, (str, Column)) else lit(base)
    right = _source(exponent) if isinstance(exponent, (str, Column)) else lit(exponent)
    return _call("pow", left, right)


power = pow


def mod(left: str | Column | Scalar, right: str | Column | Scalar) -> Column:
    lhs = _source(left) if isinstance(left, (str, Column)) else lit(left)
    rhs = _source(right) if isinstance(right, (str, Column)) else lit(right)
    return lhs % rhs


def greatest(*columns: str | Column) -> Column:
    if len(columns) < 2:
        raise ValueError("greatest requires at least two arguments")
    return _call("greatest", *(_source(c) for c in columns))


def least(*columns: str | Column) -> Column:
    if len(columns) < 2:
        raise ValueError("least requires at least two arguments")
    return _call("least", *(_source(c) for c in columns))


def ltrim(column: str | Column) -> Column:
    return _call("ltrim", _source(column))


def rtrim(column: str | Column) -> Column:
    return _call("rtrim", _source(column))


def reverse(column: str | Column) -> Column:
    return _call("reverse", _source(column))


def initcap(column: str | Column) -> Column:
    return _call("initcap", _source(column))


def replace(column: str | Column, search: str | Column, replacement: str | Column = "") -> Column:
    return _call("replace", _source(column), lit(search), lit(replacement))


def repeat(column: str | Column, n: int | str | Column) -> Column:
    return _call("repeat", _source(column), _integer_arg(n))


def rlike(column: str | Column, pattern: str | Column) -> Column:
    return _call("rlike", _source(column), lit(pattern))


regexp_like = rlike


def regexp_replace(column: str | Column, pattern: str | Column, replacement: str | Column) -> Column:
    return _call("regexp_replace", _source(column), lit(pattern), lit(replacement))


def regexp_extract(column: str | Column, pattern: str | Column, idx: int | str | Column = 1) -> Column:
    return _call("regexp_extract", _source(column), lit(pattern), _integer_arg(idx))


def split(column: str | Column, pattern: str | Column, limit: int | str | Column = -1) -> Column:
    return _call("split", _source(column), lit(pattern), _integer_arg(limit))


def instr(column: str | Column, substring: str | Column) -> Column:
    return _call("instr", _source(column), lit(substring))


def locate(substring: str | Column, column: str | Column, pos: int | str | Column = 1) -> Column:
    return _call("locate", lit(substring), _source(column), _integer_arg(pos))


def translate(column: str | Column, matching: str | Column, replace: str | Column) -> Column:
    return _call("translate", _source(column), lit(matching), lit(replace))


def struct(*columns: str | Column) -> Column:
    if not columns:
        raise ValueError("struct requires at least one column")
    resolved = [_source(c) for c in columns]
    expr: dict[str, object] = {"op": "struct", "args": [c._expr for c in resolved]}
    names = [c._name if c._name and c._name != c._expr.get("col") else c._expr.get("col") for c in resolved]
    if builtins.any(n is not None for n in names):
        expr["names"] = [n if isinstance(n, str) else None for n in names]
    return Column(expr, f"struct({', '.join(c._name for c in resolved)})")


def named_struct(*args: str | Column | Scalar) -> Column:
    if len(args) < 2 or len(args) % 2 != 0:
        raise ValueError("named_struct requires an even positive number of name/value arguments")
    resolved: list[Column] = []
    for i in range(0, len(args), 2):
        key = args[i]
        val = args[i + 1]
        key_col = key if isinstance(key, Column) else lit(key)
        val_col = _source(val) if isinstance(val, (str, Column)) else lit(val)
        resolved.extend((key_col, val_col))
    return _call("named_struct", *resolved)


def array(*columns: str | Column) -> Column:
    resolved = [_source(c) for c in columns]
    return Column(
        {"op": "array", "args": [c._expr for c in resolved]}, f"array({', '.join(c._name for c in resolved)})"
    )


def create_map(*columns: str | Column) -> Column:
    if len(columns) % 2 != 0:
        raise ValueError("create_map requires an even number of key/value arguments")
    resolved = [_source(c) for c in columns]
    return Column(
        {"op": "create_map", "args": [c._expr for c in resolved]},
        f"map({', '.join(c._name for c in resolved)})",
    )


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


def _resolve_window(
    window: WindowSpec | str | Column | Sequence[str | Column],
    order_by: str | Column | _SortKey | Sequence[str | Column | _SortKey] | None = None,
) -> WindowSpec:
    from .window import Window, WindowSpec

    if isinstance(window, WindowSpec):
        if order_by is not None:
            raise TypeError("Pass order_by only with Polars-style partition columns, not a WindowSpec")
        return window
    if isinstance(window, (str, Column)):
        spec = Window.partitionBy(window)
    elif isinstance(window, (list, tuple)) and builtins.all(isinstance(c, (str, Column)) for c in window):
        spec = Window.partitionBy(*window)
    else:
        raise TypeError("over expects a Window specification or partition column(s)")
    if order_by is not None:
        if isinstance(order_by, (list, tuple)):
            spec = spec.orderBy(*order_by)
        else:
            spec = spec.orderBy(order_by)
    return spec


@dataclass(frozen=True)
class _Metric:
    fn: str
    column: str | Column | None
    name: str
    order_by: str | Column | None = None

    def over(
        self,
        window: WindowSpec | str | Column | Sequence[str | Column],
        *,
        order_by: str | Column | _SortKey | Sequence[str | Column | _SortKey] | None = None,
    ) -> Column:
        if self.fn not in ("count", "sum", "min", "max", "avg") or isinstance(self.column, Column):
            raise ValueError("Aggregate windows require SUM, AVG, MIN, MAX or COUNT of a named column, or COUNT(*)")
        spec = _resolve_window(window, order_by=order_by)
        return spec._aggregate_expression(self.fn, self.column, self.name)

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


mean = avg


def stddev(column: str | Column) -> _Metric:
    return _metric("stddev", column)


stddev_samp = stddev


def stddev_pop(column: str | Column) -> _Metric:
    return _metric("stddev_pop", column)


def variance(column: str | Column) -> _Metric:
    return _metric("variance", column)


var_samp = variance


def var_pop(column: str | Column) -> _Metric:
    return _metric("var_pop", column)


def first(column: str | Column) -> _Metric:
    return _metric("first", column)


def last(column: str | Column) -> _Metric:
    return _metric("last", column)


def collect_list(column: str | Column) -> _Metric:
    return _metric("collect_list", column)


def collect_set(column: str | Column) -> _Metric:
    return _metric("collect_set", column)


def approx_count_distinct(column: str | Column, rsd: float | None = None) -> _Metric:
    if rsd is not None and (isinstance(rsd, bool) or not isinstance(rsd, (int, float)) or not 0 < float(rsd) <= 1.0):
        raise ValueError("approx_count_distinct rsd must be a number in (0, 1]")
    return _metric("approx_count_distinct", column)


def median(column: str | Column) -> _Metric:
    return _metric("median", column)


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
class _DistributionFunction:
    name: str
    buckets: int | None = None

    def over(
        self,
        window: WindowSpec | str | Column | Sequence[str | Column],
        *,
        order_by: str | Column | _SortKey | Sequence[str | Column | _SortKey] | None = None,
    ) -> Column:
        spec = _resolve_window(window, order_by=order_by)
        return spec._distribution_expression(self.name, self.buckets)


def ntile(n: int) -> _DistributionFunction:
    if type(n) is not int or not 1 <= n <= 2**31 - 1:
        raise ValueError("ntile requires a positive 32-bit integer")
    return _DistributionFunction("ntile", n)


def percent_rank() -> _DistributionFunction:
    return _DistributionFunction("percent_rank")


def cume_dist() -> _DistributionFunction:
    return _DistributionFunction("cume_dist")


@dataclass(frozen=True)
class _OffsetFunction:
    name: str
    column: str
    offset: int
    default: Column

    def over(
        self,
        window: WindowSpec | str | Column | Sequence[str | Column],
        *,
        order_by: str | Column | _SortKey | Sequence[str | Column | _SortKey] | None = None,
    ) -> Column:
        spec = _resolve_window(window, order_by=order_by)
        return spec._offset_expression(self.name, self.column, self.offset, self.default)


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


_DURATION_TOKEN_RE = re.compile(
    r"(\d+)\s*(microseconds?|usecs?|us|milliseconds?|millis?|msecs?|ms|seconds?|secs?|s|minutes?|mins?|m|hours?|hrs?|h|days?|d|weeks?|wks?|w)\b",
    re.IGNORECASE,
)
_DURATION_UNIT_US: dict[str, int] = {
    "us": 1,
    "usec": 1,
    "usecs": 1,
    "microsecond": 1,
    "microseconds": 1,
    "ms": 1_000,
    "msec": 1_000,
    "msecs": 1_000,
    "milli": 1_000,
    "millis": 1_000,
    "millisecond": 1_000,
    "milliseconds": 1_000,
    "s": 1_000_000,
    "sec": 1_000_000,
    "secs": 1_000_000,
    "second": 1_000_000,
    "seconds": 1_000_000,
    "m": 60_000_000,
    "min": 60_000_000,
    "mins": 60_000_000,
    "minute": 60_000_000,
    "minutes": 60_000_000,
    "h": 3_600_000_000,
    "hr": 3_600_000_000,
    "hrs": 3_600_000_000,
    "hour": 3_600_000_000,
    "hours": 3_600_000_000,
    "d": 86_400_000_000,
    "day": 86_400_000_000,
    "days": 86_400_000_000,
    "w": 604_800_000_000,
    "wk": 604_800_000_000,
    "wks": 604_800_000_000,
    "week": 604_800_000_000,
    "weeks": 604_800_000_000,
}


def _parse_duration_us(spec: str, *, allow_zero: bool = False) -> int:
    if not isinstance(spec, str) or not spec.strip():
        raise ValueError("Duration must be a nonempty interval string (e.g. '10 seconds', '5 minutes')")
    text = spec.strip()
    pos = 0
    total = 0
    matched = False
    while pos < len(text):
        while pos < len(text) and text[pos].isspace():
            pos += 1
        if pos >= len(text):
            break
        match = _DURATION_TOKEN_RE.match(text, pos)
        if match is None:
            raise ValueError(f"Unsupported interval string {spec!r}")
        amount = int(match.group(1))
        unit = match.group(2).lower()
        total += amount * _DURATION_UNIT_US[unit]
        pos = match.end()
        matched = True
    if not matched or total >= 2**63 or (total <= 0 and not (allow_zero and total == 0)):
        raise ValueError(f"Duration must be a {'nonnegative' if allow_zero else 'positive'} interval, got {spec!r}")
    return total


def window(
    time_column: str | Column,
    window_duration: str,
    slide_duration: str | None = None,
    start_time: str | None = None,
) -> Column:
    """Bucket timestamps into tumbling or sliding event-time windows struct<start, end>."""
    target = col(time_column) if isinstance(time_column, str) else time_column
    if not isinstance(target, Column):
        raise TypeError("window expects a Column or column name")
    window_us = _parse_duration_us(window_duration, allow_zero=False)
    slide_us = window_us if slide_duration is None else _parse_duration_us(slide_duration, allow_zero=False)
    if slide_us > window_us:
        raise ValueError("slideDuration must be less than or equal to windowDuration")
    if start_time is None:
        start_us = 0
    else:
        if not isinstance(start_time, str) or not start_time.strip():
            raise ValueError("Duration must be a nonempty interval string (e.g. '10 seconds', '5 minutes')")
        raw_start = start_time.strip()
        if raw_start.startswith("-"):
            mag_us = _parse_duration_us(raw_start[1:], allow_zero=True)
            if mag_us >= slide_us:
                raise ValueError("abs(startTime) must be strictly less than slideDuration")
            start_us = (-mag_us) % slide_us
        else:
            start_us = _parse_duration_us(raw_start, allow_zero=True)
            if start_us >= slide_us:
                raise ValueError("abs(startTime) must be strictly less than slideDuration")
    if slide_us == window_us:
        return Column(
            {"op": "timeWindow", "arg": target._expr, "windowUs": window_us, "startTimeUs": start_us},
            "window",
        )
    return Column(
        {
            "op": "explode",
            "arg": {
                "op": "timeWindows",
                "arg": target._expr,
                "windowUs": window_us,
                "slideUs": slide_us,
                "startTimeUs": start_us,
            },
            "aliases": ["window"],
        },
        "window",
    )
