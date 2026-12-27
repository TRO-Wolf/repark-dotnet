"""Build expressions for the Spark-shaped native façade."""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from math import isfinite
from typing import TYPE_CHECKING, cast

from ... import functions as _core
from ... import ta as ta  # noqa: PLC0414
from . import partitioning
from . import types as T
from .partitioning import bucket, days, hours, months, truncate, years

if TYPE_CHECKING:
    from .window import WindowSpec


LiteralValue = _core.Column | _core.Scalar
_ColumnName = str | _core.Column


class Column(_core.Column):
    def alias(self, name: str, *additional: str) -> Column:
        return _wrap(super().alias(name, *additional))

    name = alias

    def __getitem__(self, key: LiteralValue) -> Column:
        """Select an array item, map value, or exact literal struct child."""
        return self.getItem(key)

    def getItem(self, key: LiteralValue) -> Column:
        return _wrap(super().getItem(lit(key)))

    def getField(self, name: str) -> Column:
        return _wrap(super().getField(name))

    def over(self, window: WindowSpec) -> Column:
        return _wrap(super().over(window))

    def _binary(self, op: str, other: object, symbol: str) -> Column:
        return _wrap(super()._binary(op, lit(cast(LiteralValue, other)), symbol))

    def __radd__(self, other: _core.Scalar) -> Column:
        return _wrap(super().__radd__(other))

    def __rsub__(self, other: _core.Scalar) -> Column:
        return _wrap(super().__rsub__(other))

    def __rmul__(self, other: _core.Scalar) -> Column:
        return _wrap(super().__rmul__(other))

    def __rtruediv__(self, other: _core.Scalar) -> Column:
        return _wrap(super().__rtruediv__(other))

    def __rmod__(self, other: _core.Scalar) -> Column:
        return _wrap(super().__rmod__(other))

    def rlike(self, pattern: str | _core.Column) -> Column:
        return _wrap(super().rlike(pattern))

    def __neg__(self) -> Column:
        return _wrap(super().__neg__())

    def __invert__(self) -> Column:
        return _wrap(super().__invert__())

    def isNull(self) -> Column:
        return _wrap(super().isNull())

    def isNotNull(self) -> Column:
        return _wrap(super().isNotNull())

    def isin(self, *values: object) -> Column:
        arguments = [lit(cast(LiteralValue, value)) for value in _core._in_values(values)]
        return _wrap(super().isin(*arguments))

    def contains(self, other: LiteralValue) -> Column:
        return _wrap(super().contains(other))

    def startswith(self, other: LiteralValue) -> Column:
        return _wrap(super().startswith(other))

    def endswith(self, other: LiteralValue) -> Column:
        return _wrap(super().endswith(other))

    def like(self, pattern: str) -> Column:
        return _wrap(super().like(pattern))

    def when(self, condition: _core.Column, value: LiteralValue) -> Column:
        return _wrap(super().when(condition, lit(value)))

    def otherwise(self, value: LiteralValue) -> Column:
        return _wrap(super().otherwise(lit(value)))

    def eqNullSafe(self, other: LiteralValue) -> Column:
        other = lit(other)
        return coalesce(self == other, self.isNull() & other.isNull())

    def between(self, lowerBound: LiteralValue, upperBound: LiteralValue) -> Column:
        return _wrap(super().between(lit(lowerBound), lit(upperBound)))

    def isNaN(self) -> Column:
        return isnan(self)

    @property
    def ta(self) -> ta._TaNamespace[Column]:
        return ta._TaNamespace(self, _wrap)

    def _cast(self, data_type: T.DataType | str, operation: str) -> Column:
        dtype = T._parse_type(data_type) if isinstance(data_type, str) else data_type
        name = _CASTS.get(type(dtype))
        if name is None:
            raise TypeError(f"Unsupported native cast target {data_type!r}")
        expression: dict[str, object] = {"op": operation, "arg": self._expr, "type": name}
        if isinstance(dtype, T.DecimalType):
            expression.update(precision=dtype.precision, scale=dtype.scale)
        return Column(expression, f"{operation}({self._name} AS {dtype.simpleString()})")

    def cast(self, dataType: T.DataType | str) -> Column:
        return self._cast(dataType, "cast")

    astype = cast

    def try_cast(self, dataType: T.DataType | str) -> Column:
        return self._cast(dataType, "tryCast")


_CASTS = {
    T.StringType: "string",
    T.BinaryType: "binary",
    T.IntegerType: "int",
    T.LongType: "long",
    T.FloatType: "float",
    T.DoubleType: "double",
    T.BooleanType: "boolean",
    T.DecimalType: "decimal",
    T.DateType: "date",
    T.TimestampType: "timestamp",
    T.TimestampNTZType: "timestamp_ntz",
}


def _wrap(column: _core.Column) -> Column:
    return Column(column._expr, column._name, column._when_branches)


def _identifier(value: str) -> str:
    value = _core._name(value)
    if value.startswith("`") and value.endswith("`") and len(value) > 2:
        inner = value[1:-1]
        if "`" in inner.replace("``", ""):
            raise ValueError("Escape a backtick inside a column name with a second backtick")
        return inner.replace("``", "`")
    if "." in value or "`" in value:
        raise ValueError("Quote literal dotted column names with backticks. Qualified column paths are unsupported.")
    return value


_PATH_SEGMENT = re.compile(r"(?:`((?:[^`]|``)+)`|([^.`]+))(?:\.|\Z)")


def col(name: str) -> Column:
    """Resolve dotted struct paths, respecting backtick-quoted literal segments."""
    name = _core._name(name)
    if "." not in name:
        return _wrap(_core.col(_identifier(name)))
    parts: list[str] = []
    position = 0
    while position < len(name):
        match = _PATH_SEGMENT.match(name, position)
        if match is None or (match.end() == len(name) and name.endswith(".")):
            raise ValueError("Expected nonempty column path segments with balanced backticks")
        quoted, plain = match.groups()
        parts.append(plain if quoted is None else quoted.replace("``", "`"))
        position = match.end()
    result = _wrap(_core.col(parts[0]))
    for part in parts[1:]:
        result = result.getField(part)
    return result.alias(parts[-1]) if len(parts) > 1 else result


column = col


def lit(value: LiteralValue) -> Column:
    if isinstance(value, float) and not isfinite(value):
        return Column({"lit": {"type": "float64", "value": str(value)}}, str(value))
    return _wrap(_core.lit(value))


def _argument(value: _ColumnName) -> _core.Column:
    if isinstance(value, str):
        return col(value)
    if isinstance(value, _core.Column):
        return value
    raise TypeError("Use a Column or a column name")


def _call(name: str, values: Sequence[_ColumnName]) -> Column:
    if not values:
        raise ValueError(f"{name} requires at least one input")
    arguments = [_argument(value) for value in values]
    return Column(
        {"op": name, "args": [value._expr for value in arguments]},
        name + "(" + ", ".join(value._name for value in arguments) + ")",
    )


def try_divide(left: _ColumnName, right: _ColumnName) -> Column:
    """Divide numeric columns with null on zero divisors and decimal overflow."""
    return _wrap(_core.try_divide(_argument(left), _argument(right)))


def size(col: _ColumnName) -> Column:
    """Count array elements or map entries. A null collection returns null."""
    return _wrap(_core.size(_argument(col)))


def cardinality(col: _ColumnName) -> Column:
    """Count array elements or map entries, preserving nulls."""
    return _wrap(_core.cardinality(_argument(col)))


def array_size(col: _ColumnName) -> Column:
    """Count array elements, including null elements."""
    return _wrap(_core.array_size(_argument(col)))


def map_keys(col: _ColumnName) -> Column:
    """Return the keys of a map as an array."""
    return _wrap(_core.map_keys(_argument(col)))


def map_values(col: _ColumnName) -> Column:
    """Return the values of a map as an array, preserving null values."""
    return _wrap(_core.map_values(_argument(col)))


def explode(col: _ColumnName) -> Column:
    """Emit one row per array item or map entry in a projection."""
    return _wrap(_core.explode(_argument(col)))


def explode_outer(col: _ColumnName) -> Column:
    """Expand a collection, emitting one null row for an empty or null collection."""
    return _wrap(_core.explode_outer(_argument(col)))


def posexplode(col: _ColumnName) -> Column:
    """Emit zero-based positions and array items or map entries."""
    return _wrap(_core.posexplode(_argument(col)))


def posexplode_outer(col: _ColumnName) -> Column:
    """Include a null position and null values for a null or empty collection."""
    return _wrap(_core.posexplode_outer(_argument(col)))


def inline(col: _ColumnName) -> Column:
    """Expand an array of structs into one column per struct field."""
    return _wrap(_core.inline(_argument(col)))


def inline_outer(col: _ColumnName) -> Column:
    """Expand struct fields, keeping a null row for a null or empty array."""
    return _wrap(_core.inline_outer(_argument(col)))


def get(col: _ColumnName, index: int | _ColumnName) -> Column:
    """Select a zero-based array item; a string index names a column."""
    key = _core._integer_arg(index) if not isinstance(index, str) else _argument(index)
    return _wrap(_core.get(_argument(col), key))


def element_at(col: _ColumnName, extraction: LiteralValue) -> Column:
    """Select a one-based array item or map value; strings are literal keys."""
    return _wrap(_core.element_at(_argument(col), lit(extraction)))


def try_element_at(col: _ColumnName, extraction: _ColumnName) -> Column:
    """Select an item with null on array bounds errors; strings name columns."""
    return _wrap(_core.try_element_at(_argument(col), _argument(extraction)))


def coalesce(*columns: _ColumnName) -> Column:
    return _call("coalesce", columns)


def concat(*columns: _ColumnName) -> Column:
    return _call("concat", columns)


def isnan(column: _ColumnName) -> Column:
    value = _argument(column)
    return Column({"op": "isnan", "arg": value._expr}, f"isnan({value._name})")


def substring(str: _ColumnName, pos: int | _ColumnName, len: int | _ColumnName) -> Column:
    return _wrap(_core.substring(str, pos, len))


def substr(str: _ColumnName, pos: int | _ColumnName, len: int | _ColumnName | None = None) -> Column:
    return _wrap(_core.substr(str, pos, len))


def concat_ws(sep: str | _core.Column, *cols: _ColumnName) -> Column:
    return _wrap(_core.concat_ws(sep, *cols))


def lpad(col: _ColumnName, len: int | _ColumnName, pad: str | _core.Column) -> Column:
    return _wrap(_core.lpad(col, len, pad))


def rpad(col: _ColumnName, len: int | _ColumnName, pad: str | _core.Column) -> Column:
    return _wrap(_core.rpad(col, len, pad))


def date_add(start: _ColumnName, days: int | _ColumnName) -> Column:
    return _wrap(_core.date_add(start, days))


def date_sub(start: _ColumnName, days: int | _ColumnName) -> Column:
    return _wrap(_core.date_sub(start, days))


def add_months(start: _ColumnName, months: int | _ColumnName) -> Column:
    return _wrap(_core.add_months(start, months))


def datediff(end: _ColumnName, start: _ColumnName) -> Column:
    return _wrap(_core.datediff(end, start))


def last_day(date: _ColumnName) -> Column:
    return _wrap(_core.last_day(date))


def length(col: _ColumnName) -> Column:
    return _wrap(_core.length(_argument(col)))


def octet_length(col: _ColumnName) -> Column:
    return _wrap(_core.octet_length(_argument(col)))


def upper(col: _ColumnName) -> Column:
    return _wrap(_core.upper(_argument(col)))


def lower(col: _ColumnName) -> Column:
    return _wrap(_core.lower(_argument(col)))


def trim(col: _ColumnName) -> Column:
    return _wrap(_core.trim(_argument(col)))


def year(col: _ColumnName) -> Column:
    return _wrap(_core.year(_argument(col)))


def month(col: _ColumnName) -> Column:
    return _wrap(_core.month(_argument(col)))


def dayofmonth(col: _ColumnName) -> Column:
    return _wrap(_core.dayofmonth(_argument(col)))


def dayofweek(col: _ColumnName) -> Column:
    return _wrap(_core.dayofweek(_argument(col)))


def dayofyear(col: _ColumnName) -> Column:
    return _wrap(_core.dayofyear(_argument(col)))


def quarter(col: _ColumnName) -> Column:
    return _wrap(_core.quarter(_argument(col)))


def weekofyear(col: _ColumnName) -> Column:
    return _wrap(_core.weekofyear(_argument(col)))


def hour(col: _ColumnName) -> Column:
    return _wrap(_core.hour(_argument(col)))


def minute(col: _ColumnName) -> Column:
    return _wrap(_core.minute(_argument(col)))


def second(col: _ColumnName) -> Column:
    return _wrap(_core.second(_argument(col)))


def date_trunc(format: str | _core.Column, timestamp: _ColumnName) -> Column:
    return _wrap(_core.date_trunc(format, _argument(timestamp)))


def date_format(date: _ColumnName, format: str | _core.Column) -> Column:
    return _wrap(_core.date_format(_argument(date), format))


def to_date(col: _ColumnName) -> Column:
    return _wrap(_core.to_date(_argument(col)))


def to_timestamp(col: _ColumnName) -> Column:
    return _wrap(_core.to_timestamp(_argument(col)))


def current_date() -> Column:
    return _wrap(_core.current_date())


def abs(col: _ColumnName) -> Column:
    return _wrap(_core.abs(_argument(col)))


def ceil(col: _ColumnName) -> Column:
    return _wrap(_core.ceil(_argument(col)))


ceiling = ceil


def floor(col: _ColumnName) -> Column:
    return _wrap(_core.floor(_argument(col)))


def round(col: _ColumnName, scale: int | _ColumnName = 0) -> Column:
    return _wrap(_core.round(_argument(col), scale))


def sqrt(col: _ColumnName) -> Column:
    return _wrap(_core.sqrt(_argument(col)))


def exp(col: _ColumnName) -> Column:
    return _wrap(_core.exp(_argument(col)))


def ln(col: _ColumnName) -> Column:
    return _wrap(_core.ln(_argument(col)))


log = ln


def log10(col: _ColumnName) -> Column:
    return _wrap(_core.log10(_argument(col)))


def log2(col: _ColumnName) -> Column:
    return _wrap(_core.log2(_argument(col)))


def sin(col: _ColumnName) -> Column:
    return _wrap(_core.sin(_argument(col)))


def cos(col: _ColumnName) -> Column:
    return _wrap(_core.cos(_argument(col)))


def tan(col: _ColumnName) -> Column:
    return _wrap(_core.tan(_argument(col)))


def sign(col: _ColumnName) -> Column:
    return _wrap(_core.sign(_argument(col)))


signum = sign


def nullif(col1: _ColumnName, col2: _ColumnName) -> Column:
    return _wrap(_core.nullif(_argument(col1), _argument(col2)))


def ifnull(col1: _ColumnName, col2: _ColumnName) -> Column:
    return _wrap(_core.ifnull(_argument(col1), _argument(col2)))


nvl = ifnull


def pow(col1: _ColumnName | _core.Scalar, col2: _ColumnName | _core.Scalar) -> Column:
    lhs = _argument(col1) if isinstance(col1, (str, _core.Column)) else lit(col1)
    rhs = _argument(col2) if isinstance(col2, (str, _core.Column)) else lit(col2)
    return _wrap(_core.pow(lhs, rhs))


power = pow


def mod(left: _ColumnName | _core.Scalar, right: _ColumnName | _core.Scalar) -> Column:
    lhs = _argument(left) if isinstance(left, (str, _core.Column)) else lit(left)
    rhs = _argument(right) if isinstance(right, (str, _core.Column)) else lit(right)
    return _wrap(_core.mod(lhs, rhs))


def greatest(*cols: _ColumnName) -> Column:
    return _wrap(_core.greatest(*(_argument(c) for c in cols)))


def least(*cols: _ColumnName) -> Column:
    return _wrap(_core.least(*(_argument(c) for c in cols)))


def ltrim(col: _ColumnName) -> Column:
    return _wrap(_core.ltrim(_argument(col)))


def rtrim(col: _ColumnName) -> Column:
    return _wrap(_core.rtrim(_argument(col)))


def reverse(col: _ColumnName) -> Column:
    return _wrap(_core.reverse(_argument(col)))


def initcap(col: _ColumnName) -> Column:
    return _wrap(_core.initcap(_argument(col)))


def replace(col: _ColumnName, search: str | _core.Column, replacement: str | _core.Column = "") -> Column:
    return _wrap(_core.replace(_argument(col), search, replacement))


def repeat(col: _ColumnName, n: int | _ColumnName) -> Column:
    return _wrap(_core.repeat(_argument(col), n))


def rlike(col: _ColumnName, pattern: str | _core.Column) -> Column:
    return _wrap(_core.rlike(_argument(col), pattern))


regexp_like = rlike


def regexp_replace(col: _ColumnName, pattern: str | _core.Column, replacement: str | _core.Column) -> Column:
    return _wrap(_core.regexp_replace(_argument(col), pattern, replacement))


def regexp_extract(col: _ColumnName, pattern: str | _core.Column, idx: int | _ColumnName = 1) -> Column:
    return _wrap(_core.regexp_extract(_argument(col), pattern, idx))


def split(col: _ColumnName, pattern: str | _core.Column, limit: int | _ColumnName = -1) -> Column:
    return _wrap(_core.split(_argument(col), pattern, limit))


def instr(str: _ColumnName, substr: str | _core.Column) -> Column:
    return _wrap(_core.instr(_argument(str), substr))


def locate(substr: str | _core.Column, str: _ColumnName, pos: int | _ColumnName = 1) -> Column:
    return _wrap(_core.locate(substr, _argument(str), pos))


def translate(srcCol: _ColumnName, matching: str | _core.Column, replace: str | _core.Column) -> Column:
    return _wrap(_core.translate(_argument(srcCol), matching, replace))


def struct(*cols: _ColumnName) -> Column:
    return _wrap(_core.struct(*(_argument(c) for c in cols)))


def named_struct(*cols: _ColumnName | _core.Scalar) -> Column:
    if len(cols) < 2 or len(cols) % 2 != 0:
        raise ValueError("named_struct requires an even positive number of name/value arguments")
    resolved: list[_core.Column] = []
    for i in range(0, len(cols), 2):
        key = cols[i]
        val = cols[i + 1]
        key_col = key if isinstance(key, _core.Column) else lit(key)
        val_col = _argument(val) if isinstance(val, (str, _core.Column)) else lit(val)
        resolved.extend((key_col, val_col))
    return _wrap(_core.named_struct(*resolved))


def array(*cols: _ColumnName) -> Column:
    return _wrap(_core.array(*(_argument(c) for c in cols)))


def create_map(*cols: _ColumnName) -> Column:
    return _wrap(_core.create_map(*(_argument(c) for c in cols)))


def when(condition: _core.Column, value: LiteralValue) -> Column:
    """Choose the value for a true condition. Chain when() branches before calling otherwise()."""
    return _wrap(_core.when(condition, lit(value)))


def current_timestamp() -> Column:
    return Column({"op": "currentTimestamp"}, "current_timestamp()")


@dataclass(frozen=True)
class _Ranking:
    fn: str

    def over(self, window: WindowSpec) -> Column:
        return _wrap(_core._RankingFunction(self.fn).over(window))


def row_number() -> _Ranking:
    return _Ranking("row_number")


def rank() -> _Ranking:
    return _Ranking("rank")


def dense_rank() -> _Ranking:
    return _Ranking("dense_rank")


def ta_call(
    name: str,
    columns: Sequence[_ColumnName],
    params: Sequence[int | float | ta.MAType | None] = (),
    *,
    window: WindowSpec | None = None,
) -> Column:
    return _wrap(ta.call(name, columns, params, window=window))


def ta_sma(col: _ColumnName, timeperiod: int = 30, *, window: WindowSpec | None = None) -> Column:
    return _wrap(ta.sma(col, timeperiod, window=window))


def ta_ema(col: _ColumnName, timeperiod: int = 30, *, window: WindowSpec | None = None) -> Column:
    return _wrap(ta.ema(col, timeperiod, window=window))


def ta_rsi(col: _ColumnName, timeperiod: int = 14, *, window: WindowSpec | None = None) -> Column:
    return _wrap(ta.rsi(col, timeperiod, window=window))


def ta_macd(
    col: _ColumnName,
    fastperiod: int = 12,
    slowperiod: int = 26,
    signalperiod: int = 9,
    *,
    window: WindowSpec | None = None,
) -> Column:
    return _wrap(ta.macd(col, fastperiod, slowperiod, signalperiod, window=window))


def ta_bbands(
    col: _ColumnName,
    timeperiod: int = 5,
    nbdevup: float = 2.0,
    nbdevdn: float = 2.0,
    matype: int | ta.MAType = ta.MAType.SMA,
    *,
    window: WindowSpec | None = None,
) -> Column:
    return _wrap(ta.bbands(col, timeperiod, nbdevup, nbdevdn, matype, window=window))


def ta_atr(
    high: _ColumnName,
    low: _ColumnName,
    close: _ColumnName,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> Column:
    return _wrap(ta.atr(high, low, close, timeperiod, window=window))


def ta_adx(
    high: _ColumnName,
    low: _ColumnName,
    close: _ColumnName,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> Column:
    return _wrap(ta.adx(high, low, close, timeperiod, window=window))


def ta_stoch(
    high: _ColumnName,
    low: _ColumnName,
    close: _ColumnName,
    fastk_period: int = 5,
    slowk_period: int = 3,
    slowk_matype: int | ta.MAType = ta.MAType.SMA,
    slowd_period: int = 3,
    slowd_matype: int | ta.MAType = ta.MAType.SMA,
    *,
    window: WindowSpec | None = None,
) -> Column:
    return _wrap(
        ta.stoch(high, low, close, fastk_period, slowk_period, slowk_matype, slowd_period, slowd_matype, window=window)
    )


_TA_INDICATOR_NAMES = frozenset(name.lower() for name in ta.INDICATOR_NAMES)


def __getattr__(name: str) -> Callable[..., Column]:
    if name.startswith("ta_"):
        target = name[3:]
        if target.lower() in _TA_INDICATOR_NAMES:
            fn = getattr(ta, target, None)
            if callable(fn):

                def _wrapped(*args: object, **kwargs: object) -> Column:
                    return _wrap(fn(*args, **kwargs))

                _wrapped.__name__ = name
                return _wrapped
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


@dataclass(frozen=True)
class _Distribution:
    function: _core._DistributionFunction

    def over(self, window: WindowSpec) -> Column:
        return _wrap(self.function.over(window))


def ntile(n: int) -> _Distribution:
    return _Distribution(_core.ntile(n))


def percent_rank() -> _Distribution:
    return _Distribution(_core.percent_rank())


def cume_dist() -> _Distribution:
    return _Distribution(_core.cume_dist())


@dataclass(frozen=True)
class _Offset:
    function: _core._OffsetFunction

    def over(self, window: WindowSpec) -> Column:
        return _wrap(self.function.over(window))


def _offset(function: str, column: _ColumnName, offset: int, default: _core.Scalar) -> _Offset:
    if isinstance(default, _core.Column):
        raise TypeError("Window default must be a literal value")
    return _Offset(_core._offset_function(function, _argument(column), offset, lit(default)))


def lag(col: _ColumnName, offset: int = 1, default: _core.Scalar = None) -> _Offset:
    """Return the value offset rows before the current row within its ordered partition."""
    return _offset("lag", col, offset, default)


def lead(col: _ColumnName, offset: int = 1, default: _core.Scalar = None) -> _Offset:
    """Return the value offset rows after the current row within its ordered partition."""
    return _offset("lead", col, offset, default)


def asc(column: _ColumnName) -> _core._SortKey:
    return _argument(column).asc()


def desc(column: _ColumnName) -> _core._SortKey:
    return _argument(column).desc()


def asc_nulls_first(column: _ColumnName) -> _core._SortKey:
    return _argument(column).asc_nulls_first()


def asc_nulls_last(column: _ColumnName) -> _core._SortKey:
    return _argument(column).asc_nulls_last()


def desc_nulls_first(column: _ColumnName) -> _core._SortKey:
    return _argument(column).desc_nulls_first()


def desc_nulls_last(column: _ColumnName) -> _core._SortKey:
    return _argument(column).desc_nulls_last()


def count(column: _ColumnName = "*") -> _core._Metric:
    if isinstance(column, str) and column == "*":
        return _core.count()
    return _core.count(_argument(column))


def count_distinct(column: _ColumnName) -> _core._Metric:
    """Count unique non-null values of a named column."""
    return _core.count_distinct(_argument(column))


countDistinct = count_distinct


def sum(column: _ColumnName) -> _core._Metric:
    return _core.sum(_argument(column))


def min(column: _ColumnName) -> _core._Metric:
    return _core.min(_argument(column))


def max(column: _ColumnName) -> _core._Metric:
    return _core.max(_argument(column))


def avg(column: _ColumnName) -> _core._Metric:
    return _core.avg(_argument(column))


mean = avg


def stddev(column: _ColumnName) -> _core._Metric:
    return _core.stddev(_argument(column))


stddev_samp = stddev


def stddev_pop(column: _ColumnName) -> _core._Metric:
    return _core.stddev_pop(_argument(column))


def variance(column: _ColumnName) -> _core._Metric:
    return _core.variance(_argument(column))


var_samp = variance


def var_pop(column: _ColumnName) -> _core._Metric:
    return _core.var_pop(_argument(column))


def first(column: _ColumnName) -> _core._Metric:
    return _core.first(_argument(column))


def last(column: _ColumnName) -> _core._Metric:
    return _core.last(_argument(column))


def collect_list(column: _ColumnName) -> _core._Metric:
    return _core.collect_list(_argument(column))


def collect_set(column: _ColumnName) -> _core._Metric:
    return _core.collect_set(_argument(column))


def approx_count_distinct(column: _ColumnName, rsd: float | None = None) -> _core._Metric:
    return _core.approx_count_distinct(_argument(column), rsd=rsd)


def median(column: _ColumnName) -> _core._Metric:
    return _core.median(_argument(column))


def min_by(value: _ColumnName, order: _ColumnName) -> _core._Metric:
    return _core.min_by(_argument(value), _argument(order))


def max_by(value: _ColumnName, order: _ColumnName) -> _core._Metric:
    return _core.max_by(_argument(value), _argument(order))


def window(
    timeColumn: _ColumnName,
    windowDuration: str,
    slideDuration: str | None = None,
    startTime: str | None = None,
) -> Column:
    return _wrap(_core.window(_argument(timeColumn), windowDuration, slideDuration, startTime))


__all__ = [
    "Column",
    "col",
    "column",
    "lit",
    "size",
    "cardinality",
    "array_size",
    "map_keys",
    "map_values",
    "explode",
    "explode_outer",
    "posexplode",
    "posexplode_outer",
    "inline",
    "inline_outer",
    "get",
    "element_at",
    "try_element_at",
    "coalesce",
    "nullif",
    "ifnull",
    "nvl",
    "concat",
    "struct",
    "named_struct",
    "array",
    "create_map",
    "isnan",
    "length",
    "octet_length",
    "upper",
    "lower",
    "trim",
    "ltrim",
    "rtrim",
    "reverse",
    "initcap",
    "replace",
    "repeat",
    "instr",
    "locate",
    "translate",
    "rlike",
    "regexp_like",
    "regexp_replace",
    "regexp_extract",
    "split",
    "abs",
    "ceil",
    "ceiling",
    "floor",
    "round",
    "sqrt",
    "exp",
    "ln",
    "log",
    "log10",
    "log2",
    "sin",
    "cos",
    "tan",
    "sign",
    "signum",
    "pow",
    "power",
    "mod",
    "greatest",
    "least",
    "partitioning",
    "bucket",
    "truncate",
    "years",
    "months",
    "days",
    "hours",
    "year",
    "month",
    "dayofmonth",
    "dayofweek",
    "dayofyear",
    "quarter",
    "weekofyear",
    "hour",
    "minute",
    "second",
    "date_trunc",
    "date_format",
    "to_date",
    "to_timestamp",
    "current_date",
    "window",
    "when",
    "current_timestamp",
    "row_number",
    "rank",
    "dense_rank",
    "ntile",
    "percent_rank",
    "cume_dist",
    "lag",
    "lead",
    "asc",
    "desc",
    "asc_nulls_first",
    "asc_nulls_last",
    "desc_nulls_first",
    "desc_nulls_last",
    "count",
    "count_distinct",
    "countDistinct",
    "approx_count_distinct",
    "sum",
    "min",
    "max",
    "avg",
    "mean",
    "median",
    "stddev",
    "stddev_samp",
    "stddev_pop",
    "variance",
    "var_samp",
    "var_pop",
    "first",
    "last",
    "collect_list",
    "collect_set",
    "min_by",
    "max_by",
    "ta",
    "ta_call",
    "ta_sma",
    "ta_ema",
    "ta_rsi",
    "ta_macd",
    "ta_bbands",
    "ta_atr",
    "ta_adx",
    "ta_stoch",
]
