"""Pure-C# TA-Lib technical analysis indicators executed inside RePark's Arrow window engine."""

from __future__ import annotations

import math
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import IntEnum
from typing import TYPE_CHECKING, Generic, TypeVar

from . import functions as F

if TYPE_CHECKING:
    from .window import WindowSpec


_ColT = TypeVar("_ColT", bound=F.Column, covariant=True)


class MAType(IntEnum):
    """TA-Lib moving average types."""

    SMA = 0
    EMA = 1
    WMA = 2
    DEMA = 3
    TEMA = 4
    TRIMA = 5
    KAMA = 6
    MAMA = 7
    T3 = 8


_ColArg = str | F.Column
_NumParam = int | float | MAType | None


@dataclass(frozen=True)
class IndicatorInfo:
    name: str
    group: str
    inputs: tuple[str, ...]
    outputs: tuple[str, ...]


def _col_name(value: _ColArg) -> str:
    return F._column_name(value)


def _param_value(value: _NumParam) -> int | float | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise TypeError("TA-Lib parameters must be numeric or MAType, not bool")
    if isinstance(value, MAType):
        return int(value)
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"TA-Lib parameter must be finite, got {value!r}")
        return value
    raise TypeError(f"Unsupported TA-Lib parameter value: {value!r}")


def _ta_column(
    indicator: str,
    columns: Sequence[_ColArg],
    params: Sequence[_NumParam] = (),
    window: WindowSpec | None = None,
) -> F.Column:
    col_names = [_col_name(c) for c in columns]
    wire_params = [_param_value(p) for p in params]
    spec: dict[str, object] = {
        "fn": "ta",
        "indicator": indicator.upper(),
        "columns": col_names,
        "params": wire_params,
        "partition": [],
        "order": [],
    }
    label_args = ", ".join([*col_names, *(str(p) for p in wire_params if p is not None)])
    col = F.Column({"window": spec}, f"{indicator.lower()}({label_args})")
    return col.over(window) if window is not None else col


def call(
    name: str,
    columns: Sequence[_ColArg],
    params: Sequence[_NumParam] = (),
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    """Invoke any registered TA-Lib indicator by name."""
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Indicator name must be a non-empty string")
    return _ta_column(name.strip().upper(), columns, params, window)


# ---------------------------------------------------------------------------
# Overlap Studies (18)
# ---------------------------------------------------------------------------


def sma(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("SMA", (real,), (timeperiod,), window)


def ema(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("EMA", (real,), (timeperiod,), window)


def wma(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("WMA", (real,), (timeperiod,), window)


def dema(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("DEMA", (real,), (timeperiod,), window)


def tema(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("TEMA", (real,), (timeperiod,), window)


def trima(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("TRIMA", (real,), (timeperiod,), window)


def kama(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("KAMA", (real,), (timeperiod,), window)


def mama(
    real: _ColArg,
    fastlimit: float = 0.5,
    slowlimit: float = 0.05,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("MAMA", (real,), (fastlimit, slowlimit), window)


def t3(
    real: _ColArg,
    timeperiod: int = 5,
    vfactor: float = 0.7,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("T3", (real,), (timeperiod, vfactor), window)


def ma(
    real: _ColArg,
    timeperiod: int = 30,
    matype: int | MAType = MAType.SMA,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("MA", (real,), (timeperiod, matype), window)


def mavp(
    real: _ColArg,
    periods: _ColArg,
    minperiod: int = 2,
    maxperiod: int = 30,
    matype: int | MAType = MAType.SMA,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("MAVP", (real, periods), (minperiod, maxperiod, matype), window)


def bbands(
    real: _ColArg,
    timeperiod: int = 5,
    nbdevup: float = 2.0,
    nbdevdn: float = 2.0,
    matype: int | MAType = MAType.SMA,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("BBANDS", (real,), (timeperiod, nbdevup, nbdevdn, matype), window)


def midpoint(real: _ColArg, timeperiod: int = 14, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("MIDPOINT", (real,), (timeperiod,), window)


def midprice(
    high: _ColArg,
    low: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("MIDPRICE", (high, low), (timeperiod,), window)


def sar(
    high: _ColArg,
    low: _ColArg,
    acceleration: float = 0.02,
    maximum: float = 0.2,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("SAR", (high, low), (acceleration, maximum), window)


def sarext(
    high: _ColArg,
    low: _ColArg,
    startvalue: float = 0.0,
    offsetonreverse: float = 0.0,
    accelerationinitlong: float = 0.02,
    accelerationlong: float = 0.02,
    accelerationmaxlong: float = 0.2,
    accelerationinitshort: float = 0.02,
    accelerationshort: float = 0.02,
    accelerationmaxshort: float = 0.2,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column(
        "SAREXT",
        (high, low),
        (
            startvalue,
            offsetonreverse,
            accelerationinitlong,
            accelerationlong,
            accelerationmaxlong,
            accelerationinitshort,
            accelerationshort,
            accelerationmaxshort,
        ),
        window,
    )


def ht_trendline(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("HT_TRENDLINE", (real,), (), window)


def accbands(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    timeperiod: int = 20,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("ACCBANDS", (high, low, close), (timeperiod,), window)


# ---------------------------------------------------------------------------
# Price Transform & AVGDEV (5)
# ---------------------------------------------------------------------------


def avgprice(
    open: _ColArg,
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("AVGPRICE", (open, high, low, close), (), window)


def medprice(high: _ColArg, low: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("MEDPRICE", (high, low), (), window)


def typprice(high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("TYPPRICE", (high, low, close), (), window)


def wclprice(high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("WCLPRICE", (high, low, close), (), window)


def avgdev(real: _ColArg, timeperiod: int = 14, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("AVGDEV", (real,), (timeperiod,), window)


# ---------------------------------------------------------------------------
# Momentum Indicators (31)
# ---------------------------------------------------------------------------


def adx(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("ADX", (high, low, close), (timeperiod,), window)


def adxr(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("ADXR", (high, low, close), (timeperiod,), window)


def apo(
    real: _ColArg,
    fastperiod: int = 12,
    slowperiod: int = 26,
    matype: int | MAType = MAType.SMA,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("APO", (real,), (fastperiod, slowperiod, matype), window)


def aroon(
    high: _ColArg,
    low: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("AROON", (high, low), (timeperiod,), window)


def aroonosc(
    high: _ColArg,
    low: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("AROONOSC", (high, low), (timeperiod,), window)


def bop(
    open: _ColArg,
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("BOP", (open, high, low, close), (), window)


def cci(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("CCI", (high, low, close), (timeperiod,), window)


def cmo(real: _ColArg, timeperiod: int = 14, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("CMO", (real,), (timeperiod,), window)


def dx(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("DX", (high, low, close), (timeperiod,), window)


def imi(
    open: _ColArg,
    close: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("IMI", (open, close), (timeperiod,), window)


def macd(
    real: _ColArg,
    fastperiod: int = 12,
    slowperiod: int = 26,
    signalperiod: int = 9,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("MACD", (real,), (fastperiod, slowperiod, signalperiod), window)


def macdext(
    real: _ColArg,
    fastperiod: int = 12,
    fastmatype: int | MAType = MAType.SMA,
    slowperiod: int = 26,
    slowmatype: int | MAType = MAType.SMA,
    signalperiod: int = 9,
    signalmatype: int | MAType = MAType.SMA,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column(
        "MACDEXT",
        (real,),
        (fastperiod, fastmatype, slowperiod, slowmatype, signalperiod, signalmatype),
        window,
    )


def macdfix(real: _ColArg, signalperiod: int = 9, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("MACDFIX", (real,), (signalperiod,), window)


def mfi(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    volume: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("MFI", (high, low, close, volume), (timeperiod,), window)


def minus_di(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("MINUS_DI", (high, low, close), (timeperiod,), window)


def minus_dm(
    high: _ColArg,
    low: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("MINUS_DM", (high, low), (timeperiod,), window)


def mom(real: _ColArg, timeperiod: int = 10, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("MOM", (real,), (timeperiod,), window)


def plus_di(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("PLUS_DI", (high, low, close), (timeperiod,), window)


def plus_dm(
    high: _ColArg,
    low: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("PLUS_DM", (high, low), (timeperiod,), window)


def ppo(
    real: _ColArg,
    fastperiod: int = 12,
    slowperiod: int = 26,
    matype: int | MAType = MAType.SMA,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("PPO", (real,), (fastperiod, slowperiod, matype), window)


def roc(real: _ColArg, timeperiod: int = 10, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("ROC", (real,), (timeperiod,), window)


def rocp(real: _ColArg, timeperiod: int = 10, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("ROCP", (real,), (timeperiod,), window)


def rocr(real: _ColArg, timeperiod: int = 10, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("ROCR", (real,), (timeperiod,), window)


def rocr100(real: _ColArg, timeperiod: int = 10, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("ROCR100", (real,), (timeperiod,), window)


def rsi(real: _ColArg, timeperiod: int = 14, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("RSI", (real,), (timeperiod,), window)


def stoch(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    fastk_period: int = 5,
    slowk_period: int = 3,
    slowk_matype: int | MAType = MAType.SMA,
    slowd_period: int = 3,
    slowd_matype: int | MAType = MAType.SMA,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column(
        "STOCH",
        (high, low, close),
        (fastk_period, slowk_period, slowk_matype, slowd_period, slowd_matype),
        window,
    )


def stochf(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    fastk_period: int = 5,
    fastd_period: int = 3,
    fastd_matype: int | MAType = MAType.SMA,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("STOCHF", (high, low, close), (fastk_period, fastd_period, fastd_matype), window)


def stochrsi(
    real: _ColArg,
    timeperiod: int = 14,
    fastk_period: int = 5,
    fastd_period: int = 3,
    fastd_matype: int | MAType = MAType.SMA,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("STOCHRSI", (real,), (timeperiod, fastk_period, fastd_period, fastd_matype), window)


def trix(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("TRIX", (real,), (timeperiod,), window)


def ultosc(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    timeperiod1: int = 7,
    timeperiod2: int = 14,
    timeperiod3: int = 28,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("ULTOSC", (high, low, close), (timeperiod1, timeperiod2, timeperiod3), window)


def willr(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("WILLR", (high, low, close), (timeperiod,), window)


# ---------------------------------------------------------------------------
# Volume & Volatility Indicators (6)
# ---------------------------------------------------------------------------


def ad(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    volume: _ColArg,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("AD", (high, low, close, volume), (), window)


def adosc(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    volume: _ColArg,
    fastperiod: int = 3,
    slowperiod: int = 10,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("ADOSC", (high, low, close, volume), (fastperiod, slowperiod), window)


def obv(real: _ColArg, volume: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("OBV", (real, volume), (), window)


def atr(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("ATR", (high, low, close), (timeperiod,), window)


def natr(
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    timeperiod: int = 14,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("NATR", (high, low, close), (timeperiod,), window)


def trange(high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("TRANGE", (high, low, close), (), window)


# ---------------------------------------------------------------------------
# Cycle Indicators (5)
# ---------------------------------------------------------------------------


def ht_dcperiod(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("HT_DCPERIOD", (real,), (), window)


def ht_dcphase(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("HT_DCPHASE", (real,), (), window)


def ht_phasor(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("HT_PHASOR", (real,), (), window)


def ht_sine(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("HT_SINE", (real,), (), window)


def ht_trendmode(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("HT_TRENDMODE", (real,), (), window)


# ---------------------------------------------------------------------------
# Statistic Functions (9)
# ---------------------------------------------------------------------------


def beta(
    real0: _ColArg,
    real1: _ColArg,
    timeperiod: int = 5,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("BETA", (real0, real1), (timeperiod,), window)


def correl(
    real0: _ColArg,
    real1: _ColArg,
    timeperiod: int = 30,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("CORREL", (real0, real1), (timeperiod,), window)


def linearreg(real: _ColArg, timeperiod: int = 14, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("LINEARREG", (real,), (timeperiod,), window)


def linearreg_angle(real: _ColArg, timeperiod: int = 14, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("LINEARREG_ANGLE", (real,), (timeperiod,), window)


def linearreg_intercept(real: _ColArg, timeperiod: int = 14, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("LINEARREG_INTERCEPT", (real,), (timeperiod,), window)


def linearreg_slope(real: _ColArg, timeperiod: int = 14, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("LINEARREG_SLOPE", (real,), (timeperiod,), window)


def stddev(
    real: _ColArg,
    timeperiod: int = 5,
    nbdev: float = 1.0,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("STDDEV", (real,), (timeperiod, nbdev), window)


def tsf(real: _ColArg, timeperiod: int = 14, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("TSF", (real,), (timeperiod,), window)


def var(
    real: _ColArg,
    timeperiod: int = 5,
    nbdev: float = 1.0,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _ta_column("VAR", (real,), (timeperiod, nbdev), window)


# ---------------------------------------------------------------------------
# Math Operators (11) & Math Transforms (15)
# ---------------------------------------------------------------------------


def add(real0: _ColArg, real1: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("ADD", (real0, real1), (), window)


def div(real0: _ColArg, real1: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("DIV", (real0, real1), (), window)


def max(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("MAX", (real,), (timeperiod,), window)


def maxindex(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("MAXINDEX", (real,), (timeperiod,), window)


def min(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("MIN", (real,), (timeperiod,), window)


def minindex(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("MININDEX", (real,), (timeperiod,), window)


def minmax(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("MINMAX", (real,), (timeperiod,), window)


def minmaxindex(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("MINMAXINDEX", (real,), (timeperiod,), window)


def mult(real0: _ColArg, real1: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("MULT", (real0, real1), (), window)


def sub(real0: _ColArg, real1: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("SUB", (real0, real1), (), window)


def sum(real: _ColArg, timeperiod: int = 30, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("SUM", (real,), (timeperiod,), window)


def acos(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("ACOS", (real,), (), window)


def asin(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("ASIN", (real,), (), window)


def atan(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("ATAN", (real,), (), window)


def ceil(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("CEIL", (real,), (), window)


def cos(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("COS", (real,), (), window)


def cosh(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("COSH", (real,), (), window)


def exp(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("EXP", (real,), (), window)


def floor(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("FLOOR", (real,), (), window)


def ln(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("LN", (real,), (), window)


def log10(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("LOG10", (real,), (), window)


def sin(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("SIN", (real,), (), window)


def sinh(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("SINH", (real,), (), window)


def sqrt(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("SQRT", (real,), (), window)


def tan(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("TAN", (real,), (), window)


def tanh(real: _ColArg, *, window: WindowSpec | None = None) -> F.Column:
    return _ta_column("TANH", (real,), (), window)


# ---------------------------------------------------------------------------
# Candlestick Pattern Recognition (61)
# ---------------------------------------------------------------------------


def _cdl(
    name: str,
    open: _ColArg,
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    penetration: float | None = None,
    window: WindowSpec | None = None,
) -> F.Column:
    params: tuple[_NumParam, ...] = () if penetration is None else (penetration,)
    return _ta_column(name, (open, high, low, close), params, window)


def cdl2crows(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDL2CROWS", open, high, low, close, window=window)


def cdl3blackcrows(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDL3BLACKCROWS", open, high, low, close, window=window)


def cdl3inside(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDL3INSIDE", open, high, low, close, window=window)


def cdl3linestrike(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDL3LINESTRIKE", open, high, low, close, window=window)


def cdl3outside(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDL3OUTSIDE", open, high, low, close, window=window)


def cdl3starsinsouth(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDL3STARSINSOUTH", open, high, low, close, window=window)


def cdl3whitesoldiers(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDL3WHITESOLDIERS", open, high, low, close, window=window)


def cdlabandonedbaby(
    open: _ColArg,
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    penetration: float = 0.3,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _cdl("CDLABANDONEDBABY", open, high, low, close, penetration, window=window)


def cdladvanceblock(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLADVANCEBLOCK", open, high, low, close, window=window)


def cdlbelthold(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLBELTHOLD", open, high, low, close, window=window)


def cdlbreakaway(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLBREAKAWAY", open, high, low, close, window=window)


def cdlclosingmarubozu(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLCLOSINGMARUBOZU", open, high, low, close, window=window)


def cdlconcealbabyswall(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLCONCEALBABYSWALL", open, high, low, close, window=window)


def cdlcounterattack(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLCOUNTERATTACK", open, high, low, close, window=window)


def cdldarkcloudcover(
    open: _ColArg,
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    penetration: float = 0.5,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _cdl("CDLDARKCLOUDCOVER", open, high, low, close, penetration, window=window)


def cdldoji(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLDOJI", open, high, low, close, window=window)


def cdldojistar(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLDOJISTAR", open, high, low, close, window=window)


def cdldragonflydoji(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLDRAGONFLYDOJI", open, high, low, close, window=window)


def cdlengulfing(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLENGULFING", open, high, low, close, window=window)


def cdleveningdojistar(
    open: _ColArg,
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    penetration: float = 0.3,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _cdl("CDLEVENINGDOJISTAR", open, high, low, close, penetration, window=window)


def cdleveningstar(
    open: _ColArg,
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    penetration: float = 0.3,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _cdl("CDLEVENINGSTAR", open, high, low, close, penetration, window=window)


def cdlgapsidesidewhite(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLGAPSIDESIDEWHITE", open, high, low, close, window=window)


def cdlgravestonedoji(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLGRAVESTONEDOJI", open, high, low, close, window=window)


def cdlhammer(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLHAMMER", open, high, low, close, window=window)


def cdlhangingman(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLHANGINGMAN", open, high, low, close, window=window)


def cdlharami(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLHARAMI", open, high, low, close, window=window)


def cdlharamicross(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLHARAMICROSS", open, high, low, close, window=window)


def cdlhighwave(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLHIGHWAVE", open, high, low, close, window=window)


def cdlhikkake(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLHIKKAKE", open, high, low, close, window=window)


def cdlhikkakemod(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLHIKKAKEMOD", open, high, low, close, window=window)


def cdlhomingpigeon(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLHOMINGPIGEON", open, high, low, close, window=window)


def cdlidentical3crows(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLIDENTICAL3CROWS", open, high, low, close, window=window)


def cdlinneck(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLINNECK", open, high, low, close, window=window)


def cdlinvertedhammer(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLINVERTEDHAMMER", open, high, low, close, window=window)


def cdlkicking(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLKICKING", open, high, low, close, window=window)


def cdlkickingbylength(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLKICKINGBYLENGTH", open, high, low, close, window=window)


def cdlladderbottom(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLLADDERBOTTOM", open, high, low, close, window=window)


def cdllongleggeddoji(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLLONGLEGGEDDOJI", open, high, low, close, window=window)


def cdllongline(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLLONGLINE", open, high, low, close, window=window)


def cdlmarubozu(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLMARUBOZU", open, high, low, close, window=window)


def cdlmatchinglow(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLMATCHINGLOW", open, high, low, close, window=window)


def cdlmathold(
    open: _ColArg,
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    penetration: float = 0.5,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _cdl("CDLMATHOLD", open, high, low, close, penetration, window=window)


def cdlmorningdojistar(
    open: _ColArg,
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    penetration: float = 0.3,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _cdl("CDLMORNINGDOJISTAR", open, high, low, close, penetration, window=window)


def cdlmorningstar(
    open: _ColArg,
    high: _ColArg,
    low: _ColArg,
    close: _ColArg,
    penetration: float = 0.3,
    *,
    window: WindowSpec | None = None,
) -> F.Column:
    return _cdl("CDLMORNINGSTAR", open, high, low, close, penetration, window=window)


def cdlonneck(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLONNECK", open, high, low, close, window=window)


def cdlpiercing(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLPIERCING", open, high, low, close, window=window)


def cdlrickshawman(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLRICKSHAWMAN", open, high, low, close, window=window)


def cdlrisefall3methods(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLRISEFALL3METHODS", open, high, low, close, window=window)


def cdlseparatinglines(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLSEPARATINGLINES", open, high, low, close, window=window)


def cdlshootingstar(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLSHOOTINGSTAR", open, high, low, close, window=window)


def cdlshortline(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLSHORTLINE", open, high, low, close, window=window)


def cdlspinningtop(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLSPINNINGTOP", open, high, low, close, window=window)


def cdlstalledpattern(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLSTALLEDPATTERN", open, high, low, close, window=window)


def cdlsticksandwich(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLSTICKSANDWICH", open, high, low, close, window=window)


def cdltakuri(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLTAKURI", open, high, low, close, window=window)


def cdltasukigap(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLTASUKIGAP", open, high, low, close, window=window)


def cdlthrusting(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLTHRUSTING", open, high, low, close, window=window)


def cdltristar(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLTRISTAR", open, high, low, close, window=window)


def cdlunique3river(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLUNIQUE3RIVER", open, high, low, close, window=window)


def cdlupsidegap2crows(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLUPSIDEGAP2CROWS", open, high, low, close, window=window)


def cdlxsidegap3methods(
    open: _ColArg, high: _ColArg, low: _ColArg, close: _ColArg, *, window: WindowSpec | None = None
) -> F.Column:
    return _cdl("CDLXSIDEGAP3METHODS", open, high, low, close, window=window)


CDL2CROWS, CDL3BLACKCROWS, CDL3INSIDE, CDL3LINESTRIKE, CDL3OUTSIDE = (
    cdl2crows,
    cdl3blackcrows,
    cdl3inside,
    cdl3linestrike,
    cdl3outside,
)
CDL3STARSINSOUTH, CDL3WHITESOLDIERS, CDLABANDONEDBABY, CDLADVANCEBLOCK, CDLBELTHOLD = (
    cdl3starsinsouth,
    cdl3whitesoldiers,
    cdlabandonedbaby,
    cdladvanceblock,
    cdlbelthold,
)
CDLBREAKAWAY, CDLCLOSINGMARUBOZU, CDLCONCEALBABYSWALL, CDLCOUNTERATTACK, CDLDARKCLOUDCOVER = (
    cdlbreakaway,
    cdlclosingmarubozu,
    cdlconcealbabyswall,
    cdlcounterattack,
    cdldarkcloudcover,
)
CDLDOJI, CDLDOJISTAR, CDLDRAGONFLYDOJI, CDLENGULFING, CDLEVENINGDOJISTAR = (
    cdldoji,
    cdldojistar,
    cdldragonflydoji,
    cdlengulfing,
    cdleveningdojistar,
)
CDLEVENINGSTAR, CDLGAPSIDESIDEWHITE, CDLGRAVESTONEDOJI, CDLHAMMER, CDLHANGINGMAN = (
    cdleveningstar,
    cdlgapsidesidewhite,
    cdlgravestonedoji,
    cdlhammer,
    cdlhangingman,
)
CDLHARAMI, CDLHARAMICROSS, CDLHIGHWAVE, CDLHIKKAKE, CDLHIKKAKEMOD = (
    cdlharami,
    cdlharamicross,
    cdlhighwave,
    cdlhikkake,
    cdlhikkakemod,
)
CDLHOMINGPIGEON, CDLIDENTICAL3CROWS, CDLINNECK, CDLINVERTEDHAMMER, CDLKICKING = (
    cdlhomingpigeon,
    cdlidentical3crows,
    cdlinneck,
    cdlinvertedhammer,
    cdlkicking,
)
CDLKICKINGBYLENGTH, CDLLADDERBOTTOM, CDLLONGLEGGEDDOJI, CDLLONGLINE, CDLMARUBOZU = (
    cdlkickingbylength,
    cdlladderbottom,
    cdllongleggeddoji,
    cdllongline,
    cdlmarubozu,
)
CDLMATCHINGLOW, CDLMATHOLD, CDLMORNINGDOJISTAR, CDLMORNINGSTAR, CDLONNECK = (
    cdlmatchinglow,
    cdlmathold,
    cdlmorningdojistar,
    cdlmorningstar,
    cdlonneck,
)
CDLPIERCING, CDLRICKSHAWMAN, CDLRISEFALL3METHODS, CDLSEPARATINGLINES, CDLSHOOTINGSTAR = (
    cdlpiercing,
    cdlrickshawman,
    cdlrisefall3methods,
    cdlseparatinglines,
    cdlshootingstar,
)
CDLSHORTLINE, CDLSPINNINGTOP, CDLSTALLEDPATTERN, CDLSTICKSANDWICH, CDLTAKURI = (
    cdlshortline,
    cdlspinningtop,
    cdlstalledpattern,
    cdlsticksandwich,
    cdltakuri,
)
CDLTASUKIGAP, CDLTHRUSTING, CDLTRISTAR, CDLUNIQUE3RIVER, CDLUPSIDEGAP2CROWS, CDLXSIDEGAP3METHODS = (
    cdltasukigap,
    cdlthrusting,
    cdltristar,
    cdlunique3river,
    cdlupsidegap2crows,
    cdlxsidegap3methods,
)


# Uppercase TA-Lib aliases
SMA, EMA, WMA, DEMA, TEMA, TRIMA, KAMA, MAMA, T3, MA, MAVP = (
    sma,
    ema,
    wma,
    dema,
    tema,
    trima,
    kama,
    mama,
    t3,
    ma,
    mavp,
)
BBANDS, MIDPOINT, MIDPRICE, SAR, SAREXT, HT_TRENDLINE, ACCBANDS = (
    bbands,
    midpoint,
    midprice,
    sar,
    sarext,
    ht_trendline,
    accbands,
)
AVGPRICE, MEDPRICE, TYPPRICE, WCLPRICE, AVGDEV = avgprice, medprice, typprice, wclprice, avgdev
ADX, ADXR, APO, AROON, AROONOSC, BOP, CCI, CMO, DX, IMI = adx, adxr, apo, aroon, aroonosc, bop, cci, cmo, dx, imi
MACD, MACDEXT, MACDFIX, MFI, MINUS_DI, MINUS_DM, MOM, PLUS_DI, PLUS_DM, PPO = (
    macd,
    macdext,
    macdfix,
    mfi,
    minus_di,
    minus_dm,
    mom,
    plus_di,
    plus_dm,
    ppo,
)
ROC, ROCP, ROCR, ROCR100, RSI, STOCH, STOCHF, STOCHRSI, TRIX, ULTOSC, WILLR = (
    roc,
    rocp,
    rocr,
    rocr100,
    rsi,
    stoch,
    stochf,
    stochrsi,
    trix,
    ultosc,
    willr,
)
AD, ADOSC, OBV, ATR, NATR, TRANGE = ad, adosc, obv, atr, natr, trange
HT_DCPERIOD, HT_DCPHASE, HT_PHASOR, HT_SINE, HT_TRENDMODE = (ht_dcperiod, ht_dcphase, ht_phasor, ht_sine, ht_trendmode)
BETA, CORREL, LINEARREG, LINEARREG_ANGLE, LINEARREG_INTERCEPT, LINEARREG_SLOPE, STDDEV, TSF, VAR = (
    beta,
    correl,
    linearreg,
    linearreg_angle,
    linearreg_intercept,
    linearreg_slope,
    stddev,
    tsf,
    var,
)
ADD, DIV, MAX, MAXINDEX, MIN, MININDEX, MINMAX, MINMAXINDEX, MULT, SUB, SUM = (
    add,
    div,
    max,
    maxindex,
    min,
    minindex,
    minmax,
    minmaxindex,
    mult,
    sub,
    sum,
)
ACOS, ASIN, ATAN, CEIL, COS, COSH, EXP, FLOOR, LN, LOG10, SIN, SINH, SQRT, TAN, TANH = (
    acos,
    asin,
    atan,
    ceil,
    cos,
    cosh,
    exp,
    floor,
    ln,
    log10,
    sin,
    sinh,
    sqrt,
    tan,
    tanh,
)

INDICATOR_NAMES: tuple[str, ...] = (
    "SMA",
    "EMA",
    "WMA",
    "DEMA",
    "TEMA",
    "TRIMA",
    "KAMA",
    "MAMA",
    "T3",
    "MA",
    "MAVP",
    "BBANDS",
    "MIDPOINT",
    "MIDPRICE",
    "SAR",
    "SAREXT",
    "HT_TRENDLINE",
    "ACCBANDS",
    "AVGPRICE",
    "MEDPRICE",
    "TYPPRICE",
    "WCLPRICE",
    "AVGDEV",
    "ADX",
    "ADXR",
    "APO",
    "AROON",
    "AROONOSC",
    "BOP",
    "CCI",
    "CMO",
    "DX",
    "IMI",
    "MACD",
    "MACDEXT",
    "MACDFIX",
    "MFI",
    "MINUS_DI",
    "MINUS_DM",
    "MOM",
    "PLUS_DI",
    "PLUS_DM",
    "PPO",
    "ROC",
    "ROCP",
    "ROCR",
    "ROCR100",
    "RSI",
    "STOCH",
    "STOCHF",
    "STOCHRSI",
    "TRIX",
    "ULTOSC",
    "WILLR",
    "AD",
    "ADOSC",
    "OBV",
    "ATR",
    "NATR",
    "TRANGE",
    "HT_DCPERIOD",
    "HT_DCPHASE",
    "HT_PHASOR",
    "HT_SINE",
    "HT_TRENDMODE",
    "BETA",
    "CORREL",
    "LINEARREG",
    "LINEARREG_ANGLE",
    "LINEARREG_INTERCEPT",
    "LINEARREG_SLOPE",
    "STDDEV",
    "TSF",
    "VAR",
    "ADD",
    "DIV",
    "MAX",
    "MAXINDEX",
    "MIN",
    "MININDEX",
    "MINMAX",
    "MINMAXINDEX",
    "MULT",
    "SUB",
    "SUM",
    "ACOS",
    "ASIN",
    "ATAN",
    "CEIL",
    "COS",
    "COSH",
    "EXP",
    "FLOOR",
    "LN",
    "LOG10",
    "SIN",
    "SINH",
    "SQRT",
    "TAN",
    "TANH",
    "CDL2CROWS",
    "CDL3BLACKCROWS",
    "CDL3INSIDE",
    "CDL3LINESTRIKE",
    "CDL3OUTSIDE",
    "CDL3STARSINSOUTH",
    "CDL3WHITESOLDIERS",
    "CDLABANDONEDBABY",
    "CDLADVANCEBLOCK",
    "CDLBELTHOLD",
    "CDLBREAKAWAY",
    "CDLCLOSINGMARUBOZU",
    "CDLCONCEALBABYSWALL",
    "CDLCOUNTERATTACK",
    "CDLDARKCLOUDCOVER",
    "CDLDOJI",
    "CDLDOJISTAR",
    "CDLDRAGONFLYDOJI",
    "CDLENGULFING",
    "CDLEVENINGDOJISTAR",
    "CDLEVENINGSTAR",
    "CDLGAPSIDESIDEWHITE",
    "CDLGRAVESTONEDOJI",
    "CDLHAMMER",
    "CDLHANGINGMAN",
    "CDLHARAMI",
    "CDLHARAMICROSS",
    "CDLHIGHWAVE",
    "CDLHIKKAKE",
    "CDLHIKKAKEMOD",
    "CDLHOMINGPIGEON",
    "CDLIDENTICAL3CROWS",
    "CDLINNECK",
    "CDLINVERTEDHAMMER",
    "CDLKICKING",
    "CDLKICKINGBYLENGTH",
    "CDLLADDERBOTTOM",
    "CDLLONGLEGGEDDOJI",
    "CDLLONGLINE",
    "CDLMARUBOZU",
    "CDLMATCHINGLOW",
    "CDLMATHOLD",
    "CDLMORNINGDOJISTAR",
    "CDLMORNINGSTAR",
    "CDLONNECK",
    "CDLPIERCING",
    "CDLRICKSHAWMAN",
    "CDLRISEFALL3METHODS",
    "CDLSEPARATINGLINES",
    "CDLSHOOTINGSTAR",
    "CDLSHORTLINE",
    "CDLSPINNINGTOP",
    "CDLSTALLEDPATTERN",
    "CDLSTICKSANDWICH",
    "CDLTAKURI",
    "CDLTASUKIGAP",
    "CDLTHRUSTING",
    "CDLTRISTAR",
    "CDLUNIQUE3RIVER",
    "CDLUPSIDEGAP2CROWS",
    "CDLXSIDEGAP3METHODS",
)


def list_indicators() -> tuple[str, ...]:
    """Return all registered TA-Lib indicator names."""
    return INDICATOR_NAMES


class _TaNamespace(Generic[_ColT]):
    """Fluent single-series technical analysis namespace exposed as `Column.ta`."""

    def __init__(self, column: F.Column, wrap: Callable[[F.Column], _ColT]) -> None:
        self._col = column
        self._wrap = wrap

    def sma(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(sma(self._col, timeperiod, window=window))

    def ema(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(ema(self._col, timeperiod, window=window))

    def wma(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(wma(self._col, timeperiod, window=window))

    def dema(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(dema(self._col, timeperiod, window=window))

    def tema(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(tema(self._col, timeperiod, window=window))

    def trima(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(trima(self._col, timeperiod, window=window))

    def kama(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(kama(self._col, timeperiod, window=window))

    def mama(self, fastlimit: float = 0.5, slowlimit: float = 0.05, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(mama(self._col, fastlimit, slowlimit, window=window))

    def t3(self, timeperiod: int = 5, vfactor: float = 0.7, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(t3(self._col, timeperiod, vfactor, window=window))

    def ma(self, timeperiod: int = 30, matype: int | MAType = MAType.SMA, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(ma(self._col, timeperiod, matype, window=window))

    def bbands(
        self,
        timeperiod: int = 5,
        nbdevup: float = 2.0,
        nbdevdn: float = 2.0,
        matype: int | MAType = MAType.SMA,
        *,
        window: WindowSpec | None = None,
    ) -> _ColT:
        return self._wrap(bbands(self._col, timeperiod, nbdevup, nbdevdn, matype, window=window))

    def midpoint(self, timeperiod: int = 14, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(midpoint(self._col, timeperiod, window=window))

    def ht_trendline(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(ht_trendline(self._col, window=window))

    def avgdev(self, timeperiod: int = 14, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(avgdev(self._col, timeperiod, window=window))

    def rsi(self, timeperiod: int = 14, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(rsi(self._col, timeperiod, window=window))

    def macd(
        self,
        fastperiod: int = 12,
        slowperiod: int = 26,
        signalperiod: int = 9,
        *,
        window: WindowSpec | None = None,
    ) -> _ColT:
        return self._wrap(macd(self._col, fastperiod, slowperiod, signalperiod, window=window))

    def macdext(
        self,
        fastperiod: int = 12,
        fastmatype: int | MAType = MAType.SMA,
        slowperiod: int = 26,
        slowmatype: int | MAType = MAType.SMA,
        signalperiod: int = 9,
        signalmatype: int | MAType = MAType.SMA,
        *,
        window: WindowSpec | None = None,
    ) -> _ColT:
        return self._wrap(
            macdext(
                self._col,
                fastperiod,
                fastmatype,
                slowperiod,
                slowmatype,
                signalperiod,
                signalmatype,
                window=window,
            )
        )

    def macdfix(self, signalperiod: int = 9, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(macdfix(self._col, signalperiod, window=window))

    def mom(self, timeperiod: int = 10, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(mom(self._col, timeperiod, window=window))

    def roc(self, timeperiod: int = 10, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(roc(self._col, timeperiod, window=window))

    def rocp(self, timeperiod: int = 10, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(rocp(self._col, timeperiod, window=window))

    def rocr(self, timeperiod: int = 10, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(rocr(self._col, timeperiod, window=window))

    def rocr100(self, timeperiod: int = 10, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(rocr100(self._col, timeperiod, window=window))

    def cmo(self, timeperiod: int = 14, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(cmo(self._col, timeperiod, window=window))

    def apo(
        self,
        fastperiod: int = 12,
        slowperiod: int = 26,
        matype: int | MAType = MAType.SMA,
        *,
        window: WindowSpec | None = None,
    ) -> _ColT:
        return self._wrap(apo(self._col, fastperiod, slowperiod, matype, window=window))

    def ppo(
        self,
        fastperiod: int = 12,
        slowperiod: int = 26,
        matype: int | MAType = MAType.SMA,
        *,
        window: WindowSpec | None = None,
    ) -> _ColT:
        return self._wrap(ppo(self._col, fastperiod, slowperiod, matype, window=window))

    def stochrsi(
        self,
        timeperiod: int = 14,
        fastk_period: int = 5,
        fastd_period: int = 3,
        fastd_matype: int | MAType = MAType.SMA,
        *,
        window: WindowSpec | None = None,
    ) -> _ColT:
        return self._wrap(stochrsi(self._col, timeperiod, fastk_period, fastd_period, fastd_matype, window=window))

    def trix(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(trix(self._col, timeperiod, window=window))

    def stddev(self, timeperiod: int = 5, nbdev: float = 1.0, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(stddev(self._col, timeperiod, nbdev, window=window))

    def var(self, timeperiod: int = 5, nbdev: float = 1.0, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(var(self._col, timeperiod, nbdev, window=window))

    def linearreg(self, timeperiod: int = 14, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(linearreg(self._col, timeperiod, window=window))

    def linearreg_slope(self, timeperiod: int = 14, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(linearreg_slope(self._col, timeperiod, window=window))

    def linearreg_intercept(self, timeperiod: int = 14, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(linearreg_intercept(self._col, timeperiod, window=window))

    def linearreg_angle(self, timeperiod: int = 14, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(linearreg_angle(self._col, timeperiod, window=window))

    def tsf(self, timeperiod: int = 14, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(tsf(self._col, timeperiod, window=window))

    def ht_dcperiod(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(ht_dcperiod(self._col, window=window))

    def ht_dcphase(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(ht_dcphase(self._col, window=window))

    def ht_phasor(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(ht_phasor(self._col, window=window))

    def ht_sine(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(ht_sine(self._col, window=window))

    def ht_trendmode(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(ht_trendmode(self._col, window=window))

    def min(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(min(self._col, timeperiod, window=window))

    def max(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(max(self._col, timeperiod, window=window))

    def minindex(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(minindex(self._col, timeperiod, window=window))

    def maxindex(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(maxindex(self._col, timeperiod, window=window))

    def minmax(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(minmax(self._col, timeperiod, window=window))

    def minmaxindex(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(minmaxindex(self._col, timeperiod, window=window))

    def sum(self, timeperiod: int = 30, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(sum(self._col, timeperiod, window=window))

    def acos(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(acos(self._col, window=window))

    def asin(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(asin(self._col, window=window))

    def atan(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(atan(self._col, window=window))

    def ceil(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(ceil(self._col, window=window))

    def cos(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(cos(self._col, window=window))

    def cosh(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(cosh(self._col, window=window))

    def exp(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(exp(self._col, window=window))

    def floor(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(floor(self._col, window=window))

    def ln(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(ln(self._col, window=window))

    def log10(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(log10(self._col, window=window))

    def sin(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(sin(self._col, window=window))

    def sinh(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(sinh(self._col, window=window))

    def sqrt(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(sqrt(self._col, window=window))

    def tan(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(tan(self._col, window=window))

    def tanh(self, *, window: WindowSpec | None = None) -> _ColT:
        return self._wrap(tanh(self._col, window=window))
