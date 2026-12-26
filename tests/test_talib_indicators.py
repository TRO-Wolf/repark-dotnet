"""End-to-end tests for pure-C# TA-Lib indicators via Python DataFrame, Column.ta, and Spark SQL."""

from __future__ import annotations

import math

import pyarrow as pa
import pytest
import repark_dotnet as rp
from repark_dotnet import Session, Window, ta
from repark_dotnet import functions as F
from repark_dotnet.spark.sql import ReparkSession
from repark_dotnet.spark.sql import functions as SF


def _ohlcv_table() -> pa.Table:
    tickers: list[str] = []
    ts: list[int] = []
    opens: list[float] = []
    highs: list[float] = []
    lows: list[float] = []
    closes: list[float] = []
    vols: list[int] = []
    for sym, base in (("ES", 4000.0), ("NQ", 15000.0)):
        price = base
        for i in range(80):
            delta = math.sin(i * 0.25) * 12.0 + (1.5 if sym == "ES" else -0.8)
            o = price
            c = price + delta
            h = max(o, c) + 3.0 + (i % 4)
            low = min(o, c) - 2.5 - (i % 3)
            tickers.append(sym)
            ts.append(1_700_000_000 + i * 60)
            opens.append(o)
            highs.append(h)
            lows.append(low)
            closes.append(c)
            vols.append(1000 + i * 15)
            price = c
    return pa.table(
        {
            "ticker": tickers,
            "ts": ts,
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
            "volume": vols,
        }
    )


def test_ta_dataframe_window_and_column_namespace() -> None:
    tbl = _ohlcv_table()
    w = Window.partitionBy("ticker").orderBy("ts")
    with Session() as session:
        df = session.createDataFrame(tbl)
        result = df.with_columns(
            ta.sma("close", 5).over(w).alias("sma5"),
            F.col("close").ta.ema(5).over(w).alias("ema5"),
            ta.rsi("close", 14).over(w).alias("rsi14"),
            ta.macd("close", 12, 26, 9).over(w).alias("macd_s"),
            ta.bbands("close", 10, 2.0, 2.0).over(w).alias("bb"),
            ta.atr("high", "low", "close", 14).over(w).alias("atr14"),
            ta.adx("high", "low", "close", 14).over(w).alias("adx14"),
            ta.ht_trendmode("close").over(w).alias("trendmode"),
            ta.maxindex("close", 10).over(w).alias("maxidx"),
        )
        out = result.orderBy("ticker", "ts").to_arrow()
        assert out.num_rows == 160

        es_rows = [r for r in out.to_pylist() if r["ticker"] == "ES"]
        nq_rows = [r for r in out.to_pylist() if r["ticker"] == "NQ"]
        assert len(es_rows) == 80
        assert len(nq_rows) == 80

        # Lookback nulls respected independently per partition!
        for rows in (es_rows, nq_rows):
            assert all(r["sma5"] is None for r in rows[:4])
            assert rows[4]["sma5"] == pytest.approx(sum(r["close"] for r in rows[:5]) / 5.0, rel=1e-10)
            assert rows[4]["ema5"] == pytest.approx(rows[4]["sma5"], rel=1e-10)
            assert all(r["rsi14"] is None for r in rows[:14])
            assert 0.0 <= rows[79]["rsi14"] <= 100.0
            assert rows[33]["macd_s"]["macdhist"] == pytest.approx(
                rows[33]["macd_s"]["macd"] - rows[33]["macd_s"]["macdsignal"], abs=1e-10
            )
            assert rows[10]["bb"]["upperband"] > rows[10]["bb"]["middleband"] > rows[10]["bb"]["lowerband"]
            assert rows[20]["atr14"] > 0.0
            assert rows[40]["adx14"] >= 0.0
            assert rows[70]["trendmode"] in (0, 1)
            assert rows[9]["maxidx"] is not None and 0 <= rows[9]["maxidx"] <= 9


def test_ta_stream_mode_without_over_and_spark_sql() -> None:
    tbl = _ohlcv_table().slice(0, 80)  # single ticker already ordered
    with ReparkSession.builder.app_name("ta-sql-test").getOrCreate() as spark:
        df = spark.createDataFrame(tbl)
        # Zero-sort stream mode (no .over())
        stream_out = df.select(
            SF.col("ts"),
            SF.ta_sma("close", 5).alias("sma5"),
            SF.ta_rsi("close", 14).alias("rsi14"),
            SF.ta_bbands("close", 10).getField("middleband").alias("bb_mid"),
            SF.ta_obv("close", "volume").alias("obv"),
        ).toArrow()
        assert stream_out.num_rows == 80
        assert stream_out.column("sma5")[4].as_py() is not None
        assert stream_out.column("bb_mid")[9].as_py() is not None
        assert stream_out.column("obv")[0].as_py() == 1000.0

        # Spark SQL OVER (...) with both TA_* prefix and bare indicator names
        df.createOrReplaceTempView("bars")
        sql_out = spark.sql("""
            SELECT
                ts,
                TA_SMA(close, 5) OVER (ORDER BY ts) AS ta_sma5,
                RSI(close, 14) OVER (ORDER BY ts) AS rsi14,
                (MACD(close, 12, 26, 9) OVER (ORDER BY ts)).macd AS macd_val,
                ATR(high, low, close, 14) OVER (ORDER BY ts) AS atr14
            FROM bars
            ORDER BY ts
        """).toArrow()
        assert sql_out.num_rows == 80
        assert sql_out.column("ta_sma5")[4].as_py() == pytest.approx(stream_out.column("sma5")[4].as_py(), rel=1e-10)
        assert sql_out.column("rsi14")[79].as_py() == pytest.approx(stream_out.column("rsi14")[79].as_py(), rel=1e-10)
        assert sql_out.column("macd_val")[33].as_py() is not None
        assert sql_out.column("atr14")[14].as_py() > 0.0


def test_ta_catalog_exposes_all_161_indicators() -> None:
    names = rp.ta.list_indicators()
    assert len(names) == 161
    assert "SMA" in names and "MACD" in names and "HT_TRENDLINE" in names and "ACCBANDS" in names and "IMI" in names
    assert (
        "CDLDOJI" in names and "CDLENGULFING" in names and "CDLMORNINGSTAR" in names and "CDLXSIDEGAP3METHODS" in names
    )


def test_ta_candlestick_patterns_dataframe_and_sql() -> None:
    opens = [100.0 + (i % 2) * 0.5 for i in range(25)]
    closes = [opens[i] + (4.0 if i % 2 == 0 else -4.0) for i in range(25)]
    highs = [max(opens[i], closes[i]) + 1.5 for i in range(25)]
    lows = [min(opens[i], closes[i]) - 1.5 for i in range(25)]
    # Bar 20: classic Doji
    opens[20], closes[20], highs[20], lows[20] = 100.0, 100.0, 105.0, 95.0
    # Bar 15: Bullish Engulfing
    opens[14], closes[14], highs[14], lows[14] = 102.0, 100.0, 103.0, 99.5
    opens[15], closes[15], highs[15], lows[15] = 99.0, 104.0, 105.0, 98.5

    tbl = pa.table(
        {
            "ts": list(range(25)),
            "open": opens,
            "high": highs,
            "low": lows,
            "close": closes,
        }
    )
    w = Window.orderBy("ts")
    with ReparkSession.builder.app_name("ta-cdl-test").getOrCreate() as spark:
        df = spark.createDataFrame(tbl)
        res = (
            df.withColumns(
                {
                    "doji": ta.cdldoji("open", "high", "low", "close").over(w),
                    "engulf": ta.cdlengulfing("open", "high", "low", "close").over(w),
                    "marubozu": ta.cdlmarubozu("open", "high", "low", "close").over(w),
                }
            )
            .orderBy("ts")
            .toArrow()
        )
        assert res.column("doji").type == pa.int32()
        assert res.column("doji")[20].as_py() == 100
        assert res.column("engulf")[15].as_py() == 100

        df.createOrReplaceTempView("candles")
        sql_res = spark.sql("""
            SELECT
                ts,
                CDLDOJI(open, high, low, close) OVER (ORDER BY ts) AS doji,
                TA_CDLENGULFING(open, high, low, close) OVER (ORDER BY ts) AS eng
            FROM candles
            ORDER BY ts
        """).toArrow()
        assert sql_res.column("doji")[20].as_py() == 100
        assert sql_res.column("eng")[15].as_py() == 100
