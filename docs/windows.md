# Ranking, offset and aggregate windows

RePark .NET supports `ROW_NUMBER()`, `RANK()` and `DENSE_RANK()` in SQL projections and Python `select` or `withColumn` expressions. Each returns a non-null Arrow int32. Ranking starts at one in each partition. Equal order keys receive the same rank, with gaps after ties for `RANK` and consecutive values for `DENSE_RANK`. [Spark ranking function reference](https://spark.apache.org/docs/4.3.0/api/sql/window-functions/)

```sql
SELECT *,
       RANK() OVER (PARTITION BY desk ORDER BY amount DESC) AS amount_rank,
       ROW_NUMBER() OVER (PARTITION BY desk ORDER BY amount DESC, trade_id) AS sequence
FROM trades
ORDER BY desk, sequence
```

```python
from repark_dotnet import Window, functions as F

by_amount = Window.partitionBy("desk").orderBy(F.col("amount").desc())
result = trades.select("*", F.rank().over(by_amount).alias("amount_rank"),
                       F.dense_rank().over(by_amount).alias("dense_rank"))
```

A window takes zero or more named partition columns and at least one named ordering column. Omit `PARTITION BY` or use `Window.orderBy(...)` for a single partition. Each order column can be ascending or descending. Ascending places nulls first and descending places them last. SQL accepts `NULLS FIRST` or `NULLS LAST` with either direction. Python has `asc_nulls_first()`, `asc_nulls_last()`, `desc_nulls_first()` and `desc_nulls_last()` on columns. These choices also apply to ordinary sorts and Top-K. An outer `ORDER BY` specifies the final result order. To assign repeatable row numbers among peers, include a unique tie-breaker in the window order.

For ranking, the default frame is `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`. SQL accepts this explicit frame, as does Python's `rowsBetween(Window.unboundedPreceding, Window.currentRow)`. Other frames produce a query or API error. Prepare computed partition and order columns in an earlier projection. Ranking expressions can take part in later scalar calculations, such as `F.rank().over(spec) + 1`. Named SQL windows are unsupported.

## Reading nearby rows

`LAG(amount, 1, 0)` reads the previous row. `LEAD(amount)` reads the next row. Both take a named value column, an optional integer offset (default 1) and an optional literal default (default null). A default applies only when the target is outside the partition. An existing null stays null. Zero reads the current row and negative offsets reverse direction. The supported range is −2,147,483,647 through 2,147,483,647. Offset functions reject explicit frames.

```python
by_time = Window.partitionBy("desk").orderBy(F.col("ts").asc_nulls_last(), "trade_id")
history = trades.select(
    "*",
    F.lag("amount", 1, 0).over(by_time).alias("previous"),
    F.lead("amount").over(by_time).alias("following"),
)
```

The sort can spill. The offset buffer retains rows needed for lookbehind and lookahead in memory. It grows as rows arrive and resets at each partition boundary. Queries exceeding `max_state_rows` or the memory budget fail with a resource error. Large offsets on short partitions do not preallocate the requested distance.

## Execution and wire format

The executor combines functions with equivalent partition and order columns within the same projection. Each distinct specification uses the existing bounded sort. With a spill directory it can merge sorted runs from disk. Counters and the last partition and peer keys survive Arrow batch boundaries. The retained key memory is charged to the query account. Timestamp keys retain their original resolution and decimal keys use their exact coefficients. If a returned rank exceeds the int32 range, execution reports numeric overflow.

A ranking or offset expression is a window object within a normal projection or replacement column. Set `nullsFirst` on an order key to override its default. Offset specifications add `column`, an optional `offset` and a literal such as `"default": {"lit": 0}`. A mixed star projection uses `{"star": true}` as a column item.

```json
{
  "window": {
    "fn": "dense_rank",
    "partition": ["desk"],
    "order": [{"column": "amount", "descending": true}]
  }
}
```

## Moving aggregates

`SUM`, `AVG`, `MIN`, `MAX`, `COUNT(column)` and `COUNT(*)` support ordered windows in local SQL and Python. Project expressions into named columns before using them as window arguments. The default aggregate frame is `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, so tied ordering keys receive the same cumulative total.

```sql
SELECT desk, day_id, amount,
       SUM(amount) OVER (PARTITION BY desk ORDER BY day_id
           RANGE BETWEEN 6 PRECEDING AND CURRENT ROW) AS trailing_week,
       AVG(amount) OVER (PARTITION BY desk ORDER BY day_id, trade_id
           ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS last_three
FROM trades
```

```python
by_day = Window.partitionBy("desk").orderBy("day_id")
week = by_day.rangeBetween(-6, Window.currentRow)
trades.select("*", F.sum("amount").over(week).alias("trailing_week"))
```

ROWS counts positions in the sorted partition. RANGE counts distances in the direction of the sort. Nonzero finite RANGE offsets require a single Int32 or Int64 ordering field. Current-row and unbounded RANGE frames allow multiple sort keys. Null ordering keys are peers of other nulls. Empty frames return zero for COUNT and null for other functions. Decimal and integer totals are checked at the output type. Floating windows accumulate finite values exactly before rounding, so their last bits can differ from engines that add doubles sequentially.

The sort can spill. The frame evaluator buffers one partition within `max_state_rows` and `max_memory_bytes`. Frame endpoints move forward and extrema use a monotone queue. Exceeding a partition limit raises an error. `Float32` (`FloatType`) columns and expressions are supported alongside `Float64`, integer and decimal types. Distributed windows currently accept ranking and offsets only.

## Technical analysis indicator windows (`RePark.Ta`)

RePark .NET ships a pure-C#, zero-dependency TA-Lib 0.4/0.6 engine (`RePark.Ta`, 100 indicators plus all 61 `CDL*` candlestick patterns) executed via `IndicatorWindow` over `OVER (PARTITION BY ... ORDER BY ...)` partitions. Indicators are exposed in Spark SQL (`TA_SMA`, `TA_EMA`, `TA_RSI`, `TA_MACD`, `TA_BBANDS`, `TA_CDLENGULFING`, etc.) and Python (`repark_dotnet.ta`, `Column.ta`, and `repark_dotnet.spark.sql.functions.ta_*`). Multi-output indicators return a typed `StructType` column. Indicator windows accept `Float32`, `Float64`, integer, and decimal numeric inputs and share the session's sort, memory, and spill limits.
