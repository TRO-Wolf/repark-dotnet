# Decimal, date and timestamp semantics

RePark .NET preserves Arrow field parameters through local IPC and Parquet scans, projections, filters, grouping, ordering, limits, joins, unions and spill files. Use `toArrow()` to retain nanoseconds or dates outside the range of a Python `datetime` object.

| Arrow type | Physical value | Supported operations |
| --- | --- | --- |
| `float32` (`FloatType`) | IEEE 754 single-precision float | Full native arithmetic, SIMD/scalar filters, comparisons, casts, grouping, distinct, sorting, joins, union, windows, TA-Lib inputs, Iceberg v2/v3 reads/writes, and Connect |
| `decimal128(p, s)` | Signed 128-bit coefficient at scale `s`, with `1 ≤ p ≤ 38` and `0 ≤ s ≤ p` | Comparisons, addition, subtraction, multiplication, division, grouping, distinct, sorting, joins, union, count, sum, average, min and max |
| `date32` | Signed days since 1970-01-01 | Comparisons with dates, grouping, distinct, sorting, joins, union, count, min and max |
| `timestamp(unit, timezone)` | Signed seconds, milliseconds, microseconds or nanoseconds since the Unix epoch | Comparisons with timestamps of the same awareness, grouping, distinct, sorting, joins, union, count, min and max |
| `binary` (`BinaryType`) & `struct` (`StructType`) | Raw byte payloads and nested named field tuples | Projection, comparisons (unsigned byte order for binary; lexicographical field order for structs), grouping, distinct, sorting, equijoins, and Iceberg/Connect transport |

## Money

Decimal arithmetic keeps intermediate values in integer form. A final coefficient outside the declared output precision raises `numeric_overflow`. An average checks that the group's sum fits `decimal(min(38, p+10), s)` before dividing by the non-null count. Nulls propagate in expressions. Ordinary single-argument aggregates ignore null inputs and return null for an empty or all-null population, except count. The ordered aggregates `min_by(value, order)` and `max_by(value, order)` ignore null order values, retain the first value at the best non-null order (including a null value), and return null when no qualifying order exists. They preserve the Arrow type of the chosen value.

| Operation on decimal inputs `(p1, s1)` and `(p2, s2)` | Output precision | Output scale |
| --- | --- | --- |
| Addition or subtraction | `max(s1, s2) + max(p1-s1, p2-s2) + 1` | `max(s1, s2)` |
| Multiplication | `p1 + p2 + 1` | `s1 + s2` |
| Division | `p1 - s1 + s2 + max(6, s1+p2+1)` | `max(6, s1+p2+1)` |
| Sum of one column | `min(38, p1+10)` | `s1` |
| Average of one column | `min(38, p1+4)` | `min(38, s1+4)` |

When an arithmetic result requires more than 38 digits, the output precision is 38. For a provisional precision `p` and scale `s`, the adjusted scale is `max(38 - (p-s), min(s, 6))`. Reducing scale and computing averages both round half away from zero. A signed integer column contributes decimal precision 10 for int32 or 20 for int64, with scale zero. An integer literal contributes the number of digits in its magnitude. Decimal comparisons align scales exactly. Division with a double operand produces double. SQL SELECT promotes mixed decimal and double arithmetic to double. DataFrame arithmetic outside SQL still requires an explicit cast for mixed addition, subtraction and multiplication. [Spark ANSI decimal rules](https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html)

The `/` operator performs true division: two integer operands produce double, and decimal/integer operands follow the decimal formula above. Decimal division rounds the exact quotient half away from zero, with bounded wider intermediates when needed. Division results are nullable. A null operand produces null; a zero divisor with a non-null numerator raises `division_by_zero`, including a floating negative zero. Decimal result overflow raises `numeric_overflow`. `try_divide(left, right)` returns null for these division errors. In Python, its arguments are column names or expressions; wrap scalar arguments with `F.lit`.

The denominator evaluates first. A null denominator skips the numerator expression, and `try_divide` also skips it for a zero denominator. Errors in an evaluated child expression remain visible. Double division preserves IEEE NaN and infinity results for nonzero divisors. The Spark façade continues to require `spark.sql.ansi.enabled=true`.

### Numeric literals in SELECT

**Migration for 0.91 development builds.** Earlier builds parsed `1.0` as a double. Use `1.0D` or `1.0e0` to keep that type. Both Python SQL entry points use the C# parser. A Python `float` passed to `F.lit` remains a double and a Python `Decimal` remains exact.

| Expression | Result type | Value |
| --- | --- | --- |
| `0.0010` | decimal(4,4) | 0.0010 |
| `-.125` | decimal(3,3) | −0.125 |
| `20.` | decimal(2,0) | 20 |
| `0.1 + 0.2` | decimal(2,1) | 0.3 |
| `1.0 / 3` | decimal(7,6) | 0.333333 |
| `1.25D + 0.5` | double | 1.75 |
| `1.01e3BD` | decimal(4,0) | 1010 |
| `9223372036854775808` | decimal(19,0) | 9223372036854775808 |

Integer tokens use int32, then int64, then decimal128 as needed. A decimal point preserves the written scale and ignores leading integer zeros. The `BD` suffix explicitly selects decimal, including with exponents. A bare exponent or a `D` suffix selects a finite double, and an `F` suffix (or explicit `CAST(... AS FLOAT)`) selects `float32`. Decimal precision above 38, unsupported suffixes and nonfinite numeric literals fail at parsing. Decimal256 and negative scales remain unsupported.

Spark's ANSI mode raises on overflow even for some fields it marks nullable. The [Classic comparisons](../scripts/spark/test_generated_orders.py) check nullability separately from the result and map native error codes to Spark conditions. SQL `BETWEEN` follows Spark 4.3. Each bound is compared separately, and an integer literal bound beside a decimal value makes the result nullable, so `1.2 BETWEEN 1 AND 2` is nullable while `1.2 BETWEEN 1.0 AND 2.0` is not. Spark 3.5 reported both as non-nullable.

Versioned Iceberg mutation predicates, UPDATE assignments and MERGE clauses retain their existing numeric parsing and replay format. Use `BD` for exact decimal literals in those expressions.

Unary minus preserves a decimal column's precision and scale. RePark .NET negates its integer coefficient exactly. At 38 significant digits, Spark 4.3 can round some negated values or report overflow when the rounded result exceeds the declared precision.

```python
from decimal import Decimal
from repark_dotnet import functions as F

totals = (sales.filter(F.col("price") >= Decimal("1.50"))
          .groupBy("store").agg(F.sum("price").alias("gross")))
```

```sql
SELECT price * 1.025BD AS adjusted
FROM sales
WHERE price >= 1.50BD
```

## Dates and timestamps

Typed Python literals accept `datetime.date` and `datetime.datetime`. An aware datetime becomes a UTC timestamp at microsecond resolution. A naive datetime becomes a timezone-free timestamp at the same resolution. The engine preserves the timezone string and resolution of Arrow input columns. Aware timestamps compare by instant across zones and resolutions. Naive timestamps compare by their encoded wall-clock values. Mixing aware and naive operands raises a type error. Comparisons do not downcast nanoseconds. [Arrow timestamp semantics](https://arrow.apache.org/docs/cpp/api/datatype.html)

SQL accepts `DATE '2026-12-05'`, `TIMESTAMP '2026-12-05 14:00:00'` and `TIMESTAMP '2026-12-05T09:00:00.123456-05:00'`. SQL timestamp literals use UTC when the offset is omitted and normalize explicit offsets to UTC. The SQL literal grammar accepts up to six fractional digits, a `Z` suffix or a numeric offset. Time intervals, temporal arithmetic and named-zone SQL literal suffixes are outside this release.

The payload and ordering arguments of `min_by` and `max_by` can have different supported Arrow types. The result preserves the payload type, including decimal and timestamp parameters. When all order values are null the result is null.

For join keys and union fields the logical type parameters must match, including decimal precision and scale and timestamp unit and timezone. This check prevents a physical coefficient or epoch count from acquiring a different meaning in the output.

## Typed literal encoding

A typed literal has one `lit` property containing an object. Decimal coefficients travel as base-10 strings to preserve every digit. Dates and timestamps use integer epoch units. The Python client generates these payloads.

```json
[
  {"lit": {"type": "decimal128", "precision": 4, "scale": 2, "unscaled": "1250"}},
  {"lit": {"type": "date32", "days": -1}},
  {"lit": {"type": "timestamp", "unit": "ns", "timezone": "UTC", "value": -1}}
]
```
