"""Spark-shaped partition expressions for native Iceberg WriterV2 creation."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ...functions import Column as _CoreColumn

if TYPE_CHECKING:
    from .functions import Column

_ColumnName = str | _CoreColumn
__all__ = ["bucket", "days", "hours", "months", "truncate", "years"]


def _partition_transform(source: _ColumnName, transform: str) -> Column:
    from .functions import Column, col

    expression = col(source) if isinstance(source, str) else source
    name = expression._expr.get("col")
    if not isinstance(name, str) or len(expression._expr) != 1:
        raise ValueError("A partition transform requires a named input column")
    return Column({"partitionTransform": transform, "source": name}, f"{transform}({name})")


def years(col: _ColumnName) -> Column:
    """Partition an Iceberg table by year using WriterV2."""
    return _partition_transform(col, "year")


def months(col: _ColumnName) -> Column:
    """Partition an Iceberg table by month using WriterV2."""
    return _partition_transform(col, "month")


def days(col: _ColumnName) -> Column:
    """Partition an Iceberg table by day using WriterV2."""
    return _partition_transform(col, "day")


def hours(col: _ColumnName) -> Column:
    """Partition an Iceberg table by hour using WriterV2."""
    return _partition_transform(col, "hour")


def bucket(numBuckets: int, col: _ColumnName) -> Column:
    """Partition by the Iceberg bucket transform with a positive bucket count."""
    if type(numBuckets) is not int or not 0 < numBuckets < 2**31:
        raise ValueError("Expected a positive 32-bit bucket count")
    return _partition_transform(col, f"bucket[{numBuckets}]")


def truncate(width: int, col: _ColumnName) -> Column:
    """Declare an Iceberg truncate transform for WriterV2 partitioning."""
    if type(width) is not int or not 0 < width < 2**31:
        raise ValueError("Expected a positive 32-bit truncate width")
    return _partition_transform(col, f"truncate[{width}]")
