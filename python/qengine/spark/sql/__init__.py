"""A Spark-shaped batch API that executes plans in QEngine without Spark."""

from . import functions, types
from .dataframe import DataFrame, DataFrameNaFunctions, GroupedData
from .functions import Column
from .row import Row
from .session import SparkSession, sql, stop
from .storage import DataFrameWriterV2
from .window import Window, WindowSpec

ReparkSession = SparkSession

__all__ = [
    "Column",
    "DataFrame",
    "DataFrameNaFunctions",
    "DataFrameWriterV2",
    "GroupedData",
    "ReparkSession",
    "Row",
    "SparkSession",
    "Window",
    "WindowSpec",
    "functions",
    "sql",
    "stop",
    "types",
]
