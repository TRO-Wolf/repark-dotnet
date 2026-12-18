"""A Spark-shaped batch API that executes plans in QEngine without Spark."""

from . import errors, functions, types
from .dataframe import DataFrame, DataFrameNaFunctions, GroupedData
from .errors import AnalysisException, ParseException, PySparkException
from .functions import Column
from .row import Row
from .session import (
    SparkSession,
    create_dataframe,
    createDataFrame,
    range,
    read,
    register_catalog,
    sql,
    stop,
    table,
)
from .storage import DataFrameWriterV2
from .window import Window, WindowSpec

ReparkSession = SparkSession

__all__ = [
    "AnalysisException",
    "Column",
    "DataFrame",
    "DataFrameNaFunctions",
    "DataFrameWriterV2",
    "GroupedData",
    "ParseException",
    "PySparkException",
    "ReparkSession",
    "Row",
    "SparkSession",
    "Window",
    "WindowSpec",
    "createDataFrame",
    "create_dataframe",
    "errors",
    "functions",
    "range",
    "read",
    "register_catalog",
    "sql",
    "stop",
    "table",
    "types",
]
