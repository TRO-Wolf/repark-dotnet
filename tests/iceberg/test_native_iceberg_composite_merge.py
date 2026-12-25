"""Composite SQL MERGE uses the same .NET path for resident and spilled sources."""

from collections import Counter
from pathlib import Path
from urllib.parse import unquote, urlparse

import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession

_TABLE = "lab.sales.orders"
_SCHEMA = "tenant STRING, code STRING, amount BIGINT"
_SQL = (
    f"MERGE INTO {_TABLE} t USING changes s ON t.tenant = s.tenant AND s.code = t.code "
    "WHEN MATCHED AND s.amount IS NULL THEN DELETE "
    "WHEN MATCHED THEN UPDATE SET amount = t.amount + s.amount "
    "WHEN NOT MATCHED THEN INSERT *"
)


@pytest.mark.parametrize("spill", [False, True])
def test_composite_merge_preserves_tuple_boundaries_nulls_duplicates_and_history(tmp_path: Path, spill: bool) -> None:
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    builder = SparkSession.builder
    if spill:
        builder.config("repark.maxStateRows", 2).config("repark.spillDirectory", str(scratch))
    catalog = NativeCatalog.local(tmp_path / "warehouse", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with builder.create() as spark:
        spark.register_catalog("lab", catalog)
        original = [("a|b", "c", 1), ("a", "b|c", 2), ("a", "b|c", 3), (None, "c", 4), ("a", None, 5)]
        spark.createDataFrame(original, _SCHEMA).writeTo(_TABLE).create()
        pinned = spark.table(_TABLE)
        changes = [("a", "b|c", 10), (None, "c", 6), ("a", None, 7), ("a|b", "c", None), ("a", "c", 8), ("a", "c", 9)]
        spark.createDataFrame(changes, _SCHEMA).createOrReplaceTempView("changes")
        spark.sql(_SQL)
        expected = [("a", "b|c", 12), ("a", "b|c", 13), (None, "c", 4), ("a", None, 5), *changes[1:3], *changes[-2:]]
        assert Counter(map(tuple, spark.table(_TABLE).collect())) == Counter(expected)
        assert Counter(map(tuple, pinned.collect())) == Counter(original)
        assert not list(scratch.iterdir())


def test_spill_rejects_ambiguous_match_and_disk_exhaustion_atomically(tmp_path: Path) -> None:
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    catalog = NativeCatalog.local(tmp_path / "warehouse", write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as setup:
        setup.register_catalog("lab", catalog)
        setup.createDataFrame([("a", "b", 1)], _SCHEMA).writeTo(_TABLE).create()
    head = catalog.inspect("sales.orders")
    files = set(tmp_path.rglob("*.parquet"))
    for cap, error in [(1 << 20, "Multiple MERGE source"), (4096, "maxSpillBytes")]:
        with (
            SparkSession.builder.config("repark.maxStateRows", 1)
            .config("repark.maxSpillBytes", cap)
            .config("repark.spillDirectory", str(scratch))
            .create() as spark
        ):
            spark.register_catalog("lab", catalog)
            changes = [("a", "b", 2), ("x", "y", 4), ("a", "b", 3)]
            spark.createDataFrame(changes, _SCHEMA).createOrReplaceTempView("changes")
            with pytest.raises(QueryError, match=error):
                spark.sql(_SQL)
        assert not list(scratch.iterdir())
        assert catalog.inspect("sales.orders") == head and set(tmp_path.rglob("*.parquet")) == files


def test_sparse_merge_packs_arrow_windows_into_writer_groups(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["sales"])
    catalog.create_namespace("sales")
    with SparkSession.builder.create() as spark:
        spark.register_catalog("lab", catalog)
        spark.range(8192).writeTo(_TABLE).create()
        spark.range(1).createOrReplaceTempView("changes")
        spark.sql(f"MERGE INTO {_TABLE} t USING changes s ON t.id=s.id WHEN MATCHED THEN UPDATE SET id=-1")
        (file,) = catalog.files("sales.orders")
        path = Path(unquote(urlparse(file["file_path"]).path))
        assert path.resolve().is_relative_to(tmp_path.resolve())
        assert pq.read_metadata(path).num_row_groups == 1
        assert pq.read_table(path).column("id").to_pylist() == [-1, *range(1, 8192)]


def test_builder_execution_limits_are_static_and_propagate_to_new_sessions(tmp_path: Path) -> None:
    for value in (0, -1, True, 1.5, "oops"):
        with pytest.raises(ValueError):
            SparkSession.builder.config("repark.maxStateRows", value).create()
    with SparkSession.builder.config("repark.spillDirectory", str(tmp_path)).create() as spark:
        with pytest.raises(ValueError, match="session creation"):
            SparkSession.builder.config("repark.maxStateRows", 2).getOrCreate()
        with pytest.raises(NotImplementedError):
            spark.conf.set("repark.maxMemoryBytes", 1)
        with spark.newSession() as other:
            assert other.conf.get("repark.spillDirectory") == str(tmp_path)
