"""Validate aliases and generated fields against ID-evolved, reordered two-file input."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F
from repark_dotnet.spark.sql import SparkSession
from repark_dotnet.spark.sql import functions as SF
from test_collection_projection import ITEM, TABLE, seed


@pytest.mark.parametrize("readers", [1, 4])
def test_alias_chain_keeps_filter_and_dynamic_key_dependencies(tmp_path: Path, readers: int) -> None:
    store = seed(tmp_path)
    with Session(batch_size=3, parquet_parallelism=readers) as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE)
        renamed = source.select(
            F.col("id").alias("ordinal"),
            F.col("lookup").alias("rates"),
            F.col("items").alias("basket"),
            F.col("buckets").alias("unused"),
        )
        query = renamed.where(F.col("ordinal") >= 10).select(
            F.get("basket", F.when(F.col("ordinal") == 13, 1).otherwise(0)).getField("code").alias("cost"),
            F.col("rates")["a"].getField("name").alias("name"),
        )
        assert query.collect() == [
            {"cost": i if i % 2 == 0 or i == 13 else None, "name": str(i)}
            if i % 5 >= 2
            else {"cost": None, "name": None}
            for i in range(10, 24)
        ]
        # ID, item code, map key, and map value name. The two old files have no ID bounds.
        assert query.profile()["parquetColumnChunksRead"] == 4 * 6
        # A missing field in a discarded alias must still fail analysis.
        invalid = source.select(F.col("items").alias("xs"), F.col("unknown").alias("unused"))
        with pytest.raises(QueryError):
            invalid.select(F.get("xs", 0).getField("code")).toArrow()


def test_spark_generated_fields_and_whole_elements(tmp_path: Path) -> None:
    store = seed(tmp_path)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        source = spark.table(TABLE)
        entries = source.select("id", SF.posexplode_outer("items").alias("pos", "entry"))
        narrow = entries.select("id", "pos", SF.col("entry.code").alias("code"))
        actual = narrow.toArrow()
        actual.validate(full=True)
        expected: list[tuple[int, int | None, int | None]] = []
        for i in range(24):
            if i % 5 < 2:
                expected.append((i, None, None))
            elif i % 2:
                expected.extend([(i, 0, None), (i, 1, i), (i, 2, i)])
            else:
                expected.append((i, 0, i))
        assert list(zip(*(actual[name].to_pylist() for name in actual.column_names), strict=True)) == expected
        assert narrow._frame.profile()["parquetColumnChunksRead"] == 2 * 6
        whole = entries.select("entry", SF.col("entry.code").alias("code"))
        values = whole.toArrow()
        assert values.schema.field("entry").type == ITEM
        assert values["entry"].to_pylist()[0] is None
        assert {"code": 9, "labels": ["α", None, "9"], "added": None} in values["entry"].to_pylist()
        assert whole._frame.profile()["parquetColumnChunksRead"] == 2 * 6

        rates = source.select("id", SF.explode_outer("lookup").alias("k", "v"))
        prices = rates.select("id", "k", SF.col("v.name").alias("label"))
        assert prices.toArrow().schema == pa.schema([("id", pa.int64()), ("k", pa.string()), ("label", pa.string())])
        assert [tuple(r) for r in prices.collect()] == [
            (i, key, str(i) if key == "a" else None) for i in range(24) for key in ([None] if i % 5 < 2 else ["z", "a"])
        ]
        assert prices._frame.profile()["parquetColumnChunksRead"] == 3 * 6


@pytest.mark.parametrize("outer", [False, True])
@pytest.mark.parametrize("explicit", [False, True])
def test_projected_inline_uses_evolved_names_and_skips_unselected_labels(
    tmp_path: Path, outer: bool, explicit: bool
) -> None:
    store = seed(tmp_path)
    with SparkSession.builder.create() as spark:
        spark.register_catalog("local", store.catalog)
        source = spark.table(TABLE).select("id", SF.col("items").alias("basket"))
        generator = SF.inline_outer("basket") if outer else SF.inline("basket")
        if explicit:
            # Output aliases intentionally shadow different fields of the element.
            generator = generator.alias("labels", "added", "code")
        entries = source.select("id", generator)
        selected = entries.select(
            "id",
            SF.col("labels" if explicit else "code").alias("value"),
            SF.col("code" if explicit else "added").alias("new_field"),
        )
        expected: list[tuple[int, int | None, None]] = []
        for i in range(24):
            if i % 5 < 2:
                if outer:
                    expected.append((i, None, None))
            elif i % 2:
                expected.extend([(i, None, None), (i, i, None), (i, i, None)])
            else:
                expected.append((i, i, None))
        actual = selected.toArrow()
        actual.validate(full=True)
        assert actual.schema == pa.schema([("id", pa.int64()), ("value", pa.int64()), ("new_field", pa.string())])
        assert list(zip(*(actual[name].to_pylist() for name in actual.column_names), strict=True)) == expected
        # Only the ID and the promoted code are physical. The added string is absent in both files.
        assert selected._frame.profile()["parquetColumnChunksRead"] == 2 * 6


@pytest.mark.parametrize("keep_first", [True, False])
def test_pruned_alias_list_keeps_order_after_multiple_gaps(tmp_path: Path, keep_first: bool) -> None:
    store = seed(tmp_path)
    with Session(batch_size=2) as session:
        session.register_catalog("local", store.catalog)
        source = session.read.iceberg(TABLE)
        # Keep a nonempty prefix in one case and drop the leading column in the other.
        projected = source.select(
            F.col("id").alias("first"),
            F.col("lookup").alias("dropped_map"),
            F.col("items").alias("basket"),
            F.col("buckets").alias("dropped_list"),
            F.col("id").alias("last"),
        )
        key = "first" if keep_first else "last"
        query = projected.select(F.get("basket", 0).getField("code").alias("code"), key)
        assert query.toArrow().to_pydict() == {
            "code": [i if i % 5 >= 2 and i % 2 == 0 else None for i in range(24)],
            key: list(range(24)),
        }
        assert query.profile()["parquetColumnChunksRead"] == 2 * 6
