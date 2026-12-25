"""Check collection expansion and nested writes in disposable Iceberg warehouses."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F
from repark_dotnet.iceberg import Catalog
from test_collection_projection import SCHEMA, TABLE, row, seed


@pytest.mark.parametrize("readers", [1, 4])
def test_expand_evolved_collections_by_id(tmp_path: Path, readers: int) -> None:
    store = seed(tmp_path)
    ref = pa.Table.from_pylist([row(i) for i in range(24)], schema=SCHEMA).to_pylist()
    with Session(batch_size=3, parquet_parallelism=readers) as session:
        session.register_catalog("local", store.catalog)
        frame = session.read.iceberg(TABLE, columns=["id", "items", "lookup", "added_map"])
        matching = frame.filter(F.size("lookup") > 0)
        expanded = matching.select("id", F.explode("items").alias("item"))
        result = expanded.toArrow()
        result.validate(full=True)
        assert result.to_pylist() == [{"id": r["id"], "item": item} for r in ref if r["lookup"] for item in r["items"]]
        stats = expanded.profile()
        assert stats["parquetColumnChunksRead"] == 6 * 6
        outer = frame.select("id", F.explode_outer("lookup").alias("k", "v"))
        actual = outer.toArrow()
        actual.validate(full=True)
        assert actual.to_pylist() == [
            {"id": r["id"], "k": k, "v": v} for r in ref for k, v in (r["lookup"] or [(None, None)])
        ]
        assert outer.select("id", F.explode_outer(F.col("v")["scores"]).alias("score")).collect() == [
            {"id": r["id"], "score": score}
            for r in ref
            for _, v in (r["lookup"] or [(None, None)])
            for score in ((v and v["scores"]) or [None])
        ]
        assert frame.select(F.explode("added_map")).count() == 0
        assert frame.select(F.explode_outer("added_map")).count() == len(ref)
        assert matching.select(F.explode(F.map_values("lookup")).alias("value")).count() == sum(
            len(r["lookup"] or []) for r in ref
        )


@pytest.mark.parametrize(
    ("dtype", "keys"),
    [
        (pa.float64(), [0.0, 1.0, -0.0]),
        (pa.float64(), [float("nan"), 1.0, float("nan")]),
        (pa.int64(), [2**53 + 1, 2**53, 2**53 + 1]),
        (pa.decimal128(10, 2), [Decimal("1.00"), Decimal("2.00"), Decimal("1")]),
        (pa.binary(), [b"\x00", b"", b"\x00"]),
        (pa.string(), ["β", "β"]),
        (pa.string(), ["β", "x", "β"]),
    ],
)
def test_duplicate_entries_rejected_before_commit(tmp_path: Path, dtype: pa.DataType, keys: list[object]) -> None:
    catalog = Catalog.local(tmp_path, name="local", write_namespaces=["lab"])
    catalog.create_namespace("lab")
    schema = pa.schema([("lookup", pa.map_(dtype, pa.int64()))])
    catalog.create_table("lab.events", schema=schema)
    with Session() as session:
        session.register_catalog("local", catalog)
        data = pa.Table.from_pylist([{"lookup": [(key, i) for i, key in enumerate(keys)]}], schema=schema)
        with pytest.raises(QueryError, match="unique"):
            session.createDataFrame(data).write.iceberg(
                TABLE, mode="append", expected_snapshot_id=None, commit_id=uuid4()
            )
        assert not catalog.snapshots("lab.events")
        assert not list(tmp_path.rglob("*.parquet"))
