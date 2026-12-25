"""End-to-end filtering, last-use column pruning and exact aggregate selection."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet import functions as F


def test_controls_require_booleans() -> None:
    with pytest.raises(ValueError, match="narrow_filter_output"):
        Session(narrow_filter_output=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="fuse_filtered_aggregate"):
        Session(fuse_filtered_aggregate=1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="vectorized_join_probe"):
        Session(vectorized_join_probe=1)  # type: ignore[arg-type]


@pytest.mark.parametrize("parquet", [True, False])
@pytest.mark.parametrize("enabled", [True, False])
def test_sparse_filters_drop_columns_at_last_use(tmp_path: Path, parquet: bool, enabled: bool) -> None:
    table = pa.table(
        {
            "first": [i % 2 for i in range(120)],
            "next": [i % 3 for i in range(120)],
            "amount": pa.array(
                [None if i % 7 == 0 else Decimal(str(i) + "123456789012345678901234567890") for i in range(120)],
                pa.decimal128(38, 2),
            ),
            "flag": [None if i % 5 == 0 else i % 4 == 0 for i in range(120)],
            "label": ["é" if i % 4 else "abc" for i in range(120)],
        }
    )
    with Session(narrow_filter_output=enabled) as s:
        if parquet:
            pq.write_table(table, tmp_path / "filters.parquet")
            df = s.read.parquet(tmp_path / "filters.parquet")
        else:
            df = s.createDataFrame(table)
        q = df.filter(df["first"] == 0).filter(df["next"] == 0).select("flag", "amount", "label")
        expected = table.select(["flag", "amount", "label"]).take(pa.array(range(0, 120, 6)))
        assert q.toArrow().equals(expected)
        p = q.profile()
        assert p["filterColumnsDropped"] == (2 if enabled else 0)
        assert p["filterValuesSkipped"] == (80 if enabled else 0)
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
        assert q.limit(1).toArrow().equals(expected.slice(0, 1))


def test_slice_then_gather_keeps_validity_and_aliased_fields() -> None:
    data = pa.table(
        {
            "n": range(132),
            "test": [i % 2 for i in range(132)],
            "a": pa.array([None if i % 3 == 0 else Decimal(-i) for i in range(132)], pa.decimal128(38, 3)),
            "b": [None if i % 7 == 0 else i % 5 == 0 for i in range(132)],
        }
    )
    with Session() as s:
        df = s.createDataFrame(data)
        q = df.filter(df["n"] >= 5).filter(df["test"] == 1).select(F.col("a").alias("v"), "b")
        expected = data.select(["a", "b"]).take(pa.array(range(5, 132, 2))).rename_columns(["v", "b"])
        assert q.toArrow().equals(expected)
        p = q.profile()
        assert p["filterColumnsDropped"] == 2
        assert p["filterValuesSkipped"] == len(expected)


def test_zero_column_selection_preserves_cardinality_and_star_preserves_schema() -> None:
    with Session(fuse_filtered_aggregate=False) as s:
        df = s.createDataFrame({"k": [1, 2, 1, None], "value": ["a", "b", "c", "d"]})
        df.createOrReplaceTempView("events")
        q = s.sql("SELECT COUNT(*) AS n FROM events WHERE k = 1")
        assert q.collect() == [{"n": 2}]
        assert q.profile()["filterValuesSkipped"] == 4
        assert s.sql("SELECT * FROM events WHERE k = 1").collect() == [{"k": 1, "value": "a"}, {"k": 1, "value": "c"}]
        with pytest.raises(QueryError, match="Unknown column"):
            df.filter(df["k"] == 1).select("missing").collect()


@pytest.mark.parametrize("enabled", [True, False])
@pytest.mark.parametrize("parquet", [True, False])
def test_filtered_product_uses_only_matching_rows(tmp_path: Path, enabled: bool, parquet: bool) -> None:
    table = pa.table(
        {
            "p": pa.array([Decimal("2.10"), None, Decimal("4.50"), Decimal("1.00")] * 201, pa.decimal128(15, 2)),
            "d": pa.array([Decimal("0.05"), Decimal("0.06"), Decimal("0.08"), None] * 201, pa.decimal128(15, 2)),
            "keep": [1, 1, 0, 1] * 201,
        }
    )
    with Session(fuse_filtered_aggregate=enabled, batch_size=67) as s:
        if parquet:
            pq.write_table(table, tmp_path / "sales.parquet", row_group_size=113)
            df = s.read.parquet(tmp_path / "sales.parquet")
        else:
            df = s.createDataFrame(table)
        df.createOrReplaceTempView("sales")
        q = s.sql("SELECT SUM(p * d) AS revenue, COUNT(*) AS n, COUNT(d) AS present FROM sales WHERE keep = 1")
        assert q.collect() == [{"revenue": Decimal("21.1050"), "n": 603, "present": 402}]
        p = q.profile()
        assert p["fusedAggregateInputRows"] == (804 if enabled else 0)
        assert p["fusedAggregateSelectedRows"] == (603 if enabled else 0)
        assert p["currentMemoryBytes"] == 0
        empty = s.sql("SELECT SUM(p * d) AS revenue, COUNT(*) AS n FROM sales WHERE keep = -1")
        assert empty.collect() == [{"revenue": None, "n": 0}]


def test_sparse_all_null_and_full_precision_buffers_survive_session_close() -> None:
    data = pa.table(
        {
            "i": range(195),
            "keep": [i % 3 for i in range(195)],
            "flag": pa.nulls(195, pa.bool_()),
            "empty": pa.nulls(195, pa.decimal128(38, 15)),
            "wide": pa.array([Decimal("-" + "9" * 38), Decimal("9" * 38)] * 97 + [None], pa.decimal128(38, 0)),
        }
    )
    with Session() as s:
        frame = s.createDataFrame(data)
        result = frame.filter(frame["i"] >= 5).filter(frame["keep"] == 2).select("wide", "flag", "empty").toArrow()
    expected = data.select(["wide", "flag", "empty"]).take(pa.array(range(5, 195, 3)))
    assert result.equals(expected)


def test_vector_probe_preserves_hits_after_multiple_miss_blocks() -> None:
    with Session(join_strategy="build_right") as s:
        probe = s.createDataFrame({"k": [*range(5000, 7048), 0, None, 4, 4]})
        build = s.createDataFrame({"k": range(32), "v": range(100, 132)})
        q = probe.join(build, "k")
        assert q.orderBy("k").toArrow()["v"].to_pylist() == [100, 104, 104]
        p = q.profile()
        assert p["batchJoinProbeRows"] == 2052
        assert 0 <= p["vectorJoinProbeRows"] <= p["batchJoinProbeRows"]
        assert p["currentMemoryBytes"] == 0
