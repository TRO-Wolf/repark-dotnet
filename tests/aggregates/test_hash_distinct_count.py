"""The fused in-memory reducer counts complete tuples within bounded typed state."""

from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session


@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("first_type", [pa.int32(), pa.int64()])
@pytest.mark.parametrize("second_type", [pa.int32(), pa.int64()])
@pytest.mark.parametrize("group", ["k", "v", "k, v"])
def test_integer_tuple_fusion_preserves_nulls_slices_and_grouping(
    enabled: bool, first_type: pa.DataType, second_type: pa.DataType, group: str
) -> None:
    pairs = [(None, None), (0, None), (None, 0), (-(2**31), 2**31 - 1), (1, 2), (1, 3)] * 31
    table = pa.table(
        {
            "k": pa.array([11] + [k for k, _ in pairs] + [12], first_type),
            "v": pa.array([13] + [v for _, v in pairs] + [14], second_type),
        }
    ).slice(1, len(pairs))
    indexes = [0 if key == "k" else 1 for key in group.split(", ")]
    expected = Counter(tuple(pair[index] for index in indexes) for pair in set(pairs))
    with Session(batch_size=7, fuse_distinct_count=enabled) as s:
        s.createDataFrame(table.to_reader(max_chunksize=13)).createOrReplaceTempView("t")
        q = s.sql(
            f"SELECT {group}, COUNT(*) AS n, COUNT(*) AS again FROM (SELECT DISTINCT k,v FROM t) AS d GROUP BY {group}"
        )
        result = q.toArrow()
        assert result.schema.field("k" if group.startswith("k") else "v").type == (
            first_type if group.startswith("k") else second_type
        )
        actual = {tuple(row[key] for key in group.split(", ")): row["n"] for row in result.to_pylist()}
        assert actual == expected
        assert all(row["again"] == row["n"] for row in result.to_pylist())
        p = q.profile()
        assert p["typedDistinctCountRows"] == (len(pairs) if enabled else 0)
        assert p["distinctCountUniqueRows"] == (len(set(pairs)) if enabled else 0)
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0


def test_projection_aliases_retain_hidden_tuple_columns_and_empty_schema() -> None:
    with Session(batch_size=2) as s:
        s.createDataFrame({"k": [1, 1, 1, None], "v": [2, 3, 2, 2]}).createOrReplaceTempView("t")
        q = s.sql("""SELECT a,b,COUNT(*) AS n FROM
            (SELECT k AS a,k AS b FROM (SELECT DISTINCT k,v FROM t) AS d) AS p GROUP BY a,b""")
        assert {(r["a"], r["b"]): r["n"] for r in q.collect()} == {(1, 1): 2, (None, None): 1}
        assert q.profile()["distinctCountUniqueRows"] == 3
        empty = s.sql("SELECT k,COUNT(*) AS n FROM (SELECT DISTINCT k,v FROM t WHERE k > 10) AS d GROUP BY k").toArrow()
        assert empty.num_rows == 0 and empty.schema.field("n").type == pa.int64()


def test_unsupported_tuples_and_control_keep_the_generic_reducer() -> None:
    with Session(typed_distinct_count=False) as s:
        s.createDataFrame({"k": [1, 1], "v": [2, 3]}).createOrReplaceTempView("t")
        q = s.sql("SELECT k,COUNT(*) AS n FROM (SELECT DISTINCT k,v FROM t) AS d GROUP BY k")
        assert q.collect() == [{"k": 1, "n": 2}]
        assert q.profile()["typedDistinctCountRows"] == 0
    with Session() as s:
        s.createDataFrame({"k": [1, 1], "v": ["a", "b"]}).createOrReplaceTempView("t")
        q = s.sql("SELECT k,COUNT(*) AS n FROM (SELECT DISTINCT k,v FROM t) AS d GROUP BY k")
        assert q.collect() == [{"k": 1, "n": 2}]
        assert q.profile()["typedDistinctCountRows"] == 0


def test_hash_limits_count_distinct_tuples_and_release_failed_state() -> None:
    with Session(max_state_rows=8, batch_size=3) as s:
        s.createDataFrame({"k": [1] * 100, "v": [2] * 100}).createOrReplaceTempView("t")
        assert s.sql("SELECT k,COUNT(*) AS n FROM (SELECT DISTINCT k,v FROM t) AS d GROUP BY k").collect() == [
            {"k": 1, "n": 1}
        ]
        s.createDataFrame({"k": range(9), "v": range(9)}).createOrReplaceTempView("wide")
        with pytest.raises(QueryError, match="maxStateRows") as error:
            s.sql("SELECT k,COUNT(*) AS n FROM (SELECT DISTINCT k,v FROM wide) AS d GROUP BY k").collect()
        assert error.value.code == "resource_limit"
        assert s.sql("SELECT COUNT(*) AS n FROM t").collect() == [{"n": 100}]
    with Session(max_memory_bytes=4096, batch_size=3) as s:
        s.createDataFrame({"k": range(100), "v": range(100)}).createOrReplaceTempView("t")
        with pytest.raises(QueryError, match="maxMemoryBytes"):
            s.sql("SELECT k,COUNT(*) AS n FROM (SELECT DISTINCT k,v FROM t) AS d GROUP BY k").collect()


@pytest.mark.parametrize("ranges", [True, False])
def test_disjoint_ranges_release_typed_hashes_without_skipping_late_disorder(tmp_path: Path, ranges: bool) -> None:
    path = tmp_path / "pairs.parquet"
    pairs = [(group * 20 + 8 - row % 9, row % 5) for group in range(8) for row in range(45)]
    pq.write_table(pa.table({"k": [k for k, _ in pairs], "v": [v for _, v in pairs]}), path, row_group_size=45)
    expected = Counter(k for k, _ in set(pairs))
    with Session(batch_size=7, parquet_parallelism=2, range_distinct_count=ranges) as s:
        s.read.parquet(path).createOrReplaceTempView("t")
        q = s.sql("SELECT k,COUNT(*) AS n FROM (SELECT DISTINCT k,v FROM t) AS d GROUP BY k")
        assert {r["k"]: r["n"] for r in q.collect()} == expected
        p = q.profile()
        assert (p["rangeDistinctSegments"] > 1) is ranges
        assert p["distinctCountInputRows"] == len(pairs)
        assert p["distinctCountUniqueRows"] == len(set(pairs))
        assert p["currentMemoryBytes"] == p["spillBytesWritten"] == 0
