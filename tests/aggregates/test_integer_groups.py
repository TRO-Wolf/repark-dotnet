from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session


@pytest.mark.parametrize("key_type", [pa.int32(), pa.int64()])
@pytest.mark.parametrize("value_type", [pa.int32(), pa.int64()])
@pytest.mark.parametrize("filtered", [False, True])
def test_integer_groups_match_generic_order_nulls_and_sparse_keys(
    key_type: pa.DataType, value_type: pa.DataType, filtered: bool
) -> None:
    keys = [17, -3, None, 17, 900_000, -3, None, 0, 1, 2, 3, 4] * 37
    values = [None, 2, 4, -7, None, 3, None, 8, 9, 10, -2, 12] * 37
    table = pa.table(
        {"k": pa.array(keys, key_type), "v": pa.array(values, value_type), "keep": [i % 3 for i in range(len(keys))]}
    )
    expected: dict[str, pa.Table] = {}
    for enabled in (False, True):
        with Session(batch_size=19, fuse_multi_aggregate=enabled, fuse_filtered_aggregate=enabled) as s:
            s.createDataFrame(table).createOrReplaceTempView("t")
            for metric_sql in (
                "COUNT(*) AS n, SUM(v) AS total",
                "SUM(v) AS total, COUNT(*) AS n",
                "COUNT(v) AS present, SUM(v) AS total, SUM(k) AS keys, COUNT(*) AS n",
            ):
                query = s.sql(
                    f"SELECT k, {metric_sql} FROM t " + ("WHERE keep <> 1 " if filtered else "") + "GROUP BY k"
                )
                result = query.toArrow()
                if enabled:
                    assert result.equals(expected[metric_sql], check_metadata=True)
                else:
                    expected[metric_sql] = result
                profile = query.profile()
                assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
                if filtered:
                    assert profile["fusedAggregateInputRows"] == (len(table) if enabled else 0)


@pytest.mark.parametrize("fusion", [False, True])
def test_integer_groups_dense_cache_range_changes_and_boundaries(fusion: bool) -> None:
    keys = list(range(128)) * 20 + [-(2**63), 2**63 - 1, None, 0, -1, 1024]
    table = pa.table({"k": pa.array(keys, pa.int64()), "v": [1] * len(keys)})
    with Session(batch_size=67, fuse_filtered_aggregate=fusion) as s:
        s.createDataFrame(table).createOrReplaceTempView("t")
        result = s.sql("SELECT k, COUNT(*) AS n, SUM(v) AS total FROM t WHERE v = 1 GROUP BY k").collect()
        assert [row["k"] for row in result] == list(range(128)) + [-(2**63), 2**63 - 1, None, -1, 1024]
        assert result[0] == {"k": 0, "n": 21, "total": 21}
        assert result[-3] == {"k": None, "n": 1, "total": 1}


@pytest.mark.parametrize("enabled", [False, True])
def test_integer_groups_checked_prefix_overflow_and_limits(enabled: bool) -> None:
    with Session(batch_size=2, fuse_multi_aggregate=enabled) as s:
        s.createDataFrame(pa.table({"k": [0, 1, 0, 0], "v": [2**63 - 1, 7, 1, -1]})).createOrReplaceTempView("t")
        with pytest.raises(QueryError, match="overflow|Overflow"):
            s.sql("SELECT k, COUNT(*) AS n, SUM(v) AS total FROM t GROUP BY k").collect()
    for rows, memory in ((1, 8192), (100, 1)):
        with Session(fuse_multi_aggregate=enabled, max_state_rows=rows, max_memory_bytes=memory) as s:
            s.createDataFrame({"k": [0, 1], "v": [1, 2]}).createOrReplaceTempView("t")
            with pytest.raises(QueryError, match="Hash aggregate"):
                s.sql("SELECT k, COUNT(*) AS n, SUM(v) AS total FROM t GROUP BY k").collect()


@pytest.mark.parametrize("filtered", [False, True])
def test_integer_groups_empty_and_all_null_sum_schema(filtered: bool) -> None:
    table = pa.table({"k": pa.array([2, 1, 2, None], pa.int32()), "v": pa.array([None] * 4, pa.int32())})
    with Session(batch_size=2) as s:
        s.createDataFrame(table).createOrReplaceTempView("t")
        q = s.sql("SELECT k, SUM(v) AS total FROM t " + ("WHERE k > 9 " if filtered else "") + "GROUP BY k")
        answer = q.toArrow()
        assert answer.schema.types == [pa.int32(), pa.int64()]
        assert answer.to_pylist() == (
            [] if filtered else [{"k": 2, "total": None}, {"k": 1, "total": None}, {"k": None, "total": None}]
        )


@pytest.mark.parametrize("memory", [312, 624, 936, 1400, 4000])
def test_filtered_integer_groups_tight_memory_matches_unfused(memory: int) -> None:
    answers: list[pa.Table] = []
    for enabled in (False, True):
        with Session(batch_size=16, max_memory_bytes=memory, fuse_filtered_aggregate=enabled) as s:
            s.createDataFrame({"k": [0, 1, 2] * 50, "v": [1] * 150}).createOrReplaceTempView("t")
            query = s.sql("SELECT k, COUNT(*) AS n, SUM(v) AS total FROM t WHERE v = 1 GROUP BY k")
            try:
                answers.append(query.toArrow())
            except QueryError as error:
                assert "maxMemoryBytes" in str(error)
                answers.append(pa.table({"failed": [True]}))
    assert answers[0].equals(answers[1])


@pytest.mark.parametrize(
    "metrics",
    [
        "COUNT(*) AS n, SUM(v) AS total",
        "COUNT(*) AS n, COUNT(v) AS present, SUM(v) AS total, SUM(k) AS keys",
    ],
)
def test_integer_group_state_growth_keeps_null_and_sparse_slots_aligned(metrics: str) -> None:
    keys = [None] + [value * 1031 - 200_000 for value in range(257)]
    ordered = keys + list(reversed(keys)) + keys[91:] + keys[:91]
    table = pa.table(
        {
            "k": pa.array(ordered, pa.int64()),
            "v": pa.array([None if row % 7 == 0 else row - 200 for row in range(len(ordered))], pa.int64()),
        }
    )
    answers: list[pa.Table] = []
    for enabled in (False, True):
        with Session(batch_size=23, fuse_multi_aggregate=enabled) as session:
            session.createDataFrame(table).createOrReplaceTempView("t")
            query = session.sql(f"SELECT k, {metrics} FROM t GROUP BY k")
            answers.append(query.toArrow())
            profile = query.profile()
            assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
    assert answers[0].equals(answers[1], check_metadata=True)
    assert answers[1].column("k").to_pylist() == keys


def test_grouped_parquet_full_and_partial_batches_match_serial(tmp_path: Path) -> None:
    path = tmp_path / "grouped.parquet"
    rows = 3 * 65536 + 23
    keys: list[int | None] = [i % 67 for i in range(rows)]
    keys[65536 + 8192 + 3 : 65536 + 8192 + 6] = [2**63 - 1, -(2**63), None]
    values: list[int | None] = list(range(rows))
    values[-2] = None
    pq.write_table(pa.table({"k": keys, "v": values}), path, row_group_size=65536)
    sql = "SELECT k, COUNT(*) AS n, SUM(v) AS total FROM t WHERE 65539 <= v GROUP BY k"
    with (
        Session(parquet_parallelism=1, fuse_multi_aggregate=False, fuse_filtered_aggregate=False) as serial,
        Session(parquet_parallelism=4) as parallel,
    ):
        for session in (serial, parallel):
            session.read.parquet(path).createOrReplaceTempView("t")
        query = parallel.sql(sql)
        assert query.toArrow().equals(serial.sql(sql).toArrow())
        profile = query.profile()
        assert profile["parquetRowGroupsSkipped"] == 1
        assert profile["parquetRowGroupsRead"] + profile.get("workerParquetReusedGroups", 0) == 3
        assert profile["fusedAggregateSelectedRows"] == rows - 65539 - 1
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0


def test_dense_prefix_preserves_checked_overflow_before_cancellation() -> None:
    keys = list(range(128)) + [0] * 128
    values = [2**63 - 1] + [0] * 127 + [1, -1] + [0] * 126
    with Session(batch_size=128) as session:
        session.createDataFrame({"k": keys, "v": values}).createOrReplaceTempView("t")
        with pytest.raises(QueryError) as error:
            session.sql("SELECT k, SUM(v) AS total FROM t WHERE k >= 0 GROUP BY k").collect()
        assert error.value.code == "numeric_overflow"
