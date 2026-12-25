"""Native SQL windows, projection dependencies and deterministic ordering."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session


@pytest.mark.parametrize("spill", [False, True])
def test_sql_offsets_share_order_and_read_hidden_parquet_payload(tmp_path: Path, spill: bool) -> None:
    path = tmp_path / "history.parquet"
    pq.write_table(
        pa.table(
            {
                "id": [3, 5, 4, 1, 6, 2],
                "desk": ["a", "b", "a", "a", "b", "a"],
                "ts": [4, 8, None, None, 9, 2],
                "v": ["C", None, "D", "A", "F", None],
                "unread": [["extra"]] * 6,
            }
        ),
        path,
        row_group_size=2,
    )
    with Session(batch_size=1, max_state_rows=4 if spill else 100, spill_directory=tmp_path if spill else None) as s:
        s.read.parquet(path).createOrReplaceTempView("history")
        window = "OVER (PARTITION BY desk ORDER BY ts ASC NULLS LAST, id)"
        query = s.sql(f"""
            SELECT id, LAG(v, 1, 'start') {window} AS prev, LEAD(v, 1, 'end') {window} AS following,
                   ROW_NUMBER() {window} AS pos, LAG(v, -1) {window} AS next_or_null
            FROM history ORDER BY id
        """)
        assert query.toArrow().to_pydict() == {
            "id": [1, 2, 3, 4, 5, 6],
            "prev": ["C", "start", None, "A", "start", None],
            "following": ["D", "C", "A", "end", "F", "end"],
            "pos": [3, 1, 2, 4, 1, 2],
            "next_or_null": ["D", "C", "A", None, "F", None],
        }
        profile = query.profile()
        assert profile["parquetColumnChunksRead"] == 12
        assert profile["currentMemoryBytes"] == profile["currentSpillBytes"] == 0
        assert (profile["spillBytesWritten"] > 0) == spill


@pytest.mark.parametrize("limit", ["", " LIMIT 4"])
def test_sql_explicit_null_placement_with_ties(tmp_path: Path, limit: str) -> None:
    with Session(spill_directory=tmp_path, max_state_rows=4, batch_size=2) as s:
        s.createDataFrame({"id": range(6), "k": [4, None, 2, None, 2, 1]}).createOrReplaceTempView("t")
        query = s.sql(
            """
            SELECT id, k, DENSE_RANK() OVER (ORDER BY k ASC NULLS LAST) AS r
            FROM t ORDER BY k DESC NULLS FIRST, id
        """
            + limit
        )
        n = 4 if limit else 6
        assert query.toArrow().to_pydict() == {
            "id": [1, 3, 0, 2, 4, 5][:n],
            "k": [None, None, 4, 2, 2, 1][:n],
            "r": [4, 4, 3, 2, 2, 1][:n],
        }


@pytest.mark.parametrize(
    "expr",
    [
        "LAG(v, 1.5) OVER (ORDER BY id)",
        "LEAD(v, 2147483648) OVER (ORDER BY id)",
        "LEAD(v, id) OVER (ORDER BY id)",
        "LAG(v, 1, v) OVER (ORDER BY id)",
        "LEAD(v, 1) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
        "LAG(v) OVER (ORDER BY id NULLS SIDEWAYS)",
        "LEAD(missing) OVER (ORDER BY id)",
    ],
)
def test_invalid_offsets_fail_on_empty_input(expr: str) -> None:
    with Session() as s:
        s.createDataFrame(
            pa.table({"v": pa.array([], pa.string()), "id": pa.array([], pa.int32())})
        ).createOrReplaceTempView("t")
        with pytest.raises(QueryError):
            s.sql(f"SELECT {expr} AS result FROM t").collect()
