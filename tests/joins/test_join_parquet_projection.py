"""File projection for filtered inner-join aggregates must preserve the original binding."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import QueryError, Session

SQL = (
    "SELECT bucket, COUNT(*) AS n, SUM(v * weight) AS total "
    "FROM facts INNER JOIN dims USING (k) WHERE {} GROUP BY bucket ORDER BY bucket"
)


def register(session: Session, root: Path, duplicate: bool = False) -> None:
    facts = pa.table({"unused": range(8), "v": range(1, 9), "k": [1, 2, 3, 4, 1, 2, 2, None], "id": range(8)})
    dims = pa.table(
        {
            "k": [1, 2, 2, None],
            "weight": [4, 3, 2, 1],
            "bucket": [2, 1, 1, 3],
            "unused" if duplicate else "other": range(4),
        }
    )
    for name, table in (("facts", facts), ("dims", dims)):
        path = root / f"{name}.parquet"
        pq.write_table(table, path, row_group_size=2)
        session.read.parquet(path).createOrReplaceTempView(name)


@pytest.mark.parametrize("enabled", [False, True])
def test_narrow_both_files_and_prune_only_complete_local_predicate(tmp_path: Path, enabled: bool) -> None:
    with Session(reuse_worker=True, join_predicate_pushdown=enabled, parquet_parallelism=2) as session:
        register(session, tmp_path)
        query = session.sql(SQL.format("id >= 4"))
        assert query.collect() == [{"bucket": 1, "n": 4, "total": 65}, {"bucket": 2, "n": 1, "total": 20}]
        p = query.profile()
        assert p["parquetColumnChunksRead"] == (12 if enabled else 24)
        assert p["parquetRowGroupsSkipped"] == (2 if enabled else 0)
        assert p["currentMemoryBytes"] == p["currentSpillBytes"] == 0
        mixed = session.sql(SQL.format("id >= 4 OR weight = 4"))
        assert mixed.collect() == [{"bucket": 1, "n": 4, "total": 65}, {"bucket": 2, "n": 2, "total": 24}]
        assert mixed.profile()["parquetRowGroupsSkipped"] == 0


def test_narrow_join_refuses_ambiguous_unused_column_and_preserves_overflow(tmp_path: Path) -> None:
    with Session() as session:
        register(session, tmp_path, duplicate=True)
        with pytest.raises(QueryError, match="(?i)duplicate|ambiguous"):
            session.sql(SQL.format("id >= 4")).collect()
        register(session, tmp_path)
        with pytest.raises(QueryError, match="(?i)overflow"):
            session.sql(SQL.format("id + 9223372036854775807 > 0 AND weight < 0")).collect()
