"""Join chains may use proven unique columns without assuming distinct input data."""

from __future__ import annotations

from pathlib import Path

import pytest
from repark_dotnet import Session


@pytest.mark.parametrize("enabled", [True, False])
@pytest.mark.parametrize("spill", [True, False])
def test_grouped_build_bounds_keep_duplicate_probes(tmp_path: Path, enabled: bool, spill: bool) -> None:
    with Session(spill_directory=tmp_path if spill else None, unique_join_bounds=enabled, reorder_joins=False) as s:
        probe = s.createDataFrame({"seq": range(6), "id": [2, 2, 2, 3, 4, None], "region": [9, 9, 9, 8, 7, 7]})
        s.createDataFrame({"raw": [2, 2, 4, 4, 4, None]}).createOrReplaceTempView("t")
        keys = s.sql("SELECT raw AS id FROM (SELECT raw, COUNT(*) AS n FROM t GROUP BY raw) AS g WHERE n > 1")
        regions = s.createDataFrame({"region": [9, 9, 9, 8, 7]}).distinct()
        q = probe.join(keys, "id").join(regions, "region")
        assert sorted(row["seq"] for row in q.collect()) == [0, 1, 2, 4]
        steps = q.profile()["joinOrders"][0]["steps"]
        assert [step["outputRows"] for step in steps] == [4, 4]
        assert [step["outputRowsUpperBound"] for step in steps] == ([6, 6] if enabled else [None, None])


@pytest.mark.parametrize("unique", [True, False])
def test_right_payload_key_stays_unique_only_after_many_to_one_join(tmp_path: Path, unique: bool) -> None:
    with Session(spill_directory=tmp_path, reorder_joins=False) as s:
        ids = s.createDataFrame({"id": [1, 1, 2]})
        if unique:
            ids = ids.distinct()
        s.createDataFrame({"code": [11, 21, 31, 31]}).createOrReplaceTempView("lookups")
        # id is a count and can repeat. The unique code survives as a right
        # payload only when each row can match at most one left row.
        lookup = s.sql("SELECT COUNT(*) AS id, code FROM lookups GROUP BY code")
        other = s.createDataFrame({"code": [11, 11, 21, 31]})
        q = ids.join(lookup, "id").join(other, "code")
        assert sorted(q.toArrow()["code"].to_pylist()) == ([11, 11, 21, 31] if unique else [11, 11, 11, 11, 21, 21, 31])
        steps = q.profile()["joinOrders"][0]["steps"]
        assert steps[-1]["outputRowsUpperBound"] == (4 if unique else None)
