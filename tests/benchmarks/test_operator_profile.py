from __future__ import annotations

import math
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from repark_dotnet import Session


def test_operator_costs_are_exclusive_and_reset_between_queries() -> None:
    with Session(batch_size=2, reuse_worker=True) as session:
        frame = session.createDataFrame({"id": [1, 2, 3, 4, 5]}).limit(3)
        for _ in range(2):
            profile = frame.profile()
            root, scan = profile["operators"]
            jit = profile["workerJit"]
            for name in ("compiledMethods", "compiledILBytes"):
                assert isinstance(jit[name], int) and jit[name] >= 0
            assert math.isfinite(jit["compilationMilliseconds"]) and jit["compilationMilliseconds"] >= 0
            gc = profile["workerGc"]
            assert gc["allocatedBytes"] >= root["inclusiveAllocatedBytes"]
            for counter in ("gen0Collections", "gen1Collections", "gen2Collections"):
                assert isinstance(gc[counter], int) and gc[counter] >= 0
            assert gc["pauseMilliseconds"] >= 0
            assert isinstance(gc["largeObjectHeapChangeBytes"], int | None)
            assert (root["id"], root["name"], root["depth"], root["rows"]) == (0, "limit", 0, 3)
            assert (scan["name"], scan["depth"], scan["rows"]) == ("scan", 1, 4)
            assert scan["batches"] == root["batches"] == 2
            assert root["reads"] == scan["reads"] == 1
            for op in (root, scan):
                assert 0 <= op["selfMilliseconds"] <= op["inclusiveMilliseconds"]
                assert 0 <= op["selfAllocatedBytes"] <= op["inclusiveAllocatedBytes"]
            assert math.isclose(root["selfMilliseconds"] + scan["selfMilliseconds"], root["inclusiveMilliseconds"])
            assert root["selfAllocatedBytes"] + scan["selfAllocatedBytes"] == root["inclusiveAllocatedBytes"]
            assert root["inclusiveMilliseconds"] <= profile["elapsedMilliseconds"]


def test_fused_operator_reports_only_executed_work(tmp_path: Path) -> None:
    path = tmp_path / "private.parquet"
    pq.write_table(pa.table({"x": [1, 2, 3]}), path)
    with Session() as session:
        session.read.parquet(path).createOrReplaceTempView("t")
        report = session.sql("SELECT SUM(x) AS total FROM t WHERE x >= 2").profile()
        assert any(op["name"] == "scanPipeline" for op in report["operators"])
        assert str(path) not in str(report["operators"])
        assert report["operators"][0]["rows"] == report["outputRows"] == 1


def test_scan_pipeline_separates_source_filter_arguments_and_reduction(tmp_path: Path) -> None:
    path = tmp_path / "hidden.parquet"
    pq.write_table(pa.table({"name": ["a", "b", "a", "a"], "x": [1, 2, 3, 4]}), path)
    with Session(reuse_worker=True, batch_size=2) as session:
        session.read.parquet(path).createOrReplaceTempView("t")
        frame = session.sql("SELECT name, SUM(x * 2) AS s FROM t WHERE x > 1 GROUP BY name")
        for _ in range(2):
            profile = frame.profile()
            ops = {op["name"]: op for op in profile["operators"]}
            assert ops["scanSource"]["rows"] == 4
            assert ops["scanFilter"]["rows"] == ops["aggregateArguments"]["rows"] == 3
            assert ops["scanPipeline"]["rows"] == 2
            stages = [ops[name] for name in ("scanPipeline", "aggregateArguments", "scanFilter", "scanSource")]
            assert [op["depth"] - stages[0]["depth"] for op in stages] == [0, 1, 2, 3]
            assert sum(op["selfAllocatedBytes"] for op in stages) == stages[0]["inclusiveAllocatedBytes"]
            assert math.isclose(sum(op["selfMilliseconds"] for op in stages), stages[0]["inclusiveMilliseconds"])
            assert str(path) not in str(profile["operators"])


def test_distinct_profile_counts_each_key_range_scan_once(tmp_path: Path) -> None:
    path = tmp_path / "pairs.parquet"
    pq.write_table(pa.table({"k": range(128), "v": range(128)}), path, row_group_size=16)
    with Session() as session:
        session.read.parquet(path).createOrReplaceTempView("t")
        profile = session.sql("SELECT k,COUNT(*) AS n FROM (SELECT DISTINCT k,v FROM t) AS d GROUP BY k").profile()
        assert profile["rangeDistinctSegments"] > 1
        (scan,) = [op for op in profile["operators"] if op["name"] == "scanPipeline"]
        assert scan["reads"] == profile["rangeDistinctSegments"]
        assert scan["rows"] == profile["distinctCountInputRows"] == 128
