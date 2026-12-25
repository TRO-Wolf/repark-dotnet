from __future__ import annotations

import json
import sys
from pathlib import Path

import pyarrow as pa
import pytest
from repark_dotnet import QueryError, Session, _transport
from repark_dotnet import functions as F


def test_parquet_and_arrow_round_trip(tmp_path: Path) -> None:
    schema = pa.schema([("a", pa.int32()), ("s", pa.string())])
    with Session(batch_size=1) as session:
        frame = session.createDataFrame([(1, "a"), (None, "é")], schema)
        parquet, arrow = tmp_path / "rows.parquet", tmp_path / "rows.arrow"
        frame.write.parquet(parquet)
        from_parquet = session.read.parquet(parquet)
        from_parquet.write.arrow(arrow)
        assert session.read.arrow(arrow).toArrow().equals(frame.toArrow())
        with pytest.raises(FileExistsError):
            frame.write.arrow(arrow)
        frame.limit(0).write.mode("overwrite").arrow(arrow)
        empty = session.read.arrow(arrow).toArrow()
        assert empty.num_rows == 0 and empty.schema.equals(schema)


def test_indexed_ipc_input(tmp_path: Path) -> None:
    table = pa.table({"value": [1, None, 2]})
    file = tmp_path / "data.feather"
    with pa.ipc.new_file(str(file), table.schema) as writer:
        writer.write_table(table)
    with Session() as session:
        assert session.read.arrow(file).toArrow().equals(table)


def test_record_batch_and_stream_ingestion_preserve_schema_and_values() -> None:
    table = pa.table({"x": [1, 2, None, 4]})
    with Session() as session:
        reader = table.to_reader(max_chunksize=1)
        assert session.createDataFrame(reader).toArrow().equals(table)
        output = session.createDataFrame(table.to_reader(max_chunksize=2), ["id"]).toArrow()
        assert output.equals(table.rename_columns(["id"]))
        assert session.createDataFrame(table.to_batches()[0]).toArrow().equals(table)


def test_session_lifecycle_and_isolation() -> None:
    with Session() as session, Session() as other:
        frame = session.createDataFrame([{"a": 1, "b": 2}, {"b": 3, "c": 4}])
        assert frame.collect() == [{"a": 1, "b": 2, "c": None}, {"a": None, "b": 3, "c": 4}]
        with pytest.raises(ValueError, match="same session"):
            frame.unionAll(other.createDataFrame({"a": [1]}))
        directory = Path(session._temp.name)
        assert directory.is_dir()
    assert not directory.exists()
    with pytest.raises(RuntimeError, match="closed"):
        frame.collect()


def test_expression_operators_and_branch_reuse() -> None:
    with Session() as session:
        base = session.createDataFrame([(1, None), (2, True), (3, False)], ["a", "ok"])
        expr = (~F.col("ok")).isNull() | (F.col("ok") & (F.col("a") != 1))
        result = base.where(expr).select((10 - 2 * F.col("a")).alias("x"))
        assert result.collect() == [{"x": 8}, {"x": 6}]
        assert base.count() == 3
        with pytest.raises(TypeError, match="predicates"):
            bool(F.col("ok"))


def test_derive_replace_drop_and_deduplicate_rows() -> None:
    with Session(batch_size=2) as session:
        frame = session.createDataFrame({"item": [1, 1, None, None], "source": ["a", "b", "c", "d"]})
        result = (
            frame.withColumn("value", F.col("item") * 10)
            .withColumn("item", F.col("item") + 1)
            .drop("source", "unused")
            .distinct()
            .orderBy("value")
        )
        assert result.collect() == [{"item": None, "value": None}, {"item": 2, "value": 10}]
        assert frame.count() == 4


def test_input_schema_names_handle_column_dicts_and_reject_duplicate_row_fields() -> None:
    with Session() as session:
        assert session.createDataFrame({"item": [1]}, ["id"]).collect() == [{"id": 1}]
        with pytest.raises(ValueError, match="unique"):
            session.createDataFrame([(1, 2)], ["id", "id"])


def test_long_chain_of_captured_temp_views_stores_each_plan_once() -> None:
    with Session() as session:
        session.createDataFrame({"x": [7]}).createOrReplaceTempView("stage0")
        for i in range(1, 18):
            session.sql(f"SELECT * FROM stage{i - 1}").createOrReplaceTempView(f"stage{i}")
        query = session.sql("SELECT * FROM stage17")
        request = session._request("execute", query._plan)
        assert len(request["bindings"]) == 18
        assert len(json.dumps(request)) < 16_384
        assert query.collect() == [{"x": 7}]


def fake_host(monkeypatch: pytest.MonkeyPatch, script: str) -> None:
    prelude = """
import json, sys, time
import pyarrow as pa
json.load(sys.stdin)
output = sys.stdout.buffer
"""
    monkeypatch.setattr(_transport, "_host_command", lambda: [sys.executable, "-c", prelude + script])


def test_worker_failure_after_final_batch_rejects_results_and_preserves_sink(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake_host(
        monkeypatch,
        """
table = pa.table({'x': [1, 2]})
with pa.ipc.new_stream(output, table.schema) as writer:
    writer.write_table(table)
output.flush()
sys.stderr.write('x' * 131072 + '\\n' + json.dumps({'code': 'late_error', 'message': 'final commit failed'}))
sys.exit(1)
""",
    )
    target = tmp_path / "unchanged.arrow"
    target.write_bytes(b"old contents")
    with Session() as session:
        frame = session.createDataFrame({"x": [1]})
        with pytest.raises(QueryError, match="final commit failed") as error:
            frame.collect()
        assert error.value.code == "late_error"
        with pytest.raises(QueryError, match="final commit failed"):
            frame.write.mode("overwrite").arrow(target)
        assert target.read_bytes() == b"old contents"
        assert list(tmp_path.iterdir()) == [target]


def test_early_stream_exit_and_session_close_reap_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_host(
        monkeypatch,
        """
table = pa.table({'x': [1, 2]})
writer = pa.ipc.new_stream(output, table.schema)
writer.write_table(table)
output.flush()
time.sleep(30)
""",
    )
    with Session() as session:
        frame = session.createDataFrame({"x": [1]})
        with frame.iter_batches() as batches:
            assert batches.schema.names == ["x"]
            assert next(batches).num_rows == 2
            first = batches._process
        assert first is not None and first.poll() is not None
        abandoned = frame.iter_batches()
    assert abandoned._process is not None and abandoned._process.poll() is not None
    assert list(abandoned) == []


def test_malformed_result_raises_query_error(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_host(monkeypatch, "output.write(b'bad')\n")
    with Session() as session:
        with pytest.raises(QueryError, match="Invalid Arrow") as error:
            session.createDataFrame({"x": [1]}).collect()
        assert error.value.code == "invalid_response"
