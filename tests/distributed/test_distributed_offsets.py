from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterable
from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, TypedDict

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from repark_dotnet import Session, Window, jobs, shuffle
from repark_dotnet import functions as F
from repark_dotnet._distributed_stages import DistributedJobResult
from repark_dotnet._job_checkpoint import encoded
from repark_dotnet.distributed import DistributedPlan, PlacementError, scan

if TYPE_CHECKING:
    from repark_dotnet.jobs import Partition


class _RunOptions(TypedDict):
    reducers: int
    batch_size: int
    max_state_rows: int
    max_memory_bytes: int


def _parts(root: Path, table: pa.Table) -> list[Partition]:
    paths = []
    split = table.num_rows // 2
    for index, (fmt, part) in enumerate((("ipc", table.slice(0, split)), ("parquet", table.slice(split)))):
        path = root / f"input-{index}.{fmt}"
        if fmt == "ipc":
            with pa.ipc.new_stream(path, part.schema) as writer:
                writer.write_table(part, max_chunksize=3)
        else:
            pq.write_table(part, path, row_group_size=3)
        paths.append(jobs.Partition(str(index), path, fmt))
    return paths


def _rows(result: DistributedJobResult) -> list[dict[str, object]]:
    return [row for batch in result.iter_batches() for row in batch.to_pylist()]


def _bag(rows: Iterable[dict[str, object]]) -> Counter[tuple[object, ...]]:
    return Counter(tuple(row.values()) for row in rows)


@pytest.mark.parametrize("descending,nulls_first", [(False, False), (False, True), (True, False), (True, True)])
def test_partitioned_offsets_match_native_with_explicit_null_order_and_replay(
    tmp_path: Path, descending: bool, nulls_first: bool
) -> None:
    table = pa.table(
        {
            "id": pa.array(range(39), type=pa.int32()),
            "segment": [None if i % 3 == 0 else "hot" if i % 3 == 1 else "cold" for i in range(39)],
            "value": [None if i % 5 == 0 else i % 7 for i in range(39)],
        }
    )
    source = scan(_parts(tmp_path, table))
    grouped = source.group_by("id", "segment").agg(F.max("value").alias("value"))
    order = F._SortKey("value", descending, nulls_first)
    window = Window.partitionBy("segment").orderBy(order, "id")
    previous = F.lag("value", 2, -17).over(window)
    following = F.lead("id", 1).over(window)
    ranking = F.dense_rank().over(window)
    plan = grouped.window("previous", previous).window("following", following).window("rank", ranking)
    description = plan.explain(reducers=5)
    assert description["stages"][0]["requiredOrder"][0] == {
        "column": "value",
        "descending": descending,
        "nullsFirst": nulls_first,
    }
    assert description["stages"][0]["distribution"]["keys"] == ["segment"]
    options: _RunOptions = dict(reducers=5, batch_size=3, max_state_rows=8, max_memory_bytes=256 << 10)
    result = plan.run(tmp_path / "checkpoint", **options)
    assert isinstance(result, DistributedJobResult)
    with Session() as native:
        expected = native.createDataFrame(table).groupBy("id", "segment").agg(F.max("value").alias("value"))
        expected = (
            expected.withColumn("previous", previous).withColumn("following", following).withColumn("rank", ranking)
        )
        assert _bag(_rows(result)) == _bag(expected.collect())
    assert len(result.stages) == 3
    assert all(len(stage.exchanges) == 5 and len(stage.partitions) == 5 for stage in result.stages)
    assert any(part.rows == 0 for part in result.stages[0].partitions)
    commits = {path: path.read_bytes() for path in result.checkpoint.rglob("winner/commit.json")}
    assert plan.run(result.checkpoint, **options) == result
    assert all(path.read_bytes() == content for path, content in commits.items())
    changed = (
        grouped.window("previous", F.lag("value", 2, -18).over(window))
        .window("following", following)
        .window("rank", ranking)
    )
    with pytest.raises(jobs.JobError) as mismatch:
        changed.run(result.checkpoint, **options)
    assert mismatch.value.code == "checkpoint_mismatch"
    assert all(path.read_bytes() == content for path, content in commits.items())


@pytest.mark.parametrize("offset", [-2147483647, -1, 0, 1, 2147483647])
def test_offset_schema_nullable_default_and_field_metadata(tmp_path: Path, offset: int) -> None:
    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False, metadata={b"origin": b"immutable-id"}),
            pa.field("segment", pa.string(), nullable=False),
        ],
        metadata={b"table": b"source"},
    )
    table = pa.Table.from_arrays([pa.array([1, 2, 3], type=pa.int32()), pa.array(["one", "one", "two"])], schema=schema)
    grouped = scan(_parts(tmp_path, table)).group_by("id", "segment").agg(F.count().alias("n"))
    window = Window.partitionBy("segment").orderBy("id")
    expression = F.lag("id", offset, "7").over(window)
    plan = grouped.window("shifted", expression)
    result = plan.run(tmp_path / "metadata", reducers=3, batch_size=1, max_state_rows=8)
    assert isinstance(result, DistributedJobResult)
    with Session() as native:
        frame = native.createDataFrame(table).groupBy("id", "segment").agg(F.count().alias("n"))
        expected = frame.withColumn("shifted", expression).toArrow()
    for part in result.partitions:
        with pa.ipc.open_stream(part.path) as reader:
            assert reader.schema.equals(expected.schema, check_metadata=True)
            assert reader.schema.field("shifted").metadata == {b"origin": b"immutable-id"}
            assert not reader.schema.field("shifted").nullable
    assert _bag(_rows(result)) == _bag(expected.to_pylist())
    null_default = grouped.window("shifted", F.lead("id", offset).over(window))
    description = null_default.explain()
    assert ("shifted: int32 not null" in description["outputSchema"]) == (offset == 0)


@pytest.mark.parametrize("spill", [False, True])
def test_empty_offset_groups_have_exact_native_schema(tmp_path: Path, spill: bool) -> None:
    schema = pa.schema([pa.field("segment", pa.string(), nullable=False), pa.field("id", pa.int64(), nullable=False)])
    table = pa.Table.from_batches([], schema=schema)
    grouped = scan(_parts(tmp_path, table)).group_by("segment", "id").agg(F.count().alias("n"))
    window = Window.partitionBy("segment").orderBy("id")
    expr = F.lead("n", default=11).over(window)
    plan = grouped.window("following", expr)
    result = plan.run(tmp_path / "empty", reducers=3, spill=spill)
    assert isinstance(result, DistributedJobResult) and _rows(result) == []
    assert len(result.partitions) == 3 and all(part.rows == 0 for part in result.partitions)
    with Session() as native:
        frame = native.createDataFrame(table).groupBy("segment", "id").agg(F.count().alias("n"))
        expected = native._analyze(frame.withColumn("following", expr)._plan)
    for part in result.partitions:
        with pa.ipc.open_stream(part.path) as reader:
            assert reader.schema.equals(expected, check_metadata=True)
    assert result == plan.run(result.checkpoint, reducers=3, spill=spill)


@pytest.mark.parametrize(
    "dtype,values,fallback",
    [
        (pa.decimal128(10, 3), [Decimal("1.200"), Decimal("2.300")], Decimal("-1.125")),
        (pa.date32(), [date(2026, 1, 1), date(2026, 1, 2)], date(1970, 1, 1)),
        (
            pa.timestamp("us", "UTC"),
            [datetime(2026, 1, 1, tzinfo=timezone.utc), datetime(2026, 1, 2, tzinfo=timezone.utc)],
            datetime(1970, 1, 1, tzinfo=timezone.utc),
        ),
    ],
)
def test_typed_literal_defaults_use_native_analysis(
    tmp_path: Path, dtype: pa.DataType, values: list[object], fallback: F.Scalar
) -> None:
    table = pa.table({"segment": ["one", "one"], "id": [1, 2], "value": pa.array(values, type=dtype)})
    grouped = scan(_parts(tmp_path, table)).group_by("segment", "id").agg(F.max("value").alias("value"))
    window = Window.partitionBy("segment").orderBy("id")
    expr = F.lead("value", default=fallback).over(window)
    result = grouped.window("shifted", expr).run(tmp_path / "typed", reducers=3)
    assert isinstance(result, DistributedJobResult)
    with Session() as native:
        expected = native.createDataFrame(table).groupBy("segment", "id").agg(F.max("value").alias("value"))
        expected = expected.withColumn("shifted", expr)
        assert _bag(_rows(result)) == _bag(expected.collect())


def test_schema_only_preflight_precedes_checkpoint_and_never_executes_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    grouped = (
        scan(_parts(tmp_path, pa.table({"segment": [1, 1], "id": [1, 2]})))
        .group_by("segment", "id")
        .agg(F.count().alias("n"))
    )
    window = Window.partitionBy("segment").orderBy("id")
    analyze = Session._analyze
    observed: list[pa.Schema] = []
    checkpoint = tmp_path / "never"

    def inspect(session: Session, plan: dict[str, object]) -> pa.Schema:
        assert not checkpoint.exists()
        assert plan["op"] == "withColumn"
        source = plan["input"]
        assert isinstance(source, dict)
        with pa.ipc.open_stream(session._sources[source["name"]]) as reader:
            assert sum(batch.num_rows for batch in reader) == 0
        schema = analyze(session, plan)
        observed.append(schema)
        return schema

    monkeypatch.setattr(Session, "_analyze", inspect)
    monkeypatch.setattr(Session, "_execute", lambda *args: pytest.fail("Preflight executed source rows"))
    monkeypatch.setattr(shuffle, "_side", lambda *args: pytest.fail("Preflight launched a mapper"))
    plan = grouped.window("shifted", F.lag("id", default="bad integer").over(window))
    with pytest.raises(PlacementError, match="Invalid distributed lag/lead"):
        plan.run(checkpoint)
    assert not checkpoint.exists()
    good = grouped.window("shifted", F.lag("n", default="7").over(window))
    assert "shifted: int64 not null" in good.explain()["outputSchema"]
    assert len(observed) == 1 and not checkpoint.exists()


def test_structural_rejection_tampered_stage_bytes_and_ranking_fast_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    grouped = (
        scan(_parts(tmp_path, pa.table({"segment": [1], "id": [1]})))
        .group_by("segment", "id")
        .agg(F.count().alias("n"))
    )
    window = Window.partitionBy("segment").orderBy("id")
    valid = F.lag("id").over(window)
    definition = valid._expr["window"]
    assert isinstance(definition, dict)
    invalid: list[dict[str, object]] = [
        {**definition, "partition": []},
        {**definition, "column": "missing"},
        {**definition, "default": {"col": "id"}},
        {**definition, "default": {"lit": 1, "op": "currentTimestamp"}},
        {**definition, "offset": True},
        {**definition, "offset": 2**31},
        {**definition, "default": {"lit": "x" * (48 << 10)}},
        {**definition, "frame": "rowsUnboundedPrecedingToCurrent"},
        {**definition, "order": [{"column": "id", "descending": False, "nullsFirst": "yes"}]},
    ]
    monkeypatch.setattr(
        Session, "_analyze", lambda *args: pytest.fail("Structural/ranking preflight launched native analysis")
    )
    for spec in invalid:
        stage = {"op": "window", "name": "shifted", "expression": {"window": spec}}
        tampered = replace(grouped, _stages=(encoded(stage),))
        with pytest.raises(PlacementError):
            tampered.run(tmp_path / "never")
    assert not (tmp_path / "never").exists()
    assert grouped.window("rank", F.rank().over(window)).explain()["stages"][0]["op"] == "window"
    with pytest.raises(PlacementError):
        grouped.window("shifted", F.lag("id").over(Window.orderBy("id")))


def test_defaults_are_immutable_after_plan_construction_and_native_rejects_tampering(tmp_path: Path) -> None:
    grouped = (
        scan(_parts(tmp_path, pa.table({"segment": [1], "id": [1]})))
        .group_by("segment", "id")
        .agg(F.count().alias("n"))
    )
    expression = F.lag("n", default=7).over(Window.partitionBy("segment").orderBy("id"))
    plan = grouped.window("shifted", expression)
    definition = expression._expr["window"]
    assert isinstance(definition, dict)
    definition["default"] = {"lit": "bad integer"}
    assert "shifted: int64 not null" in plan.explain()["outputSchema"]
    stage = json.loads(plan._stages[0])
    stage["expression"]["window"]["default"] = {"lit": {"type": "unknown", "value": 7}}
    tampered: DistributedPlan = replace(plan, _stages=(encoded(stage),))
    with pytest.raises(PlacementError, match="Invalid distributed lag/lead"):
        tampered.run(tmp_path / "never")
    assert not (tmp_path / "never").exists()
