from __future__ import annotations

import copy
from collections import defaultdict
from pathlib import Path
from typing import cast

import pyarrow.parquet as pq
import pytest

from tools.benchmarks import competitive


@pytest.mark.parametrize("rows", [1, 9, 10, 11, 127, 257, 1281, 8203])
def test_arithmetic_oracles_match_independent_rowwise_reductions(rows: int) -> None:
    skew: dict[int, list[int]] = defaultdict(list)
    high: dict[int, list[int]] = defaultdict(list)
    joined: dict[int, list[int]] = defaultdict(list)
    top: list[competitive.Row] = []
    keys = min(1_000_000, (rows + 3) // 4)
    for identity in range(rows):
        value = 3 * identity - 7
        skew[0 if identity % 10 < 9 else (identity // 10) % 127 + 1].append(value)
        high[identity % keys].append(value)
        if identity >= rows // 2:
            dimension = identity % 4096
            joined[dimension % 17].append(value * (dimension % 13 + 1))
        top.append((identity, identity % 997, value))
    for scenario, groups in (("skewed", skew), ("high_cardinality", high), ("join", joined)):
        target = [(key, len(values), sum(values)) for key, values in sorted(groups.items())]
        if scenario == "high_cardinality":
            target = target[:256]
        assert competitive.expected(scenario, rows) == target
    assert competitive.expected("topk", rows) == sorted(top, key=lambda row: (-row[1], row[0]))[:100]


def test_large_oracles_bound_high_cardinality_and_topk_output() -> None:
    assert [competitive.high_keys(rows) for rows in competitive.SCALES] == [250_000, 1_000_000, 1_000_000]
    groups = competitive.expected("high_cardinality", 100_000_000)
    assert len(groups) == 256 and all(row[1] == 100 for row in groups)
    assert groups[0] == (0, 100, 14_849_999_300)
    top = competitive.expected("topk", 100_000_000)
    assert top[0] == (996, 996, 2981) and top[-1] == (996 + 99 * 997, 996, 3 * (996 + 99 * 997) - 7)
    assert sum(row[1] for row in competitive.expected("skewed", 100_000_000)) == 100_000_000
    assert sum(row[1] for row in competitive.expected("join", 100_000_000)) == 50_000_000


def test_generator_is_deterministic_chunked_and_matches_contract(tmp_path: Path) -> None:
    root, duplicate = tmp_path / "first", tmp_path / "second"
    first = competitive.generate(root, 257, chunk_rows=31)
    second = competitive.generate(duplicate, 257, chunk_rows=31)
    assert first == second
    assert competitive.input_hashes(root) == competitive.input_hashes(duplicate)
    facts = pq.read_table(root / "facts.parquet")
    assert facts.num_rows == 257
    for identity, record in enumerate(facts.to_pylist()):
        assert record == {
            "id": identity,
            "skew_key": 0 if identity % 10 < 9 else 1 + (identity // 10) % 127,
            "high_key": identity % 65,
            "join_key": identity % 4096,
            "score": identity % 997,
            "v": 3 * identity - 7,
        }
    dimension = pq.read_table(root / "dimensions.parquet")
    assert dimension.num_rows == 4096
    assert dimension.to_pylist()[-1] == {"join_key": 4095, "bucket": 15, "weight": 1}
    for name in ("facts", "dimensions"):
        metadata = pq.read_metadata(root / f"{name}.parquet")
        assert all(metadata.row_group(i).num_rows <= 31 for i in range(metadata.num_row_groups))
        assert (root / f"{name}.parquet").stat().st_mode & 0o222 == 0


@pytest.mark.parametrize("rows,chunk_rows", [(0, 31), (100_000_001, 31), (17, 0), (17, 65_537)])
def test_generator_rejects_unbounded_or_empty_sizes(tmp_path: Path, rows: int, chunk_rows: int) -> None:
    with pytest.raises(ValueError, match="Rows must"):
        competitive.generate(tmp_path / "inputs", rows, chunk_rows)


@pytest.mark.parametrize("scenario", competitive.SCENARIOS)
def test_verification_checks_columns_values_integer_types_multiplicity_and_order(scenario: str) -> None:
    columns = competitive.COLUMNS[scenario]
    rows = competitive.expected(scenario, 8203)
    digest = competitive.verify((columns, rows), scenario, 8203)
    assert len(digest) == 64
    for changed in (rows[::-1], rows[:-1], [*rows, rows[-1]]):
        with pytest.raises(ValueError, match="ordered integer oracle"):
            competitive.verify((columns, changed), scenario, 8203)
    with pytest.raises(ValueError, match="ordered integer oracle"):
        competitive.verify((columns[::-1], rows), scenario, 8203)
    for invalid in (True, float(rows[0][0]), rows[0][0] + 1):
        changed = copy.deepcopy(rows)
        changed[0] = cast(competitive.Row, (invalid, *rows[0][1:]))
        with pytest.raises(ValueError, match="ordered integer oracle"):
            competitive.verify((columns, changed), scenario, 8203)


def test_sql_preserves_explicit_order_tie_breakers_and_high_cardinality_boundary() -> None:
    for scenario in competitive.SCENARIOS:
        assert "ORDER BY" in competitive.sql_for(scenario, 257)
    assert competitive.sql_for("topk", 257).endswith("ORDER BY score DESC, id ASC LIMIT 100")
    assert competitive.sql_for("high_cardinality", 257).endswith("GROUP BY high_key ORDER BY high_key LIMIT 256")
    assert "WHERE id >= 128" in competitive.sql_for("join", 257)
    with pytest.raises(ValueError, match="Unknown scenario"):
        competitive.sql_for("unknown", 257)
    with pytest.raises(ValueError, match="Unknown scenario"):
        competitive.expected("unknown", 257)


def test_samples_use_fresh_first_sessions_and_independently_warmed_sessions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    competitive.generate(tmp_path / "inputs", 257)
    root = tmp_path / "inputs"
    hashes = competitive.input_hashes(root)
    digest = competitive.output_hash(competitive.COLUMNS["topk"], competitive.expected("topk", 257))
    calls: list[tuple[int, str, str]] = []
    counts: dict[int, int] = {}

    class FakeRunner:
        def __init__(self, name: str, python: Path, root: Path, rows: int, scenario: str, memory_mib: int) -> None:
            self.index = len(counts)
            self.name = name
            self.metadata: competitive.Object = {"input_sha256": hashes}
            assert rows == 257 and scenario == "topk" and memory_mib == 64
            assert python == Path("python")
            counts[self.index] = 0
            calls.append((self.index, name, "open"))

        def request(self, action: str) -> competitive.Object:
            calls.append((self.index, self.name, action))
            counts[self.index] += action == "query"
            return {"seconds": 1.0, "verified": True, "output_sha256": digest, "profile": {}}

        def close(self) -> None:
            calls.append((self.index, self.name, "close"))

    monkeypatch.setattr(competitive, "Runner", FakeRunner)
    report = competitive.compare(root, 257, "topk", 3, 2, Path("python"), 64)
    assert report["verified"] is True
    assert list(counts.values()) == [1] * 9 + [5] * 3
    assert (
        report["first_sample_order"]
        == report["warm_sample_order"]
        == [
            ["repark_dotnet", "polars", "duckdb"],
            ["polars", "duckdb", "repark_dotnet"],
            ["duckdb", "repark_dotnet", "polars"],
        ]
    )
    first_profile = next(i for i, call in enumerate(calls) if call[2] == "profile")
    assert all(action != "query" for _, _, action in calls[first_profile:])
    variants = cast(dict[str, competitive.Object], report["variants"])
    for variant in variants.values():
        assert len(cast(list[object], variant["first_process_metadata"])) == 3
        assert len(cast(list[object], variant["first_sample_seconds"])) == 3
        assert len(cast(list[object], variant["warmup_seconds"])) == 2
        assert len(cast(list[object], variant["warm_sample_seconds"])) == 3
    assert len([call for call in calls if call[2] == "close"]) == len(counts)


@pytest.mark.parametrize(
    "result",
    [
        {},
        {"seconds": 1.0},
        {"verified": False, "seconds": 1.0, "output_sha256": "digest"},
        {"verified": True, "seconds": 1.0, "output_sha256": "wrong"},
        *[
            {"verified": True, "seconds": elapsed, "output_sha256": "digest"}
            for elapsed in (0.0, -1.0, True, float("nan"), float("inf"))
        ],
    ],
)
def test_rejects_unverified_mismatched_or_invalid_worker_sample(result: competitive.Object) -> None:
    class FakeRunner:
        def request(self, action: str) -> competitive.Object:
            return result

    with pytest.raises(ValueError, match="verify"):
        competitive.checked_query(cast(competitive.Runner, FakeRunner()), "digest")


@pytest.mark.parametrize("samples,warmups,memory_mib", [(0, 1, 64), (1, 0, 64), (1, 1, 0)])
def test_rejects_empty_sampling_and_memory(samples: int, warmups: int, memory_mib: int) -> None:
    with pytest.raises(ValueError, match="positive"):
        competitive.compare(Path("unused"), 17, "topk", samples, warmups, Path("python"), memory_mib)
