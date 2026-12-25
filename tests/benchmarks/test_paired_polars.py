from __future__ import annotations

from pathlib import Path

import pytest

from tools.benchmarks import paired_polars
from tools.benchmarks.paired_groups import generate, sha256


def test_orders_rotate_and_sql_matches_existing_workload() -> None:
    names = ["repark_dotnet", "polars", "repark_dotnet_no_page_reuse"]
    assert [paired_polars.sample_order(i, names) for i in range(4)] == [
        names,
        ["polars", "repark_dotnet_no_page_reuse", "repark_dotnet"],
        ["repark_dotnet_no_page_reuse", "repark_dotnet", "polars"],
        names,
    ]
    assert paired_polars.sql_for(17) == (
        "SELECT k, COUNT(*) AS n, SUM(v) AS total FROM numbers WHERE v >= 8 GROUP BY k"
    )


def test_compare_separates_fresh_cold_sessions_from_independent_warmups(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "input.parquet"
    generate(path, 17)
    calls: list[tuple[int, str, str]] = []
    counts: dict[int, int] = {}

    class FakeRunner:
        def __init__(self, name: str, python: Path, path: Path, rows: int, workers: int) -> None:
            self.name = name
            self.index = len(counts)
            counts[self.index] = 0
            self.metadata: dict[str, object] = {"input_sha256": sha256(path)}
            assert rows == 17 and workers == 4
            assert python == Path("python")
            calls.append((self.index, name, "open"))

        def request(self, action: str) -> dict[str, object]:
            calls.append((self.index, self.name, action))
            counts[self.index] += action == "query"
            return {"seconds": 1.0 if self.name == "repark_dotnet" else 2.0, "verified": True, "profile": {}}

        def close(self) -> None:
            calls.append((self.index, self.name, "close"))

    monkeypatch.setattr(paired_polars, "Runner", FakeRunner)
    report = paired_polars.compare(path, 17, 3, 2, 4, Path("python"), True)
    assert report["verified"] is True
    assert list(counts.values()) == [1] * 9 + [5] * 3
    assert report["cold_sample_order"] == report["warm_sample_order"]
    assert report["repark_dotnet_over_polars"] == {"cold": 0.5, "warm": 0.5}
    variants = report["variants"]
    assert isinstance(variants, dict)
    for variant in variants.values():
        assert len(variant["cold_process_metadata"]) == 3
        assert len(variant["cold_sample_seconds"]) == 3
        assert len(variant["warmup_seconds"]) == 2
        assert len(variant["warm_sample_seconds"]) == 3
    first_profile = next(i for i, call in enumerate(calls) if call[2] == "profile")
    assert all(action != "query" for _, _, action in calls[first_profile:])
    assert [(name, action) for _, name, action in calls if action == "query"][:9] == [
        (name, "query") for i in range(3) for name in paired_polars.sample_order(i, list(variants))
    ]


def test_rejects_unverified_result() -> None:
    class FakeRunner:
        def request(self, action: str) -> dict[str, object]:
            return {"seconds": 1.0}

    with pytest.raises(ValueError, match="verify"):
        paired_polars.checked_query(FakeRunner())  # type: ignore[arg-type]


@pytest.mark.parametrize("samples,warmups", [(0, 1), (1, 0)])
def test_rejects_empty_sampling(samples: int, warmups: int) -> None:
    with pytest.raises(ValueError, match="positive"):
        paired_polars.compare(Path("unused"), 17, samples, warmups, 4, Path("python"))
