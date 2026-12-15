from __future__ import annotations

from collections import defaultdict
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from tools.benchmarks.paired_groups import expected, generate, sample_order, sha256, verify


@pytest.mark.parametrize("rows", [1, 2, 127, 128, 129, 256, 1027, 65537])
def test_formula_matches_independent_enumeration(rows: int) -> None:
    groups: dict[int, list[int]] = defaultdict(list)
    for value in range(rows // 2, rows):
        groups[value % 128].append(value)
    brute = [(key, len(values), sum(values)) for key, values in sorted(groups.items())]
    assert expected(rows) == brute
    verify(list(reversed(brute)), rows)
    with pytest.raises(ValueError, match="independent"):
        verify(brute + brute[:1], rows)


def test_input_is_deterministic_readonly_and_matches_query(tmp_path: Path) -> None:
    first, second = tmp_path / "first.parquet", tmp_path / "second.parquet"
    generate(first, 65539)
    generate(second, 65539)
    assert sha256(first) == sha256(second)
    assert first.stat().st_mode & 0o222 == 0
    file = pq.ParquetFile(first)
    assert file.metadata.num_row_groups == 2
    table = file.read().to_pydict()
    assert table["v"] == list(range(65539))
    assert table["k"] == [value % 128 for value in range(65539)]


def test_sample_order_alternates_pairs() -> None:
    assert [sample_order(i) for i in range(4)] == [
        ("baseline", "candidate"),
        ("candidate", "baseline"),
        ("baseline", "candidate"),
        ("candidate", "baseline"),
    ]


def test_compare_records_paired_samples_and_profiles_after_timing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tools.benchmarks import paired_groups

    path = tmp_path / "input.parquet"
    generate(path, 17)
    calls: list[tuple[str, str]] = []

    class FakeRunner:
        def __init__(self, python: Path, cli: Path | None, path: Path, rows: int, workers: int) -> None:
            self.name = python.name
            self.metadata: dict[str, object] = {"input_sha256": sha256(path)}
            assert rows == 17
            assert workers == 3

        def request(self, action: str) -> dict[str, object]:
            calls.append((self.name, action))
            return {"verified": True, "seconds": 2.0 if self.name == "baseline" else 1.0, "profile": {"outputRows": 9}}

        def close(self) -> None:
            calls.append((self.name, "close"))

    monkeypatch.setattr(paired_groups, "Runner", FakeRunner)
    report = paired_groups.compare(path, 17, 3, 1, 3, Path("baseline"), Path("candidate"), None, None)
    assert report["verified"] is True
    assert report["candidate_over_baseline"] == 0.5
    assert calls == [
        ("baseline", "query"),
        ("candidate", "query"),
        ("baseline", "query"),
        ("candidate", "query"),
        ("candidate", "query"),
        ("baseline", "query"),
        ("baseline", "query"),
        ("candidate", "query"),
        ("baseline", "profile"),
        ("candidate", "profile"),
        ("candidate", "close"),
        ("baseline", "close"),
    ]
    variants = report["variants"]
    assert isinstance(variants, dict)
    baseline = variants["baseline"]
    assert baseline["warmup_seconds"] == [2.0]
    assert baseline["sample_seconds"] == [2.0, 2.0, 2.0]
    assert baseline["median_seconds"] == 2.0
