from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path

import pytest

from tools.benchmarks import proc_memory as memory


def mapping(
    name: str = "",
    *,
    start: int = 0x10000,
    inode: int = 0,
    rss: int = 16,
    dirty: int = 12,
    anonymous: int = 8,
) -> str:
    return (
        f"{start:x}-{start + 0x10000:x} rw-p 00000000 00:00 {inode} {name}\n"
        f"Size: 64 kB\nRss: {rss} kB\nPrivate_Dirty: {dirty} kB\nAnonymous: {anonymous} kB\n"
        "VmFlags: rd wr mr mw me ac sd\n"
    )


def stat(*, pid: int = 123, started: str = "99") -> str:
    fields = ["S", *(["0"] * 19)]
    fields[19] = started
    return f"{pid} (worker ) with spaces)) {' '.join(fields)}\n"


def process(proc: Path) -> Path:
    root = proc / "123"
    root.mkdir()
    (root / "stat").write_text(stat())
    (root / "smaps").write_text(mapping())
    return root


def test_categories_partition_rss_and_keep_file_cow_pages_separate() -> None:
    names = (
        ("", 0, "anonymous"),
        ("[heap]", 0, "heap"),
        ("[stack:123]", 0, "stack"),
        ("[anon:private-name]", 0, "named_anonymous"),
        ("[anon_shmem:private-name]", 1, "named_shared_anonymous"),
        ("/secret/file (deleted)", 12, "file"),
        ("[vdso]", 0, "special"),
        ("/private-unidentified-name", 0, "other_named"),
        ("", 13, "file"),
    )
    text = "".join(mapping(name, start=(i + 1) * 0x10000, inode=inode) for i, (name, inode, _) in enumerate(names))
    result = memory.parse_smaps(text.splitlines())
    total = result["totals"]
    assert total["mapping_count"] == 9
    assert total["rss_bytes"] == 9 * 16 * 1024
    assert total["private_dirty_bytes"] == 9 * 12 * 1024
    assert total["anonymous_bytes"] == total["non_anonymous_rss_bytes"] == 9 * 8 * 1024
    assert total["private_anonymous_dirty_min_bytes"] == 9 * 4 * 1024
    assert total["private_anonymous_dirty_max_bytes"] == 9 * 8 * 1024
    assert sum(item["rss_bytes"] for item in result["categories"].values()) == total["rss_bytes"]
    for _, _, category in names:
        assert result["categories"][category]["mapping_count"] == (2 if category == "file" else 1)
    file = result["categories"]["file"]
    assert file["anonymous_bytes"] == 16 * 1024
    assert file["non_anonymous_rss_bytes"] == 16 * 1024
    serialized = json.dumps(result)
    for private in ("private-name", "/secret", "/private", "10000-"):
        assert private not in serialized


def test_dirty_anonymous_intersection_is_bounded_per_mapping() -> None:
    text = mapping(rss=16, dirty=8, anonymous=4) + mapping(start=0x20000, rss=16, dirty=2, anonymous=16)
    result = memory.parse_smaps(text.splitlines())["totals"]
    assert result["private_anonymous_dirty_min_bytes"] == 2 * 1024
    assert result["private_anonymous_dirty_max_bytes"] == 6 * 1024


def test_unknown_kernel_fields_are_ignored_and_zero_is_a_valid_count() -> None:
    text = mapping("[stack]", rss=0, dirty=0, anonymous=0).replace("VmFlags:", "Future_Counter: 42 kB\nVmFlags:")
    result = memory.parse_smaps(text.splitlines())
    assert result["totals"]["rss_bytes"] == 0
    assert result["categories"]["stack"]["mapping_count"] == 1
    assert result["categories"]["file"]["mapping_count"] == 0


@pytest.mark.parametrize(
    "text",
    [
        "",
        "Rss: 16 kB\n",
        mapping().replace("Rss: 16 kB\n", ""),
        mapping().replace("Private_Dirty: 12 kB\n", ""),
        mapping().replace("Anonymous: 8 kB\n", ""),
        mapping().replace("VmFlags: rd wr mr mw me ac sd\n", ""),
        mapping().replace("Rss: 16 kB", "Rss: -1 kB"),
        mapping().replace("Rss: 16 kB", "Rss: 1 MB"),
        mapping().replace("Rss: 16 kB", "Rss: 16 kB\nRss: 16 kB"),
        mapping().replace("VmFlags:", "VmFlags: bad_flag\nVmFlags:"),
        mapping().replace("10000-20000", "20000-10000"),
        mapping().replace("10000-20000", "10000-10000"),
        mapping().replace("10000-20000", "not-a-range"),
        mapping(rss=65),
        mapping(dirty=17),
        mapping(anonymous=17),
        mapping() + mapping(),
        mapping(start=0x20000) + mapping(start=0x10000),
        mapping() + "broken header with 00:00 1\n",
    ],
)
def test_malformed_incomplete_and_repeated_mappings_are_rejected(text: str) -> None:
    with pytest.raises(ValueError):
        memory.parse_smaps(text.splitlines())


def test_process_identity_handles_comm_parentheses_and_checks_pid() -> None:
    assert memory.parse_process_start_ticks(stat(), 123) == 99
    for text in (stat(pid=124), stat(started="-1"), stat(started="1.5"), stat(started="True"), "123 (short) S"):
        with pytest.raises(ValueError):
            memory.parse_process_start_ticks(text, 123)


def test_snapshot_verifies_identity_and_retains_separate_read_bounds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    process(tmp_path)
    clock = iter((20, 30))
    monkeypatch.setattr(memory, "perf_counter_ns", lambda: next(clock))
    result = memory.mapping_snapshot(123, 99, tmp_path)
    assert result["status"] == "ok"
    assert result["process_start_ticks_before"] == result["process_start_ticks_after"] == 99
    assert (result["read_start_ns"], result["read_end_ns"]) == (20, 30)
    assert result["totals"] is not None and result["totals"]["rss_bytes"] == 16 * 1024
    assert result["errors"] == []
    assert str(tmp_path) not in json.dumps(result)


@pytest.mark.parametrize("content", [None, "", "malformed private mapping address/path"])
def test_unavailable_or_malformed_smaps_is_null_and_sanitized(tmp_path: Path, content: str | None) -> None:
    root = process(tmp_path)
    if content is None:
        (root / "smaps").unlink()
    else:
        (root / "smaps").write_text(content)
    result = memory.mapping_snapshot(123, 99, tmp_path)
    assert result["status"] == "unavailable"
    assert result["read_attempts"] == (1 if content is None else 2)
    assert result["totals"] is None and result["categories"] is None
    assert result["process_start_ticks_before"] == result["process_start_ticks_after"] == 99
    assert result["errors"] == [f"smaps_unavailable: {'FileNotFoundError' if content is None else 'ValueError'}"]
    assert "private mapping" not in json.dumps(result)
    assert str(tmp_path) not in json.dumps(result)


def test_missing_identity_never_publishes_mapping_totals(tmp_path: Path) -> None:
    root = process(tmp_path)
    (root / "stat").unlink()
    result = memory.mapping_snapshot(123, 99, tmp_path)
    assert result["status"] == "unavailable"
    assert result["totals"] is None and result["categories"] is None
    assert result["process_start_ticks_before"] is None and result["process_start_ticks_after"] is None
    assert result["errors"] == [
        "process_stat_before_unavailable: FileNotFoundError",
        "process_stat_after_unavailable: FileNotFoundError",
    ]


@pytest.mark.parametrize("ticks", [(100, 100), (99, 100)])
def test_reused_pid_or_replacement_during_read_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ticks: tuple[int, int]
) -> None:
    process(tmp_path)
    starts = iter(ticks)
    monkeypatch.setattr(memory, "process_start_ticks", lambda pid, proc: next(starts))
    with pytest.raises(memory.ProcessChangedError, match="Worker changed"):
        memory.mapping_snapshot(123, 99, tmp_path)


def test_identity_lost_after_read_discards_the_summary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = process(tmp_path)
    parser = memory.parse_smaps

    def parse_then_remove(lines: Iterable[str]) -> memory.MappingSummary:
        summary = parser(lines)
        (root / "stat").unlink()
        return summary

    monkeypatch.setattr(memory, "parse_smaps", parse_then_remove)
    result = memory.mapping_snapshot(123, 99, tmp_path)
    assert result["status"] == "unavailable"
    assert result["totals"] is None and result["categories"] is None
    assert result["errors"] == ["process_stat_after_unavailable: FileNotFoundError"]


def test_inconsistent_snapshot_gets_one_clean_retry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = process(tmp_path)
    parser = memory.parse_smaps
    calls = 0

    def parse(lines: Iterable[str]) -> memory.MappingSummary:
        nonlocal calls
        calls += 1
        if calls == 1:
            # A second open must see only the replacement content.
            (root / "smaps").write_text(mapping(rss=32))
            raise ValueError("discard transient mapping")
        return parser(lines)

    monkeypatch.setattr(memory, "parse_smaps", parse)
    result = memory.mapping_snapshot(123, 99, tmp_path)
    assert result["status"] == "ok"
    assert result["read_attempts"] == calls == 2
    assert result["totals"] is not None and result["totals"]["rss_bytes"] == 32 * 1024
    assert result["errors"] == []
