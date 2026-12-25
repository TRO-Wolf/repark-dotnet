"""Tiny checks for qualification guards; scale trials remain explicit CLI work."""

from __future__ import annotations

import argparse
import io
import json
import unittest
from collections.abc import Iterator
from contextlib import redirect_stderr
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast
from unittest.mock import patch

from qualify_partition_writes import (
    Inventory,
    check_consolidation,
    check_reuse,
    expected_stats,
    main,
    owned_work,
    parse_rows,
    read_inventory,
)
from repark_dotnet.iceberg import Catalog, IcebergFileInfo, TableInspection


def _file(index: int, rows: int = 1) -> IcebergFileInfo:
    return {
        "file_path": f"file:///owned/data/{index}.parquet",
        "file_size_in_bytes": rows * 8,
        "record_count": rows,
        "spec_id": 0,
        "content": 0,
        "file_format": "PARQUET",
    }


def _pin() -> TableInspection:
    return {
        "uuid": "table-uuid",
        "snapshot_id": 42,
        "format_version": 2,
        "schema_id": 0,
        "spec_id": 0,
        "history": (),
        "refs": {},
    }


class _Pages:
    table_uuid = "table-uuid"
    snapshot_id: int | None = 42

    def __init__(self, pages: tuple[tuple[IcebergFileInfo, ...], ...]) -> None:
        self.pages = pages
        self.closed = False

    def __enter__(self) -> _Pages:
        return self

    def __exit__(self, *args: object) -> None:
        self.closed = True

    def __iter__(self) -> Iterator[tuple[IcebergFileInfo, ...]]:
        return iter(self.pages)


class _Catalog:
    def __init__(self, files: tuple[IcebergFileInfo, ...], page_size: int = 8) -> None:
        self.expected_files = files
        self.pages = _Pages(tuple(files[offset : offset + page_size] for offset in range(0, len(files), page_size)))
        self.selections: list[int | None] = []

    def file_pages(self, identifier: str, *, snapshot_id: int | None = None, page_size: int = 8) -> _Pages:
        self.selections.append(snapshot_id)
        return self.pages

    def files(self, identifier: str, *, snapshot_id: int | None = None) -> tuple[IcebergFileInfo, ...]:
        self.selections.append(snapshot_id)
        return self.expected_files


class QualificationTests(unittest.TestCase):
    def test_exact_quarter_statistics(self) -> None:
        self.assertEqual(
            expected_stats(8, replaced=False),
            {"east": {"count": 2, "sum": 1, "min": 0, "max": 1}, "west": {"count": 6, "sum": 27, "min": 2, "max": 7}},
        )
        self.assertEqual(expected_stats(8, replaced=True)["east"], {"count": 2, "sum": 17, "min": 8, "max": 9})

    def test_rows_accept_scale_sizes_and_reject_invalid_quarters(self) -> None:
        for value, expected in (("1M", 1_000_000), ("10m", 10_000_000), ("100M", 100_000_000), ("8_192", 8192)):
            self.assertEqual(parse_rows(value), expected)
        for value in ("0", "3", "6", "100000004", "nan", "1.5M"):
            with self.assertRaises(argparse.ArgumentTypeError):
                parse_rows(value)

    def test_multiple_pages_are_pinned_complete_and_match_legacy(self) -> None:
        files = tuple(_file(index) for index in range(17))
        catalog = _Catalog(files)
        result = read_inventory(cast(Catalog, catalog), _pin(), "pages", 8, compare_legacy=True)
        self.assertEqual(result.files, files)
        self.assertEqual(result.page_count, 3)
        self.assertEqual(result.summary()["record_count"], 17)
        self.assertEqual(catalog.selections, [42, 42])
        self.assertTrue(catalog.pages.closed)

    def test_single_file_is_a_valid_single_page(self) -> None:
        catalog = _Catalog((_file(0),))
        result = read_inventory(cast(Catalog, catalog), _pin(), "pages", 8, compare_legacy=True)
        self.assertEqual((len(result.files), result.page_count), (1, 1))

    def test_legacy_mode_never_uses_pages(self) -> None:
        catalog = _Catalog((_file(0),))
        result = read_inventory(cast(Catalog, catalog), _pin(), "files", 8, compare_legacy=False)
        self.assertEqual(result.files, catalog.expected_files)
        self.assertFalse(catalog.pages.closed)
        self.assertEqual(catalog.selections, [42])

    def test_inventory_rejects_duplicate_paths_and_closes_pages(self) -> None:
        catalog = _Catalog((_file(0), _file(0)))
        with self.assertRaisesRegex(RuntimeError, "duplicate physical paths"):
            read_inventory(cast(Catalog, catalog), _pin(), "pages", 8, compare_legacy=False)
        self.assertTrue(catalog.pages.closed)

    def test_inventory_rejects_changed_pin_and_closes_pages(self) -> None:
        catalog = _Catalog((_file(0),))
        catalog.pages.snapshot_id = 43
        with self.assertRaisesRegex(RuntimeError, "pin changed"):
            read_inventory(cast(Catalog, catalog), _pin(), "pages", 8, compare_legacy=False)
        self.assertTrue(catalog.pages.closed)

    def test_inventory_rejects_legacy_mismatch(self) -> None:
        catalog = _Catalog((_file(0),))
        catalog.expected_files = (_file(1),)
        with self.assertRaisesRegex(RuntimeError, "files.*pages disagree"):
            read_inventory(cast(Catalog, catalog), _pin(), "pages", 8, compare_legacy=True)

    def test_reuse_requires_unchanged_physical_entries_and_exact_row_counts(self) -> None:
        before = Inventory((_file(0, 2), _file(1, 6)), 1, "table-uuid", 42)
        after = Inventory((_file(2, 2), _file(1, 6)), 1, "table-uuid", 43)
        self.assertEqual(check_reuse(before, after, 8)["rows_on_reused_files"], 6)
        changed: IcebergFileInfo = {**_file(1, 6), "file_size_in_bytes": 999}
        with self.assertRaisesRegex(RuntimeError, "metadata changed"):
            check_reuse(before, Inventory((_file(2, 2), changed), 1, "table-uuid", 43), 8)
        with self.assertRaisesRegex(RuntimeError, "Untouched physical files"):
            check_reuse(before, Inventory((_file(2, 2), _file(3, 6)), 1, "table-uuid", 43), 8)

    def test_consolidation_rejects_batch_sized_files(self) -> None:
        fragmented = Inventory(tuple(_file(index, 8192) for index in range(128)), 16, "table-uuid", 42)
        with self.assertRaisesRegex(RuntimeError, "did not consolidate"):
            check_consolidation(fragmented, fragmented, 1_048_576)
        before = Inventory((_file(0, 250_000), _file(1, 750_000)), 1, "table-uuid", 42)
        after = Inventory((_file(2, 250_000), _file(1, 750_000)), 1, "table-uuid", 43)
        check_consolidation(before, after, 1_000_000)

    def test_output_is_never_clobbered(self) -> None:
        with TemporaryDirectory() as folder:
            output = Path(folder) / "existing.json"
            output.write_text("keep", encoding="utf-8")
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exit_status:
                main(["--rows", "4", "--inventory", "files", "--output", str(output)])
            self.assertEqual(exit_status.exception.code, 2)
            self.assertEqual(output.read_text(encoding="utf-8"), "keep")

    def test_cleanup_removes_only_owned_work(self) -> None:
        with TemporaryDirectory() as parent:
            sibling = Path(parent) / "keep"
            sibling.write_text("keep", encoding="utf-8")
            with owned_work(Path(parent), False) as work:
                (work / "owned").write_text("owned", encoding="utf-8")
                self.assertEqual(work.parent, Path(parent))
            self.assertFalse(work.exists())
            self.assertEqual(sibling.read_text(encoding="utf-8"), "keep")

    def test_failure_is_recorded_and_default_does_not_run_at_scale(self) -> None:
        with TemporaryDirectory() as folder:
            output = Path(folder) / "failed.json"
            with (
                patch("qualify_partition_writes.qualify", side_effect=RuntimeError("injected failure")) as execute,
                redirect_stderr(io.StringIO()),
                unittest.mock.patch("sys.stdout", new_callable=io.StringIO),
            ):
                code = main(["--inventory", "files", "--output", str(output), "--work-root", folder])
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(code, 1)
            self.assertEqual(report["status"], "failed")
            self.assertEqual(report["error"]["message"], "injected failure")
            self.assertLess(report["rows"], 1_000_000)
            self.assertEqual(execute.call_count, 1)
            self.assertEqual(list(Path(folder).iterdir()), [output])


if __name__ == "__main__":
    unittest.main()
