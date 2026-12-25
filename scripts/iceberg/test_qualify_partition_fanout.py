"""Small fixture and verification guard tests; no scale trial or writer runs here."""

from __future__ import annotations

import argparse
import io
import json
import unittest
from collections.abc import Iterator
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
from qualify_partition_fanout import (
    BATCH_ROWS,
    ZoneStats,
    expected_stats,
    fixture_batches,
    input_schema,
    label,
    local_data_path,
    main,
    owned_work,
    physical_file_stats,
    positive_int,
    stats_digest,
    verify_inventory,
)
from repark_dotnet.iceberg import Catalog, IcebergFileInfo, TableInspection


def _file(
    path: Path, ids: list[int], zones: list[int], *, labels: list[str | bytes | None] | None = None
) -> IcebergFileInfo:
    arrays = [pa.array(ids, type=pa.int64()), pa.array(zones, type=pa.int32())]
    if labels is not None:
        arrays.append(pa.array(labels, type=pa.string()))
    table = pa.Table.from_arrays(arrays, schema=input_schema("fixed-width" if labels is None else "utf8"))
    pq.write_table(table, path, row_group_size=BATCH_ROWS)
    return {
        "file_path": path.as_uri(),
        "file_size_in_bytes": path.stat().st_size,
        "record_count": len(ids),
        "spec_id": 0,
        "content": 0,
        "file_format": "PARQUET",
    }


def _pin() -> TableInspection:
    return {
        "uuid": "owned-table",
        "snapshot_id": 42,
        "format_version": 2,
        "schema_id": 0,
        "spec_id": 0,
        "history": (),
        "refs": {},
    }


class _Pages:
    table_uuid = "owned-table"
    snapshot_id: int | None = 42

    def __init__(self, files: tuple[IcebergFileInfo, ...], *, change_pin: bool = False) -> None:
        self.files = files
        self.change_pin = change_pin
        self.closed = False

    def __enter__(self) -> _Pages:
        return self

    def __exit__(self, *args: object) -> None:
        self.closed = True

    def __iter__(self) -> Iterator[tuple[IcebergFileInfo, ...]]:
        for file in self.files:
            yield (file,)
        if self.change_pin:
            self.snapshot_id = 43


class _Catalog:
    def __init__(self, files: tuple[IcebergFileInfo, ...], *, change_pin: bool = False) -> None:
        self.pages = _Pages(files, change_pin=change_pin)
        self.selections: list[int | None] = []

    def file_pages(self, identifier: str, *, snapshot_id: int | None = None, page_size: int = 128) -> _Pages:
        self.selections.append(snapshot_id)
        return self.pages


class FanoutQualificationTests(unittest.TestCase):
    def test_fixed_batch_schema_order_and_tail(self) -> None:
        batches = list(fixture_batches(BATCH_ROWS * 2 + 3, 7))
        self.assertEqual([batch.num_rows for batch in batches], [BATCH_ROWS, BATCH_ROWS, 3])
        for offset, batch in enumerate(batches):
            self.assertEqual(batch.schema, input_schema())
            ids = list(range(offset * BATCH_ROWS, offset * BATCH_ROWS + batch.num_rows))
            self.assertEqual(batch.column(0).to_pylist(), ids)
            self.assertEqual(batch.column(1).to_pylist(), [value % 7 for value in ids])
        # A large declared row count is never constructed eagerly.
        self.assertEqual(next(fixture_batches(100_000_000, 1024)).num_rows, BATCH_ROWS)

    def test_uneven_zone_statistics(self) -> None:
        self.assertEqual(
            expected_stats(8, 3),
            {0: ZoneStats(3, 9, 0, 6), 1: ZoneStats(3, 12, 1, 7), 2: ZoneStats(2, 7, 2, 5)},
        )
        self.assertEqual(
            stats_digest(expected_stats(8, 3)), stats_digest(dict(reversed(list(expected_stats(8, 3).items()))))
        )

    def test_binary_payload_preserves_arbitrary_bytes_and_rejects_corruption(self) -> None:
        with TemporaryDirectory() as folder:
            path = Path(folder) / "raw.parquet"
            batch = next(fixture_batches(14, 1, "binary"))
            values = batch.column(2).to_pylist()
            self.assertEqual([values[0], values[1], values[13]], [None, b"\x00\xff" + (1).to_bytes(8, "little"), b""])
            data = pa.Table.from_batches([batch])
            file = _file(path, list(range(14)), [0] * 14)
            pq.write_table(data, path)
            file["file_size_in_bytes"] = path.stat().st_size
            self.assertEqual(physical_file_stats(path, file, "binary")[1].count, 14)
            values[1] = b"\x00\xfe" + (1).to_bytes(8, "little")
            pq.write_table(data.set_column(2, data.schema.field(2), pa.array(values, type=pa.binary())), path)
            file["file_size_in_bytes"] = path.stat().st_size
            with self.assertRaisesRegex(RuntimeError, "Physical labels differ"):
                physical_file_stats(path, file, "binary")

    def test_utf8_fixture_preserves_null_empty_unicode_and_batch_tail(self) -> None:
        self.assertEqual([label(value) for value in (0, 1, 11, 13, 143)], [None, "é / 1 / 雪", None, "", None])
        batches = list(fixture_batches(BATCH_ROWS + 3, 7, "utf8"))
        self.assertEqual([batch.num_rows for batch in batches], [BATCH_ROWS, 3])
        for offset, batch in enumerate(batches):
            self.assertEqual(batch.schema, input_schema("utf8"))
            ids = list(range(offset * BATCH_ROWS, offset * BATCH_ROWS + batch.num_rows))
            self.assertEqual(batch.column(0).to_pylist(), ids)
            self.assertEqual(batch.column(1).to_pylist(), [value % 7 for value in ids])
            self.assertEqual(batch.column(2).to_pylist(), [label(value) for value in ids])
        self.assertEqual(next(fixture_batches(100_000_000, 1024, "utf8")).num_rows, BATCH_ROWS)

    def test_positive_integer_argument(self) -> None:
        self.assertEqual(positive_int("1000000"), 1_000_000)
        for value in ("0", "-1", "nan", "1.5"):
            with self.assertRaises(argparse.ArgumentTypeError):
                positive_int(value)

    def test_physical_homogeneity_checks_within_and_across_batches(self) -> None:
        with TemporaryDirectory() as folder:
            path = Path(folder) / "mixed.parquet"
            for ids, zones in (([0, 1], [0, 1]), (list(range(BATCH_ROWS + 1)), [0] * BATCH_ROWS + [1])):
                file = _file(path, ids, zones)
                with self.assertRaisesRegex(RuntimeError, "multiple zones"):
                    physical_file_stats(path, file)

    def test_physical_inventory_row_and_size_checks(self) -> None:
        with TemporaryDirectory() as folder:
            path = Path(folder) / "rows.parquet"
            file = _file(path, [0, 2, 4], [0, 0, 0])
            self.assertEqual(physical_file_stats(path, file), (0, ZoneStats(3, 6, 0, 4)))
            with self.assertRaisesRegex(RuntimeError, "footer row count"):
                physical_file_stats(path, {**file, "record_count": 4})
            with self.assertRaisesRegex(RuntimeError, "file size"):
                physical_file_stats(path, {**file, "file_size_in_bytes": file["file_size_in_bytes"] + 1})

    def test_pinned_inventory_accounts_for_all_physical_rows(self) -> None:
        with TemporaryDirectory() as folder:
            root = Path(folder)
            files = (_file(root / "zero.parquet", [0, 2, 4], [0] * 3), _file(root / "one.parquet", [1, 3], [1] * 2))
            catalog = _Catalog(files)
            result = verify_inventory(cast(Catalog, catalog), _pin(), root, expected_stats(5, 2))
            self.assertEqual(catalog.selections, [42])
            self.assertTrue(catalog.pages.closed)
            self.assertEqual(result["file_count"], 2)
            self.assertEqual(result["page_count"], 2)
            self.assertEqual(result["record_count"], 5)
            self.assertEqual(result["physical_rows_read"], 5)
            self.assertEqual(result["physical_zones"], 2)
            self.assertEqual(result["physical_zone_stats_sha256"], stats_digest(expected_stats(5, 2)))
            self.assertTrue(result["physical_row_membership_exact"])

    def test_utf8_inventory_proves_exact_labels_and_counts(self) -> None:
        with TemporaryDirectory() as folder:
            root = Path(folder)
            files = []
            for zone in range(3):
                ids = list(range(zone, 146, 3))
                files.append(_file(root / f"{zone}.parquet", ids, [zone] * len(ids), labels=[label(i) for i in ids]))
            result = verify_inventory(
                cast(Catalog, _Catalog(tuple(files))), _pin(), root, expected_stats(146, 3), "utf8"
            )
            self.assertEqual(
                result["physical_labels"], {"exact": True, "count": 146, "null_count": 14, "empty_count": 10}
            )
            self.assertEqual(result["physical_zone_stats_sha256"], stats_digest(expected_stats(146, 3)))

    def test_utf8_physical_labels_and_schema_cannot_silently_change(self) -> None:
        with TemporaryDirectory() as folder:
            path = Path(folder) / "labels.parquet"
            ids = list(range(14))
            for index, replacement in ((0, ""), (13, None), (1, "e / 1 / 雪"), (2, label(1))):
                labels = [label(value) for value in ids]
                labels[index] = replacement
                file = _file(path, ids, [0] * len(ids), labels=labels)
                with self.assertRaisesRegex(RuntimeError, "Physical labels differ"):
                    physical_file_stats(path, file, "utf8")
            file = _file(path, ids, [0] * len(ids), labels=[label(value) for value in ids])
            with self.assertRaisesRegex(RuntimeError, "Physical schema"):
                physical_file_stats(path, file)
            table = pa.Table.from_batches(list(fixture_batches(14, 1, "utf8")))
            table = table.set_column(2, pa.field("label", pa.binary()), table.column(2).cast(pa.binary()))
            pq.write_table(table, path)
            file = {**file, "file_size_in_bytes": path.stat().st_size}
            with self.assertRaisesRegex(RuntimeError, "Physical schema"):
                physical_file_stats(path, file, "utf8")

    def test_row_membership_rejects_stats_collisions_and_wrong_zones(self) -> None:
        with TemporaryDirectory() as folder:
            root = Path(folder)
            # These files retain count/sum/min/max for ids 0..6 despite duplicates.
            files = (
                _file(root / "first.parquet", [0, 1, 3, 4], [0] * 4),
                _file(root / "last.parquet", [3, 4, 6], [0] * 3),
            )
            with self.assertRaisesRegex(RuntimeError, "occurs more than once"):
                verify_inventory(cast(Catalog, _Catalog(files)), _pin(), root, expected_stats(7, 1))
            wrong_zone = _file(root / "wrong-zone.parquet", [0, 2], [1, 1])
            with self.assertRaisesRegex(RuntimeError, "different zone"):
                verify_inventory(cast(Catalog, _Catalog((wrong_zone,))), _pin(), root, expected_stats(4, 2))

    def test_inventory_rejects_duplicates_changed_pin_and_wrong_stats(self) -> None:
        with TemporaryDirectory() as folder:
            root = Path(folder)
            file = _file(root / "zero.parquet", [0, 1], [0, 0])
            for catalog, message in (
                (_Catalog((file, file)), "duplicate physical paths"),
                (_Catalog((file,), change_pin=True), "pin changed"),
            ):
                with self.assertRaisesRegex(RuntimeError, message):
                    verify_inventory(cast(Catalog, catalog), _pin(), root, expected_stats(2, 1))
                self.assertTrue(catalog.pages.closed)
            wrong = _file(root / "wrong.parquet", [0, 2], [0, 0])
            with self.assertRaisesRegex(RuntimeError, "outside the fixture"):
                verify_inventory(cast(Catalog, _Catalog((wrong,))), _pin(), root, expected_stats(2, 1))
            with self.assertRaisesRegex(RuntimeError, "Inventory row total"):
                verify_inventory(cast(Catalog, _Catalog((file,))), _pin(), root, expected_stats(3, 1))

    def test_file_paths_must_stay_in_the_owned_warehouse(self) -> None:
        with TemporaryDirectory() as folder:
            parent = Path(folder)
            warehouse = parent / "warehouse"
            warehouse.mkdir()
            outside = parent / "keep.parquet"
            outside.touch()
            inside = warehouse / "space name.parquet"
            inside.touch()
            self.assertEqual(local_data_path(inside.as_uri(), warehouse), inside)
            for location in (outside.as_uri(), "s3://bucket/key", "file://remote/key"):
                with self.assertRaises(RuntimeError):
                    local_data_path(location, warehouse)

    def test_cleanup_is_limited_to_owned_workspace(self) -> None:
        with TemporaryDirectory() as folder:
            root = Path(folder)
            sibling = root / "keep"
            sibling.write_text("keep", encoding="utf-8")
            with owned_work(root, False) as work:
                (work / "owned").touch()
            self.assertFalse(work.exists())
            self.assertEqual(sibling.read_text(encoding="utf-8"), "keep")
            with owned_work(root, True) as retained:
                (retained / "owned").touch()
            self.assertTrue(retained.is_dir())

    def test_failure_reports_and_default_trial_stays_small(self) -> None:
        with TemporaryDirectory() as folder:
            output = Path(folder) / "failure.json"
            with (
                patch("qualify_partition_fanout.qualify", side_effect=RuntimeError("injected failure")) as execute,
                redirect_stderr(io.StringIO()),
                redirect_stdout(io.StringIO()),
            ):
                code = main(["--output", str(output), "--work-root", folder])
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(code, 1)
            self.assertEqual(report["status"], "failed")
            self.assertEqual(report["error"]["message"], "injected failure")
            self.assertEqual(report["rows"], BATCH_ROWS)
            self.assertEqual(report["partitions"], 128)
            self.assertEqual(report["payload"], "fixed-width")
            self.assertEqual(report["input_types"], {"id": "int64", "zone": "int32"})
            self.assertEqual(execute.call_count, 1)
            self.assertEqual(list(Path(folder).iterdir()), [output])

    def test_utf8_cli_selects_payload_and_reports_safe_metadata(self) -> None:
        with TemporaryDirectory() as folder:
            output = Path(folder) / "utf8.json"
            with patch("qualify_partition_fanout.qualify") as execute, redirect_stdout(io.StringIO()):
                code = main(
                    [
                        "--output",
                        str(output),
                        "--work-root",
                        folder,
                        "--rows",
                        "26",
                        "--partitions",
                        "2",
                        "--payload",
                        "utf8",
                    ]
                )
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(code, 0)
            self.assertEqual(report["payload"], "utf8")
            self.assertEqual(report["input_types"], {"id": "int64", "zone": "int32", "label": "utf8?"})
            self.assertEqual(execute.call_args.args[-1], "utf8")
            self.assertNotIn("labels", report)
            self.assertIsNone(report["retained_workspace"])

    def test_invalid_arguments_and_existing_output_never_start_trial(self) -> None:
        with TemporaryDirectory() as folder:
            output = Path(folder) / "new.json"
            with patch("qualify_partition_fanout.qualify") as execute, redirect_stderr(io.StringIO()):
                for args in (
                    ("--rows", "100000001"),
                    ("--rows", "4", "--partitions", "5"),
                    ("--partitions", "1025"),
                    ("--payload", "large_binary"),
                ):
                    with self.assertRaises(SystemExit):
                        main(["--output", str(output), *args])
                    self.assertFalse(output.exists())
                output.write_text("keep", encoding="utf-8")
                with self.assertRaises(SystemExit):
                    main(["--output", str(output)])
                execute.assert_not_called()
            self.assertEqual(output.read_text(encoding="utf-8"), "keep")


if __name__ == "__main__":
    unittest.main()
