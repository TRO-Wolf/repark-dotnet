"""Independent Java writer specs, native revision pins and bounded estimate reuse.

Stats-free inclusive projection has a standalone successor in
tests/RePark.Iceberg.Tests/Partitions/JavaPartitionFixtureTests.cs.
"""

from __future__ import annotations

import json
import shutil
import sqlite3
import sys
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date
from pathlib import Path
from threading import Barrier, Event
from uuid import uuid4

import pytest
from repark_dotnet import Session
from repark_dotnet import functions as F
from repark_dotnet.iceberg import NativeCatalog, PartitionReceipt
from repark_dotnet.iceberg._metadata import ScanTaskCache
from repark_dotnet.iceberg._scan import IcebergScanPlan

NAME = "lab.test.events"
FIXTURE = Path(__file__).resolve().parents[2] / "tests/fixtures/iceberg/partition-evolution"
PREFIX = "iceberg-fixture://partition-evolution/"


def publish(root: Path, revision: int) -> None:
    """Select an immutable, Java-created metadata revision in a disposable catalog."""
    with closing(sqlite3.connect(root / "catalog.db")) as db, db:
        db.execute(
            """CREATE TABLE IF NOT EXISTS iceberg_tables (
            catalog_name TEXT, table_namespace TEXT, table_name TEXT, metadata_location TEXT,
            previous_metadata_location TEXT, PRIMARY KEY(catalog_name,table_namespace,table_name))"""
        )
        db.execute(
            "INSERT OR REPLACE INTO iceberg_tables VALUES ('lab','test','events',?,NULL)",
            (f"{PREFIX}metadata/v{revision}.metadata.json",),
        )


@pytest.fixture
def evolved(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[Session, NativeCatalog, Path]]:
    monkeypatch.setitem(sys.modules, "pyiceberg", None)
    monkeypatch.setitem(sys.modules, "pyiceberg_core", None)
    shutil.copytree(FIXTURE, tmp_path / "warehouse")
    publish(tmp_path, 8)
    catalog = NativeCatalog.local(tmp_path, name="lab", logical_prefix=PREFIX)
    with Session(max_memory_bytes=16 << 20) as session:
        session.register_catalog("lab", catalog)
        yield session, catalog, tmp_path


@pytest.mark.parametrize("reader", ["native", "arrow"])
def test_evolved_specs_filter_exact_rows_and_retain_bound_metadata(
    evolved: tuple[Session, NativeCatalog, Path], reader: str
) -> None:
    session, _, root = evolved
    predicate = F.col("event") == date(2024, 2, 29)
    plan = session.read.plan_iceberg(NAME, reader=reader, predicate=predicate)
    full = session.read.plan_iceberg(NAME, reader=reader)
    assert full.partition_spec_ids == (0, 1, 2, 3)
    assert plan.data_files < full.data_files and plan.data_bytes < full.data_bytes
    assert plan.partition_spec_ids == (0, 1, 3)
    pinned = session.read.iceberg(NAME, reader=reader, columns=["label", "id"], predicate=predicate)
    publish(root, 10)
    assert sorted(pinned.collect(), key=lambda row: row["id"]) == [{"label": f"r{i}", "id": i} for i in (2, 3, 9)]
    assert sorted(row["id"] for row in session.read.iceberg(NAME, reader=reader, predicate=predicate).collect()) == [
        2,
        3,
        9,
        11,
    ]
    assert sorted(
        row["id"]
        for row in session.read.iceberg(
            NAME, snapshot_id=plan.snapshot_id, reader=reader, predicate=predicate
        ).collect()
    ) == [2, 3, 9]
    missing = session.read.iceberg(NAME, reader=reader, predicate=F.col("event").isNull())
    assert sorted(row["id"] for row in missing.collect()) == [5, 8]
    negative = session.read.iceberg(NAME, reader=reader, predicate=F.col("event") < date(1970, 1, 1))
    assert [row["id"] for row in negative.collect()] == [1]


@pytest.mark.parametrize("reader", ["native", "arrow"])
def test_same_revision_reuses_manifest_plans_and_spec_only_commit_invalidates(
    evolved: tuple[Session, NativeCatalog, Path], reader: str
) -> None:
    session, _, root = evolved
    first = session.read.plan_iceberg(NAME, reader=reader)
    assert not first.planning_reused
    moved: list[tuple[Path, Path]] = []
    try:
        for path in (root / "warehouse/metadata").glob("*.avro"):
            hidden = path.with_suffix(".hidden")
            path.rename(hidden)
            moved.append((path, hidden))
        reused = session.read.plan_iceberg(NAME, reader=reader, columns=["label"])
        assert reused.planning_reused
        assert reused.data_files == first.data_files and reused.partition_spec_ids == first.partition_spec_ids
    finally:
        for original, hidden in moved:
            hidden.rename(original)
    assert session.read.iceberg(NAME, reader=reader).count() == 10
    publish(root, 9)
    revised = session.read.plan_iceberg(NAME, reader=reader)
    assert revised.snapshot_id == first.snapshot_id
    assert not revised.planning_reused
    assert session.read.plan_iceberg(NAME, reader=reader).planning_reused
    cache = session._iceberg_scan_cache
    assert cache is not None and 0 < cache.bytes <= min(4 << 20, (16 << 20) // 32)
    session.close()
    assert cache.bytes == 0 and not cache.entries


def test_tiny_cache_budget_declines_retention(evolved: tuple[Session, NativeCatalog, Path]) -> None:
    session, _, _ = evolved
    native_plan = session.read.plan_iceberg(NAME)
    cache = ScanTaskCache(1024)
    for _ in range(2):
        result, reused = cache.plan(("tiny-native-result",), lambda: [native_plan])
        assert result == [native_plan] and not reused
    assert not cache.entries and cache.bytes == 0


def test_racing_scan_plans_charge_one_retained_entry_and_clear_fences_pending_loads(
    evolved: tuple[Session, NativeCatalog, Path],
) -> None:
    session, _, _ = evolved
    native_plan = session.read.plan_iceberg(NAME)
    cache = session._iceberg_scan_cache
    assert cache is not None
    cache.clear()
    barrier = Barrier(4)

    def plan() -> tuple[list[IcebergScanPlan], bool]:
        def load() -> list[IcebergScanPlan]:
            barrier.wait(timeout=10)
            return [native_plan]

        return cache.plan(("racing-native-revision",), load)

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda _: plan(), range(4)))
    assert all(plans == results[0][0] for plans, _ in results)
    assert sum(reused for _, reused in results) == 3
    assert len(cache.entries) == 1 and cache.bytes == sum(size for _, size in cache.entries.values())
    started, release = Event(), Event()

    def pending() -> None:
        def load() -> list[IcebergScanPlan]:
            started.set()
            assert release.wait(timeout=10)
            return [native_plan]

        cache.plan(("pending-native-revision",), load)

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(pending)
        assert started.wait(timeout=10)
        cache.clear()
        release.set()
        future.result(timeout=10)
    assert not cache.entries and cache.bytes == 0


def test_predicate_fingerprints_distinguish_values_columns_and_types(
    evolved: tuple[Session, NativeCatalog, Path],
) -> None:
    session, _, _ = evolved
    for predicate, ids in [
        (F.col("id") == 1, [1]),
        (F.col("id") == 2, [2]),
        (F.col("label") == "r1", [1]),
        (F.col("label") == "2", []),
    ]:
        first = session.read.plan_iceberg(NAME, predicate=predicate)
        assert not first.planning_reused
        assert session.read.plan_iceberg(NAME, predicate=predicate).planning_reused
        assert [row["id"] for row in session.read.iceberg(NAME, predicate=predicate).collect()] == ids


def test_native_partition_evolution_preserves_history_and_receipts(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, name="lab", write_namespaces=["test"])
    catalog.create_namespace("test")
    with Session() as session:
        session.register_catalog("lab", catalog)
        session.createDataFrame({"id": [1, 2], "event": [date(1969, 12, 31), date(2024, 2, 29)]}).write.iceberg(
            NAME, mode="create", expected_snapshot_id=None, commit_id=uuid4()
        )
        before = catalog.inspect("test.events")
        pin = session.table(NAME)
        operation = uuid4()

        def evolve() -> PartitionReceipt:
            return catalog.evolve_partition(
                "test.events",
                [{"op": "add", "name": "event_day", "source_column": "event", "transform": "day"}],
                expected_table_uuid=before["uuid"],
                expected_snapshot_id=before["snapshot_id"],
                expected_schema_id=before["schema_id"],
                expected_spec_id=before["spec_id"],
                commit_id=operation,
            )

        changed = evolve()
        assert changed.status == "committed" and changed.spec_id != before["spec_id"]
        assert evolve().status == "replayed"
        proof = catalog.reconcile("test.events", operation)
        assert isinstance(proof, PartitionReceipt) and proof.spec_id == changed.spec_id
        after = catalog.inspect("test.events")
        assert after["snapshot_id"] == before["snapshot_id"] and after["history"] == before["history"]
        assert pin.count() == 2 and session.table(NAME).count() == 2
        with closing(sqlite3.connect(tmp_path / "catalog.db")) as db:
            location = db.execute("SELECT metadata_location FROM iceberg_tables WHERE table_name='events'").fetchone()[
                0
            ]
        metadata = json.loads(Path(location.removeprefix("file://")).read_text())
        assert [spec["spec-id"] for spec in metadata["partition-specs"]] == [0, changed.spec_id]
        session.createDataFrame({"id": [3, 4], "event": [date(2024, 2, 29), None]}).write.iceberg(
            NAME, mode="append", expected_snapshot_id=after["snapshot_id"], commit_id=uuid4()
        )
        assert pin.count() == 2 and session.table(NAME).count() == 4
        assert session.read.plan_iceberg(NAME).partition_spec_ids == (0, changed.spec_id)
        matching = session.read.iceberg(NAME, predicate=F.col("event") == date(2024, 2, 29))
        assert sorted(row["id"] for row in matching.collect()) == [2, 3]
