"""Tests for offline inspection and migration of legacy QEngine SQLite Iceberg catalogs."""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
from pathlib import Path
from types import ModuleType

import pytest


def _load_migrator() -> ModuleType:
    script = Path(__file__).resolve().parents[2] / "scripts/iceberg/migrate_legacy_catalog.py"
    spec = importlib.util.spec_from_file_location("migrate_legacy_catalog_mod", script)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _seed_full_legacy_catalog(root: Path, *, catalog_name: str = "qengine") -> Path:
    root.mkdir(parents=True, exist_ok=True)
    (root / "warehouse").mkdir(exist_ok=True)
    db_path = root / "catalog.db"
    conn = sqlite3.connect(str(db_path))
    try:
        conn.executescript(
            f"""
            CREATE TABLE iceberg_tables (
                catalog_name VARCHAR(255) NOT NULL, table_namespace VARCHAR(255) NOT NULL,
                table_name VARCHAR(255) NOT NULL, metadata_location VARCHAR(1000),
                previous_metadata_location VARCHAR(1000), iceberg_type VARCHAR(5),
                PRIMARY KEY(catalog_name, table_namespace, table_name));
            CREATE TABLE iceberg_namespace_properties (
                catalog_name VARCHAR(255) NOT NULL, namespace VARCHAR(255) NOT NULL,
                property_key VARCHAR(255) NOT NULL, property_value VARCHAR(1000) NOT NULL,
                PRIMARY KEY(catalog_name, namespace, property_key));
            CREATE TABLE qengine_iceberg_commits (
                catalog_name TEXT NOT NULL, operation_id TEXT NOT NULL, kind TEXT NOT NULL, unchanged INTEGER NOT NULL,
                input_files INTEGER NOT NULL, output_files INTEGER NOT NULL, context_sha256 TEXT,
                inserted INTEGER NOT NULL, updated INTEGER NOT NULL, deleted INTEGER NOT NULL, unchanged_rows INTEGER NOT NULL,
                namespace TEXT NOT NULL, table_name TEXT NOT NULL, fingerprint TEXT NOT NULL,
                table_uuid TEXT NOT NULL, snapshot_id INTEGER, row_count INTEGER NOT NULL,
                metadata_location TEXT NOT NULL, operation_family TEXT,
                PRIMARY KEY(catalog_name, operation_id));
            CREATE TABLE qengine_iceberg_uncertain (
                catalog_name TEXT NOT NULL, operation_id TEXT NOT NULL,
                PRIMARY KEY(catalog_name, operation_id));
            CREATE TABLE qengine_iceberg_merge_staging (
                catalog_name TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, operation_id TEXT NOT NULL, attempt_id TEXT NOT NULL,
                PRIMARY KEY(catalog_name, attempt_id));
            CREATE TABLE qengine_iceberg_merge_reservations (
                catalog_name TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, operation_id TEXT NOT NULL,
                PRIMARY KEY(catalog_name,namespace,table_name,table_uuid,operation_id));
            CREATE TABLE qengine_iceberg_merge_fences (
                catalog_name TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, operation_id TEXT NOT NULL,
                PRIMARY KEY(catalog_name,namespace,table_name,table_uuid,operation_id));
            CREATE TABLE qengine_iceberg_readers (
                catalog_name TEXT NOT NULL, reader_id TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, metadata_sha256 TEXT NOT NULL, snapshot_id INTEGER NOT NULL,
                released INTEGER NOT NULL CHECK(released IN (0,1)), PRIMARY KEY(catalog_name,reader_id));
            CREATE TABLE qengine_iceberg_create_staging (
                catalog_name TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, operation_id TEXT NOT NULL, attempt_id TEXT NOT NULL,
                PRIMARY KEY(catalog_name,attempt_id));
            CREATE TABLE qengine_iceberg_write_staging (
                catalog_name TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, kind TEXT NOT NULL, operation_id TEXT NOT NULL,
                attempt_id TEXT NOT NULL, base_sha256 TEXT NOT NULL,
                PRIMARY KEY(catalog_name,attempt_id));
            CREATE TABLE qengine_iceberg_epoch_rejections (
                catalog_name TEXT NOT NULL, operation_id TEXT NOT NULL, attempt_id TEXT NOT NULL,
                namespace TEXT NOT NULL, table_name TEXT NOT NULL, table_uuid TEXT NOT NULL, context_sha256 TEXT NOT NULL,
                PRIMARY KEY(catalog_name, operation_id, attempt_id));

            CREATE INDEX qengine_iceberg_active_readers
                ON qengine_iceberg_readers(catalog_name,namespace,table_name,table_uuid) WHERE released=0;
            CREATE INDEX qengine_iceberg_reader_lookup
                ON qengine_iceberg_readers(catalog_name,lower(replace(reader_id,'-','')));
            CREATE INDEX qengine_iceberg_create_staging_owner
                ON qengine_iceberg_create_staging(catalog_name,namespace,table_name);
            CREATE INDEX qengine_iceberg_write_staging_owner
                ON qengine_iceberg_write_staging(catalog_name,namespace,table_name,table_uuid,kind);

            CREATE TRIGGER qengine_iceberg_merge_reservation_family_guard
            BEFORE INSERT ON qengine_iceberg_commits
            WHEN coalesce(NEW.operation_family,'') <> 'sql-merge'
                AND EXISTS(SELECT 1 FROM qengine_iceberg_merge_reservations AS reservation
                    WHERE reservation.catalog_name=NEW.catalog_name AND reservation.operation_id=NEW.operation_id)
            BEGIN SELECT RAISE(ROLLBACK,'QEngine operation ID is reserved for SQL MERGE.'); END;

            CREATE TRIGGER qengine_iceberg_merge_publication_family_guard
            BEFORE INSERT ON qengine_iceberg_commits
            WHEN EXISTS(SELECT 1 FROM qengine_iceberg_commits AS committed
                WHERE committed.catalog_name=NEW.catalog_name AND committed.operation_id=NEW.operation_id
                AND committed.operation_family='sql-merge')
            BEGIN SELECT RAISE(ROLLBACK,'QEngine SQL MERGE operation is already published.'); END;

            CREATE TRIGGER qengine_iceberg_merge_fence_guard
            BEFORE INSERT ON qengine_iceberg_commits
            WHEN EXISTS(SELECT 1 FROM qengine_iceberg_merge_fences AS fence
                WHERE fence.catalog_name=NEW.catalog_name AND fence.namespace=NEW.namespace
                AND fence.table_name=NEW.table_name
                AND replace(fence.table_uuid,'-','')=lower(replace(NEW.table_uuid,'-',''))
                AND fence.operation_id=NEW.operation_id)
            BEGIN SELECT RAISE(ROLLBACK,'QEngine SQL MERGE operation is fenced.'); END;

            INSERT INTO iceberg_namespace_properties VALUES ('{catalog_name}', 'sales', 'exists', 'true');
            INSERT INTO iceberg_tables VALUES ('{catalog_name}', 'sales', 'orders', 'file:///tmp/wh/sales/orders/metadata/v1.json', NULL, 'TABLE');
            INSERT INTO qengine_iceberg_commits VALUES (
                '{catalog_name}', '11111111-1111-1111-1111-111111111111', 'data', 0, 0, 0, NULL,
                0, 0, 0, 0, 'sales', 'orders', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
                '22222222-2222-2222-2222-222222222222', 101, 5, 'file:///tmp/wh/sales/orders/metadata/v1.json', 'data'
            );
            -- Released reader tombstone (released=1) must NOT block migration.
            INSERT INTO qengine_iceberg_readers VALUES (
                '{catalog_name}', '33333333-3333-3333-3333-333333333333', 'sales', 'orders',
                '22222222-2222-2222-2222-222222222222', 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
                101, 1
            );
            INSERT INTO qengine_iceberg_merge_fences VALUES (
                '{catalog_name}', 'sales', 'orders',
                '22222222-2222-2222-2222-222222222222', '44444444-4444-4444-4444-444444444444'
            );
            """
        )
        conn.commit()
    finally:
        conn.close()
    return db_path


def test_migrate_legacy_catalog_inspect_and_apply_atomically(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    mod = _load_migrator()
    cat_root = tmp_path / "legacy_cat"
    db_path = _seed_full_legacy_catalog(cat_root, catalog_name="qengine")

    # --inspect / --dry-run runs read-only and reports all 9 tables, 3 triggers, 4 indexes
    rc = mod.main([str(cat_root), "--inspect", "--json"])
    assert rc == 0
    report = json.loads(capsys.readouterr().out)
    assert len(report["legacy_tables"]) == 9
    assert len(report["legacy_triggers"]) == 3
    assert len(report["legacy_indexes"]) == 4
    assert report["catalog_names"] == ["qengine"]
    assert report["blockers"] == []
    assert report["can_migrate"] is True

    # --apply creates timestamped backup, renames 9 tables, recreates 3 triggers & 4 indexes, passes integrity_check
    rc_apply = mod.main([str(cat_root), "--apply", "--json"])
    assert rc_apply == 0
    result = json.loads(capsys.readouterr().out)
    assert result["integrity_check"] == "ok"
    assert len(result["renamed_tables"]) == 9
    assert len(result["recreated_triggers"]) == 3
    assert len(result["recreated_indexes"]) == 4
    backup_path = Path(result["backup_path"])
    assert backup_path.exists()
    assert backup_path.stat().st_size > 0

    conn = sqlite3.connect(str(db_path))
    try:
        legacy = conn.execute("SELECT type, name FROM sqlite_master WHERE name GLOB 'qengine_iceberg_*'").fetchall()
        assert legacy == []

        repark_tables = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name GLOB 'repark_iceberg_*'"
            ).fetchall()
        }
        assert len(repark_tables) == 9
        repark_triggers = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='trigger' AND name GLOB 'repark_iceberg_*'"
            ).fetchall()
        }
        assert len(repark_triggers) == 3
        repark_indexes = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='index' AND name GLOB 'repark_iceberg_*'"
            ).fetchall()
        }
        assert len(repark_indexes) == 4

        # Existing commit row & catalog_name preserved
        row = conn.execute("SELECT catalog_name, row_count FROM repark_iceberg_commits").fetchone()
        assert row == ("qengine", 5)

        # Recreated fence guard trigger actually enforces the existing fence!
        with pytest.raises(sqlite3.IntegrityError, match="fenced"):
            conn.execute(
                """
                INSERT INTO repark_iceberg_commits VALUES (
                    'qengine', '44444444-4444-4444-4444-444444444444', 'data', 0, 0, 0, NULL,
                    0, 0, 0, 0, 'sales', 'orders', 'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc',
                    '22222222-2222-2222-2222-222222222222', 102, 1, 'file:///tmp/wh/sales/orders/metadata/v2.json', 'sql-merge'
                )
                """
            )
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("blocker_sql", "expected_fragment"),
    [
        (
            "INSERT INTO qengine_iceberg_readers VALUES ('qengine','99999999-9999-9999-9999-999999999999','sales','orders',"
            "'22222222-2222-2222-2222-222222222222','cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc',101,0)",
            "Active or malformed reader pins",
        ),
        (
            "INSERT INTO qengine_iceberg_write_staging VALUES ('qengine','sales','orders','22222222-2222-2222-2222-222222222222',"
            "'data','55555555-5555-5555-5555-555555555555','66666666-6666-6666-6666-666666666666',"
            "'dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd')",
            "Unresolved write staging",
        ),
        (
            "INSERT INTO qengine_iceberg_create_staging VALUES ('qengine','sales','orders','22222222-2222-2222-2222-222222222222',"
            "'55555555-5555-5555-5555-555555555555','66666666-6666-6666-6666-666666666666')",
            "Unresolved create staging",
        ),
        (
            "INSERT INTO qengine_iceberg_merge_staging VALUES ('qengine','sales','orders','22222222-2222-2222-2222-222222222222',"
            "'55555555-5555-5555-5555-555555555555','66666666-6666-6666-6666-666666666666')",
            "Unresolved merge staging",
        ),
        (
            "INSERT INTO qengine_iceberg_uncertain VALUES ('qengine','77777777-7777-7777-7777-777777777777')",
            "Uncertain commit markers",
        ),
        (
            "CREATE TABLE qengine_iceberg_unknown_extra(id INTEGER)",
            "Unknown legacy objects",
        ),
        (
            "CREATE TABLE repark_iceberg_commits(id INTEGER)",
            "Target table already exists",
        ),
    ],
)
def test_migrate_legacy_catalog_refuses_unsafe_states(tmp_path: Path, blocker_sql: str, expected_fragment: str) -> None:
    mod = _load_migrator()
    cat_root = tmp_path / "blocked_cat"
    db_path = _seed_full_legacy_catalog(cat_root)
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(blocker_sql)
        conn.commit()
    finally:
        conn.close()

    report = mod.inspect_catalog(cat_root)
    assert not report.can_migrate
    assert any(expected_fragment in b for b in report.blockers)

    with pytest.raises(RuntimeError, match=expected_fragment):
        mod.migrate_catalog(cat_root)

    # Refusal must leave zero backups and zero schema mutations
    assert list(cat_root.glob("catalog.db.bak.*")) == []
