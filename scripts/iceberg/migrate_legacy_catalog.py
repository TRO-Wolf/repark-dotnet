#!/usr/bin/env python3
"""Offline inspection and atomic migration tool for legacy QEngine SQLite Iceberg catalogs.

Inspects `qengine_iceberg_*` tables, triggers, indexes, views, and `catalog_name` values
read-only (`--inspect` / `--dry-run`), or performs a fail-closed offline migration (`--apply`)
after verifying zero active reader pins, zero unresolved staging rows, and zero uncertain
markers, creating a timestamped backup and verifying `PRAGMA integrity_check`.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

LEGACY_TABLES: tuple[str, ...] = (
    "qengine_iceberg_commits",
    "qengine_iceberg_uncertain",
    "qengine_iceberg_merge_staging",
    "qengine_iceberg_merge_reservations",
    "qengine_iceberg_merge_fences",
    "qengine_iceberg_readers",
    "qengine_iceberg_create_staging",
    "qengine_iceberg_write_staging",
    "qengine_iceberg_epoch_rejections",
)

LEGACY_TRIGGER_DDL: dict[str, tuple[str, str]] = {
    "qengine_iceberg_merge_reservation_family_guard": (
        "repark_iceberg_merge_reservation_family_guard",
        """
        CREATE TRIGGER IF NOT EXISTS repark_iceberg_merge_reservation_family_guard
        BEFORE INSERT ON repark_iceberg_commits
        WHEN coalesce(NEW.operation_family,'') <> 'sql-merge'
            AND EXISTS(SELECT 1 FROM repark_iceberg_merge_reservations AS reservation
                WHERE reservation.catalog_name=NEW.catalog_name AND reservation.operation_id=NEW.operation_id)
        BEGIN SELECT RAISE(ROLLBACK,'RePark operation ID is reserved for SQL MERGE.'); END
        """.strip(),
    ),
    "qengine_iceberg_merge_publication_family_guard": (
        "repark_iceberg_merge_publication_family_guard",
        """
        CREATE TRIGGER IF NOT EXISTS repark_iceberg_merge_publication_family_guard
        BEFORE INSERT ON repark_iceberg_commits
        WHEN EXISTS(SELECT 1 FROM repark_iceberg_commits AS committed
            WHERE committed.catalog_name=NEW.catalog_name AND committed.operation_id=NEW.operation_id
            AND committed.operation_family='sql-merge')
        BEGIN SELECT RAISE(ROLLBACK,'RePark SQL MERGE operation is already published.'); END
        """.strip(),
    ),
    "qengine_iceberg_merge_fence_guard": (
        "repark_iceberg_merge_fence_guard",
        """
        CREATE TRIGGER IF NOT EXISTS repark_iceberg_merge_fence_guard
        BEFORE INSERT ON repark_iceberg_commits
        WHEN EXISTS(SELECT 1 FROM repark_iceberg_merge_fences AS fence
            WHERE fence.catalog_name=NEW.catalog_name AND fence.namespace=NEW.namespace
            AND fence.table_name=NEW.table_name
            AND replace(fence.table_uuid,'-','')=lower(replace(NEW.table_uuid,'-',''))
            AND fence.operation_id=NEW.operation_id)
        BEGIN SELECT RAISE(ROLLBACK,'RePark SQL MERGE operation is fenced.'); END
        """.strip(),
    ),
}

LEGACY_INDEX_DDL: dict[str, tuple[str, str]] = {
    "qengine_iceberg_active_readers": (
        "repark_iceberg_active_readers",
        "CREATE INDEX IF NOT EXISTS repark_iceberg_active_readers "
        "ON repark_iceberg_readers(catalog_name,namespace,table_name,table_uuid) WHERE released=0",
    ),
    "qengine_iceberg_reader_lookup": (
        "repark_iceberg_reader_lookup",
        "CREATE INDEX IF NOT EXISTS repark_iceberg_reader_lookup "
        "ON repark_iceberg_readers(catalog_name,lower(replace(reader_id,'-','')))",
    ),
    "qengine_iceberg_create_staging_owner": (
        "repark_iceberg_create_staging_owner",
        "CREATE INDEX IF NOT EXISTS repark_iceberg_create_staging_owner "
        "ON repark_iceberg_create_staging(catalog_name,namespace,table_name)",
    ),
    "qengine_iceberg_write_staging_owner": (
        "repark_iceberg_write_staging_owner",
        "CREATE INDEX IF NOT EXISTS repark_iceberg_write_staging_owner "
        "ON repark_iceberg_write_staging(catalog_name,namespace,table_name,table_uuid,kind)",
    ),
}

_KNOWN_LEGACY_TABLES = frozenset(LEGACY_TABLES)
_KNOWN_LEGACY_TRIGGERS = frozenset(LEGACY_TRIGGER_DDL)
_KNOWN_LEGACY_INDEXES = frozenset(LEGACY_INDEX_DDL)


@dataclass(frozen=True)
class InspectionReport:
    db_path: str
    legacy_tables: list[str]
    legacy_triggers: list[str]
    legacy_indexes: list[str]
    legacy_views: list[str]
    unknown_legacy_objects: list[str]
    existing_repark_objects: list[str]
    catalog_names: list[str]
    active_reader_pins: int
    unresolved_write_staging: int
    unresolved_create_staging: int
    unresolved_merge_staging: int
    uncertain_markers: int
    blockers: list[str]

    @property
    def has_legacy_objects(self) -> bool:
        return bool(self.legacy_tables or self.legacy_triggers or self.legacy_indexes or self.legacy_views)

    @property
    def can_migrate(self) -> bool:
        return self.has_legacy_objects and not self.blockers


@dataclass(frozen=True)
class MigrationResult:
    db_path: str
    backup_path: str
    renamed_tables: list[str]
    recreated_triggers: list[str]
    recreated_indexes: list[str]
    integrity_check: str
    catalog_names: list[str]


def resolve_db_path(target: Path) -> Path:
    candidate = target / "catalog.db" if target.is_dir() else target
    if not candidate.exists():
        raise FileNotFoundError(f"SQLite catalog database not found: {candidate}")
    _reject_links(candidate)
    return candidate.resolve()


def _reject_links(db_path: Path) -> None:
    for suffix in ("", "-wal", "-shm", "-journal"):
        path = Path(str(db_path) + suffix)
        if path.is_symlink():
            raise ValueError(f"Refusing to access symlinked SQLite catalog file: {path}")


def _open_readonly(db_path: Path) -> sqlite3.Connection:
    _reject_links(db_path)
    uri = f"file:{quote(str(db_path))}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=10.0)
    conn.execute("PRAGMA query_only=ON;")
    conn.execute("PRAGMA trusted_schema=OFF;")
    return conn


def _count_rows(conn: sqlite3.Connection, table: str, where: str = "") -> int:
    sql = f'SELECT COUNT(*) FROM "{table}"' + (f" WHERE {where}" if where else "")
    row = conn.execute(sql).fetchone()
    return int(row[0]) if row is not None else 0


def _collect_catalog_names(conn: sqlite3.Connection, tables: list[str]) -> list[str]:
    names: set[str] = set()
    existing = {
        row[0]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        if isinstance(row[0], str)
    }
    for tbl in ("iceberg_tables", "iceberg_namespace_properties", *tables):
        if tbl not in existing:
            continue
        cols = {row[1] for row in conn.execute(f'PRAGMA table_info("{tbl}")').fetchall()}
        if "catalog_name" not in cols:
            continue
        for (val,) in conn.execute(f'SELECT DISTINCT catalog_name FROM "{tbl}" WHERE catalog_name IS NOT NULL'):
            if isinstance(val, str):
                names.add(val)
    return sorted(names)


def inspect_catalog(target: Path) -> InspectionReport:
    db_path = resolve_db_path(target)
    conn = _open_readonly(db_path)
    try:
        rows = conn.execute(
            "SELECT type, name FROM sqlite_master "
            "WHERE type IN ('table','trigger','index','view') AND name GLOB 'qengine_iceberg_*' "
            "ORDER BY type, name"
        ).fetchall()
        legacy_tables: list[str] = []
        legacy_triggers: list[str] = []
        legacy_indexes: list[str] = []
        legacy_views: list[str] = []
        unknown: list[str] = []
        for obj_type, name in rows:
            if obj_type == "table":
                legacy_tables.append(name)
                if name not in _KNOWN_LEGACY_TABLES:
                    unknown.append(f"table:{name}")
            elif obj_type == "trigger":
                legacy_triggers.append(name)
                if name not in _KNOWN_LEGACY_TRIGGERS:
                    unknown.append(f"trigger:{name}")
            elif obj_type == "index":
                legacy_indexes.append(name)
                if name not in _KNOWN_LEGACY_INDEXES:
                    unknown.append(f"index:{name}")
            elif obj_type == "view":
                legacy_views.append(name)
                unknown.append(f"view:{name}")

        repark_rows = conn.execute(
            "SELECT type, name FROM sqlite_master "
            "WHERE type IN ('table','trigger','index','view') AND name GLOB 'repark_iceberg_*' "
            "ORDER BY type, name"
        ).fetchall()
        existing_repark = [f"{t}:{n}" for t, n in repark_rows]
        existing_repark_set = {(t, n) for t, n in repark_rows}

        active_readers = (
            _count_rows(conn, "qengine_iceberg_readers", "released IS NOT 1")
            if "qengine_iceberg_readers" in legacy_tables
            else 0
        )
        write_staging = (
            _count_rows(conn, "qengine_iceberg_write_staging")
            if "qengine_iceberg_write_staging" in legacy_tables
            else 0
        )
        create_staging = (
            _count_rows(conn, "qengine_iceberg_create_staging")
            if "qengine_iceberg_create_staging" in legacy_tables
            else 0
        )
        merge_staging = (
            _count_rows(conn, "qengine_iceberg_merge_staging")
            if "qengine_iceberg_merge_staging" in legacy_tables
            else 0
        )
        uncertain = (
            _count_rows(conn, "qengine_iceberg_uncertain") if "qengine_iceberg_uncertain" in legacy_tables else 0
        )

        blockers: list[str] = []
        if unknown:
            blockers.append(f"Unknown legacy objects cannot be migrated automatically: {', '.join(unknown)}")
        for tbl in legacy_tables:
            target_name = "repark_" + tbl[len("qengine_") :]
            if ("table", target_name) in existing_repark_set:
                blockers.append(f"Target table already exists: {target_name}")
        for trg in legacy_triggers:
            if trg in LEGACY_TRIGGER_DDL:
                target_trg = LEGACY_TRIGGER_DDL[trg][0]
                if ("trigger", target_trg) in existing_repark_set:
                    blockers.append(f"Target trigger already exists: {target_trg}")
        for idx in legacy_indexes:
            if idx in LEGACY_INDEX_DDL:
                target_idx = LEGACY_INDEX_DDL[idx][0]
                if ("index", target_idx) in existing_repark_set:
                    blockers.append(f"Target index already exists: {target_idx}")
        if active_readers > 0:
            blockers.append(f"Active or malformed reader pins present: {active_readers}")
        if write_staging > 0:
            blockers.append(f"Unresolved write staging attempts present: {write_staging}")
        if create_staging > 0:
            blockers.append(f"Unresolved create staging attempts present: {create_staging}")
        if merge_staging > 0:
            blockers.append(f"Unresolved merge staging attempts present: {merge_staging}")
        if uncertain > 0:
            blockers.append(f"Uncertain commit markers present: {uncertain}")

        catalog_names = _collect_catalog_names(conn, legacy_tables)
        return InspectionReport(
            db_path=str(db_path),
            legacy_tables=legacy_tables,
            legacy_triggers=legacy_triggers,
            legacy_indexes=legacy_indexes,
            legacy_views=legacy_views,
            unknown_legacy_objects=unknown,
            existing_repark_objects=existing_repark,
            catalog_names=catalog_names,
            active_reader_pins=active_readers,
            unresolved_write_staging=write_staging,
            unresolved_create_staging=create_staging,
            unresolved_merge_staging=merge_staging,
            uncertain_markers=uncertain,
            blockers=blockers,
        )
    finally:
        conn.close()


def _create_backup(db_path: Path) -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    backup_path = db_path.with_name(f"{db_path.name}.bak.{stamp}")
    if backup_path.exists() or backup_path.is_symlink():
        raise FileExistsError(f"Backup path already exists: {backup_path}")
    src = _open_readonly(db_path)
    dst = sqlite3.connect(str(backup_path))
    try:
        src.backup(dst)
    finally:
        dst.close()
        src.close()
    if os.name != "nt":
        os.chmod(backup_path, 0o600)
    return backup_path


def migrate_catalog(target: Path) -> MigrationResult:
    db_path = resolve_db_path(target)
    report = inspect_catalog(db_path)
    if not report.has_legacy_objects:
        raise RuntimeError(f"No legacy qengine_iceberg_* objects found in {db_path}; nothing to migrate.")
    if report.blockers:
        raise RuntimeError("Refusing to migrate legacy catalog:\n- " + "\n- ".join(report.blockers))

    backup_path = _create_backup(db_path)
    conn = sqlite3.connect(str(db_path), timeout=10.0, isolation_level=None)
    renamed_tables: list[str] = []
    recreated_triggers: list[str] = []
    recreated_indexes: list[str] = []
    try:
        conn.execute("PRAGMA trusted_schema=OFF;")
        conn.execute("PRAGMA synchronous=FULL;")
        conn.execute("BEGIN IMMEDIATE;")
        try:
            # Re-verify absence of blockers inside the exclusive write transaction.
            for tbl, where, label in (
                ("qengine_iceberg_readers", "released IS NOT 1", "active reader pins"),
                ("qengine_iceberg_write_staging", "", "unresolved write staging"),
                ("qengine_iceberg_create_staging", "", "unresolved create staging"),
                ("qengine_iceberg_merge_staging", "", "unresolved merge staging"),
                ("qengine_iceberg_uncertain", "", "uncertain markers"),
            ):
                if tbl in report.legacy_tables and _count_rows(conn, tbl, where) > 0:
                    raise RuntimeError(f"Concurrent activity detected inside write transaction: {label}")

            # 1. Drop legacy triggers and indexes before renaming tables.
            for trg in report.legacy_triggers:
                conn.execute(f'DROP TRIGGER "{trg}"')
            for idx in report.legacy_indexes:
                conn.execute(f'DROP INDEX "{idx}"')

            # 2. Rename all present legacy tables atomically.
            for tbl in LEGACY_TABLES:
                if tbl not in report.legacy_tables:
                    continue
                new_tbl = "repark_" + tbl[len("qengine_") :]
                conn.execute(f'ALTER TABLE "{tbl}" RENAME TO "{new_tbl}"')
                renamed_tables.append(new_tbl)

            # 3. Recreate corresponding RePark triggers and indexes.
            for trg in report.legacy_triggers:
                new_trg, ddl = LEGACY_TRIGGER_DDL[trg]
                conn.execute(ddl)
                recreated_triggers.append(new_trg)
            for idx in report.legacy_indexes:
                new_idx, ddl = LEGACY_INDEX_DDL[idx]
                conn.execute(ddl)
                recreated_indexes.append(new_idx)

            remaining = conn.execute(
                "SELECT type, name FROM sqlite_master "
                "WHERE type IN ('table','trigger','index','view') AND name GLOB 'qengine_iceberg_*'"
            ).fetchall()
            if remaining:
                raise RuntimeError(f"Legacy objects still remain after migration: {remaining!r}")

            conn.execute("COMMIT;")
        except Exception:
            conn.execute("ROLLBACK;")
            raise

        integrity_rows = conn.execute("PRAGMA integrity_check;").fetchall()
        integrity = (
            integrity_rows[0][0] if len(integrity_rows) == 1 and len(integrity_rows[0]) == 1 else str(integrity_rows)
        )
        if integrity != "ok":
            raise RuntimeError(f"PRAGMA integrity_check failed after migration: {integrity}; backup at {backup_path}")
    finally:
        conn.close()

    return MigrationResult(
        db_path=str(db_path),
        backup_path=str(backup_path),
        renamed_tables=renamed_tables,
        recreated_triggers=recreated_triggers,
        recreated_indexes=recreated_indexes,
        integrity_check=integrity,
        catalog_names=report.catalog_names,
    )


def _format_inspection(report: InspectionReport) -> str:
    lines = [
        f"Catalog DB: {report.db_path}",
        f"Legacy tables ({len(report.legacy_tables)}): {', '.join(report.legacy_tables) or 'none'}",
        f"Legacy triggers ({len(report.legacy_triggers)}): {', '.join(report.legacy_triggers) or 'none'}",
        f"Legacy indexes ({len(report.legacy_indexes)}): {', '.join(report.legacy_indexes) or 'none'}",
        f"Legacy views ({len(report.legacy_views)}): {', '.join(report.legacy_views) or 'none'}",
        f"Existing RePark objects ({len(report.existing_repark_objects)}): {', '.join(report.existing_repark_objects) or 'none'}",
        f"Catalog names: {', '.join(report.catalog_names) or 'none'}",
        f"Active reader pins: {report.active_reader_pins}",
        f"Unresolved staging rows: write={report.unresolved_write_staging}, "
        f"create={report.unresolved_create_staging}, merge={report.unresolved_merge_staging}",
        f"Uncertain markers: {report.uncertain_markers}",
    ]
    if "qengine" in report.catalog_names:
        lines.append(
            "Note: catalog_name 'qengine' is preserved as-is so table entries and commit fingerprints remain intact; "
            "open the catalog with catalog name 'qengine' (e.g. spark.sql.catalog.<alias>.catalog-name=qengine)."
        )
    if report.blockers:
        lines.append("Blockers:")
        lines.extend(f"  - {b}" for b in report.blockers)
    elif report.has_legacy_objects:
        lines.append("Status: READY to migrate offline with --apply")
    else:
        lines.append("Status: No legacy qengine_iceberg_* objects found")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Inspect or offline-migrate a legacy QEngine SQLite Iceberg catalog to RePark."
    )
    parser.add_argument("catalog_path", type=Path, help="Path to catalog root directory or catalog.db file.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--inspect", action="store_true", help="Inspect read-only without modifying the database (default)."
    )
    mode.add_argument("--dry-run", action="store_true", help="Alias for --inspect.")
    mode.add_argument("--apply", action="store_true", help="Back up and atomically migrate legacy objects offline.")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit machine-readable JSON output.")
    args = parser.parse_args(argv)

    try:
        if args.apply:
            result = migrate_catalog(args.catalog_path)
            if args.as_json:
                print(json.dumps(asdict(result), indent=2))
            else:
                print(f"Migrated {result.db_path}")
                print(f"Backup: {result.backup_path}")
                print(f"Renamed tables ({len(result.renamed_tables)}): {', '.join(result.renamed_tables) or 'none'}")
                print(
                    f"Recreated triggers ({len(result.recreated_triggers)}): "
                    f"{', '.join(result.recreated_triggers) or 'none'}"
                )
                print(
                    f"Recreated indexes ({len(result.recreated_indexes)}): "
                    f"{', '.join(result.recreated_indexes) or 'none'}"
                )
                print(f"PRAGMA integrity_check: {result.integrity_check}")
                if "qengine" in result.catalog_names:
                    print("Note: catalog_name 'qengine' preserved; open with catalog name 'qengine'.")
            return 0

        report = inspect_catalog(args.catalog_path)
        if args.as_json:
            payload = asdict(report)
            payload["has_legacy_objects"] = report.has_legacy_objects
            payload["can_migrate"] = report.can_migrate
            print(json.dumps(payload, indent=2))
        else:
            print(_format_inspection(report))
        return 1 if report.blockers else 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
