"""Immutable Parquet fragments with optimistic, atomic local snapshot publication."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from types import MappingProxyType
from typing import TYPE_CHECKING, TypedDict, cast
from uuid import UUID, uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from ._fs import sync_directory as _sync_directory

if TYPE_CHECKING:
    from .dataframe import DataFrame


_FORMAT = "repark.parquet.snapshot"
_SUPPORTED_FORMATS = frozenset({_FORMAT, "qengine.parquet.snapshot"})
_META_DIR = "_repark"
_LEGACY_META_DIR = "_qengine"
_FRAGMENT = re.compile(r"[0-9a-f]{32}\.parquet\Z")
_MAX_VERSION = 2**63 - 1


class _ManifestCore(TypedDict):
    format: str
    formatVersion: int
    version: int
    parent: int
    tableId: str
    operation: str
    writeId: str
    schema: str
    fragments: list[str]


class _Manifest(_ManifestCore, total=False):
    transaction: Mapping[str, object]
    commitId: str


class SnapshotConflict(RuntimeError):
    """Another writer has already published a commit at the expected base version."""

    def __init__(self, expected_version: int, current_version: int) -> None:
        self.expected_version = expected_version
        self.current_version = current_version
        super().__init__(f"Expected table version {expected_version}, found {current_version}")


@dataclass(frozen=True)
class TableSnapshot:
    version: int
    schema: pa.Schema
    fragments: tuple[Path, ...]
    manifest: Path
    table_id: str
    operation: str
    digest: str
    transaction: Mapping[str, object] | None
    commit_id: str | None = None


def _version_path(versions: Path, version: int) -> Path:
    return versions / f"{version:020d}.json"


def _check_version(value: object, minimum: int = 1) -> None:
    if type(value) is not int or not minimum <= value <= _MAX_VERSION:
        raise ValueError(f"version must be an integer between {minimum} and {_MAX_VERSION}")


def _commit_uuid(value: object) -> str:
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, str):
        try:
            return str(UUID(value))
        except ValueError:
            pass
    raise ValueError("commit_id must be a UUID")


def _meta_root(path: Path) -> Path:
    resolved = path.expanduser().resolve()
    primary = resolved / _META_DIR
    if primary.is_dir():
        return primary
    legacy = resolved / _LEGACY_META_DIR
    if legacy.is_dir():
        return legacy
    return primary


def snapshot_version(path: str | os.PathLike[str]) -> int:
    """Return the latest committed version. Zero denotes a table with no commits."""
    versions = _meta_root(Path(path)) / "versions"
    # There are no gaps: version n+1 can only be created from a visible version n.
    low, high = 0, 1
    while _version_path(versions, high).is_file():
        low = high
        if high == _MAX_VERSION:
            return high
        high = min(high * 2, _MAX_VERSION)
    while high - low > 1:
        middle = (low + high) // 2
        if _version_path(versions, middle).is_file():
            low = middle
        else:
            high = middle
    return low


def load_snapshot(path: str | os.PathLike[str], version: int | None = None) -> TableSnapshot:
    """Capture a committed manifest, Arrow schema and ordered absolute fragment paths."""
    root = _meta_root(Path(path))
    if version is None:
        version = snapshot_version(path)
        if version == 0:
            raise FileNotFoundError(f"No committed snapshot at {path}")
    _check_version(version)
    manifest = _version_path(root / "versions", version)
    contents = manifest.read_bytes()
    document = json.loads(contents)
    if (
        not isinstance(document, dict)
        or document.get("format") not in _SUPPORTED_FORMATS
        or document.get("formatVersion") != 1
        or document.get("version") != version
        or document.get("parent") != version - 1
    ):
        raise ValueError(f"Invalid snapshot manifest {manifest}")
    table_id = document.get("tableId")
    operation = document.get("operation")
    if (
        not isinstance(table_id, str)
        or not re.fullmatch(r"[0-9a-f]{32}", table_id)
        or operation not in (("create",) if version == 1 else ("append", "overwrite"))
    ):
        raise ValueError(f"Invalid snapshot identity or operation in {manifest}")
    names = document.get("fragments")
    if (
        not isinstance(names, list)
        or any(not isinstance(n, str) or not _FRAGMENT.fullmatch(n) for n in names)
        or len(set(names)) != len(names)
    ):
        raise ValueError(f"Invalid fragment list in {manifest}")
    schema = pa.ipc.read_schema(pa.BufferReader(base64.b64decode(document["schema"], validate=True)))
    transaction = document.get("transaction")
    if transaction is not None and not isinstance(transaction, dict):
        raise ValueError(f"Invalid transaction metadata in {manifest}")
    commit_id = document.get("commitId")
    if commit_id is not None:
        commit_id = _commit_uuid(commit_id)
    return TableSnapshot(
        version,
        schema,
        tuple(root / "fragments" / n for n in names),
        manifest,
        table_id,
        cast(str, operation),
        hashlib.sha256(contents).hexdigest(),
        MappingProxyType(transaction) if transaction is not None else None,
        commit_id,
    )


def _ensure_directory(path: Path) -> None:
    if path.is_dir():
        return
    _ensure_directory(path.parent)
    path.mkdir(exist_ok=True)
    _sync_directory(path.parent)


def _write_fragments(
    batches: Iterable[pa.RecordBatch], directory: Path, schema: pa.Schema, limit: int, staged: list[Path]
) -> None:
    # Group rows across batch boundaries and split oversized batches without materializing the table.
    source = (b for b in batches if b.num_rows)
    batch = next(source, None)
    offset = 0
    while batch is not None:
        path = directory / f"{uuid4().hex}.parquet"
        with path.open("xb") as file:
            staged.append(path)
            with pq.ParquetWriter(file, schema) as writer:
                available = limit
                while batch is not None and available:
                    count = min(available, batch.num_rows - offset)
                    writer.write_batch(batch.slice(offset, count))
                    offset += count
                    available -= count
                    if offset == batch.num_rows:
                        offset = 0
                        batch = next(source, None)
            file.flush()
            os.fsync(file.fileno())
        # PyArrow may normalize a logical type on Parquet encoding (e.g. second timestamps).
        # Reject that conversion before publishing a manifest that promises the original schema.
        if not pq.read_schema(path).equals(schema, check_metadata=True):
            raise ValueError("The fragment did not preserve the declared Arrow schema")
    _sync_directory(directory)


def _publish_manifest(versions: Path, base: int, document: _Manifest) -> None:
    target = _version_path(versions, base + 1)
    with NamedTemporaryFile(dir=versions, prefix=".pending-", delete=False) as file:
        temporary = Path(file.name)
        try:
            file.write(json.dumps(document, separators=(",", ":")).encode("utf-8"))
            file.flush()
            os.fsync(file.fileno())
            # link() atomically installs this fully durable inode only if its version slot is free.
            try:
                os.link(temporary, target)
            except FileExistsError as exc:
                raise SnapshotConflict(base, snapshot_version(versions.parent.parent)) from exc
            _sync_directory(versions)
        finally:
            temporary.unlink(missing_ok=True)


def _possibly_published(target: Path, write_id: str) -> bool:
    # A signal or I/O error may arrive after link() installed the name and before
    # we observed its return. Inspect the immutable slot before reclaiming data.
    try:
        with target.open("rb") as file:
            installed = json.load(file)
        visible_id = installed.get("writeId") if isinstance(installed, dict) else None
        return not isinstance(visible_id, str) or visible_id == write_id
    except FileNotFoundError:
        return False
    except (OSError, ValueError):
        return True


def _committed_retry(path: Path, version: int, mode: str, commit_id: str) -> bool:
    committed = load_snapshot(path, version)
    if committed.commit_id != commit_id or committed.operation != mode:
        return False
    # The original writer may have stopped between installing the link and syncing its directory.
    _sync_directory(committed.manifest.parent)
    return True


def write_snapshot(
    frame: DataFrame,
    path: str | os.PathLike[str],
    mode: str,
    expected_version: int | None,
    max_rows_per_fragment: int,
    *,
    transaction: Mapping[str, object] | None = None,
    commit_id: str | UUID | None = None,
) -> int:
    if mode not in ("create", "append", "overwrite"):
        raise ValueError("snapshot mode must be create, append or overwrite")
    if expected_version is not None:
        _check_version(expected_version, 0)
    if commit_id is not None:
        if expected_version is None:
            raise ValueError("commit_id requires an explicit expected_version")
        if transaction is not None:
            raise ValueError("Pipeline transactions have their own commit identity")
        commit_id = _commit_uuid(commit_id)
    if type(max_rows_per_fragment) is not int or max_rows_per_fragment <= 0:
        raise ValueError("max_rows_per_fragment must be a positive integer")
    if not hasattr(os, "O_DIRECTORY"):
        raise NotImplementedError("Durable snapshot publication requires a POSIX local filesystem")

    path = Path(path).expanduser().resolve()
    base = snapshot_version(path)
    if expected_version is not None and expected_version != base:
        if (
            commit_id is not None
            and expected_version < base
            and _committed_retry(path, expected_version + 1, mode, commit_id)
        ):
            return expected_version + 1
        raise SnapshotConflict(expected_version, base)
    if mode == "create" and base != 0:
        raise SnapshotConflict(0, base)
    if mode != "create" and base == 0:
        raise FileNotFoundError(f"No committed snapshot at {path}")
    _check_version(base + 1)
    previous = load_snapshot(path, base) if base else None
    root = previous.manifest.parent.parent if previous is not None else path / _META_DIR
    versions, fragments = root / "versions", root / "fragments"
    _ensure_directory(versions)
    _ensure_directory(fragments)
    # Two creators can race while making the subdirectories. Sync the directory chain
    # even if another process created those entries and has yet to sync them itself.
    for directory in (root, path, path.parent):
        _sync_directory(directory)

    staged: list[Path] = []
    may_be_published = False
    try:
        with frame.iter_batches() as batches:
            schema = batches.schema
            if mode == "append" and previous is not None and not previous.schema.equals(schema, check_metadata=True):
                raise ValueError("Append requires the exact committed Arrow schema")
            _write_fragments(batches, fragments, schema, max_rows_per_fragment, staged)
        names = [p.name for p in previous.fragments] if mode == "append" and previous is not None else []
        names.extend(p.name for p in staged)
        document: _Manifest = {
            "format": _FORMAT,
            "formatVersion": 1,
            "version": base + 1,
            "parent": base,
            "tableId": previous.table_id if previous is not None else uuid4().hex,
            "operation": mode,
            "writeId": uuid4().hex,
            "schema": base64.b64encode(schema.serialize().to_pybytes()).decode("ascii"),
            "fragments": names,
        }
        if transaction is not None:
            document["transaction"] = transaction
        if commit_id is not None:
            document["commitId"] = commit_id
        # An exception during or after link()/directory fsync can leave a *visible* commit.
        # In that case keep the fragments; a caller can reload the table to resolve the outcome.
        may_be_published = True
        try:
            _publish_manifest(versions, base, document)
        except SnapshotConflict:
            # The link lost its slot. Reclaim this attempt's private files even if the
            # winner committed the same logical operation with its own staged files.
            may_be_published = False
            if commit_id is not None and _committed_retry(path, base + 1, mode, commit_id):
                return base + 1
            raise
        except BaseException:
            may_be_published = _possibly_published(_version_path(versions, base + 1), document["writeId"])
            raise
        return base + 1
    finally:
        if not may_be_published:
            for fragment in staged:
                fragment.unlink(missing_ok=True)
