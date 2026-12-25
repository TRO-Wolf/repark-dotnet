"""Local sessions for the Spark-shaped native DataFrame façade."""

from __future__ import annotations

import atexit
import builtins
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from os import PathLike
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import RLock, local
from typing import TYPE_CHECKING, Any, ClassVar, TypeAlias, TypedDict, TypeVar, cast, overload
from uuid import UUID

import pyarrow as pa

from ... import _transport, diagnostics
from ..._env import has_iceberg_env
from ...session import Session
from ._iceberg import PREFIX, build_session_host_env, catalog_setting, configured_catalogs
from ._input import normalize_value, validate_batch
from ._profiles import SessionProfile, overlay, read_profile
from .dataframe import DataFrame
from .errors import AnalysisException, ParseException, translate_query_error
from .row import Row
from .storage import DataFrameReader
from .types import StructType, _from_arrow, _to_arrow

if TYPE_CHECKING:
    from typing_extensions import Unpack

    from ...iceberg import NativeCatalog
    from ...iceberg._types import CommitId, TableIdentifier
    from .storage import _IcebergReadOptions
    from .streaming import DataStreamReader, StreamingQueryManager

_Setting = str | bool | int | float | None
_Default = TypeVar("_Default")
_RowInput = Mapping[str, object] | Sequence[object]
_ArrowInput: TypeAlias = pa.Table | pa.RecordBatch | pa.RecordBatchReader
_FrameSchema: TypeAlias = str | StructType | pa.Schema | Sequence[str] | None


_DEFAULTS = {
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.ansi.enabled": "true",
    "spark.sql.caseSensitive": "true",
    "spark.sql.sources.partitionOverwriteMode": "static",
    "spark.sql.repl.eagerEval.enabled": "auto",
    "spark.sql.repl.eagerEval.maxNumRows": "20",
    "spark.sql.repl.eagerEval.truncate": "20",
    "spark.sql.defaultCatalog": "",
    "spark.wap.branch": "",
}
_MISSING = object()
_ENGINE_SETTINGS = {
    "repark.batchSize",
    "repark.executionParallelism",
    "repark.parquetParallelism",
    "repark.maxStateRows",
    "repark.maxMemoryBytes",
    "repark.maxSpillBytes",
    "repark.maxStagedBytes",
    "repark.spillDirectory",
}
_CACHE_SETTINGS = {
    "repark.cache.enabled",
    "repark.cache.directory",
    "repark.cache.maxDiskBytes",
    "repark.cache.maxMemoryBytes",
    "repark.cache.blockSizeBytes",
    "repark.cache.validationMode",
    "repark.cache.catalogHeadTtlSeconds",
}
_LEGACY_KEY_MAP = {"qengine." + key[len("repark.") :]: key for key in (_ENGINE_SETTINGS | _CACHE_SETTINGS)}


def _normalize_settings(settings: Mapping[str, str]) -> dict[str, str]:
    normalized: dict[str, str] = {}
    for key, value in settings.items():
        if key in _LEGACY_KEY_MAP:
            normalized[_LEGACY_KEY_MAP[key]] = value
    for key, value in settings.items():
        if key not in _LEGACY_KEY_MAP:
            normalized[key] = value
    return normalized


def _cache_setting(key: str, value: _Setting) -> str:
    if key == "repark.cache.enabled":
        if isinstance(value, bool):
            return "true" if value else "false"
        text = str(value).strip().lower()
        if text not in ("true", "false"):
            raise ValueError(f"{key} must be true or false")
        return text
    if key == "repark.cache.directory":
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{key} requires a directory path")
        return value.strip()
    if key == "repark.cache.validationMode":
        text = str(value).strip().lower()
        if text not in ("immutable", "etag"):
            raise ValueError(f"{key} must be 'immutable' or 'etag'")
        return text
    if key == "repark.cache.catalogHeadTtlSeconds":
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, str))
            or not str(value).isascii()
            or not str(value).isdecimal()
        ):
            raise ValueError(f"{key} requires a nonnegative integer")
        return str(int(value))
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, str))
        or not str(value).isascii()
        or not str(value).isdecimal()
        or int(value) < 1
    ):
        raise ValueError(f"{key} requires a positive integer")
    return str(int(value))


def _engine_setting(key: str, value: _Setting) -> str:
    if key == "repark.spillDirectory":
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{key} requires a directory path")
    elif not isinstance(value, (int, str)) or not str(value).isascii() or not str(value).isdecimal():
        raise ValueError(f"{key} requires a positive integer")
    return str(value)


class _EngineOptions(TypedDict, total=False):
    batch_size: int
    execution_parallelism: int
    parquet_parallelism: int
    max_state_rows: int
    max_memory_bytes: int
    max_spill_bytes: int
    max_staged_bytes: int
    spill_directory: str


def _native_session(settings: Mapping[str, str], *, worker_env: Mapping[str, str] | None = None) -> Session:
    options: _EngineOptions = {}
    for key in _ENGINE_SETTINGS.intersection(settings):
        value = _engine_setting(key, settings[key])
        if key == "repark.batchSize":
            options["batch_size"] = int(value)
        elif key == "repark.executionParallelism":
            options["execution_parallelism"] = int(value)
        elif key == "repark.parquetParallelism":
            options["parquet_parallelism"] = int(value)
        elif key == "repark.maxStateRows":
            options["max_state_rows"] = int(value)
        elif key == "repark.maxMemoryBytes":
            options["max_memory_bytes"] = int(value)
        elif key == "repark.maxSpillBytes":
            options["max_spill_bytes"] = int(value)
        elif key == "repark.maxStagedBytes":
            options["max_staged_bytes"] = int(value)
        else:
            spill_path = Path(value).expanduser()
            if not spill_path.exists():
                spill_path.mkdir(parents=True, exist_ok=True, mode=0o700)
            options["spill_directory"] = value
    return Session(**options, _worker_env=worker_env)


class RuntimeConfig:
    def __init__(self, settings: Mapping[str, str], session: Session | None = None) -> None:
        self._settings = dict(settings)
        self._session = session
        if session is not None:
            wap = self._settings.get("spark.wap.branch", "").strip()
            session._wap_branch = wap or None

    def set(self, key: str | None, value: _Setting) -> None:
        if key is None or key not in _DEFAULTS:
            raise NotImplementedError(f"Unsupported Spark setting {key!r}")
        if key == "spark.wap.branch":
            if value is None or (isinstance(value, str) and not value.strip()):
                self._settings[key] = ""
                if self._session is not None:
                    self._session._wap_branch = None
                return
            if not isinstance(value, str) or any(ord(c) < 32 or ord(c) == 127 for c in value):
                raise ValueError("spark.wap.branch requires a valid branch name string")
            branch_name = value.strip()
            self._settings[key] = branch_name
            if self._session is not None:
                self._session._wap_branch = branch_name
            return
        if key == "spark.sql.repl.eagerEval.enabled":
            normalized = str(value).lower() if isinstance(value, bool) else str(value).strip().lower()
            if normalized not in ("true", "false", "auto"):
                raise ValueError("spark.sql.repl.eagerEval.enabled must be true, false, or auto")
            self._settings[key] = normalized
            return
        if key == "spark.sql.repl.eagerEval.maxNumRows":
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, str))
                or not str(value).isascii()
                or not str(value).isdecimal()
                or int(value) < 1
            ):
                raise ValueError("spark.sql.repl.eagerEval.maxNumRows must be a positive integer")
            self._settings[key] = str(int(value))
            return
        if key == "spark.sql.repl.eagerEval.truncate":
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, str))
                or not str(value).isascii()
                or not str(value).isdecimal()
            ):
                raise ValueError("spark.sql.repl.eagerEval.truncate must be a nonnegative integer")
            self._settings[key] = str(int(value))
            return
        if key == "spark.sql.defaultCatalog":
            if value is None or (isinstance(value, str) and not value.strip()):
                self._settings[key] = ""
                return
            if not isinstance(value, str) or not value.strip().isidentifier():
                raise ValueError("spark.sql.defaultCatalog requires a valid catalog identifier")
            self._settings[key] = value.strip()
            return
        value = str(value).lower() if isinstance(value, bool) else str(value)
        if key == "spark.sql.sources.partitionOverwriteMode":
            value = value.lower()
            if value not in ("static", "dynamic"):
                raise ValueError("partitionOverwriteMode must be static or dynamic")
            self._settings[key] = value
            return
        if value != _DEFAULTS[key]:
            raise NotImplementedError(f"The native façade requires {key}={_DEFAULTS[key]}")
        self._settings[key] = value

    @overload
    def get(self, key: str) -> str: ...

    @overload
    def get(self, key: str, default: _Default) -> str | _Default: ...

    def get(self, key: str, default: object = _MISSING) -> object:
        if key in self._settings:
            return self._settings[key]
        canonical = _LEGACY_KEY_MAP.get(key)
        if canonical is not None and canonical in self._settings:
            return self._settings[canonical]
        if default is not _MISSING:
            return default
        raise KeyError(key)

    def unset(self, key: str) -> None:
        if key not in _DEFAULTS:
            raise NotImplementedError(f"Unsupported Spark setting {key!r}")
        self._settings[key] = _DEFAULTS[key]
        if key == "spark.wap.branch" and self._session is not None:
            self._session._wap_branch = None


class _Builder:
    def __init__(self) -> None:
        self._name: str | None = None
        self._options = RuntimeConfig({})
        self._file: SessionProfile | None = None

    def config_file(self, path: str | PathLike[str] | None, *, profile: str | None = None) -> _Builder:
        """Snapshot an explicit YAML or TOML file. Builder settings always take precedence."""
        if path is None:
            self._file = None
            return self
        selected = read_profile(path, profile)
        # Parse into a temporary builder so failure cannot leave partial changes.
        validated = _Builder().config(map=selected.settings)
        self._file = SessionProfile(
            selected.source, selected.name, selected.app_name, dict(validated._options._settings)
        )
        return self

    configFile = config_file

    def _settings(self) -> dict[str, str]:
        settings = dict(_DEFAULTS)
        if self._file is not None:
            settings.update({key: str(value) for key, value in self._file.settings.items()})
        overlay(settings, self._options._settings)
        return settings

    def _app_name(self) -> str:
        return self._name or (self._file.app_name if self._file else None) or "RePark"

    def appName(self, name: str) -> _Builder:
        if not isinstance(name, str) or not name.strip():
            raise ValueError("appName requires a nonempty string")
        self._name = name
        return self

    def master(self, master: str) -> _Builder:
        if master not in ("local", "local[1]"):
            raise NotImplementedError("The native façade runs locally without a Spark scheduler")
        return self

    def config(
        self,
        key: str | None = None,
        value: _Setting = None,
        conf: object = None,
        *,
        map: Mapping[str, _Setting] | None = None,
    ) -> _Builder:
        if conf is not None:
            raise NotImplementedError("SparkConf is unsupported. Supply configuration keys directly.")
        if map is not None:
            if key is not None or value is not None:
                raise ValueError("Supply a configuration map or one key and value")
            for k, v in map.items():
                if k in _LEGACY_KEY_MAP:
                    self.config(k, v)
            for k, v in map.items():
                if k not in _LEGACY_KEY_MAP:
                    self.config(k, v)
        elif key is not None and _LEGACY_KEY_MAP.get(key, key) in _ENGINE_SETTINGS:
            canonical = _LEGACY_KEY_MAP.get(key, key)
            self._options._settings[canonical] = _engine_setting(canonical, value)
        elif key is not None and _LEGACY_KEY_MAP.get(key, key) in _CACHE_SETTINGS:
            canonical = _LEGACY_KEY_MAP.get(key, key)
            self._options._settings[canonical] = _cache_setting(canonical, value)
        elif key is not None and key.startswith(PREFIX):
            catalog_setting(key, value)
            self._options._settings[key] = ("true" if value else "false") if isinstance(value, bool) else str(value)
        else:
            self._options.set(key, value)
        return self

    def getOrCreate(self) -> SparkSession:
        with SparkSession._lock:
            active = SparkSession.getActiveSession() or SparkSession.getDefaultSession()
            if active is None:
                return self.create()
            if self._file is not None:
                if (
                    active._profile != self._file
                    or active.conf._settings != self._settings()
                    or active.appName != self._app_name()
                ):
                    raise ValueError(
                        "Active session has a different configuration. Use builder.create() for isolation."
                    )
                SparkSession._current.active = active
                return active
            for key in (_ENGINE_SETTINGS | _CACHE_SETTINGS).intersection(self._options._settings):
                if self._options._settings[key] != active.conf.get(key, None):
                    raise ValueError(f"{key} is fixed at session creation. Use builder.create() for new limits.")
            scratch_fallback = (
                Path(active._session._owned_tempdirs[0].name) if active._session._owned_tempdirs else None
            )
            # Filter out repeat inline memory catalogs whose config matches the active session
            # so getOrCreate() stays idempotent without allocating/leaking fresh tempdirs.
            new_settings: dict[str, str] = {}
            for k, v in self._options._settings.items():
                if k.startswith(PREFIX):
                    alias = k.removeprefix(PREFIX).partition(".")[0]
                    alias_prefix = f"{PREFIX}{alias}"
                    if alias in active._session._catalogs:
                        incoming_block = {
                            ek: ev
                            for ek, ev in self._options._settings.items()
                            if ek == alias_prefix or ek.startswith(alias_prefix + ".")
                        }
                        existing_block = {
                            ek: ev
                            for ek, ev in active.conf._settings.items()
                            if ek == alias_prefix or ek.startswith(alias_prefix + ".")
                        }
                        if incoming_block == existing_block:
                            continue
                new_settings[k] = v

            staged_tempdirs: list[TemporaryDirectory[str]] = []
            try:
                catalogs = configured_catalogs(
                    new_settings,
                    default_scratch_dir=scratch_fallback,
                    owned_tempdirs=staged_tempdirs,
                )
                for alias, catalog in catalogs.items():
                    if alias in active._session._catalogs and active._session._catalogs[alias] != catalog:
                        raise ValueError(f"Catalog {alias!r} is already bound to another configuration")
                    if alias not in active._session._catalogs and catalog._remote_json is not None:
                        if active._session._worker_env is not None or not has_iceberg_env():
                            raise ValueError(
                                f"Cannot add remote catalog {alias!r} to an already active session. "
                                "Stop the active session or use builder.create()."
                            )
                for alias, catalog in catalogs.items():
                    if alias not in active._session._catalogs:
                        active.register_catalog(alias, catalog)
                active._session._owned_tempdirs.extend(staged_tempdirs)
                staged_tempdirs.clear()
            finally:
                for d in staged_tempdirs:
                    d.cleanup()
            active.conf._settings.update(self._options._settings)
            SparkSession._current.active = active
            return active

    def create(self) -> SparkSession:
        app_name = self._app_name()
        settings = self._settings()
        profile = self._file
        session = SparkSession(app_name=app_name, settings=settings)
        session._profile = profile
        with SparkSession._lock:
            if SparkSession.getDefaultSession() is None:
                SparkSession._default = session
            SparkSession._current.active = session
        return session

    app_name = appName
    get_or_create = getOrCreate


class _BuilderProperty:
    def __get__(self, instance: SparkSession | None, owner: type[SparkSession]) -> _Builder:
        return _Builder()


@dataclass(frozen=True)
class Table:
    name: str
    catalog: str | None = None
    namespace: list[str] | None = None
    description: str | None = None
    tableType: str = "TEMPORARY"
    isTemporary: bool = True


def _safe_ns_exists(catalog: NativeCatalog, parts: tuple[str, ...]) -> bool:
    try:
        return catalog.namespace_exists(parts)
    except Exception:
        return False


class Catalog:
    def __init__(self, spark: SparkSession) -> None:
        self._spark = spark
        self._owner = spark._session

    def listCatalogs(self) -> list[str]:
        with self._owner._lock:
            self._owner._check_open()
            return sorted(self._owner._catalogs)

    def currentCatalog(self) -> str | None:
        with self._owner._lock:
            self._owner._check_open()
            return self._spark._current_catalog

    def setCurrentCatalog(self, catalogName: str) -> None:
        with self._owner._lock:
            self._owner._check_open()
            if catalogName not in self._owner._catalogs:
                raise ValueError(f"Unknown catalog {catalogName!r}")
            self._spark._current_catalog = catalogName
            self._spark._current_namespace = None

    def listTables(self, dbName: str | None = None, pattern: str | None = None) -> list[Table]:
        with self._owner._lock:
            self._owner._check_open()
            tables = [Table(name) for name in sorted(self._owner._views)]
            from ...iceberg import NativeCatalog

            if dbName is not None:
                parts = tuple(dbName.split("."))
                if any(not p for p in parts):
                    raise ValueError("Expected a registered native catalog and namespace")
                if parts[0] in self._owner._catalogs:
                    if len(parts) < 2:
                        raise ValueError("Expected a registered native catalog and namespace")
                    alias = parts[0]
                    ns_parts = list(parts[1:])
                elif (
                    self._spark._current_catalog is not None
                    and self._spark._current_catalog in self._owner._catalogs
                    and (len(parts) == 1 or _safe_ns_exists(self._owner._catalogs[self._spark._current_catalog], parts))
                ):
                    alias = self._spark._current_catalog
                    ns_parts = list(parts)
                else:
                    raise ValueError("Expected a registered native catalog and namespace")
                backend = self._owner._catalogs.get(alias)
                if not isinstance(backend, NativeCatalog):
                    raise ValueError("Expected a registered native catalog and namespace")
                tables.extend(
                    Table(name, alias, ns_parts, tableType="MANAGED", isTemporary=False)
                    for name in backend.list_tables(".".join(ns_parts))
                )
            elif (
                self._spark._current_catalog is not None
                and self._spark._current_catalog in self._owner._catalogs
                and self._spark._current_namespace
            ):
                alias = self._spark._current_catalog
                backend = self._owner._catalogs.get(alias)
                ns_parts = list(self._spark._current_namespace)
                if isinstance(backend, NativeCatalog):
                    tables.extend(
                        Table(name, alias, ns_parts, tableType="MANAGED", isTemporary=False)
                        for name in backend.list_tables(".".join(ns_parts))
                    )
            if pattern is None:
                return tables
            import re

            if any(c in pattern for c in "[]()+?^{}$"):
                raise NotImplementedError("Catalog patterns support '*' and '|'")
            match = re.compile("|".join(re.escape(p).replace(r"\*", ".*") for p in pattern.strip().split("|")), re.I)
            return [table for table in tables if match.fullmatch(table.name)]

    def tableExists(self, tableName: str, dbName: str | None = None) -> bool:
        with self._owner._lock:
            self._owner._check_open()
            name = f"{dbName}.{tableName}" if dbName is not None else tableName
            if name in self._owner._views:
                return True
            if not self._owner._catalogs:
                return False
            from ...iceberg import NativeCatalog
            from ...iceberg._catalog import resolve_table_identifier

            try:
                alias, parts = resolve_table_identifier(self._owner, name)
            except ValueError:
                return False
            backend = self._owner._catalogs.get(alias)
            return isinstance(backend, NativeCatalog) and backend.table_exists(parts)

    def getTable(self, tableName: str) -> Table:
        with self._owner._lock:
            if not self.tableExists(tableName):
                raise KeyError(tableName)
            if tableName in self._owner._views:
                return Table(tableName)
            from ...iceberg._catalog import resolve_table_identifier

            alias, parts = resolve_table_identifier(self._owner, tableName)
            *namespace, name = parts
            return Table(name, alias, namespace, tableType="MANAGED", isTemporary=False)

    def refreshTable(self, tableName: str) -> None:
        """Invalidate cached head state and resolve a fresh head. Existing DataFrames retain their pins."""
        with self._owner._lock:
            if not self.getTable(tableName).isTemporary:
                from ...iceberg._catalog import resolve_table_identifier

                _, parts = resolve_table_identifier(self._owner, tableName)
                self._owner.invalidate_table_cache(parts)
                self._owner.table(tableName)

    def dropTempView(self, viewName: str) -> bool:
        with self._owner._lock:
            self._owner._check_open()
            return self._owner._views.pop(viewName, None) is not None

    def clearCache(self) -> None:
        self._owner.clear_cache()


class SparkSession:
    """Run supported Spark-shaped plans in RePark's local .NET host."""

    builder = _BuilderProperty()
    _lock = RLock()
    _current = local()
    _default: ClassVar[SparkSession | None] = None
    _implicit: ClassVar[SparkSession | None] = None

    def __init__(self, *, app_name: str = "RePark", settings: Mapping[str, str] | None = None) -> None:
        self._profile: SessionProfile | None = None
        effective_settings = dict(_DEFAULTS) if settings is None else _normalize_settings(settings)
        owned_tempdirs: list[TemporaryDirectory[str]] = []
        session_scratch = TemporaryDirectory(prefix="repark-scratch-")
        owned_tempdirs.append(session_scratch)
        try:
            catalogs = configured_catalogs(
                effective_settings,
                default_scratch_dir=Path(session_scratch.name),
                owned_tempdirs=owned_tempdirs,
            )
            worker_env = build_session_host_env(
                catalogs,
                effective_settings,
                default_scratch_dir=Path(session_scratch.name),
            )
            self._session = _native_session(effective_settings, worker_env=worker_env)
            self._session._owned_tempdirs.extend(owned_tempdirs)
        except BaseException:
            for d in owned_tempdirs:
                d.cleanup()
            raise
        try:
            for alias, catalog in catalogs.items():
                bound = replace(catalog, _host_env=worker_env) if worker_env is not None else catalog
                self._session.register_catalog(alias, bound)
            default_cat = effective_settings.get("spark.sql.defaultCatalog", "").strip()
            if default_cat and default_cat not in catalogs:
                raise ValueError(f"Default catalog {default_cat!r} is not configured")
            self._current_catalog = default_cat or (next(iter(catalogs)) if len(catalogs) == 1 else None)
            self._current_namespace = None
            self.appName = app_name
            self.conf = RuntimeConfig(effective_settings, self._session)
            self.catalog = Catalog(self)
            has_remote = any(c._remote_json is not None for c in catalogs.values())
            if (
                worker_env is None
                and (has_remote or has_iceberg_env())
                and effective_settings.get("repark.cache.enabled", "").strip().lower() == "true"
            ):
                cfg: dict[str, object] = {"enabled": True}
                if effective_settings.get("repark.cache.directory", "").strip():
                    cfg["diskDirectory"] = str(
                        Path(effective_settings["repark.cache.directory"]).expanduser().resolve()
                    )
                if effective_settings.get("repark.cache.maxDiskBytes", "").strip():
                    cfg["maxDiskBytes"] = int(effective_settings["repark.cache.maxDiskBytes"])
                if effective_settings.get("repark.cache.maxMemoryBytes", "").strip():
                    cfg["maxMemoryBytes"] = int(effective_settings["repark.cache.maxMemoryBytes"])
                if effective_settings.get("repark.cache.blockSizeBytes", "").strip():
                    cfg["blockSizeBytes"] = int(effective_settings["repark.cache.blockSizeBytes"])
                if effective_settings.get("repark.cache.validationMode", "").strip():
                    cfg["validationMode"] = effective_settings["repark.cache.validationMode"].strip().lower()
                if effective_settings.get("repark.cache.catalogHeadTtlSeconds", "").strip():
                    cfg["catalogHeadTtlSeconds"] = int(effective_settings["repark.cache.catalogHeadTtlSeconds"])
                self._session._configure_cache(**cfg)
        except BaseException:
            self._session.close()
            raise

    def cache_stats(self) -> dict[str, Any]:
        """Return live worker remote Iceberg cache statistics (RAM/disk hits, bytes, HTTP counters)."""
        return self._session.cache_stats()

    @property
    def _current_catalog(self) -> str | None:
        return self._session._current_catalog

    @_current_catalog.setter
    def _current_catalog(self, value: str | None) -> None:
        self._session._current_catalog = value

    @property
    def _current_namespace(self) -> tuple[str, ...] | None:
        return self._session._current_namespace

    @_current_namespace.setter
    def _current_namespace(self, value: tuple[str, ...] | None) -> None:
        self._session._current_namespace = value

    @classmethod
    def getActiveSession(cls) -> SparkSession | None:
        session: SparkSession | None = getattr(cls._current, "active", None)
        return session if session is not None and not session._session._closed else None

    @classmethod
    def getDefaultSession(cls) -> SparkSession | None:
        with cls._lock:
            session = cls._default
            return session if session is not None and not session._session._closed else None

    def newSession(self) -> SparkSession:
        self._session._check_open()
        child = SparkSession(app_name=self.appName, settings=self.conf._settings)
        child._profile = self._profile
        return child

    @property
    def staging_metrics(self) -> dict[str, int | None]:
        """Live and peak staged IPC files and bytes for this local session."""
        return self._session.staging_metrics

    def stop(self) -> None:
        with self._lock:
            if self._implicit is self:
                SparkSession._implicit = None
            if self._default is self:
                SparkSession._default = None
            if getattr(self._current, "active", None) is self:
                del self._current.active
        self._session.close()

    def __enter__(self) -> SparkSession:
        self._session._check_open()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()

    @property
    def read(self) -> DataFrameReader:
        self._session._check_open()
        return DataFrameReader(self)

    @property
    def readStream(self) -> DataStreamReader:
        from .streaming import DataStreamReader

        self._session._check_open()
        return DataStreamReader(self)

    read_stream = readStream

    @property
    def streams(self) -> StreamingQueryManager:
        return self._session.streams

    def read_parquet(self, path: str | PathLike[str]) -> DataFrame:
        return self.read.parquet(path)

    def register_catalog(self, name: str, catalog: NativeCatalog) -> None:
        return self._session.register_catalog(name, catalog)

    def table(self, tableName: str) -> DataFrame:
        try:
            return DataFrame(self, self._session.table(tableName))
        except KeyError as error:
            raise AnalysisException("invalid_query", f"Table or view not found: {tableName}") from error

    def sql(
        self,
        sqlQuery: str,
        args: Mapping[str, object] | Sequence[object] | None = None,
        *,
        commit_id: CommitId | None = None,
        expected_table_uuid: str | UUID | None = None,
        **kwargs: object,
    ) -> DataFrame:
        """Run SQL with optional typed parameter binding (read queries). Iceberg MERGE accepts commit_id and expected_table_uuid.

        The native host parses the text. Queries return lazy DataFrames; statements run eagerly.
        """
        from ._statements import run_sql

        if kwargs:
            raise NotImplementedError("SQL parameter binding is unsupported for keyword arguments")
        if not isinstance(sqlQuery, str):
            raise ValueError("sql expects a nonempty query string")
        if not sqlQuery.strip():
            raise ParseException("invalid_query", "sql expects a nonempty query string")
        operation: UUID | None = None
        if commit_id is not None:
            operation = UUID(str(commit_id))
            if operation.int == 0:
                raise ValueError("commit_id must be a nonempty UUID")
        expected = UUID(str(expected_table_uuid)) if expected_table_uuid is not None else None
        text = sqlQuery
        if args is not None:
            from ..._sql_params import bind_sql_params

            text = bind_sql_params(sqlQuery, args)
        try:
            return run_sql(
                self, text, bound_parameters=args is not None, commit_id=operation, expected_table_uuid=expected
            )
        except _transport.QueryError as error:
            raise translate_query_error(error) from error

    @diagnostics._phase("python.arrow.convert_stage")
    def createDataFrame(
        self,
        data: _ArrowInput | Mapping[str, object] | Iterable[_RowInput],
        schema: _FrameSchema = None,
        samplingRatio: float | None = None,
        verifySchema: bool = True,
    ) -> DataFrame:
        """Verify declared Python scalar types before conversion and staging.

        Arrow tables, batches, readers and mapped Arrow columns already have
        physical types. Their schema conversions use Arrow's safe casts;
        nullability and map-key constraints are checked before staging.
        """
        if samplingRatio is not None or verifySchema is not True:
            raise NotImplementedError("Sampling and disabling schema verification are unsupported")
        self._session._check_open()
        target = _to_arrow(schema) if isinstance(schema, (str, StructType)) else schema
        if isinstance(data, (pa.Table, pa.RecordBatch, pa.RecordBatchReader)):
            return self._create_arrow(data, target)
        if isinstance(target, pa.Schema):
            _from_arrow(target)
        if isinstance(data, Mapping):
            mapped_columns = dict(data)
            if isinstance(target, pa.Schema):
                for field in target:
                    values = mapped_columns.get(field.name)
                    if isinstance(values, (pa.Array, pa.ChunkedArray)):
                        mapped_columns[field.name] = values.cast(field.type, safe=True)
                    elif values is not None:
                        mapped_columns[field.name] = [
                            normalize_value(value, field) for value in cast(Iterable[object], values)
                        ]
            table = pa.table(mapped_columns, schema=target if isinstance(target, pa.Schema) else None)
            return self._create_arrow(table, target if not isinstance(target, pa.Schema) else None)
        rows = list(data)
        if not rows and not isinstance(target, pa.Schema):
            raise ValueError("An empty DataFrame requires a typed schema")
        inferred_names = _inferred_names(rows[0]) if rows else []
        names: list[str]
        if isinstance(target, pa.Schema):
            names = target.names
        elif target is None:
            names = inferred_names
        elif isinstance(target, Sequence):
            names = list(target)
        else:
            raise TypeError("schema must be SQL DDL, StructType, pyarrow.Schema, or a list of names")

        if rows and isinstance(rows[0], Mapping):
            if not all(isinstance(row, Mapping) for row in rows):
                raise TypeError("Cannot mix mapping and positional rows")
            mapping_rows = cast(list[Mapping[str, object]], rows)
            if target is None:
                names = sorted({name for row in mapping_rows for name in row})
            table = pa.Table.from_pylist(
                [
                    {
                        name: normalize_value(row.get(name), target.field(name))
                        if isinstance(target, pa.Schema)
                        else row.get(name)
                        for name in names
                    }
                    for row in mapping_rows
                ],
                schema=target if isinstance(target, pa.Schema) else None,
            )
        else:
            columns: list[list[object]] = [[] for _ in names]
            for row in rows:
                if not isinstance(row, (tuple, list)) or len(row) != len(names):
                    raise ValueError("Every row must contain exactly one value for each field")
                for index, (column, value) in enumerate(zip(columns, row)):
                    column.append(normalize_value(value, target[index]) if isinstance(target, pa.Schema) else value)
            table = (
                pa.Table.from_arrays(columns, schema=target)
                if isinstance(target, pa.Schema)
                else (pa.Table.from_arrays(columns, names=names))
            )
        _from_arrow(table.schema)
        return self._create_arrow(table, None)

    def _create_arrow(self, data: _ArrowInput, target: pa.Schema | Sequence[str] | None) -> DataFrame:
        actual = data.schema
        if isinstance(target, pa.Schema):
            _from_arrow(target)
        else:
            _from_arrow(actual)
        if isinstance(data, pa.RecordBatchReader):
            if target is not None:
                raise NotImplementedError("A RecordBatchReader already supplies its schema")
            schema = actual
            batches = data
        else:
            table = pa.Table.from_batches([data]) if isinstance(data, pa.RecordBatch) else data
            if isinstance(target, pa.Schema):
                if table.schema.names != target.names:
                    if table.num_columns != len(target):
                        raise ValueError("Provide one schema field per column")
                    table = table.rename_columns(target.names)
                table = table.cast(target)
            elif target is not None:
                table = table.rename_columns(target)
            schema = table.schema
            batch_size = cast(int, self._session._options["batchSize"])
            batches = table.to_batches(max_chunksize=batch_size)

        def checked_batches() -> Iterator[pa.RecordBatch]:
            for batch in batches:
                validate_batch(batch, schema)
                yield batch

        frame = DataFrame(self, self._session._stage(schema, checked_batches()))
        frame._schema = schema
        return frame

    def range(self, start: int, end: int | None = None, step: int = 1, numPartitions: int | None = None) -> DataFrame:
        if numPartitions not in (None, 1):
            raise NotImplementedError("The native façade does not partition local ranges")
        if end is None:
            start, end = 0, start
        if any(type(value) is not int or not -(2**63) <= value < 2**63 for value in (start, end, step)):
            raise ValueError("Range bounds and step must be signed 64-bit integers")
        values = builtins.range(start, end, step)
        schema = pa.schema([pa.field("id", pa.int64(), nullable=False)])
        size = cast(int, self._session._options["batchSize"])

        def batches() -> Iterator[pa.RecordBatch]:
            from itertools import islice

            iterator = iter(values)
            while subset := list(islice(iterator, size)):
                yield pa.record_batch([pa.array(subset, type=pa.int64())], schema=schema)

        return self._create_arrow(pa.RecordBatchReader.from_batches(schema, batches()), None)

    create_dataframe = createDataFrame
    get_active_session = getActiveSession
    get_default_session = getDefaultSession
    new_session = newSession


def _active_or_implicit_session() -> SparkSession:
    with SparkSession._lock:
        session = SparkSession.getActiveSession() or SparkSession.getDefaultSession()
        if session is None:
            session = SparkSession.builder.create()
            SparkSession._implicit = session
        return session


def _resolve_spark_session(session: SparkSession | None) -> SparkSession:
    if session is None:
        return _active_or_implicit_session()
    if not isinstance(session, SparkSession):
        raise TypeError("session must be a ReparkSession or SparkSession")
    return session


def sql(
    query: str,
    args: Mapping[str, object] | Sequence[object] | None = None,
    *,
    session: SparkSession | None = None,
) -> DataFrame:
    """Use the supplied session, thread's active session, or process default.

    If none exists, create one reusable local session owned by this module and
    closed automatically at interpreter exit.
    """
    if not isinstance(query, str):
        raise TypeError("sql expects a string")
    if not query.strip():
        raise ValueError("sql expects a nonempty query string")
    return _resolve_spark_session(session).sql(query, args=args)


def table(tableName: str, *, session: SparkSession | None = None) -> DataFrame:
    """Return a lazy DataFrame for a temp view or registered catalog table."""
    if not isinstance(tableName, str) or not tableName.strip():
        raise ValueError("table expects a nonempty table name")
    return _resolve_spark_session(session).table(tableName)


def range(
    start: int,
    end: int | None = None,
    step: int = 1,
    numPartitions: int | None = None,
    *,
    session: SparkSession | None = None,
) -> DataFrame:
    """Create a lazy integer range DataFrame on the active or implicit session."""
    return _resolve_spark_session(session).range(start, end=end, step=step, numPartitions=numPartitions)


def createDataFrame(
    data: _ArrowInput | Mapping[str, object] | Iterable[_RowInput],
    schema: _FrameSchema = None,
    samplingRatio: float | None = None,
    verifySchema: bool = True,
    *,
    session: SparkSession | None = None,
) -> DataFrame:
    """Create a Spark-style DataFrame on the active or implicit session."""
    return _resolve_spark_session(session).createDataFrame(
        data, schema=schema, samplingRatio=samplingRatio, verifySchema=verifySchema
    )


create_dataframe = createDataFrame


def register_catalog(
    name: str,
    catalog: NativeCatalog,
    *,
    session: SparkSession | None = None,
) -> None:
    """Mount an Iceberg catalog on the active or implicit session."""
    _resolve_spark_session(session).register_catalog(name, catalog)


class _DefaultDataFrameReader:
    """Stateless proxy that binds each read call to the active or implicit session."""

    def format(self, source: str) -> DataFrameReader:
        return _active_or_implicit_session().read.format(source)

    def option(self, key: str, value: object) -> DataFrameReader:
        return _active_or_implicit_session().read.option(key, value)

    def options(self, **options: object) -> DataFrameReader:
        return _active_or_implicit_session().read.options(**options)

    def schema(self, schema: StructType | str) -> object:
        return _active_or_implicit_session().read.schema(schema)

    def parquet(self, *paths: str | PathLike[str], **options: object) -> DataFrame:
        return _active_or_implicit_session().read.parquet(*paths, **options)

    def table(self, tableName: str) -> DataFrame:
        return _active_or_implicit_session().read.table(tableName)

    def arrow(self, path: str | PathLike[str]) -> DataFrame:
        return _active_or_implicit_session().read.arrow(path)

    def csv(
        self,
        path: str | PathLike[str],
        *,
        schema: StructType | str | None = None,
        sep: str | None = None,
        header: bool | str | None = None,
        inferSchema: bool | str | None = None,
    ) -> DataFrame:
        return _active_or_implicit_session().read.csv(
            path, schema=schema, sep=sep, header=header, inferSchema=inferSchema
        )

    def json(self, path: str | PathLike[str], *, schema: StructType | str | None = None) -> DataFrame:
        return _active_or_implicit_session().read.json(path, schema=schema)

    def iceberg(self, identifier: TableIdentifier, **options: Unpack[_IcebergReadOptions]) -> DataFrame:
        return _active_or_implicit_session().read.iceberg(identifier, **options)

    def load(
        self,
        path: str | PathLike[str] | Sequence[str | PathLike[str]],
        format: str | None = None,
        schema: StructType | str | None = None,
        **options: object,
    ) -> DataFrame:
        return _active_or_implicit_session().read.load(path, format=format, schema=schema, **options)


read = _DefaultDataFrameReader()


class _DefaultDataStreamReader:
    """Stateless proxy that binds each readStream call to the active or implicit session."""

    def format(self, source: str) -> DataStreamReader:
        return _active_or_implicit_session().readStream.format(source)

    def schema(self, schema: StructType | str | pa.Schema) -> DataStreamReader:
        return _active_or_implicit_session().readStream.schema(schema)

    def option(self, key: str, value: object) -> DataStreamReader:
        return _active_or_implicit_session().readStream.option(key, value)

    def options(self, **options: object) -> DataStreamReader:
        return _active_or_implicit_session().readStream.options(**options)

    def parquet(self, path: str | PathLike[str]) -> DataFrame:
        return _active_or_implicit_session().readStream.parquet(path)

    def json(self, path: str | PathLike[str]) -> DataFrame:
        return _active_or_implicit_session().readStream.json(path)

    def csv(self, path: str | PathLike[str]) -> DataFrame:
        return _active_or_implicit_session().readStream.csv(path)

    def arrow(self, path: str | PathLike[str]) -> DataFrame:
        return _active_or_implicit_session().readStream.arrow(path)

    def table(self, tableName: str) -> DataFrame:
        return _active_or_implicit_session().readStream.table(tableName)

    def load(
        self,
        path: str | PathLike[str] | None = None,
        format: str | None = None,
        schema: StructType | str | pa.Schema | None = None,
        **options: object,
    ) -> DataFrame:
        return _active_or_implicit_session().readStream.load(path, format=format, schema=schema, **options)


readStream = _DefaultDataStreamReader()


def stop() -> None:
    """Close only the local session created implicitly by module-level helpers."""
    with SparkSession._lock:
        if SparkSession._implicit is not None:
            SparkSession._implicit.stop()


atexit.register(stop)


def _inferred_names(row: _RowInput) -> list[str]:
    if isinstance(row, Mapping):
        return sorted(row)
    if isinstance(row, Row) and hasattr(row, "__fields__"):
        return list(row.__fields__)
    if isinstance(row, (list, tuple)):
        return [f"_{index}" for index in builtins.range(1, len(row) + 1)]
    raise TypeError("Use an iterable of Row objects, mapping rows, or positional rows")
