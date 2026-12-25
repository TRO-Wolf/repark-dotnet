"""Explicit, session-local RePark YAML and TOML profiles for the native Spark façade."""

from __future__ import annotations

import sys
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from importlib import import_module
from os import PathLike
from pathlib import Path
from typing import Any, TypeVar

from ..._env import env_get as _env_get
from ._iceberg import PREFIX
from ._yaml import (
    _MAX_YAML_BYTES,
    check_nonsecret_env_var,
    check_nonsecret_key,
    interpolate_env,
    load_yaml_file,
    parse_byte_size,
)


@dataclass(frozen=True)
class SessionProfile:
    source: Path
    name: str
    app_name: str | None
    settings: dict[str, str | int | bool]


_SESSION_KEYS = {
    "batch_size": "repark.batchSize",
    "execution_parallelism": "repark.executionParallelism",
    "target_partitions": "repark.executionParallelism",
    "parquet_parallelism": "repark.parquetParallelism",
    "memory_limit_gb": "repark.maxMemoryBytes",
    "max_memory_bytes": "repark.maxMemoryBytes",
    "max_spill_bytes": "repark.maxSpillBytes",
    "max_staged_bytes": "repark.maxStagedBytes",
    "max_state_rows": "repark.maxStateRows",
    "spill_directory": "repark.spillDirectory",
    "default_catalog": "spark.sql.defaultCatalog",
}
_DISPLAY_KEYS = {
    "eager_eval": "spark.sql.repl.eagerEval.enabled",
    "max_rows": "spark.sql.repl.eagerEval.maxNumRows",
    "truncate": "spark.sql.repl.eagerEval.truncate",
}
_CACHE_KEYS = {
    "enabled": "repark.cache.enabled",
    "directory": "repark.cache.directory",
    "max_disk_bytes": "repark.cache.maxDiskBytes",
    "max_memory_bytes": "repark.cache.maxMemoryBytes",
    "block_size": "repark.cache.blockSizeBytes",
    "block_size_bytes": "repark.cache.blockSizeBytes",
    "validation_mode": "repark.cache.validationMode",
    "catalog_head_ttl_seconds": "repark.cache.catalogHeadTtlSeconds",
}
_CANONICAL_REPARK_KEYS = frozenset(
    {
        "repark.batchSize",
        "repark.executionParallelism",
        "repark.parquetParallelism",
        "repark.maxMemoryBytes",
        "repark.maxSpillBytes",
        "repark.maxStagedBytes",
        "repark.maxStateRows",
        "repark.spillDirectory",
        *_CACHE_KEYS.values(),
    }
)
_LEGACY_CONF_KEYS = {"qengine." + key[len("repark.") :]: key for key in _CANONICAL_REPARK_KEYS}


def _canonical_conf_key(key: str) -> str:
    return _LEGACY_CONF_KEYS.get(key, key)


_CATALOG_KEY_ALIASES = {
    "impl": "",
    "catalog_impl": "catalog-impl",
    "catalog-impl": "catalog-impl",
    "kind": "kind",
    "type": "type",
    "uri": "uri",
    "warehouse": "warehouse",
    "catalog_name": "catalog-name",
    "catalog-name": "catalog-name",
    "logical_prefix": "logical-prefix",
    "logical-prefix": "logical-prefix",
    "storage_prefix": "storage-prefix",
    "storage-prefix": "storage-prefix",
    "write_namespaces": "write-namespaces",
    "write-namespaces": "write-namespaces",
    "read_only": "read-only",
    "read-only": "read-only",
    "glue_id": "glue.id",
    "glue.id": "glue.id",
    "glue_use_rest": "glue.use-rest",
    "glue.use-rest": "glue.use-rest",
    "use_rest": "glue.use-rest",
    "glue_rpc_write_enabled": "glue.rpc-write-enabled",
    "glue.rpc-write-enabled": "glue.rpc-write-enabled",
    "s3tables_bucket_arn": "s3tables.bucket-arn",
    "s3tables.bucket-arn": "s3tables.bucket-arn",
    "bucket_arn": "s3tables.bucket-arn",
    "local_warehouse": "local-warehouse",
    "local-warehouse": "local-warehouse",
    "s3_endpoint": "s3.endpoint",
    "s3.endpoint": "s3.endpoint",
    "s3_max_concurrent_requests": "s3.max-concurrent-requests",
    "s3.max-concurrent-requests": "s3.max-concurrent-requests",
    "s3_path_style_access": "s3.path-style-access",
    "path_style_access": "s3.path-style-access",
    "s3.path-style-access": "s3.path-style-access",
    "s3_sse_type": "s3.sse.type",
    "sse_type": "s3.sse.type",
    "s3.sse.type": "s3.sse.type",
    "s3_sse_key": "s3.sse.key",
    "sse_kms_key_id": "s3.sse.key",
    "s3.sse.key": "s3.sse.key",
    "s3_sse_bucket_key_enabled": "s3.sse.bucket-key-enabled",
    "sse_bucket_key_enabled": "s3.sse.bucket-key-enabled",
    "s3.sse.bucket-key-enabled": "s3.sse.bucket-key-enabled",
    "client_region": "client.region",
    "client.region": "client.region",
    "region": "client.region",
    "allowed_locations": "allowed-locations",
    "allowed-locations": "allowed-locations",
    "scratch_directory": "scratch-directory",
    "scratch-directory": "scratch-directory",
    "scratch_max_bytes": "scratch-max-bytes",
    "scratch-max-bytes": "scratch-max-bytes",
    "journal_directory": "journal-directory",
    "journal-directory": "journal-directory",
    "vended_credentials": "rest.vended-credentials",
    "rest.vended-credentials": "rest.vended-credentials",
    "rest.sigv4-enabled": "rest.sigv4-enabled",
    "rest.signing-name": "rest.signing-name",
    "io_impl": "io-impl",
    "io-impl": "io-impl",
    "rest.signing-region": "rest.signing-region",
}
_STORAGE_SHARED_KEYS = frozenset(
    {
        "region",
        "s3_endpoint",
        "s3.endpoint",
        "scratch_directory",
        "scratch-directory",
        "scratch_max_bytes",
        "scratch-max-bytes",
        "journal_directory",
        "journal-directory",
        "s3_max_concurrent_requests",
        "s3.max-concurrent-requests",
        "s3_path_style_access",
        "path_style_access",
        "s3.path-style-access",
        "s3_sse_type",
        "sse_type",
        "s3.sse.type",
        "s3_sse_key",
        "sse_kms_key_id",
        "s3.sse.key",
        "s3_sse_bucket_key_enabled",
        "sse_bucket_key_enabled",
        "s3.sse.bucket-key-enabled",
    }
)
_REMOTE_KINDS = frozenset({"s3tables", "glue", "rest"})
_REMOTE_IMPLS = frozenset(
    {
        "software.amazon.s3tables.iceberg.S3TablesCatalog",
        "org.apache.iceberg.aws.s3tables.S3TablesCatalog",
        "org.apache.iceberg.aws.glue.GlueCatalog",
        "org.apache.iceberg.rest.RESTCatalog",
    }
)


def _table(value: object, name: str) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ValueError(f"Expected a mapping for {name}")
    return value


def _flatten(table: Mapping[str, Any], prefix: str = "") -> Iterator[tuple[str, str | int | bool]]:
    for name, value in table.items():
        key = prefix + name
        check_nonsecret_key(key)
        if isinstance(value, dict):
            if not value:
                raise ValueError(f"Empty configuration table for {key}")
            yield from _flatten(value, key + ".")
        elif isinstance(value, (str, int, bool)):
            yield key, value
        else:
            raise ValueError(f"Expected a string, integer or boolean for {key}")


def _resolve_path_str(raw: str, base_dir: Path, *, key: str = "path") -> str:
    if not raw.strip():
        raise ValueError(f"{key} requires a nonempty path")
    if raw.startswith(("s3://", "file:", "http://", "https://", "arn:")):
        return raw
    candidate = Path(raw).expanduser()
    if candidate.is_absolute():
        return str(candidate)
    return str((base_dir / candidate).resolve())


def _storage_defaults(raw_storage: Mapping[str, Any], base_dir: Path) -> dict[str, str]:
    defaults: dict[str, str] = {}
    for raw_key, raw_val in raw_storage.items():
        check_nonsecret_key(raw_key)
        if raw_key not in _STORAGE_SHARED_KEYS:
            raise ValueError(f"Unsupported storage setting {raw_key!r}")
        if raw_val is None:
            continue
        canonical = _CATALOG_KEY_ALIASES[raw_key]
        if canonical == "scratch-max-bytes":
            defaults[canonical] = str(parse_byte_size(raw_val, name=f"storage.{raw_key}"))
        elif canonical in ("scratch-directory", "journal-directory"):
            if not isinstance(raw_val, str) or not raw_val.strip():
                raise ValueError(f"storage.{raw_key} requires a nonempty path")
            resolved = interpolate_env(raw_val.strip(), key=f"storage.{raw_key}")
            defaults[canonical] = _resolve_path_str(resolved, base_dir, key=f"storage.{raw_key}")
        elif isinstance(raw_val, str):
            val = interpolate_env(raw_val.strip(), key=f"storage.{raw_key}")
            if not val:
                raise ValueError(f"storage.{raw_key} requires a nonempty value")
            defaults[canonical] = val
        elif isinstance(raw_val, bool):
            defaults[canonical] = "true" if raw_val else "false"
        elif isinstance(raw_val, int):
            defaults[canonical] = str(raw_val)
        else:
            raise ValueError(f"Invalid value for storage.{raw_key}")
    return defaults


def _yaml_layer(
    data: Mapping[str, Any],
    base_dir: Path,
    effective_storage: Mapping[str, str] | None = None,
    *,
    is_profile_override: bool = False,
) -> tuple[str | None, dict[str, str | int | bool]]:
    allowed = (
        {"session", "display", "storage", "cache", "catalogs", "conf"}
        if is_profile_override
        else {"version", "profile_env", "session", "display", "storage", "cache", "catalogs", "conf", "profiles"}
    )
    extra = set(data.keys()) - allowed
    if extra:
        raise ValueError(f"Unsupported profile section {min(extra)!r}")
    settings: dict[str, str | int | bool] = {}

    def add(key: str, value: str | int | bool) -> None:
        canonical_key = _canonical_conf_key(key)
        if canonical_key in settings:
            raise ValueError(f"Duplicate configuration key {canonical_key!r}")
        settings[canonical_key] = value

    storage_defaults = dict(effective_storage or {})
    if effective_storage is None and "storage" in data:
        storage_defaults.update(_storage_defaults(_table(data["storage"], "storage"), base_dir))

    app_name: str | None = None
    for key, value in _table(data.get("session"), "session").items():
        check_nonsecret_key(key)
        if key == "app_name":
            if not isinstance(value, str) or not value.strip():
                raise ValueError("app_name requires a nonempty string")
            app_name = interpolate_env(value.strip(), key="session.app_name")
        elif key not in _SESSION_KEYS:
            raise ValueError(f"Unsupported session setting {key!r}")
        elif key == "default_catalog":
            if not isinstance(value, str) or not value.strip().isidentifier():
                raise ValueError("session.default_catalog requires a valid catalog identifier")
            add(_SESSION_KEYS[key], value.strip())
        elif key == "spill_directory":
            if not isinstance(value, str) or not value.strip():
                raise ValueError("session.spill_directory requires a nonempty path")
            resolved_spill = _resolve_path_str(
                interpolate_env(value.strip(), key="session.spill_directory"),
                base_dir,
                key="session.spill_directory",
            )
            add(_SESSION_KEYS[key], resolved_spill)
        elif key in ("max_memory_bytes", "max_spill_bytes", "max_staged_bytes"):
            add(_SESSION_KEYS[key], parse_byte_size(value, name=f"session.{key}"))
        elif type(value) is not int or value < 1:
            raise ValueError(f"{key} requires a positive integer")
        else:
            add(_SESSION_KEYS[key], value << 30 if key == "memory_limit_gb" else value)

    for key, value in _table(data.get("display"), "display").items():
        check_nonsecret_key(key)
        if key not in _DISPLAY_KEYS:
            raise ValueError(f"Unsupported display setting {key!r}")
        if key == "eager_eval":
            if isinstance(value, bool):
                add(_DISPLAY_KEYS[key], "true" if value else "false")
            elif isinstance(value, str) and value.strip().lower() in ("true", "false", "auto"):
                add(_DISPLAY_KEYS[key], value.strip().lower())
            else:
                raise ValueError("display.eager_eval must be auto, true, or false")
        elif type(value) is not int or (key == "max_rows" and value < 1) or (key == "truncate" and value < 0):
            raise ValueError(f"display.{key} requires a valid integer")
        else:
            add(_DISPLAY_KEYS[key], value)

    for key, value in _table(data.get("cache"), "cache").items():
        check_nonsecret_key(key)
        if key not in _CACHE_KEYS:
            raise ValueError(f"Unsupported cache setting {key!r}")
        if value is None:
            continue
        canonical = _CACHE_KEYS[key]
        if key == "enabled":
            if isinstance(value, bool):
                add(canonical, "true" if value else "false")
            elif isinstance(value, str) and value.strip().lower() in ("true", "false"):
                add(canonical, value.strip().lower())
            else:
                raise ValueError("cache.enabled must be a boolean")
        elif key == "directory":
            if not isinstance(value, str) or not value.strip():
                raise ValueError("cache.directory requires a nonempty path")
            resolved_cache = _resolve_path_str(
                interpolate_env(value.strip(), key="cache.directory"),
                base_dir,
                key="cache.directory",
            )
            add(canonical, resolved_cache)
        elif key in ("max_disk_bytes", "max_memory_bytes", "block_size", "block_size_bytes"):
            add(canonical, parse_byte_size(value, name=f"cache.{key}"))
        elif key == "validation_mode":
            if not isinstance(value, str) or value.strip().lower() not in ("immutable", "etag"):
                raise ValueError("cache.validation_mode must be 'immutable' or 'etag'")
            add(canonical, value.strip().lower())
        elif key == "catalog_head_ttl_seconds":
            if type(value) is not int or value < 0:
                raise ValueError("cache.catalog_head_ttl_seconds requires a nonnegative integer")
            add(canonical, value)

    for key, value in _flatten(_table(data.get("conf"), "conf")):
        if isinstance(value, str):
            value = interpolate_env(value, key=f"conf.{key}")
            if key.startswith(PREFIX) and key.endswith(".scratch-max-bytes"):
                value = str(parse_byte_size(value, name=key))
        add(key, value)

    for alias, raw_block in _table(data.get("catalogs"), "catalogs").items():
        if not isinstance(alias, str) or not alias.isidentifier() or not raw_block:
            raise ValueError(f"Expected a nonempty catalog block for {alias!r}")
        block = _table(raw_block, f"catalogs.{alias}")
        cat_settings: dict[str, str] = {}
        for raw_key, raw_val in block.items():
            check_nonsecret_key(raw_key)
            if raw_val is None:
                continue
            if raw_key not in _CATALOG_KEY_ALIASES:
                raise NotImplementedError(f"Unsupported Spark catalog setting {PREFIX}{alias}.{raw_key!r}")
            canonical = _CATALOG_KEY_ALIASES[raw_key]
            if canonical in cat_settings:
                raise ValueError(f"Duplicate catalog setting {canonical!r} in catalogs.{alias}")
            if canonical in ("write-namespaces", "allowed-locations"):
                if isinstance(raw_val, list):
                    parts: list[str] = []
                    for item in raw_val:
                        if not isinstance(item, str) or not item.strip():
                            raise ValueError(f"Expected nonempty string entries for catalogs.{alias}.{raw_key}")
                        parts.append(interpolate_env(item.strip(), key=f"catalogs.{alias}.{raw_key}"))
                    cat_settings[canonical] = ",".join(parts)
                elif isinstance(raw_val, str) and raw_val.strip():
                    cat_settings[canonical] = interpolate_env(raw_val.strip(), key=f"catalogs.{alias}.{raw_key}")
                else:
                    raise ValueError(f"Expected a list or string for catalogs.{alias}.{raw_key}")
            elif canonical == "scratch-max-bytes":
                cat_settings[canonical] = str(parse_byte_size(raw_val, name=f"catalogs.{alias}.{raw_key}"))
            elif isinstance(raw_val, bool):
                cat_settings[canonical] = "true" if raw_val else "false"
            elif isinstance(raw_val, int):
                cat_settings[canonical] = str(raw_val)
            elif isinstance(raw_val, str) and raw_val.strip():
                interpolated = interpolate_env(raw_val.strip(), key=f"catalogs.{alias}.{raw_key}")
                if canonical in ("warehouse", "local-warehouse", "scratch-directory", "journal-directory"):
                    interpolated = _resolve_path_str(interpolated, base_dir, key=f"catalogs.{alias}.{raw_key}")
                elif not interpolated.strip():
                    raise ValueError(f"catalogs.{alias}.{raw_key} resolved to an empty value")
                cat_settings[canonical] = interpolated
            else:
                raise ValueError(f"Invalid value for catalogs.{alias}.{raw_key}")

        is_remote = (
            cat_settings.get("kind") in _REMOTE_KINDS
            or cat_settings.get("type") in _REMOTE_KINDS
            or cat_settings.get("") in _REMOTE_IMPLS
            or cat_settings.get("catalog-impl") in _REMOTE_IMPLS
        )
        if is_remote and "local-warehouse" not in cat_settings:
            for shared_key, shared_val in storage_defaults.items():
                # Never overwrite S3 Tables ARN region if storage.region differs; let _s3_tables use ARN region.
                if shared_key == "client.region" and (
                    cat_settings.get("kind") == "s3tables"
                    or cat_settings.get("type") == "s3tables"
                    or cat_settings.get("")
                    in (
                        "software.amazon.s3tables.iceberg.S3TablesCatalog",
                        "org.apache.iceberg.aws.s3tables.S3TablesCatalog",
                    )
                    or cat_settings.get("catalog-impl")
                    in (
                        "software.amazon.s3tables.iceberg.S3TablesCatalog",
                        "org.apache.iceberg.aws.s3tables.S3TablesCatalog",
                    )
                ):
                    continue
                # Do not inherit storage.sse_kms_key_id when a catalog explicitly overrides sse_type to non-KMS (AES256/s3).
                if shared_key == "s3.sse.key" and cat_settings.get("s3.sse.type", "").lower() in ("s3", "aes256"):
                    continue
                cat_settings.setdefault(shared_key, shared_val)

        if cat_settings.get("read-only", "false").lower() != "true" and "write-namespaces" not in cat_settings:
            cat_settings["default-writable"] = "true"

        for canonical, val in cat_settings.items():
            full_key = f"{PREFIX}{alias}" if canonical == "" else f"{PREFIX}{alias}.{canonical}"
            add(full_key, val)

    return app_name, settings


def _toml_layer(
    data: dict[str, object], base_dir: Path | None = None
) -> tuple[str | None, dict[str, str | int | bool]]:
    extra = data.keys() - {"conf", "session", "catalog"}
    if extra:
        raise ValueError(f"Unsupported profile section {min(extra)!r}")
    settings: dict[str, str | int | bool] = {}

    def add(key: str, value: str | int | bool) -> None:
        canonical_key = _canonical_conf_key(key)
        if canonical_key in settings:
            raise ValueError(f"Duplicate configuration key {canonical_key!r}")
        settings[canonical_key] = value

    name = None
    for key, value in _table(data.get("session", {}), "session").items():
        if key == "app_name":
            if not isinstance(value, str) or not value.strip():
                raise ValueError("app_name requires a nonempty string")
            name = value
        elif key not in _SESSION_KEYS:
            raise ValueError(f"Unsupported session setting {key!r}")
        elif key == "default_catalog":
            if not isinstance(value, str) or not value.strip().isidentifier():
                raise ValueError("default_catalog requires a valid catalog identifier")
            add(_SESSION_KEYS[key], value.strip())
        elif key == "spill_directory":
            if not isinstance(value, str) or not value.strip():
                raise ValueError("session.spill_directory requires a nonempty path")
            resolved_spill = _resolve_path_str(
                interpolate_env(value.strip(), key="session.spill_directory"),
                base_dir or Path.cwd(),
                key="session.spill_directory",
            )
            add(_SESSION_KEYS[key], resolved_spill)
        elif key in ("max_memory_bytes", "max_spill_bytes", "max_staged_bytes"):
            add(_SESSION_KEYS[key], parse_byte_size(value, name=f"session.{key}"))
        elif type(value) is not int or value < 1:
            raise ValueError(f"{key} requires a positive integer")
        else:
            add(_SESSION_KEYS[key], value << 30 if key == "memory_limit_gb" else value)
    for key, value in _flatten(_table(data.get("conf", {}), "conf")):
        add(key, value)
    for alias, block in _table(data.get("catalog", {}), "catalog").items():
        if not alias.isidentifier() or not block:
            raise ValueError(f"Expected a nonempty catalog block for {alias!r}")
        for key, value in _flatten(_table(block, alias)):
            if isinstance(value, str):
                value = interpolate_env(value, key=f"catalog.{alias}.{key}")
            canonical = _CATALOG_KEY_ALIASES.get(key, key)
            full_key = f"{PREFIX}{alias}" if canonical == "" else f"{PREFIX}{alias}.{canonical}"
            add(full_key, value)
    return name, settings


def _read_yaml_profile(source: Path, profile: str | None) -> SessionProfile:
    document = load_yaml_file(source)
    version = document.get("version")
    if version is not None and (type(version) is not int or version != 1):
        raise ValueError(f"Unsupported YAML configuration version in {source.name}; expected 1")

    profile_env = document.get("profile_env")
    if profile_env is not None:
        if not isinstance(profile_env, str) or not profile_env.isidentifier():
            raise ValueError("profile_env must be a valid environment variable name")
        check_nonsecret_env_var(profile_env, context="profile_env")
        check_nonsecret_key(profile_env)

    from_env = False
    if profile is None:
        raw_env_val = (_env_get(profile_env) or "").strip() if profile_env else ""
        if raw_env_val:
            resolved_profile = raw_env_val
            from_env = True
        else:
            resolved_profile = "default"
    elif profile == "auto":
        env_selected = ((_env_get(profile_env) or "").strip() if profile_env else "") or (
            _env_get("REPARK_ENV") or ""
        ).strip()
        if env_selected:
            resolved_profile = env_selected
            from_env = True
        else:
            resolved_profile = "default"
    else:
        resolved_profile = profile.strip()

    base_dir = source.parent
    profiles_table = _table(document.get("profiles"), "profiles")
    prof_block: dict[str, Any] | None = None
    if resolved_profile != "default":
        if resolved_profile not in profiles_table:
            if from_env:
                raise ValueError(f"Profile selected by environment variable is not defined in {source.name}")
            raise ValueError(f"Unknown profile {resolved_profile!r} in {source.name}")
        prof_block = _table(profiles_table[resolved_profile], f"profiles.{resolved_profile}")
    elif "default" in profiles_table:
        prof_block = _table(profiles_table["default"], "profiles.default")

    effective_storage = _storage_defaults(_table(document.get("storage"), "storage"), base_dir)
    if prof_block is not None and "storage" in prof_block:
        effective_storage.update(
            _storage_defaults(_table(prof_block["storage"], f"profiles.{resolved_profile}.storage"), base_dir)
        )

    app_name, settings = _yaml_layer(document, base_dir, effective_storage=effective_storage)
    if prof_block is not None:
        prof_app, overrides = _yaml_layer(
            prof_block, base_dir, effective_storage=effective_storage, is_profile_override=True
        )
        app_name = prof_app or app_name
        overlay(settings, overrides)
    if (
        "repark.spillDirectory" not in settings
        and "qengine.spillDirectory" not in settings
        and "scratch-directory" in effective_storage
    ):
        settings["repark.spillDirectory"] = str(Path(effective_storage["scratch-directory"]) / "spill")
    return SessionProfile(source, resolved_profile, app_name, settings)


def read_profile(path: str | PathLike[str], profile: str | None = None) -> SessionProfile:
    if profile is not None and (not isinstance(profile, str) or not profile.strip()):
        raise ValueError("Expected a nonempty profile name")
    source = Path(path).expanduser().resolve(strict=True)
    if source.suffix.lower() in (".yaml", ".yml"):
        return _read_yaml_profile(source, profile)

    resolved_profile = "default" if profile is None else profile
    if resolved_profile == "auto":
        resolved_profile = (_env_get("REPARK_ENV") or "").strip() or "default"
    if sys.version_info >= (3, 11):
        import tomllib as parser
    else:
        try:
            parser = import_module("tomli")
        except ModuleNotFoundError:
            raise ImportError("Install repark-dotnet[profiles] to use TOML on Python 3.10") from None
    with source.open("rb") as stream:
        raw_toml = stream.read(_MAX_YAML_BYTES + 1)
    if len(raw_toml) > _MAX_YAML_BYTES:
        raise ValueError(f"TOML configuration {source.name} exceeds 256 KiB")
    try:
        document = parser.loads(raw_toml.decode("utf-8-sig"))
    except (ValueError, RecursionError, UnicodeDecodeError):
        raise ValueError(f"Invalid TOML in {source.name}") from None
    if resolved_profile not in document:
        raise ValueError(f"Unknown profile {resolved_profile!r} in {source.name}")
    name, settings = _toml_layer(_table(document.get("default", {}), "default"), base_dir=source.parent)
    if resolved_profile != "default":
        app, overrides = _toml_layer(_table(document[resolved_profile], resolved_profile), base_dir=source.parent)
        name = app or name
        overlay(settings, overrides)
    return SessionProfile(source, resolved_profile, name, settings)


_T = TypeVar("_T")


def overlay(settings: dict[str, _T], overrides: Mapping[str, _T]) -> None:
    """Replace each catalog as a unit so grants cannot cross warehouse boundaries."""
    aliases = {key[len(PREFIX) :].split(".", 1)[0] for key in overrides if key.startswith(PREFIX)}
    if aliases:
        for key in list(settings):
            if key.startswith(PREFIX) and key[len(PREFIX) :].split(".", 1)[0] in aliases:
                del settings[key]
    settings.update(overrides)
