"""Spark catalog configuration, auto-derivation, and session host policy for the native host."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING
from urllib.parse import unquote, urlsplit

from ..._env import has_iceberg_env
from ._yaml import parse_byte_size

if TYPE_CHECKING:
    from ...iceberg import NativeCatalog
    from .storage import _IcebergReadOptions

PREFIX = "spark.sql.catalog."
_S3TABLES_IMPLS = frozenset(
    {
        "software.amazon.s3tables.iceberg.S3TablesCatalog",
        "org.apache.iceberg.aws.s3tables.S3TablesCatalog",
    }
)
_GLUE_IMPLS = frozenset({"org.apache.iceberg.aws.glue.GlueCatalog"})
_REST_IMPLS = frozenset({"org.apache.iceberg.rest.RESTCatalog"})
_CATALOGS = frozenset({"org.apache.iceberg.spark.SparkCatalog", *_S3TABLES_IMPLS, *_GLUE_IMPLS, *_REST_IMPLS})
_CATALOG_IMPLS = frozenset({*_S3TABLES_IMPLS, *_GLUE_IMPLS, *_REST_IMPLS})
_REST_KEYS = frozenset(
    {
        "local-warehouse",
        "s3.endpoint",
        "s3.max-concurrent-requests",
        "s3.path-style-access",
        "s3.sse.type",
        "s3.sse.key",
        "s3.sse.bucket-key-enabled",
        "client.region",
        "region",
        "allowed-locations",
        "scratch-directory",
        "scratch-max-bytes",
        "journal-directory",
        "storage-prefix",
        "rest.vended-credentials",
        "rest.sigv4-enabled",
        "rest.signing-name",
        "rest.signing-region",
        "io-impl",
    }
)
_ALLOWED_SETTINGS = frozenset(
    {
        "",
        "type",
        "kind",
        "catalog-impl",
        "uri",
        "warehouse",
        "catalog-name",
        "logical-prefix",
        "write-namespaces",
        "read-only",
        "default-writable",
        "glue.id",
        "glue.use-rest",
        "glue.rpc-write-enabled",
        "s3tables.bucket-arn",
        *_REST_KEYS,
    }
)
_CATALOG_TYPES = frozenset({"sqlite", "jdbc", "hadoop", "memory", "rest", "glue", "s3tables"})
_S3T_ARN_RE = re.compile(
    r"^arn:(aws(?:-us-gov|-cn)?):s3tables:([a-z0-9-]+):(\d{12}):bucket/([a-z0-9][a-z0-9-]{1,61}[a-z0-9])$"
)
SELECTORS = frozenset({"snapshot-id", "as-of-timestamp", "branch", "tag", "start-snapshot-id", "end-snapshot-id"})


def catalog_setting(key: str, value: object) -> tuple[str, str]:
    alias, _, setting = key.removeprefix(PREFIX).partition(".")
    if not alias.isidentifier() or setting not in _ALLOWED_SETTINGS:
        raise NotImplementedError(f"Unsupported Spark catalog setting {key!r}")
    if isinstance(value, bool):
        text = "true" if value else "false"
    elif isinstance(value, int):
        text = str(value)
    elif isinstance(value, str) and value.strip():
        text = value.strip()
    else:
        raise ValueError(f"Expected a nonempty string for {key}")
    if not setting and text not in _CATALOGS:
        raise NotImplementedError("Expected SparkCatalog, GlueCatalog, S3TablesCatalog, or RESTCatalog")
    if setting == "catalog-impl" and text not in _CATALOG_IMPLS:
        raise NotImplementedError(f"Unsupported Iceberg catalog-impl for {alias!r}")
    if setting in ("type", "kind") and text not in _CATALOG_TYPES:
        raise NotImplementedError("Expected a SQLite, JDBC, Hadoop, Memory, REST, Glue, or S3 Tables catalog type")
    if setting in (
        "read-only",
        "default-writable",
        "glue.use-rest",
        "glue.rpc-write-enabled",
        "s3.path-style-access",
        "s3.sse.bucket-key-enabled",
    ) and text.lower() not in (
        "true",
        "false",
    ):
        raise ValueError(f"Expected a boolean for {key}")
    return alias, setting


def _aws_domain(region: str, partition: str | None = None) -> str:
    if partition == "aws-cn" or region.startswith("cn-"):
        return "amazonaws.com.cn"
    return "amazonaws.com"


def _resolve_aws_region(options: Mapping[str, str], *, default_region: str | None = None) -> str | None:
    for key in ("client.region", "region", "rest.signing-region"):
        if options.get(key):
            return options[key].strip()
    if default_region:
        return default_region.strip()
    for env_key in ("AWS_REGION", "AWS_DEFAULT_REGION"):
        val = os.environ.get(env_key)
        if val and val.strip():
            return val.strip()
    return _read_aws_config_region()


def _strip_ini_inline_comment(value: str) -> str:
    quote = ""
    for i, ch in enumerate(value):
        if quote:
            if ch == quote:
                quote = ""
            continue
        if ch in ("'", '"'):
            quote = ch
            continue
        if ch in ("#", ";") and i > 0 and value[i - 1].isspace():
            return value[:i]
    return value


def _read_region_from_ini(path: Path, sections: tuple[str, ...]) -> str | None:
    if not path.is_file():
        return None
    try:
        with path.open("rb") as handle:
            raw_bytes = handle.read(256 * 1024 + 1)
        if len(raw_bytes) > 256 * 1024:
            return None
        text = raw_bytes.decode("utf-8-sig")
    except (OSError, UnicodeDecodeError):
        return None
    found: dict[str, str] = {}
    current: str | None = None
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith(("#", ";")):
            continue
        if line.startswith("[") and line.endswith("]"):
            header = " ".join(line[1:-1].strip().split())
            current = header
            continue
        if current is None or raw[0].isspace():
            continue
        if "=" in line:
            k, _, v = line.partition("=")
            if k.strip().lower() == "region":
                cleaned = _strip_ini_inline_comment(v).strip()
                if cleaned:
                    found[current] = cleaned
    for sec in sections:
        if sec in found:
            return found[sec]
    return None


def _read_aws_config_region() -> str | None:
    profile = (os.environ.get("AWS_PROFILE") or os.environ.get("AWS_DEFAULT_PROFILE") or "default").strip()
    config_file = os.environ.get("AWS_CONFIG_FILE")
    cfg_path = Path(config_file).expanduser() if config_file else Path.home() / ".aws" / "config"
    cfg_sections = ("default",) if profile == "default" else (f"profile {profile}", profile)
    region = _read_region_from_ini(cfg_path, cfg_sections)
    if region:
        return region
    creds_file = os.environ.get("AWS_SHARED_CREDENTIALS_FILE")
    creds_path = Path(creds_file).expanduser() if creds_file else Path.home() / ".aws" / "credentials"
    return _read_region_from_ini(creds_path, (profile,))


def _resolve_write_namespaces(options: Mapping[str, str], *, default_all: bool) -> list[str]:
    if options.get("read-only", "false").lower() == "true":
        if "write-namespaces" in options:
            raise ValueError("Cannot specify both read-only=true and write-namespaces")
        return []
    if "write-namespaces" in options:
        items = [ns.strip() for ns in options["write-namespaces"].split(",") if ns.strip()]
        if not items:
            raise ValueError("write-namespaces must contain at least one namespace")
        return items
    if default_all or options.get("default-writable", "false").lower() == "true":
        return ["*"]
    return []


def configured_catalogs(
    settings: Mapping[str, str],
    *,
    default_scratch_dir: Path | None = None,
    owned_tempdirs: list[TemporaryDirectory[str]] | None = None,
) -> dict[str, NativeCatalog]:
    grouped: dict[str, dict[str, str]] = {}
    for key, value in settings.items():
        if key.startswith(PREFIX):
            alias, setting = catalog_setting(key, value)
            grouped.setdefault(alias, {})[setting] = str(value).strip()
    if not grouped:
        return {}
    from ...iceberg import NativeCatalog

    result: dict[str, NativeCatalog] = {}
    for alias, options in grouped.items():
        catalog_class = options.get("")
        catalog_impl = options.get("catalog-impl")
        catalog_type = options.get("kind") or options.get("type")
        is_s3tables = catalog_type == "s3tables" or catalog_class in _S3TABLES_IMPLS or catalog_impl in _S3TABLES_IMPLS
        is_glue = catalog_type == "glue" or catalog_class in _GLUE_IMPLS or catalog_impl in _GLUE_IMPLS
        is_rest = catalog_type == "rest" or catalog_class in _REST_IMPLS or catalog_impl in _REST_IMPLS

        if is_s3tables:
            result[alias] = _s3_tables(alias, options, default_scratch_dir=default_scratch_dir)
            continue
        if is_glue:
            result[alias] = _glue(alias, options, default_scratch_dir=default_scratch_dir)
            continue
        if "glue.id" in options or "glue.use-rest" in options or "glue.rpc-write-enabled" in options:
            raise ValueError("glue.* settings require a Glue catalog")
        if "s3tables.bucket-arn" in options:
            raise ValueError("s3tables.bucket-arn requires an S3 Tables catalog")
        if is_rest:
            result[alias] = _rest(alias, options, default_scratch_dir=default_scratch_dir)
            continue
        if _REST_KEYS.intersection(options):
            raise ValueError("Remote storage options require a REST, Glue, or S3 Tables catalog")
        if not catalog_type:
            raise ValueError(f"Catalog {alias!r} requires type, kind, or catalog-impl")

        if catalog_type == "memory":
            temp = TemporaryDirectory(prefix=f"repark-memcat-{alias}-")
            if owned_tempdirs is not None:
                owned_tempdirs.append(temp)
            root = Path(temp.name)
            (root / "warehouse").mkdir(parents=True, exist_ok=True)
            grants = _resolve_write_namespaces(options, default_all=True)
            result[alias] = NativeCatalog.local(root, name=options.get("catalog-name", alias), write_namespaces=grants)
            continue

        if "warehouse" not in options:
            raise ValueError(f"Catalog {alias!r} requires warehouse")
        value = options["warehouse"]
        if value.startswith("file:"):
            uri = urlsplit(value)
            if uri.netloc or uri.query or uri.fragment:
                raise ValueError("Expected a local file warehouse URI")
            value = unquote(uri.path)
        warehouse = Path(value)
        if not warehouse.is_absolute():
            raise ValueError("Use the absolute path to the local catalog's warehouse directory")
        if catalog_type == "jdbc" or "uri" in options:
            if warehouse.name != "warehouse":
                raise ValueError("Use the absolute path to the local catalog's warehouse directory")
            if options.get("uri") != f"jdbc:sqlite:{warehouse.parent / 'catalog.db'}":
                raise ValueError("Local JDBC URI must point to catalog.db alongside the warehouse")
            root = warehouse.parent
        elif warehouse.name == "warehouse":
            root = warehouse.parent
        elif catalog_type == "hadoop" or options.get("default-writable", "false").lower() == "true":
            root = warehouse
        else:
            raise ValueError("Use the absolute path to the local catalog's warehouse directory")

        if options.get("default-writable", "false").lower() == "true" or catalog_type == "hadoop":
            (root / "warehouse").mkdir(parents=True, exist_ok=True)
        grants = _resolve_write_namespaces(options, default_all=False)
        result[alias] = NativeCatalog.local(
            root,
            name=options.get("catalog-name", alias),
            logical_prefix=options.get("logical-prefix"),
            write_namespaces=grants,
        )
    return result


def _remote_storage(
    options: Mapping[str, str],
    *,
    allow_local: bool,
    allow_empty_locations: bool = False,
    default_region: str | None = None,
    default_s3_endpoint: str | None = None,
    default_locations: tuple[str, ...] = (),
    default_scratch_dir: Path | None = None,
) -> dict[str, object]:
    from ...iceberg import local_storage, s3_storage

    if "local-warehouse" in options:
        if not allow_local:
            raise ValueError("Glue and S3 Tables catalogs require explicit S3 storage")
        if (_REST_KEYS - {"local-warehouse"}).intersection(options):
            raise ValueError("Choose a local or S3 storage provider")
        root = Path(options["local-warehouse"])
        if not root.is_absolute():
            raise ValueError("Use an absolute local warehouse path")
        return local_storage(root, logical_prefix=options.get("logical-prefix"))

    io_impl = options.get("io-impl")
    if io_impl is not None and io_impl != "org.apache.iceberg.aws.s3.S3FileIO":
        raise NotImplementedError(f"Unsupported Iceberg io-impl {io_impl!r}; native S3FileIO is used automatically")
    region = _resolve_aws_region(options, default_region=default_region)
    endpoint = options.get("s3.endpoint") or default_s3_endpoint
    if not endpoint and region:
        endpoint = f"https://s3.{region}.{_aws_domain(region)}/"
    scratch_raw = options.get("scratch-directory")
    scratch_dir: str | Path | None = scratch_raw if scratch_raw else default_scratch_dir
    if "allowed-locations" in options:
        locations = tuple(s.strip().rstrip("/") + "/" for s in options["allowed-locations"].split(",") if s.strip())
    else:
        locations = default_locations
    if not region or not endpoint or scratch_dir is None or (not locations and not allow_empty_locations):
        raise ValueError("REST storage requires local-warehouse or explicit S3 endpoint, region, grants and scratch")
    cap = parse_byte_size(options.get("scratch-max-bytes", str(64 << 20)), name="scratch-max-bytes")
    return s3_storage(
        endpoint=endpoint,
        region=region,
        allowed_locations=locations,
        scratch_directory=scratch_dir,
        logical_prefix=options.get("logical-prefix"),
        storage_prefix=options.get("storage-prefix"),
        max_scratch_bytes=cap,
        max_staged_object_bytes=min(cap, 16 << 30),
        max_concurrent_requests=int(options.get("s3.max-concurrent-requests", "4")),
        allow_empty_locations=allow_empty_locations,
        force_path_style=options.get("s3.path-style-access", "false").lower() == "true",
        sse_type=options.get("s3.sse.type"),
        sse_kms_key_id=options.get("s3.sse.key"),
        sse_bucket_key_enabled=options.get("s3.sse.bucket-key-enabled", "true").lower() != "false",
    )


def _rest(alias: str, options: Mapping[str, str], *, default_scratch_dir: Path | None) -> NativeCatalog:
    from ...iceberg import NativeCatalog

    if "write-namespaces" in options and "local-warehouse" in options:
        raise PermissionError("REST publication requires host-granted S3 storage")
    if "uri" not in options:
        raise ValueError("REST catalogs require a URI")
    if options.get("rest.sigv4-enabled", "false").lower() == "true" or "rest.signing-name" in options:
        raise NotImplementedError(
            "SigV4 REST signing requires type='glue' (with glue.use-rest=true) or type='s3tables'"
        )
    vended = options.get("rest.vended-credentials", "false").lower() == "true"
    return NativeCatalog.rest(
        options["uri"],
        storage=_remote_storage(
            options,
            allow_local=True,
            allow_empty_locations=vended,
            default_scratch_dir=default_scratch_dir,
        ),
        write_namespaces=_resolve_write_namespaces(options, default_all=False),
        warehouse=options.get("warehouse"),
        name=options.get("catalog-name", alias),
        request_vended_credentials=vended,
    )


def _glue(alias: str, options: Mapping[str, str], *, default_scratch_dir: Path | None) -> NativeCatalog:
    from ...iceberg import NativeCatalog

    use_rest = options.get("glue.use-rest", "false").lower() == "true"
    vended = options.get("rest.vended-credentials", "false").lower() == "true"
    modern_style = (
        "catalog-impl" in options
        or options.get("") in _GLUE_IMPLS
        or options.get("kind") == "glue"
        or options.get("default-writable", "false").lower() == "true"
        or "warehouse" in options
    )
    rpc_write_raw = options.get("glue.rpc-write-enabled")
    rpc_write = (rpc_write_raw.lower() == "true") if rpc_write_raw is not None else modern_style

    if "write-namespaces" in options and not use_rest and not rpc_write:
        raise PermissionError("Glue RPC catalog writes require glue.rpc-write-enabled=true or glue.use-rest=true")

    region = _resolve_aws_region(options)
    if not region:
        raise ValueError("Glue catalogs require client.region or AWS_REGION")

    catalog_id = options.get("glue.id")
    if catalog_id is None:
        if modern_style:
            catalog_id = "self"
        else:
            raise ValueError("Glue catalogs require glue.id and client.region")

    warehouse = options.get("warehouse")
    default_locations: tuple[str, ...] = ()
    if warehouse is not None:
        if not warehouse.startswith("s3://"):
            raise ValueError("Glue warehouse must be an s3:// URI")
        normalized_wh = warehouse.rstrip("/") + "/"
        default_locations = (normalized_wh,)
        warehouse = normalized_wh

    default_s3_endpoint = f"https://s3.{region}.{_aws_domain(region)}/"
    storage = _remote_storage(
        options,
        allow_local=False,
        allow_empty_locations=use_rest and vended,
        default_region=region,
        default_s3_endpoint=default_s3_endpoint if (modern_style or "s3.endpoint" not in options) else None,
        default_locations=default_locations,
        default_scratch_dir=default_scratch_dir,
    )
    grants = _resolve_write_namespaces(options, default_all=modern_style and (use_rest or rpc_write))
    return NativeCatalog.glue(
        region=region,
        catalog_id=catalog_id,
        endpoint=options.get("uri"),
        warehouse=warehouse,
        storage=storage,
        name=options.get("catalog-name", alias),
        use_rest=use_rest,
        request_vended_credentials=vended,
        write_namespaces=grants,
    )


def _s3_tables(alias: str, options: Mapping[str, str], *, default_scratch_dir: Path | None) -> NativeCatalog:
    from ...iceberg import NativeCatalog

    arn = options.get("s3tables.bucket-arn") or options.get("warehouse")
    if not arn:
        raise ValueError("S3 Tables catalogs require s3tables.bucket-arn or warehouse set to the table bucket ARN")
    match = _S3T_ARN_RE.fullmatch(arn)
    if match is None:
        raise ValueError("Expected a valid AWS S3 Tables bucket ARN")
    partition, arn_region, _, _ = match.groups()
    explicit_region = options.get("client.region") or options.get("region") or options.get("rest.signing-region")
    if explicit_region and explicit_region != arn_region:
        raise ValueError("S3 Tables region must match the table bucket ARN region")
    region = explicit_region or arn_region
    domain = _aws_domain(region, partition)
    default_s3_endpoint = f"https://s3.{region}.{domain}/"
    modern_style = (
        "catalog-impl" in options
        or options.get("") in _S3TABLES_IMPLS
        or options.get("kind") == "s3tables"
        or options.get("default-writable", "false").lower() == "true"
        or ("allowed-locations" not in options and "s3.endpoint" not in options)
    )
    vended = options.get("rest.vended-credentials", "true").lower() == "true"
    storage = _remote_storage(
        options,
        allow_local=False,
        allow_empty_locations=True,
        default_region=region,
        default_s3_endpoint=default_s3_endpoint,
        default_scratch_dir=default_scratch_dir,
    )
    grants = _resolve_write_namespaces(options, default_all=modern_style)
    return NativeCatalog.s3_tables(
        table_bucket_arn=arn,
        region=region,
        endpoint=options.get("uri"),
        storage=storage,
        request_vended_credentials=vended,
        name=options.get("catalog-name", alias),
        write_namespaces=grants,
    )


def _canonical_origin(uri: str) -> str:
    parsed = urlsplit(uri)
    hostname = parsed.hostname or ""
    host = f"[{hostname}]" if ":" in hostname else hostname
    if parsed.port is not None:
        return f"{parsed.scheme}://{host}:{parsed.port}/"
    return f"{parsed.scheme}://{host}/"


def _cache_setting_value(settings: Mapping[str, str], suffix: str) -> str:
    value = settings.get(f"repark.cache.{suffix}", "").strip()
    if value:
        return value
    return settings.get(f"qengine.cache.{suffix}", "").strip()


def build_session_host_env(
    catalogs: Mapping[str, NativeCatalog],
    settings: Mapping[str, str],
    *,
    default_scratch_dir: Path,
) -> dict[str, str] | None:
    """Build a private per-session worker env for builder-configured remote catalogs.

    If the host environment already defines any REPARK_ICEBERG_* (or legacy QENGINE_ICEBERG_*)
    policy variable (hardened server mode), returns None so the session inherits the host
    lockdown unchanged and can never widen administrator grants.
    """
    remote_entries: list[tuple[str, NativeCatalog, dict[str, object]]] = []
    for alias, catalog in catalogs.items():
        if catalog._remote_json is not None:
            remote_entries.append((alias, catalog, json.loads(catalog._remote_json)))
    if not remote_entries:
        return None
    if has_iceberg_env():
        return None

    s3_origins: set[str] = set()
    s3t_origins: set[str] = set()
    s3t_arns: set[str] = set()
    glue_origins: set[str] = set()
    glue_ids: set[str] = set()
    rest_origins: set[str] = set()
    allowed_locations: set[str] = set()
    scratch_dirs: list[Path] = []
    local_warehouses: list[Path] = []
    writable_aliases: set[str] = set()
    max_scratch_bytes = 64 << 20
    any_remote_write = False

    for alias, catalog, remote in remote_entries:
        uri = str(remote["uri"])
        origin = _canonical_origin(uri)
        if catalog.write_namespaces:
            any_remote_write = True
            writable_aliases.add(alias)
        if remote.get("s3TableBucketArn"):
            s3t_origins.add(origin)
            s3t_arns.add(str(remote["s3TableBucketArn"]))
        elif remote.get("glueCatalogId"):
            glue_origins.add(origin)
            glue_ids.add(str(remote["glueCatalogId"]))
        else:
            rest_origins.add(origin)
        storage = remote.get("storage")
        if isinstance(storage, dict):
            if storage.get("kind") == "s3":
                s3_origins.add(_canonical_origin(str(storage["endpoint"])))
                for loc in storage.get("allowedLocations", ()):
                    allowed_locations.add(str(loc))
                if storage.get("scratchDirectory"):
                    scratch_dirs.append(Path(str(storage["scratchDirectory"])).expanduser().resolve())
                if isinstance(storage.get("maxScratchBytes"), int):
                    max_scratch_bytes = max(max_scratch_bytes, storage["maxScratchBytes"])
            elif storage.get("kind") == "local" and storage.get("warehouse"):
                local_warehouses.append(Path(str(storage["warehouse"])).expanduser().resolve())

    env = dict(os.environ)
    if s3_origins:
        env["REPARK_ICEBERG_S3_ORIGINS"] = json.dumps(sorted(s3_origins))
    if s3t_origins:
        env["REPARK_ICEBERG_S3TABLES_ORIGINS"] = json.dumps(sorted(s3t_origins))
    if s3t_arns:
        env["REPARK_ICEBERG_S3TABLES_BUCKET_ARNS"] = json.dumps(sorted(s3t_arns))
    if glue_origins:
        env["REPARK_ICEBERG_GLUE_ORIGINS"] = json.dumps(sorted(glue_origins))
    if glue_ids:
        env["REPARK_ICEBERG_GLUE_CATALOG_IDS"] = json.dumps(sorted(glue_ids))
    if rest_origins:
        env["REPARK_ICEBERG_REST_ORIGINS"] = json.dumps(sorted(rest_origins))
    if allowed_locations:
        env["REPARK_ICEBERG_S3_ALLOWED_LOCATIONS"] = json.dumps(sorted(allowed_locations))
    if scratch_dirs:
        unique_scratch = sorted({str(d) for d in scratch_dirs})
        for d in scratch_dirs:
            d.mkdir(parents=True, exist_ok=True)
        if len(unique_scratch) == 1:
            env["REPARK_ICEBERG_SCRATCH_ROOT"] = unique_scratch[0]
        else:
            env["REPARK_ICEBERG_SCRATCH_ROOTS"] = json.dumps(unique_scratch)
    else:
        default_scratch_dir.mkdir(parents=True, exist_ok=True)
        env["REPARK_ICEBERG_SCRATCH_ROOT"] = str(default_scratch_dir.resolve())
    if max_scratch_bytes > (64 << 20):
        env["REPARK_ICEBERG_SCRATCH_MAX_BYTES"] = str(max_scratch_bytes)
    if local_warehouses:
        unique_warehouses = sorted({str(p) for p in local_warehouses})
        if len(unique_warehouses) == 1:
            env["REPARK_ICEBERG_LOCAL_WAREHOUSE"] = unique_warehouses[0]
        else:
            env["REPARK_ICEBERG_LOCAL_WAREHOUSES"] = json.dumps(unique_warehouses)

    if any_remote_write:
        env["REPARK_ICEBERG_REMOTE_CATALOG_WRITE"] = "1"
        journal_overrides: set[str] = set()
        for alias in writable_aliases:
            j_key = f"{PREFIX}{alias}.journal-directory"
            if j_key in settings and settings[j_key].strip():
                journal_overrides.add(str(Path(settings[j_key].strip()).expanduser().resolve()))
        if len(journal_overrides) > 1:
            raise ValueError("Conflicting journal-directory values across writable remote catalogs")
        if journal_overrides:
            journal_dir = Path(next(iter(journal_overrides)))
            journal_dir.mkdir(parents=True, exist_ok=True)
        else:
            journal_dir = (Path.home() / ".cache" / "repark-dotnet" / "journal").resolve()
            new_db = journal_dir / "iceberg-publications.db"
            legacy_dir = (Path.home() / ".cache" / "qengine" / "journal").resolve()
            legacy_db = legacy_dir / "iceberg-publications.db"
            if legacy_db.exists() and not new_db.exists():
                raise ValueError(
                    f"Legacy QEngine REST publication journal detected at {legacy_db} while {new_db} does not exist. "
                    "Refusing to start a fresh journal silently to protect in-flight retry identity. "
                    f"Set REPARK_ICEBERG_REST_JOURNAL={legacy_dir} (or catalog journal-directory) to reuse the "
                    f"existing journal, or move {legacy_dir} to {journal_dir} after reconciling pending operations."
                )
            journal_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        env["REPARK_ICEBERG_REST_JOURNAL"] = str(journal_dir)

    if _cache_setting_value(settings, "enabled").lower() in ("true", "1"):
        env["REPARK_ICEBERG_CACHE_ENABLED"] = "1"
        raw_cache_dir = _cache_setting_value(settings, "directory")
        if raw_cache_dir:
            cache_dir = Path(raw_cache_dir).expanduser().resolve()
            cache_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            env["REPARK_ICEBERG_CACHE_ROOT"] = str(cache_dir)
        if max_disk := _cache_setting_value(settings, "maxDiskBytes"):
            env["REPARK_ICEBERG_CACHE_MAX_BYTES"] = max_disk
        if max_mem := _cache_setting_value(settings, "maxMemoryBytes"):
            env["REPARK_ICEBERG_CACHE_MEMORY_BYTES"] = max_mem
        if block_size := _cache_setting_value(settings, "blockSizeBytes"):
            env["REPARK_ICEBERG_CACHE_BLOCK_BYTES"] = block_size
        if validation := _cache_setting_value(settings, "validationMode"):
            env["REPARK_ICEBERG_CACHE_VALIDATION"] = validation.lower()
        if head_ttl := _cache_setting_value(settings, "catalogHeadTtlSeconds"):
            env["REPARK_ICEBERG_CACHE_HEAD_TTL_SECONDS"] = head_ttl

    return env


def _parse_as_of_timestamp_ms(value: object) -> int:
    from datetime import datetime, timezone

    if isinstance(value, bool):
        raise ValueError("Expected an integer, ISO-8601 string, or datetime for as-of-timestamp")
    if isinstance(value, int):
        return value
    if isinstance(value, datetime):
        dt = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
        return int(dt.timestamp() * 1000)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("Expected a nonempty timestamp for as-of-timestamp")
        if text.lstrip("-").isascii() and text.lstrip("-").isdigit():
            return int(text)
        normalized = text.replace(" ", "T")
        if normalized.endswith(("Z", "z")):
            normalized = normalized[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(normalized)
        except ValueError as err:
            raise ValueError(f"Invalid ISO-8601 timestamp for as-of-timestamp: {value!r}") from err
        dt = parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
        return int(dt.timestamp() * 1000)
    raise ValueError("Expected an integer, ISO-8601 string, or datetime for as-of-timestamp")


def read_options(selectors: Mapping[str, object], options: _IcebergReadOptions) -> _IcebergReadOptions:
    if not selectors:
        return options
    keys = set(selectors)
    result = options.copy()
    if keys.intersection({"start-snapshot-id", "end-snapshot-id"}):
        if not keys.issubset({"start-snapshot-id", "end-snapshot-id"}):
            raise ValueError("Cannot combine start-snapshot-id/end-snapshot-id with other Iceberg snapshot selectors")
        if any(options.get(k) is not None for k in ("snapshot_id", "as_of_ms", "ref")):
            raise ValueError("Cannot combine start-snapshot-id/end-snapshot-id with snapshot_id, ref, or as_of_ms")
        if "start-snapshot-id" not in selectors:
            raise ValueError("end-snapshot-id requires start-snapshot-id")
        start_val = selectors["start-snapshot-id"]
        if not isinstance(start_val, (int, str)) or isinstance(start_val, bool):
            raise ValueError("Expected an integer for start-snapshot-id")
        result["start_snapshot_id"] = int(start_val)
        if "end-snapshot-id" in selectors:
            end_val = selectors["end-snapshot-id"]
            if not isinstance(end_val, (int, str)) or isinstance(end_val, bool):
                raise ValueError("Expected an integer for end-snapshot-id")
            result["end_snapshot_id"] = int(end_val)
        return result
    if len(selectors) != 1 or any(
        options.get(k) is not None for k in ("snapshot_id", "as_of_ms", "ref", "start_snapshot_id", "end_snapshot_id")
    ):
        raise ValueError("Specify only one Iceberg snapshot selector")
    key, value = next(iter(selectors.items()))
    if key in ("branch", "tag"):
        if not isinstance(value, str) or not value:
            raise ValueError("A reference name is required")
        result["ref"] = value
        result["reference_type"] = key
    elif key == "snapshot-id":
        if not isinstance(value, (int, str)) or isinstance(value, bool):
            raise ValueError(f"Expected an integer for {key}")
        result["snapshot_id"] = int(value)
    else:
        result["as_of_ms"] = _parse_as_of_timestamp_ms(value)
    return result
