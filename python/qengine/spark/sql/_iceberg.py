"""Spark catalog configuration and read option translation for the native host."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import unquote, urlsplit

if TYPE_CHECKING:
    from ...iceberg import NativeCatalog
    from .storage import _IcebergReadOptions

PREFIX = "spark.sql.catalog."
_CATALOG = "org.apache.iceberg.spark.SparkCatalog"
_REST_KEYS = frozenset(
    {
        "local-warehouse",
        "s3.endpoint",
        "s3.max-concurrent-requests",
        "client.region",
        "allowed-locations",
        "scratch-directory",
        "scratch-max-bytes",
        "storage-prefix",
    }
)
SELECTORS = frozenset({"snapshot-id", "as-of-timestamp", "branch", "tag"})


def catalog_setting(key: str, value: object) -> tuple[str, str]:
    alias, _, setting = key.removeprefix(PREFIX).partition(".")
    if not alias.isidentifier() or setting not in (
        "",
        "type",
        "uri",
        "warehouse",
        "catalog-name",
        "logical-prefix",
        "write-namespaces",
        "glue.id",
        *_REST_KEYS,
    ):
        raise NotImplementedError(f"Unsupported Spark catalog setting {key!r}")
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Expected a nonempty string for {key}")
    if (not setting and value != _CATALOG) or (setting == "type" and value not in ("sqlite", "jdbc", "rest", "glue")):
        raise NotImplementedError("Expected SparkCatalog with a SQLite, JDBC, REST or Glue type")
    return alias, setting


def configured_catalogs(settings: Mapping[str, str]) -> dict[str, NativeCatalog]:
    grouped: dict[str, dict[str, str]] = {}
    for key, value in settings.items():
        if key.startswith(PREFIX):
            alias, setting = catalog_setting(key, value)
            grouped.setdefault(alias, {})[setting] = value
    if not grouped:
        return {}
    from ...iceberg import NativeCatalog

    result = {}
    for alias, options in grouped.items():
        if options.get("type") == "glue":
            result[alias] = _glue(alias, options)
            continue
        if "glue.id" in options:
            raise ValueError("glue.id requires a Glue catalog")
        if options.get("type") == "rest":
            result[alias] = _rest(alias, options)
            continue
        if _REST_KEYS.intersection(options):
            raise ValueError("Remote storage options require a REST catalog")
        if "type" not in options or "warehouse" not in options:
            raise ValueError(f"Catalog {alias!r} requires type and warehouse")
        value = options["warehouse"]
        if value.startswith("file:"):
            uri = urlsplit(value)
            if uri.netloc or uri.query or uri.fragment:
                raise ValueError("Expected a local file warehouse URI")
            value = unquote(uri.path)
        warehouse = Path(value)
        if not warehouse.is_absolute() or warehouse.name != "warehouse":
            raise ValueError("Use the absolute path to the local catalog's warehouse directory")
        if options["type"] == "jdbc" or "uri" in options:
            if options.get("uri") != f"jdbc:sqlite:{warehouse.parent / 'catalog.db'}":
                raise ValueError("Local JDBC URI must point to catalog.db alongside the warehouse")
        result[alias] = NativeCatalog.local(
            warehouse.parent,
            name=options.get("catalog-name", alias),
            logical_prefix=options.get("logical-prefix"),
            write_namespaces=[ns.strip() for ns in options["write-namespaces"].split(",")]
            if "write-namespaces" in options
            else (),
        )
    return result


def _remote_storage(options: Mapping[str, str], *, allow_local: bool) -> dict[str, object]:
    from ...iceberg import local_storage, s3_storage

    if "local-warehouse" in options:
        if not allow_local:
            raise ValueError("Glue catalogs require explicit S3 storage")
        if (_REST_KEYS - {"local-warehouse"}).intersection(options):
            raise ValueError("Choose a local or S3 storage provider")
        root = Path(options["local-warehouse"])
        if not root.is_absolute():
            raise ValueError("Use an absolute local warehouse path")
        return local_storage(root, logical_prefix=options.get("logical-prefix"))
    else:
        required = {"s3.endpoint", "client.region", "allowed-locations", "scratch-directory"}
        if not required.issubset(options):
            raise ValueError(
                "REST storage requires local-warehouse or explicit S3 endpoint, region, grants and scratch"
            )
        cap = int(options.get("scratch-max-bytes", str(64 << 20)))
        return s3_storage(
            endpoint=options["s3.endpoint"],
            region=options["client.region"],
            allowed_locations=[s.strip() for s in options["allowed-locations"].split(",")],
            scratch_directory=options["scratch-directory"],
            logical_prefix=options.get("logical-prefix"),
            storage_prefix=options.get("storage-prefix"),
            max_scratch_bytes=cap,
            max_staged_object_bytes=cap,
            max_concurrent_requests=int(options.get("s3.max-concurrent-requests", "4")),
        )


def _rest(alias: str, options: Mapping[str, str]) -> NativeCatalog:
    from ...iceberg import NativeCatalog

    if "write-namespaces" in options and "local-warehouse" in options:
        raise PermissionError("REST publication requires host-granted S3 storage")
    if "uri" not in options:
        raise ValueError("REST catalogs require a URI")
    return NativeCatalog.rest(
        options["uri"],
        storage=_remote_storage(options, allow_local=True),
        write_namespaces=[ns.strip() for ns in options["write-namespaces"].split(",")]
        if "write-namespaces" in options
        else (),
        warehouse=options.get("warehouse"),
        name=options.get("catalog-name", alias),
    )


def _glue(alias: str, options: Mapping[str, str]) -> NativeCatalog:
    from ...iceberg import NativeCatalog

    if "write-namespaces" in options:
        raise PermissionError("Glue catalogs are read-only")
    if "warehouse" in options:
        raise ValueError("Glue uses explicit S3 allowed-locations instead of a warehouse identifier")
    if not {"glue.id", "client.region"}.issubset(options):
        raise ValueError("Glue catalogs require glue.id and client.region")
    return NativeCatalog.glue(
        region=options["client.region"],
        catalog_id=options["glue.id"],
        endpoint=options.get("uri"),
        storage=_remote_storage(options, allow_local=False),
        name=options.get("catalog-name", alias),
    )


def read_options(selectors: Mapping[str, object], options: _IcebergReadOptions) -> _IcebergReadOptions:
    if not selectors:
        return options
    if len(selectors) != 1 or any(options.get(k) is not None for k in ("snapshot_id", "as_of_ms", "ref")):
        raise ValueError("Specify only one Iceberg snapshot selector")
    key, value = next(iter(selectors.items()))
    result = options.copy()
    if key in ("branch", "tag"):
        if not isinstance(value, str) or not value:
            raise ValueError("A reference name is required")
        result["ref"] = value
        result["reference_type"] = key
    else:
        if not isinstance(value, (int, str)) or isinstance(value, bool):
            raise ValueError(f"Expected an integer for {key}")
        if key == "snapshot-id":
            result["snapshot_id"] = int(value)
        else:
            result["as_of_ms"] = int(value)
    return result
