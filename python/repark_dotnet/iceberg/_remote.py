"""Nonsecret native REST storage configuration; authorization stays in the host environment."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from os import PathLike
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit


def _endpoint(uri: str, *, origin: bool = False) -> str:
    if not isinstance(uri, str):
        raise TypeError("Expected a remote endpoint URI")
    try:
        parsed = urlsplit(uri)
        port = parsed.port
    except ValueError as error:
        raise ValueError("Invalid remote endpoint URI") from error
    del port
    if (
        parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or not parsed.hostname
        or any(ord(c) < 32 for c in uri)
        or not (
            parsed.scheme == "https"
            or (parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "::1", "localhost"})
        )
        or (origin and parsed.path not in {"", "/"})
    ):
        raise ValueError("Use HTTPS without embedded credentials; HTTP is supported only on loopback")
    return uri.rstrip("/") + "/"


def _prefix(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError("Expected a logical URI prefix")
    parsed = urlsplit(value)
    if (
        not parsed.scheme
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or not value.endswith("/")
        or any(c in value for c in ("%", "\\"))
        or any(part in {".", ".."} for part in parsed.path.split("/"))
    ):
        raise ValueError("Expected a canonical logical URI prefix ending with '/'")
    return value


def local_storage(warehouse: str | PathLike[str], *, logical_prefix: str | None = None) -> dict[str, Any]:
    """Describe a local warehouse constrained by QENGINE_ICEBERG_LOCAL_WAREHOUSE."""
    result: dict[str, Any] = {"kind": "local", "warehouse": str(Path(warehouse).expanduser().absolute())}
    if logical_prefix is not None:
        result["logicalPrefix"] = _prefix(logical_prefix)
    return result


def s3_storage(
    *,
    endpoint: str,
    region: str,
    allowed_locations: Iterable[str] = (),
    scratch_directory: str | PathLike[str],
    logical_prefix: str | None = None,
    storage_prefix: str | None = None,
    max_scratch_bytes: int = 64 << 20,
    max_staged_object_bytes: int = 64 << 20,
    max_in_memory_object_bytes: int = 16 << 20,
    max_range_bytes: int = 1 << 20,
    max_staged_files: int = 64,
    max_concurrent_requests: int = 4,
    allow_empty_locations: bool = False,
    force_path_style: bool = False,
    sse_type: str | None = None,
    sse_kms_key_id: str | None = None,
    sse_bucket_key_enabled: bool = True,
    multipart_threshold_bytes: int | None = None,
    multipart_part_bytes: int | None = None,
) -> dict[str, Any]:
    """Describe S3 reads that can only narrow the native host's trusted origin/grants/scratch policy."""
    if type(max_concurrent_requests) is not int or not 1 <= max_concurrent_requests <= 32:
        raise ValueError("max_concurrent_requests must be an integer from 1 to 32")
    if isinstance(allowed_locations, str):
        raise TypeError("Provide a sequence of S3 location prefixes")
    grants = tuple(allowed_locations)
    if (not grants and not allow_empty_locations) or len(grants) > 256:
        raise ValueError("Provide bounded explicit S3 location grants")
    for grant in grants:
        _prefix(grant)
        if urlsplit(grant).scheme != "s3":
            raise ValueError("S3 storage grants require s3:// prefixes")
    if (
        not isinstance(region, str)
        or not region
        or any(c not in "abcdefghijklmnopqrstuvwxyz0123456789-" for c in region)
    ):
        raise ValueError("Expected an explicit S3 region")
    if (logical_prefix is None) != (storage_prefix is None):
        raise ValueError("Provide both logical and storage relocation prefixes")
    result: dict[str, Any] = {
        "kind": "s3",
        "endpoint": _endpoint(endpoint, origin=True),
        "region": region,
        "allowedLocations": grants,
        "maxConcurrentRequests": max_concurrent_requests,
        "scratchDirectory": str(Path(scratch_directory).expanduser().absolute()),
    }
    for key, value in (
        ("maxScratchBytes", max_scratch_bytes),
        ("maxStagedObjectBytes", max_staged_object_bytes),
        ("maxInMemoryObjectBytes", max_in_memory_object_bytes),
        ("maxRangeBytes", max_range_bytes),
        ("maxStagedFiles", max_staged_files),
    ):
        if type(value) is not int or not 0 < value < 2**63:
            raise ValueError("Remote Iceberg resource limits must be positive integers")
        result[key] = value
    if logical_prefix is not None:
        result.update(logicalPrefix=_prefix(logical_prefix), storagePrefix=_prefix(storage_prefix))
    if not isinstance(force_path_style, bool):
        raise ValueError("force_path_style must be a boolean")
    if force_path_style:
        result["forcePathStyle"] = True
    if sse_type is not None:
        if not isinstance(sse_type, str) or not sse_type.strip():
            raise ValueError("sse_type must be AES256, aws:kms, or aws:kms:dsse")
        normalized_sse = {
            "s3": "AES256",
            "aes256": "AES256",
            "kms": "aws:kms",
            "aws:kms": "aws:kms",
            "dsse": "aws:kms:dsse",
            "aws:kms:dsse": "aws:kms:dsse",
        }.get(sse_type.strip().lower())
        if normalized_sse is None:
            raise ValueError("sse_type must be AES256, aws:kms, or aws:kms:dsse")
        result["sseType"] = normalized_sse
        if not isinstance(sse_bucket_key_enabled, bool):
            raise ValueError("sse_bucket_key_enabled must be a boolean")
        result["sseBucketKeyEnabled"] = sse_bucket_key_enabled
    if sse_kms_key_id is not None:
        if (
            not isinstance(sse_kms_key_id, str)
            or not sse_kms_key_id.strip()
            or any(ord(c) < 32 for c in sse_kms_key_id)
        ):
            raise ValueError("sse_kms_key_id must be a nonempty string without control characters")
        if result.get("sseType") not in {"aws:kms", "aws:kms:dsse"}:
            raise ValueError("sse_kms_key_id requires sse_type='aws:kms' or 'aws:kms:dsse'")
        result["sseKmsKeyId"] = sse_kms_key_id.strip()
    if multipart_threshold_bytes is not None:
        if type(multipart_threshold_bytes) is not int or not 1024 <= multipart_threshold_bytes < 2**63:
            raise ValueError("multipart_threshold_bytes must be an integer >= 1024")
        result["multipartThresholdBytes"] = multipart_threshold_bytes
    if multipart_part_bytes is not None:
        if type(multipart_part_bytes) is not int or not 1024 <= multipart_part_bytes <= 64 * 1024 * 1024:
            raise ValueError("multipart_part_bytes must be an integer between 1024 and 67108864")
        result["multipartPartBytes"] = multipart_part_bytes
    return result


def remote_settings(uri: str, *, storage: Mapping[str, Any], warehouse: str | None = None) -> dict[str, Any]:
    """Build a plan-safe native catalog description. No credential argument is accepted."""
    if not isinstance(storage, Mapping) or storage.get("kind") not in {"local", "s3"}:
        raise ValueError("Provide native local or S3 storage settings")
    allowed = (
        {"kind", "warehouse", "logicalPrefix"}
        if storage["kind"] == "local"
        else {
            "kind",
            "endpoint",
            "region",
            "allowedLocations",
            "scratchDirectory",
            "logicalPrefix",
            "storagePrefix",
            "maxScratchBytes",
            "maxStagedObjectBytes",
            "maxInMemoryObjectBytes",
            "maxRangeBytes",
            "maxStagedFiles",
            "maxConcurrentRequests",
            "forcePathStyle",
            "sseType",
            "sseKmsKeyId",
            "sseBucketKeyEnabled",
            "multipartThresholdBytes",
            "multipartPartBytes",
        }
    )
    if set(storage) - allowed:
        raise ValueError("Unknown or credential-bearing remote storage settings are not allowed")
    if warehouse is not None and (
        not isinstance(warehouse, str) or not warehouse or any(ord(c) < 32 for c in warehouse)
    ):
        raise ValueError("Expected a nonempty warehouse identifier")
    result: dict[str, Any] = {"uri": _endpoint(uri), "storage": dict(storage)}
    if warehouse is not None:
        result["warehouse"] = warehouse
    return result
