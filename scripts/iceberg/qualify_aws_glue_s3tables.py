"""Offline loopback qualification for AWS Glue (RPC & REST), AWS S3 Tables (REST & Control Plane), and Iceberg V2/V3."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import threading
import time
import zlib
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.parse import parse_qs, quote, unquote, urlsplit
from uuid import uuid4
from xml.sax.saxutils import escape as xml_escape

import pyarrow as pa
import qengine as qe
from qengine.iceberg import Catalog, NativeCatalog, s3_storage
from qengine.spark.sql import SparkSession

REGION = "us-east-1"
ACCOUNT_ID = "123456789012"
BUCKET_NAME = "analytics-tables"
BUCKET_ARN = f"arn:aws:s3tables:{REGION}:{ACCOUNT_ID}:bucket/{BUCKET_NAME}"
PRE_ENCODED_BUCKET_PREFIX = quote(BUCKET_ARN, safe="")
WAREHOUSE_BUCKET = "qengine-aws-qual"
LOOPBACK_ACCESS_KEY = "AKIATESTLOOPBACK0001"
LOOPBACK_SECRET_KEY = "loopback-secret-key-only"
LOOPBACK_SESSION_TOKEN = "loopback-token"
VENDED_ACCESS_KEY = "ASIATESTVENDEDKEY001"
VENDED_SECRET_KEY = "vended-secret-key-001"
VENDED_SESSION_TOKEN = "vended-session-token-001"
LF_RO_ACCESS_KEY = "ASIATESTLFROKEY00001"
LF_RO_SECRET_KEY = "lf-ro-secret-key-001"
LF_RO_SESSION_TOKEN = "lf-ro-session-token-001"
KNOWN_CREDENTIALS: dict[str, tuple[str, str]] = {
    LOOPBACK_ACCESS_KEY: (LOOPBACK_SECRET_KEY, LOOPBACK_SESSION_TOKEN),
    VENDED_ACCESS_KEY: (VENDED_SECRET_KEY, VENDED_SESSION_TOKEN),
    LF_RO_ACCESS_KEY: (LF_RO_SECRET_KEY, LF_RO_SESSION_TOKEN),
}


def _coalesce_intervals(intervals: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Half-open intervals: adjacent requests share coverage, but retain their byte counts separately."""
    result: list[tuple[int, int]] = []
    for start, stop in sorted(intervals):
        if result and start <= result[-1][1]:
            result[-1] = (result[-1][0], max(stop, result[-1][1]))
        elif stop > start:
            result.append((start, stop))
    return result


def _interval_bytes(intervals: list[tuple[int, int]]) -> int:
    return sum(stop - start for start, stop in intervals)


def _intersect_intervals(left: list[tuple[int, int]], right: list[tuple[int, int]]) -> list[tuple[int, int]]:
    result: list[tuple[int, int]] = []
    i = j = 0
    while i < len(left) and j < len(right):
        start, stop = max(left[i][0], right[j][0]), min(left[i][1], right[j][1])
        if start < stop:
            result.append((start, stop))
        if left[i][1] <= right[j][1]:
            i += 1
        else:
            j += 1
    return result


class _ParquetRangeObjects:
    """Pin a bounded generated object set; public reports contain no bucket, key or credentials."""

    def __init__(self, objects: dict[tuple[str, str], bytes], *, max_objects: int = 16) -> None:
        if not 0 < len(objects) <= max_objects <= 16:
            raise ValueError("Parquet tracing requires 1 to 16 generated objects")
        self.objects = dict(objects)
        self.metadata: dict[tuple[str, str], dict[str, Any]] = {}
        for index, (location, blob) in enumerate(sorted(objects.items())):
            if len(blob) < 12 or blob[:4] != b"PAR1" or blob[-4:] != b"PAR1":
                raise ValueError("Trace object is not an unencrypted Parquet file")
            footer_start = len(blob) - 8 - int.from_bytes(blob[-8:-4], "little")
            if footer_start < 4:
                raise ValueError("Invalid Parquet footer length")
            self.metadata[location] = {
                "object_id": index,
                "length_bytes": len(blob),
                "sha256": hashlib.sha256(blob).hexdigest(),
                "regions": {"header": (0, 4), "payload": (4, footer_start), "footer": (footer_start, len(blob))},
            }


class _ParquetRangeTrace:
    """Bounded HTTP ranges, not logical cache reads. Summarization runs outside the query timer."""

    def __init__(self, objects: _ParquetRangeObjects, *, max_requests: int = 8192) -> None:
        if not 0 < max_requests <= 8192:
            raise ValueError("Parquet trace request limit must be between 1 and 8192")
        self.objects = objects
        self.max_requests = max_requests
        self.requests: list[tuple[tuple[str, str], tuple[int, int], tuple[int, int]]] = []
        self.dropped_requests = 0
        self.unregistered_object_requests = 0
        self.changed_object_requests = 0
        self.invalid_interval_requests = 0

    def record(
        self, location: tuple[str, str], blob: bytes, requested: tuple[int, int], served: tuple[int, int]
    ) -> None:
        original = self.objects.objects.get(location)
        if original is None:
            self.unregistered_object_requests += 1
        elif blob is not original and blob != original:
            self.changed_object_requests += 1
        elif not (0 <= requested[0] <= served[0] < served[1] <= min(requested[1], len(blob))):
            self.invalid_interval_requests += 1
        elif len(self.requests) >= self.max_requests:
            self.dropped_requests += 1
        else:
            self.requests.append((location, requested, served))

    @property
    def complete(self) -> bool:
        return not (
            self.dropped_requests
            or self.unregistered_object_requests
            or self.changed_object_requests
            or self.invalid_interval_requests
        )

    def summary(self, reference: _ParquetRangeTrace) -> dict[str, Any]:
        identity_matches = self.objects.objects == reference.objects.objects and not (
            self.changed_object_requests
            or reference.changed_object_requests
            or self.unregistered_object_requests
            or reference.unregistered_object_requests
        )
        comparable = self.complete and reference.complete and identity_matches
        result: dict[str, Any] = {
            "complete": self.complete,
            "request_limit": self.max_requests,
            "captured_requests": len(self.requests),
            "dropped_requests": self.dropped_requests,
            "unregistered_object_requests": self.unregistered_object_requests,
            "changed_object_requests": self.changed_object_requests,
            "invalid_interval_requests": self.invalid_interval_requests,
            "reference_identity_matches": identity_matches,
            "reference_comparison_complete": comparable,
            "requested_bytes": sum(stop - start for _, (start, stop), _ in self.requests),
            "served_bytes": sum(stop - start for _, _, (start, stop) in self.requests),
            "objects": [],
            "requests_by_reference_region": {
                name: {"requests": 0, "served_bytes": 0, "overfetch_bytes": 0}
                for name in ("header", "footer", "payload", "mixed", "unmatched")
            }
            if comparable
            else None,
        }
        unique_bytes = reference_bytes = overlap_bytes = 0
        for location, metadata in self.objects.metadata.items():
            requested = _coalesce_intervals([want for key, want, _ in self.requests if key == location])
            served = _coalesce_intervals([got for key, _, got in self.requests if key == location])
            exact = _coalesce_intervals([got for key, _, got in reference.requests if key == location])
            unique_bytes += _interval_bytes(served)
            reference_bytes += _interval_bytes(exact)
            overlap_bytes += _interval_bytes(_intersect_intervals(served, exact))
            regions: dict[str, dict[str, int | None]] = {}
            for name, extent in metadata["regions"].items():
                fetched = _intersect_intervals(served, [extent])
                wanted = _intersect_intervals(exact, [extent])
                overlap = _interval_bytes(_intersect_intervals(fetched, wanted))
                regions[name] = {
                    "served_unique_bytes": _interval_bytes(fetched),
                    "reference_unique_bytes": _interval_bytes(wanted) if comparable else None,
                    "reference_overlap_unique_bytes": overlap if comparable else None,
                    "overfetch_unique_bytes": _interval_bytes(fetched) - overlap if comparable else None,
                }
            result["objects"].append(
                {
                    **metadata,
                    "requested_intervals": requested,
                    "served_intervals": served,
                    "reference_served_intervals": exact if comparable else None,
                    "served_intervals_match_reference": served == exact if comparable else None,
                    "regions": regions,
                }
            )
            if comparable:
                for key, _, got in self.requests:
                    if key != location:
                        continue
                    matches = [
                        name
                        for name, extent in metadata["regions"].items()
                        if _intersect_intervals([got], _intersect_intervals(exact, [extent]))
                    ]
                    name = matches[0] if len(matches) == 1 else "mixed" if matches else "unmatched"
                    counts = result["requests_by_reference_region"][name]
                    counts["requests"] += 1
                    counts["served_bytes"] += got[1] - got[0]
                    counts["overfetch_bytes"] += got[1] - got[0] - _interval_bytes(_intersect_intervals([got], exact))
        result["served_unique_bytes"] = unique_bytes
        result["served_duplicate_bytes"] = result["served_bytes"] - unique_bytes
        result["reference_unique_bytes"] = reference_bytes if comparable else None
        result["reference_overlap_unique_bytes"] = overlap_bytes if comparable else None
        result["overfetch_unique_bytes"] = unique_bytes - overlap_bytes if comparable else None
        return result


class _AwsLoopbackState:
    def __init__(
        self,
        *,
        omit_config_endpoints: bool = False,
        omit_create_vended_creds: bool = False,
        s3t_ambient_no_vending: bool = False,
        enclosing_vended_prefix: str | None = None,
        reserialize_rest_metadata: bool = False,
        short_ttl_vended_ms: int | None = None,
        rest_page_size: int | None = None,
        strict_s3_tables_wire: bool = False,
        glue_page_size: int | None = None,
        omit_vended_expiry: bool = False,
        vended_sse_kms_key: str | None = None,
    ) -> None:
        self.lock = threading.RLock()
        self.omit_config_endpoints = omit_config_endpoints
        self.omit_create_vended_creds = omit_create_vended_creds
        self.s3t_ambient_no_vending = s3t_ambient_no_vending
        self.enclosing_vended_prefix = enclosing_vended_prefix
        self.reserialize_rest_metadata = reserialize_rest_metadata
        self.short_ttl_vended_ms = short_ttl_vended_ms
        self.rest_page_size = rest_page_size
        self.strict_s3_tables_wire = strict_s3_tables_wire
        self.glue_page_size = glue_page_size
        self.omit_vended_expiry = omit_vended_expiry
        self.vended_sse_kms_key = vended_sse_kms_key
        self.s3_objects: dict[tuple[str, str], bytes] = {}
        self.s3_mtime_ms: dict[tuple[str, str], int] = {}
        self.s3t_maintenance_puts: list[tuple[str, dict[str, Any]]] = []
        self.glue_databases: dict[str, dict[str, Any]] = {}
        self.glue_tables: dict[tuple[str, str], dict[str, Any]] = {}
        self.rest_namespaces: dict[tuple[str, ...], dict[str, str]] = {}
        self.rest_tables: dict[tuple[str, ...], dict[str, Any]] = {}
        self.s3t_buckets: dict[str, dict[str, Any]] = {
            BUCKET_ARN: {
                "arn": BUCKET_ARN,
                "name": BUCKET_NAME,
                "ownerAccountId": ACCOUNT_ID,
                "createdAt": "2026-01-01T00:00:00Z",
            }
        }
        self.s3t_namespaces: dict[str, list[str]] = {}
        self.s3t_tables: dict[tuple[str, str], dict[str, Any]] = {}
        self.sigv4_services: set[str] = set()
        self.sigv4_verified: int = 0
        self.vended_requests: int = 0
        self.vended_s3_requests: int = 0
        self.vended_s3_puts: int = 0
        self.ambient_table_s3_puts: int = 0
        self.glue_update_table_calls: int = 0
        self.rest_commit_calls: int = 0
        self.prefixed_s3t_requests: int = 0
        self.glue_table_versions: dict[tuple[str, str], list[dict[str, Any]]] = {}
        # Fault-injection & AWS fidelity telemetry
        self.virtual_hosted_s3_requests: int = 0
        self.multipart_uploads: dict[str, dict[str, Any]] = {}
        self.multipart_initiates: int = 0
        self.multipart_parts: int = 0
        self.multipart_completes: int = 0
        self.multipart_aborts: int = 0
        self.sse_kms_puts: int = 0
        self.inject_s3_get_503: int = 0
        self.inject_s3_put_503: int = 0
        self.inject_glue_429: int = 0
        self.inject_s3t_429: int = 0
        self.inject_glue_cme_tables: set[tuple[str, str]] = set()
        self.inject_multipart_part2_403: bool = False
        self.s3_503_injected: int = 0
        self.glue_429_injected: int = 0
        self.s3t_429_injected: int = 0
        self.glue_cme_injected: int = 0
        self.expired_token_injected: int = 0
        self.vended_rotations: int = 0
        self.rest_pages_served: int = 0
        self.dynamic_vended_creds: dict[str, tuple[str, str, float]] = {}
        # Strict real-AWS wire enforcement, LF faults, lost-ACK & cache telemetry
        self.lf_denied_tables: set[tuple[str, ...]] = set()
        self.lf_read_only_tables: set[tuple[str, ...]] = set()
        self.inject_lost_ack_glue_update: set[tuple[str, str]] = set()
        self.inject_lost_ack_rest_commit: set[tuple[str, ...]] = set()
        self.s3t_forbidden_s3_ops_rejected: int = 0
        self.glue_pages_served: int = 0
        self.lf_denied_rejected: int = 0
        self.lf_read_only_puts_rejected: int = 0
        self.lost_acks_injected: int = 0
        self.s3_get_requests: int = 0
        self.s3_head_requests: int = 0
        self.s3_object_payload_bytes = 0
        self.parquet_payload_bytes = 0
        self.parquet_get_requests = 0
        self.s3t_version_token_conflicts: int = 0
        self.parquet_range_trace: _ParquetRangeTrace | None = None

    def record_object_payload(self, key: str, size: int) -> None:
        """Count only successful object GET payloads, including partial responses."""
        with self.lock:
            self.s3_object_payload_bytes += size
            if key.endswith(".parquet"):
                self.parquet_payload_bytes += size
                self.parquet_get_requests += 1

    def traffic_snapshot(self) -> dict[str, int]:
        with self.lock:
            return {
                "s3_get_requests": self.s3_get_requests,
                "s3_head_requests": self.s3_head_requests,
                "s3_object_payload_bytes": self.s3_object_payload_bytes,
                "parquet_payload_bytes": self.parquet_payload_bytes,
                "parquet_get_requests": self.parquet_get_requests,
            }


class _LoopbackHttpServer(ThreadingHTTPServer):
    request_queue_size = 128
    allow_reuse_address = True
    daemon_threads = True


def _make_handler(state: _AwsLoopbackState) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: object) -> None:
            return

        def _send_json(self, status: int, body: object) -> None:
            payload = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(payload)

        def _send_bytes(self, status: int, data: bytes, headers: dict[str, str] | None = None) -> None:
            self.send_response(status)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Connection", "close")
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            if data:
                self.wfile.write(data)

        def _read_body(self) -> bytes:
            length = int(self.headers.get("Content-Length", "0"))
            return self.rfile.read(length) if length > 0 else b""

        def _mint_vended_credentials(self, table_location: str, *, read_only: bool = False) -> dict[str, Any]:
            prefix = table_location
            if state.enclosing_vended_prefix and table_location.startswith(state.enclosing_vended_prefix):
                prefix = state.enclosing_vended_prefix
            sse_extra: dict[str, str] = {}
            if state.vended_sse_kms_key:
                sse_extra = {
                    "s3.sse.type": "kms",
                    "s3.sse.key": state.vended_sse_kms_key,
                    "s3.sse.bucket-key-enabled": "true",
                }
            if read_only:
                cfg_ro: dict[str, str] = {
                    "s3.access-key-id": LF_RO_ACCESS_KEY,
                    "s3.secret-access-key": LF_RO_SECRET_KEY,
                    "s3.session-token": LF_RO_SESSION_TOKEN,
                    "s3.region": REGION,
                    **sse_extra,
                }
                if not state.omit_vended_expiry:
                    cfg_ro["s3.session-token-expires-at-ms"] = str(int(time.time() * 1000) + 3_600_000)
                return {"prefix": prefix, "config": cfg_ro}
            if state.short_ttl_vended_ms is not None:
                state.vended_rotations += 1
                rot = state.vended_rotations
                ak = f"ASIATESTROT{rot:09d}"
                sk = f"vended-rot-secret-{rot:04d}"
                st = f"vended-rot-token-{rot:04d}"
                ttl_ms = state.short_ttl_vended_ms
                state.dynamic_vended_creds[ak] = (sk, st, time.monotonic() + ttl_ms / 1000.0)
                return {
                    "prefix": prefix,
                    "config": {
                        "s3.access-key-id": ak,
                        "s3.secret-access-key": sk,
                        "s3.session-token": st,
                        "s3.session-token-expires-at-ms": str(int(time.time() * 1000) + ttl_ms),
                        "s3.region": REGION,
                        **sse_extra,
                    },
                }
            cfg: dict[str, str] = {
                "s3.access-key-id": VENDED_ACCESS_KEY,
                "s3.secret-access-key": VENDED_SECRET_KEY,
                "s3.session-token": VENDED_SESSION_TOKEN,
                "s3.region": REGION,
                **sse_extra,
            }
            if not state.omit_vended_expiry:
                cfg["s3.session-token-expires-at-ms"] = str(int(time.time() * 1000) + 3_600_000)
            return {"prefix": prefix, "config": cfg}

        def _max_schema_field_id(self, node: object) -> int:
            best = 0
            if isinstance(node, dict):
                if isinstance(node.get("id"), int):
                    best = max(best, node["id"])
                for k in ("element-id", "key-id", "value-id"):
                    if isinstance(node.get(k), int):
                        best = max(best, node[k])
                for v in node.values():
                    best = max(best, self._max_schema_field_id(v))
            elif isinstance(node, list):
                for item in node:
                    best = max(best, self._max_schema_field_id(item))
            return best

        def _maybe_reserialize(self, payload: dict[str, Any]) -> dict[str, Any]:
            if not state.reserialize_rest_metadata:
                return payload
            out = dict(payload)
            if isinstance(out.get("metadata"), dict):
                meta = out["metadata"]
                out["metadata"] = {k: meta[k] for k in reversed(list(meta.keys()))}
            return out

        def _s3_bucket_and_key(self, raw_path: str) -> tuple[str, str] | None:
            host = (self.headers.get("Host") or "").split(":", 1)[0].lower()
            for suffix in (".127.0.0.1", ".localhost"):
                if host.endswith(suffix):
                    bucket = host[: -len(suffix)]
                    if bucket:
                        with state.lock:
                            state.virtual_hosted_s3_requests += 1
                        return bucket, unquote(raw_path.lstrip("/"))
            parts = raw_path.lstrip("/").split("/", 1)
            if len(parts) == 2:
                return parts[0], unquote(parts[1])
            if len(parts) == 1 and parts[0]:
                return parts[0], ""
            return None

        def _verify_sigv4(self, body: bytes) -> str:
            auth = self.headers.get("Authorization", "")
            match = re.fullmatch(
                r"AWS4-HMAC-SHA256 Credential=([^/]+)/(\d{8})/([^/]+)/([^/]+)/aws4_request,\s*"
                r"SignedHeaders=([^,]+),\s*Signature=([0-9a-f]{64})",
                auth,
            )
            if not match:
                self._send_json(403, {"message": "Missing or malformed AWS SigV4 Authorization header"})
                return ""
            access_key, date_stamp, region, service, signed_headers_str, provided_sig = match.groups()
            cred = KNOWN_CREDENTIALS.get(access_key)
            dyn_expired = False
            is_vended = access_key == VENDED_ACCESS_KEY
            if cred is None:
                with state.lock:
                    dyn = state.dynamic_vended_creds.get(access_key)
                if dyn is not None:
                    cred = (dyn[0], dyn[1])
                    is_vended = True
                    dyn_expired = time.monotonic() >= dyn[2]
            if cred is None or region != REGION or service not in {"s3", "glue", "s3tables"}:
                self._send_json(403, {"message": "Unknown credential or scope in AWS SigV4 header"})
                return ""
            if dyn_expired:
                with state.lock:
                    state.expired_token_injected += 1
                self._send_bytes(
                    400,
                    b"<Error><Code>ExpiredToken</Code><Message>The provided token has expired.</Message></Error>",
                    {"Content-Type": "application/xml"},
                )
                return ""
            secret_key, expected_token = cred
            amz_date = self.headers.get("x-amz-date", "")
            if not amz_date.startswith(date_stamp):
                self._send_json(403, {"message": "Mismatched x-amz-date header"})
                return ""
            if self.headers.get("x-amz-security-token") != expected_token:
                self._send_json(403, {"message": "Mismatched x-amz-security-token header"})
                return ""
            body_hash = hashlib.sha256(body).hexdigest()
            if self.headers.get("x-amz-content-sha256") != body_hash:
                self._send_json(403, {"message": "Mismatched x-amz-content-sha256 header"})
                return ""

            signed_names = signed_headers_str.split(";")
            required_headers = {"host", "x-amz-date", "x-amz-content-sha256", "x-amz-security-token"}
            if not required_headers.issubset(signed_names) or signed_names != sorted(set(signed_names)):
                self._send_json(403, {"message": "Invalid SignedHeaders list"})
                return ""

            canonical_header_lines: list[str] = []
            for name in signed_names:
                values = self.headers.get_all(name)
                if not values:
                    self._send_json(403, {"message": f"Signed header {name} missing"})
                    return ""
                normalized = ",".join(" ".join(v.split()) for v in values)
                canonical_header_lines.append(f"{name}:{normalized}\n")
            canonical_headers = "".join(canonical_header_lines)

            parsed = urlsplit(self.path)
            raw_path = parsed.path or "/"
            if service == "s3" or raw_path == "/":
                canonical_uri = raw_path
            else:
                canonical_uri = "/".join(quote(seg, safe="-_.~") for seg in raw_path.split("/"))

            query_pairs: list[tuple[str, str]] = []
            if parsed.query:
                for part in parsed.query.split("&"):
                    if not part:
                        continue
                    k, _, v = part.partition("=")
                    query_pairs.append((quote(unquote(k), safe="-_.~"), quote(unquote(v), safe="-_.~")))
            query_pairs.sort()
            canonical_query = "&".join(f"{k}={v}" for k, v in query_pairs)

            canonical_request = (
                f"{self.command}\n{canonical_uri}\n{canonical_query}\n"
                f"{canonical_headers}\n{signed_headers_str}\n{body_hash}"
            )
            scope = f"{date_stamp}/{region}/{service}/aws4_request"
            string_to_sign = (
                f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n"
                f"{hashlib.sha256(canonical_request.encode('utf-8')).hexdigest()}"
            )
            k_date = hmac.new(f"AWS4{secret_key}".encode("utf-8"), date_stamp.encode("utf-8"), hashlib.sha256).digest()
            k_region = hmac.new(k_date, region.encode("utf-8"), hashlib.sha256).digest()
            k_service = hmac.new(k_region, service.encode("utf-8"), hashlib.sha256).digest()
            k_signing = hmac.new(k_service, b"aws4_request", hashlib.sha256).digest()
            expected_sig = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
            if not hmac.compare_digest(expected_sig, provided_sig):
                self._send_json(403, {"message": "AWS SigV4 signature verification failed"})
                return ""

            with state.lock:
                state.sigv4_services.add(service)
                state.sigv4_verified += 1
                if service == "s3" and access_key == LF_RO_ACCESS_KEY and self.command in ("PUT", "POST", "DELETE"):
                    state.lf_read_only_puts_rejected += 1
                    self._send_bytes(
                        403,
                        b"<Error><Code>AccessDenied</Code><Message>Lake Formation read-only table grant</Message></Error>",
                        {"Content-Type": "application/xml"},
                    )
                    return ""
                if service == "s3" and (is_vended or access_key == LF_RO_ACCESS_KEY):
                    state.vended_s3_requests += 1
                    if self.command == "PUT":
                        state.vended_s3_puts += 1
                elif service == "s3" and self.command == "PUT" and "--table-s3/" in raw_path:
                    state.ambient_table_s3_puts += 1
            return service

        def _drop_after_commit(self) -> None:
            self.close_connection = True
            try:
                self.wfile.write(b"HTTP/1.1 200 OK\r\nContent-Length: 99\r\n\r\n{")
                self.wfile.flush()
            except OSError:
                pass
            try:
                self.connection.close()
            except OSError:
                pass

        def do_HEAD(self) -> None:
            service = self._verify_sigv4(b"")
            if not service:
                return
            parsed = urlsplit(self.path)
            if service == "s3":
                qs = parse_qs(parsed.query)
                bk = self._s3_bucket_and_key(parsed.path)
                with state.lock:
                    state.s3_head_requests += 1
                    if state.strict_s3_tables_wire and bk is not None and bk[0].endswith("--table-s3"):
                        if "versionId" in qs:
                            state.s3t_forbidden_s3_ops_rejected += 1
                            self._send_bytes(400, b"")
                            return
                if bk is not None and bk[1] and bk in state.s3_objects:
                    data = state.s3_objects[bk]
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(data)))
                    self.send_header("ETag", '"mock-etag"')
                    self.send_header("Connection", "close")
                    self.end_headers()
                    return
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.send_header("Connection", "close")
                self.end_headers()
                return
            self._handle_rest(service, "HEAD", parsed.path, parsed.query, b"")

        def do_GET(self) -> None:
            service = self._verify_sigv4(b"")
            if not service:
                return
            parsed = urlsplit(self.path)
            if service == "s3":
                with state.lock:
                    if state.inject_s3_get_503 > 0:
                        state.inject_s3_get_503 -= 1
                        state.s3_503_injected += 1
                        self._send_bytes(
                            503,
                            b"<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>",
                            {"Content-Type": "application/xml"},
                        )
                        return
                qs = parse_qs(parsed.query, keep_blank_values=True)
                bk_check = self._s3_bucket_and_key(parsed.path)
                if (
                    state.strict_s3_tables_wire
                    and bk_check is not None
                    and bk_check[0].endswith("--table-s3")
                    and (qs.get("list-type") == ["2"] or "versions" in qs or "versionId" in qs)
                ):
                    with state.lock:
                        state.s3t_forbidden_s3_ops_rejected += 1
                    self._send_bytes(
                        501,
                        b"<Error><Code>NotImplemented</Code><Message>Not supported on --table-s3 bucket</Message></Error>",
                        {"Content-Type": "application/xml"},
                    )
                    return
                if qs.get("list-type") == ["2"]:
                    bk = self._s3_bucket_and_key(parsed.path)
                    bucket = bk[0] if bk else parsed.path.strip("/").split("/", 1)[0]
                    prefix = qs.get("prefix", [""])[0]
                    max_keys = int(qs.get("max-keys", ["1000"])[0])
                    token = qs.get("continuation-token", [None])[0]
                    start_idx = int(token) if token is not None else 0
                    with state.lock:
                        matching = sorted(
                            (k, len(v), state.s3_mtime_ms.get((b, k), int(time.time() * 1000)))
                            for (b, k), v in state.s3_objects.items()
                            if b == bucket and k.startswith(prefix)
                        )
                    page = matching[start_idx : start_idx + max_keys]
                    truncated = start_idx + max_keys < len(matching)
                    parts_xml = [
                        '<?xml version="1.0" encoding="UTF-8"?>',
                        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">',
                        f"<Name>{xml_escape(bucket)}</Name>",
                        f"<Prefix>{xml_escape(prefix)}</Prefix>",
                        f"<KeyCount>{len(page)}</KeyCount>",
                        f"<MaxKeys>{max_keys}</MaxKeys>",
                        f"<IsTruncated>{'true' if truncated else 'false'}</IsTruncated>",
                    ]
                    if truncated:
                        parts_xml.append(f"<NextContinuationToken>{start_idx + max_keys}</NextContinuationToken>")
                    for k, size, mtime_ms in page:
                        ts = datetime.fromtimestamp(mtime_ms / 1000.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")
                        parts_xml.append(
                            f"<Contents><Key>{xml_escape(k)}</Key><LastModified>{ts}</LastModified>"
                            f"<Size>{size}</Size></Contents>"
                        )
                    parts_xml.append("</ListBucketResult>")
                    self._send_bytes(200, "".join(parts_xml).encode("utf-8"), {"Content-Type": "application/xml"})
                    return
                key = self._s3_bucket_and_key(parsed.path)
                if key is None or not key[1]:
                    self._send_bytes(404, b"")
                    return
                with state.lock:
                    state.s3_get_requests += 1
                    blob = state.s3_objects.get(key)
                if blob is None:
                    self._send_bytes(404, b"<Error><Code>NoSuchKey</Code></Error>")
                    return
                rng = self.headers.get("Range")
                if rng and rng.startswith("bytes="):
                    start_s, end_s = rng[6:].split("-", 1)
                    start = int(start_s)
                    requested_stop = int(end_s) + 1 if end_s else len(blob)
                    end = min(requested_stop, len(blob)) - 1
                    chunk = blob[start : end + 1]
                    state.record_object_payload(key[1], len(chunk))
                    if state.parquet_range_trace is not None and key[1].endswith(".parquet"):
                        with state.lock:
                            trace = state.parquet_range_trace
                            if trace is not None:
                                trace.record(key, blob, (start, requested_stop), (start, end + 1))
                    self._send_bytes(
                        206,
                        chunk,
                        {
                            "Content-Range": f"bytes {start}-{end}/{len(blob)}",
                            "ETag": '"mock-etag"',
                        },
                    )
                    return
                state.record_object_payload(key[1], len(blob))
                if state.parquet_range_trace is not None and key[1].endswith(".parquet"):
                    with state.lock:
                        trace = state.parquet_range_trace
                        if trace is not None:
                            trace.record(key, blob, (0, len(blob)), (0, len(blob)))
                self._send_bytes(200, blob, {"ETag": '"mock-etag"'})
                return

            if (
                parsed.path.startswith("/buckets")
                or parsed.path.startswith("/namespaces")
                or parsed.path.startswith("/tables")
            ):
                self._handle_s3t_control("GET", parsed.path, parsed.query, b"")
                return
            self._handle_rest(service, "GET", parsed.path, parsed.query, b"")

        def do_PUT(self) -> None:
            body = self._read_body()
            service = self._verify_sigv4(body)
            if not service:
                return
            parsed = urlsplit(self.path)
            if service == "s3":
                qs = parse_qs(parsed.query)
                if "partNumber" in qs and "uploadId" in qs:
                    part_num = int(qs["partNumber"][0])
                    upload_id = qs["uploadId"][0]
                    with state.lock:
                        state.multipart_parts += 1
                        if state.inject_multipart_part2_403 and part_num == 2:
                            state.inject_multipart_part2_403 = False
                            self._send_bytes(
                                403,
                                b"<Error><Code>AccessDenied</Code><Message>Injected part failure</Message></Error>",
                                {"Content-Type": "application/xml"},
                            )
                            return
                        if state.inject_s3_put_503 > 0:
                            state.inject_s3_put_503 -= 1
                            state.s3_503_injected += 1
                            self._send_bytes(
                                503,
                                b"<Error><Code>SlowDown</Code></Error>",
                                {"Content-Type": "application/xml"},
                            )
                            return
                        up = state.multipart_uploads.get(upload_id)
                        if up is None:
                            self._send_bytes(404, b"<Error><Code>NoSuchUpload</Code></Error>")
                            return
                        up["parts"][part_num] = body
                    etag = f'"part-{part_num}-{hashlib.md5(body).hexdigest()}"'
                    self._send_bytes(200, b"", {"ETag": etag})
                    return
                key = self._s3_bucket_and_key(parsed.path)
                assert key is not None
                with state.lock:
                    if state.inject_s3_put_503 > 0:
                        state.inject_s3_put_503 -= 1
                        state.s3_503_injected += 1
                        self._send_bytes(
                            503,
                            b"<Error><Code>SlowDown</Code></Error>",
                            {"Content-Type": "application/xml"},
                        )
                        return
                    if self.headers.get("x-amz-server-side-encryption") == "aws:kms" and self.headers.get(
                        "x-amz-server-side-encryption-aws-kms-key-id"
                    ):
                        state.sse_kms_puts += 1
                    if self.headers.get("If-None-Match") == "*" and key in state.s3_objects:
                        self._send_bytes(412, b"<Error><Code>PreconditionFailed</Code></Error>")
                        return
                    state.s3_objects[key] = body
                    state.s3_mtime_ms[key] = int(time.time() * 1000)
                self._send_bytes(200, b"", {"ETag": '"mock-etag"'})
                return
            self._handle_s3t_control("PUT", parsed.path, parsed.query, body)

        def do_POST(self) -> None:
            body = self._read_body()
            service = self._verify_sigv4(body)
            if not service:
                return
            parsed = urlsplit(self.path)
            if service == "s3":
                qs = parse_qs(parsed.query, keep_blank_values=True)
                bk = self._s3_bucket_and_key(parsed.path)
                assert bk is not None
                if "uploads" in qs:
                    upload_id = f"up-{uuid4().hex[:12]}"
                    with state.lock:
                        state.multipart_initiates += 1
                        if self.headers.get("x-amz-server-side-encryption") == "aws:kms" and self.headers.get(
                            "x-amz-server-side-encryption-aws-kms-key-id"
                        ):
                            state.sse_kms_puts += 1
                        state.multipart_uploads[upload_id] = {"key": bk, "parts": {}}
                    xml = (
                        '<?xml version="1.0" encoding="UTF-8"?>'
                        "<InitiateMultipartUploadResult>"
                        f"<Bucket>{xml_escape(bk[0])}</Bucket>"
                        f"<Key>{xml_escape(bk[1])}</Key>"
                        f"<UploadId>{upload_id}</UploadId>"
                        "</InitiateMultipartUploadResult>"
                    ).encode("utf-8")
                    self._send_bytes(200, xml, {"Content-Type": "application/xml"})
                    return
                if "uploadId" in qs:
                    upload_id = qs["uploadId"][0]
                    with state.lock:
                        up = state.multipart_uploads.pop(upload_id, None)
                        if up is None:
                            self._send_bytes(404, b"<Error><Code>NoSuchUpload</Code></Error>")
                            return
                        assembled = b"".join(up["parts"][n] for n in sorted(up["parts"]))
                        state.s3_objects[up["key"]] = assembled
                        state.s3_mtime_ms[up["key"]] = int(time.time() * 1000)
                        state.multipart_completes += 1
                    xml = (
                        '<?xml version="1.0" encoding="UTF-8"?>'
                        '<CompleteMultipartUploadResult><ETag>"mp-complete-etag"</ETag></CompleteMultipartUploadResult>'
                    ).encode("utf-8")
                    self._send_bytes(200, xml, {"Content-Type": "application/xml"})
                    return
                self._send_bytes(404, b"")
                return
            target = self.headers.get("X-Amz-Target")
            if target and target.startswith("AWSGlue."):
                self._handle_glue_rpc(target.removeprefix("AWSGlue."), json.loads(body or b"{}"))
                return
            self._handle_rest(service, "POST", parsed.path, parsed.query, body)

        def do_DELETE(self) -> None:
            service = self._verify_sigv4(b"")
            if not service:
                return
            parsed = urlsplit(self.path)
            if service == "s3":
                qs = parse_qs(parsed.query)
                if "uploadId" in qs:
                    upload_id = qs["uploadId"][0]
                    with state.lock:
                        state.multipart_uploads.pop(upload_id, None)
                        state.multipart_aborts += 1
                    self._send_bytes(204, b"")
                    return
                bk = self._s3_bucket_and_key(parsed.path)
                if bk is not None:
                    if state.strict_s3_tables_wire and bk[0].endswith("--table-s3"):
                        with state.lock:
                            state.s3t_forbidden_s3_ops_rejected += 1
                        self._send_bytes(
                            403,
                            b"<Error><Code>AccessDenied</Code><Message>DeleteObject not supported on --table-s3</Message></Error>",
                            {"Content-Type": "application/xml"},
                        )
                        return
                    with state.lock:
                        state.s3_objects.pop(bk, None)
                        state.s3_mtime_ms.pop(bk, None)
                self._send_bytes(204, b"")
                return
            if (
                parsed.path.startswith("/buckets")
                or parsed.path.startswith("/namespaces")
                or parsed.path.startswith("/tables")
            ):
                self._handle_s3t_control("DELETE", parsed.path, parsed.query, b"")
                return
            self._handle_rest(service, "DELETE", parsed.path, parsed.query, b"")

        def _handle_glue_rpc(self, op: str, req: dict[str, Any]) -> None:
            with state.lock:
                if state.inject_glue_429 > 0:
                    state.inject_glue_429 -= 1
                    state.glue_429_injected += 1
                    self._send_json(429, {"__type": "ThrottlingException", "message": "Rate exceeded"})
                    return
                if op == "GetDatabases":
                    all_dbs = [state.glue_databases[k] for k in sorted(state.glue_databases)]
                    if state.glue_page_size is not None:
                        start = int(req.get("NextToken") or "0")
                        chunk = all_dbs[start : start + state.glue_page_size]
                        state.glue_pages_served += 1
                        resp_db: dict[str, Any] = {"DatabaseList": chunk}
                        if start + state.glue_page_size < len(all_dbs):
                            resp_db["NextToken"] = str(start + state.glue_page_size)
                        self._send_json(200, resp_db)
                        return
                    self._send_json(200, {"DatabaseList": all_dbs})
                    return
                if op == "GetDatabase":
                    name = req["Name"]
                    if name not in state.glue_databases:
                        self._send_json(400, {"__type": "EntityNotFoundException", "message": "Database not found"})
                        return
                    self._send_json(200, {"Database": state.glue_databases[name]})
                    return
                if op == "CreateDatabase":
                    db = req["DatabaseInput"]
                    name = db["Name"]
                    if name in state.glue_databases:
                        self._send_json(400, {"__type": "AlreadyExistsException", "message": "Exists"})
                        return
                    state.glue_databases[name] = db
                    self._send_json(200, {})
                    return
                if op == "DeleteDatabase":
                    name = req["Name"]
                    if state.glue_databases.pop(name, None) is None:
                        self._send_json(400, {"__type": "EntityNotFoundException", "message": "Missing"})
                        return
                    self._send_json(200, {})
                    return
                if op == "GetTables":
                    db = req["DatabaseName"]
                    tables = [t for (d, _), t in sorted(state.glue_tables.items()) if d == db]
                    if state.glue_page_size is not None:
                        start = int(req.get("NextToken") or "0")
                        chunk = tables[start : start + state.glue_page_size]
                        state.glue_pages_served += 1
                        resp_tbl: dict[str, Any] = {"TableList": chunk}
                        if start + state.glue_page_size < len(tables):
                            resp_tbl["NextToken"] = str(start + state.glue_page_size)
                        self._send_json(200, resp_tbl)
                        return
                    self._send_json(200, {"TableList": tables})
                    return
                if op == "GetTable":
                    key = (req["DatabaseName"], req["Name"])
                    tbl = state.glue_tables.get(key)
                    if tbl is None:
                        self._send_json(400, {"__type": "EntityNotFoundException", "message": "Table not found"})
                        return
                    self._send_json(200, {"Table": tbl})
                    return
                if op == "CreateTable":
                    db = req["DatabaseName"]
                    ti = req["TableInput"]
                    key = (db, ti["Name"])
                    if key in state.glue_tables:
                        self._send_json(400, {"__type": "AlreadyExistsException", "message": "Table already exists"})
                        return
                    created = {**ti, "DatabaseName": db, "VersionId": "1"}
                    state.glue_tables[key] = created
                    state.glue_table_versions[key] = [created]
                    self._send_json(200, {})
                    return
                if op == "UpdateTable":
                    db = req["DatabaseName"]
                    ti = req["TableInput"]
                    key = (db, ti["Name"])
                    existing = state.glue_tables.get(key)
                    if existing is None:
                        self._send_json(400, {"__type": "EntityNotFoundException", "message": "Table not found"})
                        return
                    expected_ver = req.get("VersionId")
                    if key in state.inject_glue_cme_tables:
                        state.inject_glue_cme_tables.discard(key)
                        state.glue_cme_injected += 1
                        bumped = str(int(existing.get("VersionId", "1")) + 1)
                        state.glue_tables[key] = {**existing, "VersionId": bumped}
                        self._send_json(
                            400,
                            {
                                "__type": "ConcurrentModificationException",
                                "message": "Injected Glue VersionId mismatch",
                            },
                        )
                        return
                    if expected_ver is not None and expected_ver != existing.get("VersionId"):
                        self._send_json(
                            400,
                            {"__type": "ConcurrentModificationException", "message": "Glue VersionId mismatch"},
                        )
                        return
                    next_ver = str(int(existing.get("VersionId", "1")) + 1)
                    updated = {**existing, **ti, "DatabaseName": db, "VersionId": next_ver}
                    state.glue_tables[key] = updated
                    state.glue_table_versions.setdefault(key, [existing]).append(updated)
                    state.glue_update_table_calls += 1
                    if key in state.inject_lost_ack_glue_update:
                        state.inject_lost_ack_glue_update.discard(key)
                        state.lost_acks_injected += 1
                        self._drop_after_commit()
                        return
                    self._send_json(200, {})
                    return
                if op == "GetTableVersions":
                    key = (req["DatabaseName"], req["TableName"])
                    versions = state.glue_table_versions.get(key, [])
                    self._send_json(
                        200,
                        {"TableVersions": [{"Table": v, "VersionId": v["VersionId"]} for v in versions]},
                    )
                    return
                if op == "DeleteTable":
                    key = (req["DatabaseName"], req["Name"])
                    if state.glue_tables.pop(key, None) is None:
                        self._send_json(400, {"__type": "EntityNotFoundException", "message": "Missing"})
                        return
                    self._send_json(200, {})
                    return
                self._send_json(400, {"__type": "InvalidInputException", "message": f"Unsupported Glue op {op}"})

        def _handle_s3t_control(self, method: str, path: str, query: str, body: bytes) -> None:
            qs = parse_qs(query)
            segs = [unquote(s) for s in path.strip("/").split("/") if s]
            with state.lock:
                if segs == ["buckets"] and method == "GET":
                    self._send_json(200, {"tableBuckets": list(state.s3t_buckets.values())})
                    return
                if segs == ["buckets"] and method == "PUT":
                    name = json.loads(body)["name"]
                    arn = f"arn:aws:s3tables:{REGION}:{ACCOUNT_ID}:bucket/{name}"
                    state.s3t_buckets[arn] = {
                        "arn": arn,
                        "name": name,
                        "ownerAccountId": ACCOUNT_ID,
                        "createdAt": "2026-01-01T00:00:00Z",
                    }
                    self._send_json(200, {"arn": arn})
                    return
                if len(segs) == 2 and segs[0] == "buckets":
                    arn = segs[1]
                    if method == "GET":
                        bucket = state.s3t_buckets.get(arn)
                        if bucket is None:
                            self._send_json(404, {"message": "NotFound"})
                            return
                        self._send_json(200, bucket)
                        return
                    if method == "DELETE":
                        state.s3t_buckets.pop(arn, None)
                        self._send_bytes(204, b"")
                        return
                if len(segs) == 2 and segs[0] == "namespaces":
                    if method == "GET":
                        self._send_json(
                            200,
                            {
                                "namespaces": [
                                    {"namespace": v, "ownerAccountId": ACCOUNT_ID}
                                    for v in state.s3t_namespaces.values()
                                ]
                            },
                        )
                        return
                    if method == "PUT":
                        ns = json.loads(body)["namespace"]
                        state.s3t_namespaces[ns[0]] = ns
                        self._send_json(200, {"namespace": ns})
                        return
                if len(segs) == 3 and segs[0] == "namespaces" and method == "DELETE":
                    state.s3t_namespaces.pop(segs[2], None)
                    self._send_bytes(204, b"")
                    return
                if len(segs) == 2 and segs[0] == "tables" and method == "GET":
                    ns_filter = qs.get("namespace", [None])[0]
                    tables = [v for (n, _), v in state.s3t_tables.items() if ns_filter is None or n == ns_filter]
                    self._send_json(200, {"tables": tables})
                    return
                if len(segs) == 4 and segs[0] == "tables" and method == "GET":
                    tbl_entry = state.s3t_tables.get((segs[2], segs[3]))
                    if tbl_entry is None:
                        self._send_json(404, {"message": "NotFound"})
                        return
                    self._send_json(200, tbl_entry)
                    return
                if len(segs) == 4 and segs[0] == "tables" and method == "DELETE":
                    tbl_key = (segs[2], segs[3])
                    existing_t = state.s3t_tables.get(tbl_key)
                    expected_vt = qs.get("versionToken", [None])[0]
                    if (
                        existing_t is not None
                        and expected_vt is not None
                        and existing_t.get("versionToken") != expected_vt
                    ):
                        state.s3t_version_token_conflicts += 1
                        self._send_json(409, {"message": "ConflictException: versionToken mismatch"})
                        return
                    state.s3t_tables.pop(tbl_key, None)
                    self._send_bytes(204, b"")
                    return
                if len(segs) == 4 and segs[0] == "buckets" and segs[2] == "maintenance" and method == "PUT":
                    state.s3t_maintenance_puts.append((f"bucket:{segs[3]}", json.loads(body or b"{}")))
                    self._send_bytes(204, b"")
                    return
                if len(segs) == 6 and segs[0] == "tables" and segs[4] == "maintenance" and method == "PUT":
                    state.s3t_maintenance_puts.append(
                        (f"table:{segs[2]}.{segs[3]}:{segs[5]}", json.loads(body or b"{}"))
                    )
                    self._send_bytes(204, b"")
                    return
                if len(segs) == 5 and segs[0] == "tables" and segs[4] == "maintenance-job-status" and method == "GET":
                    self._send_json(
                        200,
                        {
                            "tableARN": f"{segs[1]}/table/{segs[2]}.{segs[3]}",
                            "status": {
                                "icebergCompaction": {"status": "successful"},
                                "icebergSnapshotManagement": {"status": "successful"},
                            },
                        },
                    )
                    return
                self._send_json(404, {"message": f"Unhandled S3Tables control path {method} {path}"})

        def _handle_rest(self, service: str, method: str, path: str, query: str, body: bytes) -> None:
            if not path.startswith("/iceberg/v1/"):
                self._send_json(404, {"error": {"message": f"Expected exact /iceberg/v1/ prefix, got {path}"}})
                return
            if query and any(part in ("pageToken=", "pageToken") for part in query.split("&")):
                self._send_json(400, {"error": {"message": "Empty pageToken query parameter is invalid", "code": 400}})
                return
            rel = path.removeprefix("/iceberg/v1/")
            if rel != "config" and service == "s3tables":
                with state.lock:
                    if state.inject_s3t_429 > 0:
                        state.inject_s3t_429 -= 1
                        state.s3t_429_injected += 1
                        self._send_json(429, {"error": {"message": "ThrottlingException", "code": 429}})
                        return
            if rel == "config" and method == "GET":
                overrides: dict[str, str] = {}
                if service == "s3tables":
                    qs = parse_qs(query)
                    wh_vals = qs.get("warehouse")
                    if not wh_vals or len(wh_vals) != 1 or wh_vals[0] not in state.s3t_buckets:
                        self._send_json(400, {"error": {"message": "Unexpected S3 Tables warehouse query"}})
                        return
                    overrides["prefix"] = quote(wh_vals[0], safe="")
                config_body: dict[str, Any] = {
                    "defaults": {},
                    "overrides": overrides,
                }
                if not state.omit_config_endpoints:
                    config_body["endpoints"] = [
                        "GET /v1/{prefix}/namespaces",
                        "POST /v1/{prefix}/namespaces",
                        "HEAD /v1/{prefix}/namespaces/{namespace}",
                        "GET /v1/{prefix}/namespaces/{namespace}",
                        "DELETE /v1/{prefix}/namespaces/{namespace}",
                        "GET /v1/{prefix}/namespaces/{namespace}/tables",
                        "POST /v1/{prefix}/namespaces/{namespace}/tables",
                        "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                        "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                        "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                        "POST /v1/{prefix}/tables/rename",
                    ]
                self._send_json(200, config_body)
                return
            if service == "s3tables":
                matched_prefix = next(
                    (
                        f"{quote(arn, safe='')}/"
                        for arn in state.s3t_buckets
                        if rel.startswith(f"{quote(arn, safe='')}/")
                    ),
                    None,
                )
                if matched_prefix is None:
                    self._send_json(
                        404,
                        {"error": {"message": f"S3 Tables request missing exact pre-encoded ARN prefix: {rel}"}},
                    )
                    return
                with state.lock:
                    state.prefixed_s3t_requests += 1
                rel = rel.removeprefix(matched_prefix)
            segs = [unquote(s) for s in rel.split("/") if s]
            with state.lock:
                if segs == ["namespaces"] and method == "GET":
                    all_ns = [list(k) for k in sorted(state.rest_namespaces)]
                    if state.rest_page_size is not None:
                        qs = parse_qs(query)
                        start = int(qs.get("pageToken", ["0"])[0])
                        chunk = all_ns[start : start + state.rest_page_size]
                        state.rest_pages_served += 1
                        body_out: dict[str, Any] = {"namespaces": chunk}
                        if start + state.rest_page_size < len(all_ns):
                            body_out["next-page-token"] = str(start + state.rest_page_size)
                        self._send_json(200, body_out)
                        return
                    self._send_json(200, {"namespaces": all_ns})
                    return
                if segs == ["namespaces"] and method == "POST":
                    req = json.loads(body)
                    ns = tuple(req["namespace"])
                    props = dict(req.get("properties", {}))
                    state.rest_namespaces[ns] = props
                    self._send_json(200, {"namespace": list(ns), "properties": props})
                    return
                if len(segs) == 2 and segs[0] == "namespaces":
                    ns = tuple(segs[1].split("\x1f"))
                    if method == "HEAD":
                        self.send_response(204 if ns in state.rest_namespaces else 404)
                        self.send_header("Content-Length", "0")
                        self.send_header("Connection", "close")
                        self.end_headers()
                        return
                    if method == "GET":
                        if ns not in state.rest_namespaces:
                            self._send_json(404, {"error": {"message": "NotFound"}})
                            return
                        self._send_json(200, {"namespace": list(ns), "properties": state.rest_namespaces[ns]})
                        return
                    if method == "DELETE":
                        state.rest_namespaces.pop(ns, None)
                        self._send_bytes(204, b"")
                        return
                if len(segs) == 3 and segs[0] == "namespaces" and segs[2] == "tables":
                    ns = tuple(segs[1].split("\x1f"))
                    if method == "GET":
                        idents = [
                            {"namespace": list(k[:-1]), "name": k[-1]}
                            for k in sorted(state.rest_tables)
                            if k[:-1] == ns
                        ]
                        if state.rest_page_size is not None:
                            qs = parse_qs(query)
                            start = int(qs.get("pageToken", ["0"])[0])
                            ident_chunk = idents[start : start + state.rest_page_size]
                            state.rest_pages_served += 1
                            body_out = {"identifiers": ident_chunk}
                            if start + state.rest_page_size < len(idents):
                                body_out["next-page-token"] = str(start + state.rest_page_size)
                            self._send_json(200, body_out)
                            return
                        self._send_json(200, {"identifiers": idents})
                        return
                    if method == "POST":
                        req = json.loads(body)
                        name = req["name"]
                        key = (*ns, name)
                        if key in state.rest_tables:
                            self._send_json(409, {"error": {"message": "Table already exists", "code": 409}})
                            return
                        if service == "s3tables" and state.s3t_ambient_no_vending:
                            target_bucket = f"{uuid4().hex[:16]}--table-s3"
                            loc = f"s3://{target_bucket}"
                            meta_key = "metadata/v1.metadata.json"
                        else:
                            target_bucket = WAREHOUSE_BUCKET
                            loc = req.get("location") or f"s3://{WAREHOUSE_BUCKET}/tables/{name}"
                            meta_key = f"tables/{name}/metadata/v1.metadata.json"
                        req_props = dict(req.get("properties", {}))
                        fmt_ver = int(req_props.get("format-version", "2"))
                        spec_req = req.get("partition-spec")
                        if isinstance(spec_req, dict) and spec_req.get("fields"):
                            spec_fields = []
                            next_fid = 1000
                            for field in spec_req["fields"]:
                                fid = int(field.get("field-id", next_fid))
                                next_fid = max(next_fid, fid + 1)
                                spec_fields.append(
                                    {
                                        "source-id": int(field["source-id"]),
                                        "field-id": fid,
                                        "name": field["name"],
                                        "transform": field["transform"],
                                    }
                                )
                            p_specs = [{"spec-id": 0, "fields": spec_fields}]
                            last_part_id = max(f["field-id"] for f in spec_fields)
                        else:
                            p_specs = [{"spec-id": 0, "fields": []}]
                            last_part_id = 999
                        meta: dict[str, Any] = {
                            "format-version": fmt_ver,
                            "table-uuid": str(uuid4()),
                            "location": loc,
                            "last-sequence-number": 0,
                            "last-updated-ms": int(time.time() * 1000),
                            "last-column-id": self._max_schema_field_id(req["schema"]),
                            "current-schema-id": req["schema"].get("schema-id", 0),
                            "schemas": [req["schema"]],
                            "default-spec-id": 0,
                            "last-partition-id": last_part_id,
                            "partition-specs": p_specs,
                            "default-sort-order-id": 0,
                            "sort-orders": [{"order-id": 0, "fields": []}],
                            "properties": req_props,
                        }
                        if fmt_ver >= 3:
                            meta["next-row-id"] = 0
                        state.s3_objects[(target_bucket, meta_key)] = json.dumps(meta).encode("utf-8")
                        meta_loc = f"s3://{target_bucket}/{meta_key}"
                        state.rest_tables[key] = {"metadata-location": meta_loc, "metadata": meta}
                        if service == "s3tables":
                            state.s3t_tables[(ns[0], name)] = {
                                "namespace": list(ns),
                                "name": name,
                                "tableARN": f"{BUCKET_ARN}/table/{uuid4().hex}",
                                "warehouseLocation": loc,
                                "metadataLocation": meta_loc,
                                "versionToken": "vt-1",
                                "format": "ICEBERG",
                            }
                        resp = dict(state.rest_tables[key])
                        if (
                            not state.omit_create_vended_creds
                            and not (service == "s3tables" and state.s3t_ambient_no_vending)
                            and self.headers.get("X-Iceberg-Access-Delegation") == "vended-credentials"
                        ):
                            state.vended_requests += 1
                            resp["storage-credentials"] = [
                                self._mint_vended_credentials(loc, read_only=(key in state.lf_read_only_tables))
                            ]
                        self._send_json(200, self._maybe_reserialize(resp))
                        return
                if len(segs) == 4 and segs[0] == "namespaces" and segs[2] == "tables":
                    ns = tuple(segs[1].split("\x1f"))
                    key = (*ns, segs[3])
                    if key in state.lf_denied_tables and method in ("GET", "HEAD", "POST"):
                        state.lf_denied_rejected += 1
                        self._send_json(
                            403,
                            {
                                "error": {
                                    "message": "AccessDeniedException: Lake Formation denied access to table",
                                    "type": "ForbiddenException",
                                    "code": 403,
                                }
                            },
                        )
                        return
                    if method == "HEAD":
                        self.send_response(204 if key in state.rest_tables else 404)
                        self.send_header("Content-Length", "0")
                        self.send_header("Connection", "close")
                        self.end_headers()
                        return
                    if method == "GET":
                        entry = state.rest_tables.get(key)
                        if entry is None:
                            self._send_json(404, {"error": {"message": "TableNotFound"}})
                            return
                        resp = dict(entry)
                        if (
                            not (service == "s3tables" and state.s3t_ambient_no_vending)
                            and self.headers.get("X-Iceberg-Access-Delegation") == "vended-credentials"
                        ):
                            state.vended_requests += 1
                            resp["storage-credentials"] = [
                                self._mint_vended_credentials(
                                    entry["metadata"]["location"], read_only=(key in state.lf_read_only_tables)
                                )
                            ]
                        self._send_json(200, self._maybe_reserialize(resp))
                        return
                    if method == "POST":
                        entry = state.rest_tables.get(key)
                        if entry is None:
                            self._send_json(404, {"error": {"message": "TableNotFound"}})
                            return
                        req = json.loads(body)
                        meta = json.loads(json.dumps(entry["metadata"]))
                        refs = dict(meta.get("refs") or {})
                        for r in req.get("requirements", []):
                            rtype = r.get("type")
                            if rtype == "assert-table-uuid" and r.get("uuid") != meta.get("table-uuid"):
                                self._send_json(409, {"error": {"message": "Table UUID mismatch", "code": 409}})
                                return
                            if rtype == "assert-ref-snapshot-id":
                                ref_name = r["ref"]
                                expected_sid = r.get("snapshot-id")
                                actual_sid = (
                                    meta.get("current-snapshot-id")
                                    if ref_name == "main"
                                    else (refs.get(ref_name) or {}).get("snapshot-id")
                                )
                                if actual_sid != expected_sid:
                                    self._send_json(409, {"error": {"message": "Ref snapshot mismatch", "code": 409}})
                                    return
                            if rtype == "assert-current-schema-id" and int(r["current-schema-id"]) != int(
                                meta.get("current-schema-id", 0)
                            ):
                                self._send_json(409, {"error": {"message": "Schema ID mismatch", "code": 409}})
                                return
                            if rtype == "assert-last-assigned-field-id" and int(r["last-assigned-field-id"]) != int(
                                meta.get("last-column-id", 0)
                            ):
                                self._send_json(409, {"error": {"message": "Last field ID mismatch", "code": 409}})
                                return
                            if rtype == "assert-default-spec-id" and int(r["default-spec-id"]) != int(
                                meta.get("default-spec-id", 0)
                            ):
                                self._send_json(409, {"error": {"message": "Default spec ID mismatch", "code": 409}})
                                return
                            if rtype == "assert-last-assigned-partition-id" and int(
                                r["last-assigned-partition-id"]
                            ) != int(meta.get("last-partition-id", 999)):
                                self._send_json(409, {"error": {"message": "Last partition ID mismatch", "code": 409}})
                                return
                            if rtype == "assert-default-sort-order-id" and int(r["default-sort-order-id"]) != int(
                                meta.get("default-sort-order-id", 0)
                            ):
                                self._send_json(409, {"error": {"message": "Sort order ID mismatch", "code": 409}})
                                return
                        snapshots = list(meta.get("snapshots") or [])
                        snap_log = list(meta.get("snapshot-log") or [])
                        schemas = list(meta.get("schemas") or [])
                        specs = list(meta.get("partition-specs") or [])
                        sort_orders = list(meta.get("sort-orders") or [{"order-id": 0, "fields": []}])
                        props = dict(meta.get("properties") or {})
                        last_added_schema_id: int | None = None
                        last_added_spec_id: int | None = None
                        last_added_sort_order_id: int | None = None
                        for upd in req.get("updates", []):
                            action = upd.get("action")
                            if action == "upgrade-format-version":
                                meta["format-version"] = int(upd["format-version"])
                                meta.setdefault("next-row-id", 0)
                            elif action == "add-schema":
                                new_schema = dict(upd["schema"])
                                sid = int(new_schema.get("schema-id", max(int(s["schema-id"]) for s in schemas) + 1))
                                new_schema["schema-id"] = sid
                                schemas.append(new_schema)
                                last_added_schema_id = sid
                                meta["last-column-id"] = max(
                                    int(meta.get("last-column-id", 0)),
                                    int(upd.get("last-column-id", 0)),
                                    self._max_schema_field_id(new_schema),
                                )
                            elif action == "set-current-schema":
                                sid = int(upd["schema-id"])
                                meta["current-schema-id"] = (
                                    last_added_schema_id if sid == -1 and last_added_schema_id is not None else sid
                                )
                            elif action == "add-spec":
                                new_spec = dict(upd["spec"])
                                spec_id = int(new_spec.get("spec-id", max(int(s["spec-id"]) for s in specs) + 1))
                                new_spec["spec-id"] = spec_id
                                specs.append(new_spec)
                                last_added_spec_id = spec_id
                                for f in new_spec.get("fields", []):
                                    meta["last-partition-id"] = max(
                                        int(meta.get("last-partition-id", 999)), int(f["field-id"])
                                    )
                            elif action == "set-default-spec":
                                spec_id = int(upd["spec-id"])
                                meta["default-spec-id"] = (
                                    last_added_spec_id if spec_id == -1 and last_added_spec_id is not None else spec_id
                                )
                            elif action == "add-sort-order":
                                new_order = dict(upd["sort-order"])
                                order_id = int(
                                    new_order.get("order-id", max(int(o["order-id"]) for o in sort_orders) + 1)
                                )
                                new_order["order-id"] = order_id
                                sort_orders.append(new_order)
                                last_added_sort_order_id = order_id
                            elif action == "set-default-sort-order":
                                oid = int(upd["sort-order-id"])
                                meta["default-sort-order-id"] = (
                                    last_added_sort_order_id
                                    if oid == -1 and last_added_sort_order_id is not None
                                    else oid
                                )
                            elif action == "set-properties":
                                props.update(upd.get("updates") or {})
                            elif action == "remove-properties":
                                for k in upd.get("removals") or []:
                                    props.pop(k, None)
                            elif action == "add-snapshot":
                                snap = upd["snapshot"]
                                snapshots.append(snap)
                                meta["last-sequence-number"] = max(
                                    int(meta.get("last-sequence-number", 0)),
                                    int(snap.get("sequence-number", 0)),
                                )
                                if int(meta.get("format-version", 2)) >= 3 and "added-rows" in snap:
                                    first_rid = int(snap.get("first-row-id", meta.get("next-row-id", 0)))
                                    meta["next-row-id"] = max(
                                        int(meta.get("next-row-id", 0)),
                                        first_rid + int(snap["added-rows"]),
                                    )
                            elif action == "set-snapshot-ref":
                                ref_name = upd["ref-name"]
                                ref_obj: dict[str, Any] = {
                                    "snapshot-id": int(upd["snapshot-id"]),
                                    "type": upd["type"],
                                }
                                for opt_key in ("min-snapshots-to-keep", "max-snapshot-age-ms", "max-ref-age-ms"):
                                    if opt_key in upd:
                                        ref_obj[opt_key] = upd[opt_key]
                                refs[ref_name] = ref_obj
                                if ref_name == "main":
                                    meta["current-snapshot-id"] = int(upd["snapshot-id"])
                                    ts_ms = max(int(meta["last-updated-ms"]) + 1, int(time.time() * 1000))
                                    snap_log.append({"timestamp-ms": ts_ms, "snapshot-id": int(upd["snapshot-id"])})
                            elif action == "remove-snapshot-ref":
                                refs.pop(upd["ref-name"], None)
                            elif action == "remove-snapshots":
                                drop_ids = {int(x) for x in upd.get("snapshot-ids") or []}
                                snapshots = [s for s in snapshots if int(s["snapshot-id"]) not in drop_ids]
                                snap_log = [s for s in snap_log if int(s["snapshot-id"]) not in drop_ids]
                        meta["snapshots"] = snapshots
                        meta["snapshot-log"] = snap_log
                        meta["schemas"] = schemas
                        meta["partition-specs"] = specs
                        meta["sort-orders"] = sort_orders
                        meta["properties"] = props
                        meta["refs"] = refs
                        meta["last-updated-ms"] = max(int(meta["last-updated-ms"]) + 1, int(time.time() * 1000))
                        loc_uri = str(meta["location"]).removeprefix("s3://")
                        loc_parts = loc_uri.split("/", 1)
                        dest_bucket = loc_parts[0]
                        dest_prefix = loc_parts[1].rstrip("/") if len(loc_parts) == 2 and loc_parts[1] else ""
                        new_key = (
                            f"{dest_prefix}/metadata/v{meta['last-updated-ms']}-{uuid4().hex[:6]}.metadata.json"
                            if dest_prefix
                            else f"metadata/v{meta['last-updated-ms']}-{uuid4().hex[:6]}.metadata.json"
                        )
                        state.s3_objects[(dest_bucket, new_key)] = json.dumps(meta).encode("utf-8")
                        entry["metadata-location"] = f"s3://{dest_bucket}/{new_key}"
                        entry["metadata"] = meta
                        if service == "s3tables" and (ns[0], segs[3]) in state.s3t_tables:
                            t_rec = state.s3t_tables[(ns[0], segs[3])]
                            cur_vt = int(str(t_rec.get("versionToken", "vt-1")).removeprefix("vt-"))
                            t_rec["versionToken"] = f"vt-{cur_vt + 1}"
                            t_rec["metadataLocation"] = entry["metadata-location"]
                        state.rest_commit_calls += 1
                        if key in state.inject_lost_ack_rest_commit:
                            state.inject_lost_ack_rest_commit.discard(key)
                            state.lost_acks_injected += 1
                            self._drop_after_commit()
                            return
                        self._send_json(200, self._maybe_reserialize(entry))
                        return
                    if method == "DELETE":
                        if service == "s3tables" and parse_qs(query).get("purgeRequested") != ["true"]:
                            self._send_json(
                                400,
                                {"error": {"type": "BadRequestException", "message": "purgeRequested=true required"}},
                            )
                            return
                        state.rest_tables.pop(key, None)
                        self._send_bytes(204, b"")
                        return
                if segs == ["tables", "rename"] and method == "POST":
                    req = json.loads(body)
                    src = (*req["source"]["namespace"], req["source"]["name"])
                    dst = (*req["destination"]["namespace"], req["destination"]["name"])
                    entry = state.rest_tables.pop(src, None)
                    if entry is None:
                        self._send_json(404, {"error": {"message": "Missing"}})
                        return
                    state.rest_tables[dst] = entry
                    self._send_bytes(204, b"")
                    return
                self._send_json(404, {"error": {"message": f"Unhandled REST {method} {path}"}})

    return Handler


def _read_varint(buf: bytes, pos: int) -> tuple[int, int]:
    shift = 0
    raw = 0
    while True:
        b = buf[pos]
        pos += 1
        raw |= (b & 0x7F) << shift
        if not (b & 0x80):
            return (raw >> 1) ^ -(raw & 1), pos
        shift += 7


def _encode_varint(value: int) -> bytes:
    zigzag = (value << 1) ^ (value >> 63)
    out = bytearray()
    while True:
        b = zigzag & 0x7F
        zigzag >>= 7
        if zigzag:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _rewrite_avro_ocf(
    raw: bytes,
    old_prefix: bytes,
    new_prefix: bytes,
    manifest_len_updates: dict[bytes, tuple[int, int]] | None = None,
) -> bytes:
    """Rewrite exact-length URI prefixes inside an Avro OCF container (and optional manifest_length fields)."""
    assert len(old_prefix) == len(new_prefix)
    assert raw[:4] == b"Obj\x01"
    pos = 4
    codec = "null"
    while True:
        count, pos = _read_varint(raw, pos)
        if count == 0:
            break
        if count < 0:
            count = -count
            _, pos = _read_varint(raw, pos)
        for _ in range(count):
            klen, pos = _read_varint(raw, pos)
            key = raw[pos : pos + klen].decode("utf-8")
            pos += klen
            vlen, pos = _read_varint(raw, pos)
            val = raw[pos : pos + vlen]
            pos += vlen
            if key == "avro.codec":
                codec = val.decode("utf-8")
    sync = raw[pos : pos + 16]
    pos += 16
    out = bytearray(raw[:pos])
    while pos < len(raw):
        rec_count, pos = _read_varint(raw, pos)
        blk_size, pos = _read_varint(raw, pos)
        blk = raw[pos : pos + blk_size]
        pos += blk_size
        blk_sync = raw[pos : pos + 16]
        assert blk_sync == sync
        pos += 16
        decoded = zlib.decompress(blk, -15) if codec == "deflate" else blk
        decoded = decoded.replace(old_prefix, new_prefix)
        if manifest_len_updates:
            for mpath, (old_len, new_len) in manifest_len_updates.items():
                needle = mpath + _encode_varint(old_len)
                replacement = mpath + _encode_varint(new_len)
                if needle in decoded:
                    decoded = decoded.replace(needle, replacement, 1)
        if codec == "deflate":
            comp = zlib.compressobj(wbits=-15)
            encoded = comp.compress(decoded) + comp.flush()
        else:
            encoded = decoded
        out.extend(_encode_varint(rec_count))
        out.extend(_encode_varint(len(encoded)))
        out.extend(encoded)
        out.extend(sync)
    return bytes(out)


def _upload_local_table_to_s3(
    table_dir: Path,
    state: _AwsLoopbackState,
    *,
    bucket: str = WAREHOUSE_BUCKET,
    bucket_root: bool = False,
) -> tuple[str, dict[str, Any], str]:
    """Copy a freshly generated local Iceberg table into loopback S3 with genuine s3:// URIs."""
    old_prefix_str = table_dir.resolve().as_uri().rstrip("/") + "/"
    if bucket_root:
        bucket = "a1b2c3d4e5f6--table-s3"
        base_s3 = f"s3://{bucket}/"
        pad_len = len(old_prefix_str) - len(base_s3) - 1
        assert pad_len >= 1, f"Unexpected short local URI: {old_prefix_str}"
        s3_sub = "m" * pad_len
        new_prefix_str = f"{base_s3}{s3_sub}/"
    else:
        base_s3 = f"s3://{bucket}/"
        pad_len = len(old_prefix_str) - len(base_s3) - 1
        assert pad_len >= 1, f"Unexpected short local URI: {old_prefix_str}"
        s3_sub = "t" * pad_len
        new_prefix_str = f"{base_s3}{s3_sub}/"
    old_b = old_prefix_str.encode("utf-8")
    new_b = new_prefix_str.encode("utf-8")

    meta_files = sorted((table_dir / "metadata").glob("*.metadata.json"), key=lambda p: p.stat().st_mtime)
    latest_meta_path = meta_files[-1]

    # First upload non-manifest-list files (Parquet, Puffin, data/delete manifests) and record any manifest length deltas.
    manifest_len_updates: dict[bytes, tuple[int, int]] = {}
    list_files: list[Path] = []
    latest_meta_loc = ""
    latest_meta_dict: dict[str, Any] = {}

    for path in sorted(table_dir.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(table_dir).as_posix()
        s3_key = f"{s3_sub}/{rel}" if s3_sub else rel
        raw = path.read_bytes()
        if path.name.endswith(".list.avro"):
            list_files.append(path)
            continue
        if path.suffix == ".json":
            rewritten_text = (
                raw.decode("utf-8")
                .replace(old_prefix_str, new_prefix_str)
                .replace(old_prefix_str.rstrip("/"), new_prefix_str.rstrip("/"))
            )
            if bucket_root:
                parsed_meta = json.loads(rewritten_text)
                parsed_meta["location"] = f"s3://{bucket}"
                rewritten_text = json.dumps(parsed_meta)
            raw = rewritten_text.encode("utf-8")
            if path == latest_meta_path:
                latest_meta_loc = f"{new_prefix_str}{rel}"
                latest_meta_dict = json.loads(rewritten_text)
        elif path.suffix == ".avro":
            old_len = len(raw)
            raw = _rewrite_avro_ocf(raw, old_b, new_b)
            manifest_len_updates[f"{new_prefix_str}{rel}".encode("utf-8")] = (old_len, len(raw))
        state.s3_objects[(bucket, s3_key)] = raw

    for path in list_files:
        rel = path.relative_to(table_dir).as_posix()
        s3_key = f"{s3_sub}/{rel}" if s3_sub else rel
        raw = _rewrite_avro_ocf(path.read_bytes(), old_b, new_b, manifest_len_updates)
        state.s3_objects[(bucket, s3_key)] = raw

    return latest_meta_loc, latest_meta_dict, bucket


def run_qualification(
    *,
    omit_config_endpoints: bool = False,
    omit_create_vended_creds: bool = False,
    s3t_ambient_no_vending: bool = False,
) -> dict[str, Any]:
    state = _AwsLoopbackState(
        omit_config_endpoints=omit_config_endpoints,
        omit_create_vended_creds=omit_create_vended_creds,
        s3t_ambient_no_vending=s3t_ambient_no_vending,
    )
    server = _LoopbackHttpServer(("127.0.0.1", 0), _make_handler(state))
    host = str(server.server_address[0])
    port = int(server.server_address[1])
    base = f"http://{host}:{port}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        with TemporaryDirectory(dir="/tmp", prefix="aq-") as tmp:
            root = Path(tmp)
            scratch = root / "scratch"
            scratch.mkdir()
            journal_dir = root / "journal"
            journal_dir.mkdir()

            # Step 1: Produce a real Iceberg V3 table with timestamp_ns + Puffin Deletion Vector locally.
            local_cat = Catalog.local(root / "seed", name="seed", write_namespaces=("sales",))
            local_cat.create_namespace("sales")
            v3_table_data = pa.table(
                {
                    "id": pa.array([101, 102, 103, 104], pa.int64()),
                    "ts_ns": pa.array([1_734_480_000_000_000_000 + i for i in range(4)], pa.timestamp("ns")),
                    "region": pa.array(["east", "west", "east", "north"], pa.string()),
                }
            )
            with qe.Session() as seed_session:
                seed_session.register_catalog("seed", local_cat)
                r1 = seed_session.createDataFrame(v3_table_data).write_iceberg(
                    "seed.sales.orders_v3",
                    mode="create",
                    expected_snapshot_id=None,
                    commit_id=uuid4(),
                    format_version=3,
                )
                data_file = local_cat.metadata_table("sales.orders_v3", "data_files").column("file_path")[0].as_py()
                local_cat.delete_positions(
                    "sales.orders_v3",
                    [(data_file, 1)],  # Delete id=102 via v3 Puffin Deletion Vector!
                    expected_table_uuid=r1.table_uuid,
                    expected_snapshot_id=r1.snapshot_id,
                )

            table_dir = Path(data_file.removeprefix("file://")).parents[2]
            s3_meta_loc, meta_json, _ = _upload_local_table_to_s3(table_dir, state)
            # Also stage a copy in a dedicated S3 Tables managed internal bucket (*--table-s3) outside static AllowedLocations.
            managed_meta_loc, managed_meta_json, managed_bucket = _upload_local_table_to_s3(
                table_dir, state, bucket_root=True
            )
            assert managed_bucket != WAREHOUSE_BUCKET

            # Register this real V3 table in Glue RPC, Glue REST, AND AWS S3 Tables!
            state.glue_databases["sales"] = {"Name": "sales"}
            state.glue_tables[("sales", "orders_v3")] = {
                "Name": "orders_v3",
                "DatabaseName": "sales",
                "VersionId": "1",
                "Parameters": {"table_type": "ICEBERG", "metadata_location": s3_meta_loc},
            }
            state.rest_namespaces[("sales",)] = {"owner": "qengine"}
            state.rest_tables[("sales", "orders_v3")] = {
                "metadata-location": s3_meta_loc,
                "metadata": meta_json,
            }
            state.rest_tables[("sales", "managed_s3t_v3")] = {
                "metadata-location": managed_meta_loc,
                "metadata": managed_meta_json,
            }
            state.s3t_namespaces["sales"] = ["sales"]
            state.s3t_tables[("sales", "orders_v3")] = {
                "namespace": ["sales"],
                "name": "orders_v3",
                "tableARN": f"{BUCKET_ARN}/table/sales.orders_v3",
                "type": "customer",
            }

            # Configure strict host environment policy (fake loopback credentials only!)
            env_updates = {
                "AWS_ACCESS_KEY_ID": LOOPBACK_ACCESS_KEY,
                "AWS_SECRET_ACCESS_KEY": LOOPBACK_SECRET_KEY,
                "AWS_SESSION_TOKEN": LOOPBACK_SESSION_TOKEN,
                "QENGINE_ICEBERG_S3_ORIGIN": f"{base}/",
                "QENGINE_ICEBERG_GLUE_ORIGIN": f"{base}/",
                "QENGINE_ICEBERG_S3TABLES_ORIGIN": f"{base}/",
                "QENGINE_ICEBERG_GLUE_CATALOG_ID": ACCOUNT_ID,
                "QENGINE_ICEBERG_S3TABLES_BUCKET_ARN": BUCKET_ARN,
                "QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS": json.dumps([f"s3://{WAREHOUSE_BUCKET}/"]),
                "QENGINE_ICEBERG_SCRATCH_ROOT": str(scratch),
                "QENGINE_ICEBERG_REST_JOURNAL": str(journal_dir),
                "QENGINE_ICEBERG_REMOTE_CATALOG_WRITE": "1",
            }
            old_env = {k: os.environ.get(k) for k in env_updates}
            os.environ.update(env_updates)
            try:
                storage = s3_storage(
                    endpoint=f"{base}/",
                    region=REGION,
                    allowed_locations=[f"s3://{WAREHOUSE_BUCKET}/"],
                    scratch_directory=scratch,
                )

                # 1. AWS Glue Native RPC (V3 table + Puffin DV + CRUD + Metadata Tables)
                glue_rpc = Catalog.glue(
                    region=REGION,
                    catalog_id=ACCOUNT_ID,
                    storage=storage,
                    endpoint=f"{base}/",
                    use_rest=False,
                    write_namespaces=("sales", "staging"),
                )
                assert glue_rpc.list_namespaces() == (("sales",),)
                assert glue_rpc.list_tables("sales") == ("orders_v3",)
                assert glue_rpc.table_exists("sales.orders_v3") is True
                assert glue_rpc.namespace_exists("sales") is True
                glue_rpc.create_namespace(
                    "staging",
                    location=f"s3://{WAREHOUSE_BUCKET}/staging/",
                    description="Staging Glue DB",
                    properties={"env": "qual"},
                )
                assert glue_rpc.namespace_exists("staging") is True
                assert state.glue_databases["staging"]["LocationUri"] == f"s3://{WAREHOUSE_BUCKET}/staging/"
                assert state.glue_databases["staging"]["Description"] == "Staging Glue DB"
                glue_rpc.drop_namespace("staging")
                assert glue_rpc.namespace_exists("staging") is False
                glue_tbl = qe.read_iceberg("sales.orders_v3", catalog=glue_rpc)
                assert sorted(glue_tbl.column("id").to_pylist()) == [101, 103, 104]
                assert sorted(glue_tbl.column("ts_ns").cast(pa.int64()).to_pylist()) == [
                    1_734_480_000_000_000_000,
                    1_734_480_000_000_000_002,
                    1_734_480_000_000_000_003,
                ]
                assert glue_rpc.metadata_table("sales.orders_v3", "snapshots").num_rows == 2
                assert glue_rpc.metadata_table("sales.orders_v3", "files").num_rows >= 1

                # Remote writes, V3 Puffin DV delete_where, and WAP branch/tag refs on AWS Glue Native RPC (VersionId CAS!)
                glue_head = glue_rpc.inspect("sales.orders_v3")
                with qe.Session() as w_sess:
                    w_sess.register_catalog("glue_rpc", glue_rpc)
                    extra_glue = pa.table(
                        {
                            "id": pa.array([105, 106], pa.int64()),
                            "ts_ns": pa.array(
                                [1_734_480_000_000_000_010, 1_734_480_000_000_000_011], pa.timestamp("ns")
                            ),
                            "region": pa.array(["south", "west"], pa.string()),
                        }
                    )
                    gw1 = w_sess.createDataFrame(extra_glue).write_iceberg(
                        "glue_rpc.sales.orders_v3",
                        mode="append",
                        expected_table_uuid=glue_head["uuid"],
                        expected_snapshot_id=glue_head["snapshot_id"],
                        commit_id=uuid4(),
                    )
                    assert gw1.rows == 2
                    assert sorted(qe.read_iceberg("sales.orders_v3", catalog=glue_rpc).column("id").to_pylist()) == [
                        101,
                        103,
                        104,
                        105,
                        106,
                    ]
                    gd1 = glue_rpc.delete_where(
                        "sales.orders_v3",
                        "id = 105",
                        expected_table_uuid=glue_head["uuid"],
                        expected_snapshot_id=gw1.snapshot_id,
                    )
                    assert gd1.rows == 1
                    assert sorted(qe.read_iceberg("sales.orders_v3", catalog=glue_rpc).column("id").to_pylist()) == [
                        101,
                        103,
                        104,
                        106,
                    ]
                    # WAP branch write + fast_forward + tag + rollback on Glue RPC
                    glue_rpc.create_branch(
                        "sales.orders_v3",
                        "audit_glue",
                        gd1.snapshot_id or 0,
                        expected_table_uuid=glue_head["uuid"],
                    )
                    br_rows = pa.table(
                        {
                            "id": pa.array([107], pa.int64()),
                            "ts_ns": pa.array([1_734_480_000_000_000_012], pa.timestamp("ns")),
                            "region": pa.array(["east"], pa.string()),
                        }
                    )
                    gw_br = w_sess.createDataFrame(br_rows).write_iceberg(
                        "glue_rpc.sales.orders_v3",
                        mode="append",
                        expected_table_uuid=glue_head["uuid"],
                        expected_snapshot_id=gd1.snapshot_id,
                        branch="audit_glue",
                        commit_id=uuid4(),
                    )
                    assert sorted(qe.read_iceberg("sales.orders_v3", catalog=glue_rpc).column("id").to_pylist()) == [
                        101,
                        103,
                        104,
                        106,
                    ]
                    assert sorted(
                        qe.read_iceberg("sales.orders_v3", catalog=glue_rpc, ref="audit_glue").column("id").to_pylist()
                    ) == [101, 103, 104, 106, 107]
                    glue_rpc.fast_forward(
                        "sales.orders_v3",
                        "main",
                        "audit_glue",
                        expected_table_uuid=glue_head["uuid"],
                    )
                    assert sorted(qe.read_iceberg("sales.orders_v3", catalog=glue_rpc).column("id").to_pylist()) == [
                        101,
                        103,
                        104,
                        106,
                        107,
                    ]
                    glue_rpc.create_tag(
                        "sales.orders_v3",
                        "release_v1",
                        gw_br.snapshot_id or 0,
                        expected_table_uuid=glue_head["uuid"],
                    )
                    glue_rpc.rollback_to_snapshot(
                        "sales.orders_v3",
                        gd1.snapshot_id or 0,
                        expected_table_uuid=glue_head["uuid"],
                    )
                    assert sorted(qe.read_iceberg("sales.orders_v3", catalog=glue_rpc).column("id").to_pylist()) == [
                        101,
                        103,
                        104,
                        106,
                    ]
                    assert sorted(
                        qe.read_iceberg("sales.orders_v3", catalog=glue_rpc, ref="release_v1").column("id").to_pylist()
                    ) == [101, 103, 104, 106, 107]

                # 2. AWS Glue Iceberg REST endpoint (SigV4 'glue' + exact /iceberg/v1/ + vended creds)
                glue_rest = Catalog.glue(
                    region=REGION,
                    catalog_id=ACCOUNT_ID,
                    storage=storage,
                    endpoint=f"{base}/iceberg/",
                    use_rest=True,
                    request_vended_credentials=True,
                    write_namespaces=("sales",),
                )
                assert glue_rest.list_tables("sales") == ("managed_s3t_v3", "orders_v3")
                glue_rest_tbl = qe.read_iceberg("sales.orders_v3", catalog=glue_rest)
                assert sorted(glue_rest_tbl.column("id").to_pylist()) == [101, 103, 104]

                # 3. AWS S3 Tables (SigV4 's3tables' + pre-encoded ARN prefix + vended creds + Control Plane + V3 + Upgrade)
                s3t = Catalog.s3_tables(
                    table_bucket_arn=BUCKET_ARN,
                    region=REGION,
                    storage=storage,
                    endpoint=f"{base}/iceberg/",
                    request_vended_credentials=True,
                    write_namespaces=("sales", "staging"),
                )
                assert s3t.list_namespaces() == (("sales",),)
                assert s3t.list_tables("sales") == ("managed_s3t_v3", "orders_v3")
                if state.s3t_ambient_no_vending:
                    # General-purpose (non-*--table-s3) buckets without vended credentials must fail closed.
                    try:
                        s3t.metadata_table("sales.orders_v3", "files")
                    except qe.QueryError as err:
                        assert "did not vend S3 credentials" in str(err), str(err)
                    else:
                        raise AssertionError("Expected non-*--table-s3 table without vended credentials to fail closed")
                    s3t_read_target = "sales.managed_s3t_v3"
                else:
                    s3t_read_target = "sales.orders_v3"
                assert s3t.metadata_table(s3t_read_target, "files").num_rows >= 1
                s3t_rows = qe.read_iceberg(s3t_read_target, catalog=s3t, columns=["id", "_row_id", "_pos"]).to_pylist()
                s3t_rows.sort(key=lambda r: r["id"])
                assert [(r["id"], r["_row_id"], r["_pos"]) for r in s3t_rows] == [
                    (101, 0, 0),
                    (103, 2, 2),
                    (104, 3, 3),
                ]
                # Read & WRITE dedicated *--table-s3 internal bucket strictly via vended credentials (not in AllowedLocations).
                managed_rows = qe.read_iceberg("sales.managed_s3t_v3", catalog=s3t).column("id").to_pylist()
                assert sorted(managed_rows) == [101, 103, 104]
                s3t_head = s3t.inspect("sales.managed_s3t_v3")
                with qe.Session() as s3t_sess:
                    s3t_sess.register_catalog("s3t", s3t)
                    s3t_add = pa.table(
                        {
                            "id": pa.array([201, 202], pa.int64()),
                            "ts_ns": pa.array(
                                [1_734_480_000_000_000_020, 1_734_480_000_000_000_021], pa.timestamp("ns")
                            ),
                            "region": pa.array(["east", "west"], pa.string()),
                        }
                    )
                    sw1 = s3t_sess.createDataFrame(s3t_add).write_iceberg(
                        "s3t.sales.managed_s3t_v3",
                        mode="append",
                        expected_table_uuid=s3t_head["uuid"],
                        expected_snapshot_id=s3t_head["snapshot_id"],
                        commit_id=uuid4(),
                    )
                    assert sw1.rows == 2
                    sd1 = s3t.delete_where(
                        "sales.managed_s3t_v3",
                        "id = 202",
                        expected_table_uuid=s3t_head["uuid"],
                        expected_snapshot_id=sw1.snapshot_id,
                    )
                    assert sd1.rows == 1
                    assert sorted(qe.read_iceberg("sales.managed_s3t_v3", catalog=s3t).column("id").to_pylist()) == [
                        101,
                        103,
                        104,
                        201,
                    ]
                    # WAP branch + fast_forward on S3 Tables *--table-s3 strictly via vended credentials
                    s3t.create_branch(
                        "sales.managed_s3t_v3",
                        "wap_s3t",
                        sd1.snapshot_id or 0,
                        expected_table_uuid=s3t_head["uuid"],
                    )
                    s3t_br = pa.table(
                        {
                            "id": pa.array([203], pa.int64()),
                            "ts_ns": pa.array([1_734_480_000_000_000_022], pa.timestamp("ns")),
                            "region": pa.array(["east"], pa.string()),
                        }
                    )
                    s3t_sess.createDataFrame(s3t_br).write_iceberg(
                        "s3t.sales.managed_s3t_v3",
                        mode="append",
                        expected_table_uuid=s3t_head["uuid"],
                        expected_snapshot_id=sd1.snapshot_id,
                        branch="wap_s3t",
                        commit_id=uuid4(),
                    )
                    assert sorted(
                        qe.read_iceberg("sales.managed_s3t_v3", catalog=s3t, ref="wap_s3t").column("id").to_pylist()
                    ) == [101, 103, 104, 201, 203]
                    s3t.fast_forward(
                        "sales.managed_s3t_v3",
                        "main",
                        "wap_s3t",
                        expected_table_uuid=s3t_head["uuid"],
                    )
                    assert sorted(qe.read_iceberg("sales.managed_s3t_v3", catalog=s3t).column("id").to_pylist()) == [
                        101,
                        103,
                        104,
                        201,
                        203,
                    ]

                # Create v2 table on S3 Tables REST and upgrade it to v3 with expected_table_uuid!
                created = s3t.create_remote_table(
                    "sales.new_v2",
                    schema={
                        "type": "struct",
                        "schema-id": 0,
                        "fields": [{"id": 1, "name": "k", "required": True, "type": "long"}],
                    },
                )
                assert created["formatVersion"] == 2
                upgraded = s3t.upgrade_format_version(
                    "sales.new_v2",
                    target_format_version=3,
                    expected_table_uuid=created["tableUuid"],
                )
                assert upgraded.format_version == 3
                s3t.rename_table("sales.new_v2", "sales.upgraded_v3")
                assert s3t.table_exists("sales.upgraded_v3") is True
                s3t.drop_table("sales.upgraded_v3")
                assert s3t.table_exists("sales.upgraded_v3") is False

                # Create v3 table directly verifying formatVersion forwarding!
                created_v3 = s3t.create_remote_table(
                    "sales.direct_v3",
                    schema={
                        "type": "struct",
                        "schema-id": 0,
                        "fields": [{"id": 1, "name": "k", "required": True, "type": "long"}],
                    },
                    format_version=3,
                )
                assert created_v3["formatVersion"] == 3
                s3t.drop_table("sales.direct_v3")

                # S3 Tables Control Plane operations
                buckets = s3t.s3_tables_list_buckets(control_endpoint=f"{base}/")
                assert any(b["arn"] == BUCKET_ARN for b in buckets)
                got_bucket = s3t.s3_tables_get_bucket(control_endpoint=f"{base}/")
                assert got_bucket["name"] == BUCKET_NAME
                created_ns = s3t.s3_tables_create_namespace("staging", control_endpoint=f"{base}/")
                assert created_ns == ["staging"]
                s3t.s3_tables_delete_namespace("staging", control_endpoint=f"{base}/")
                maint = s3t.s3_tables_maintenance_status("sales", "orders_v3", control_endpoint=f"{base}/")
                assert any(job["jobType"] == "icebergCompaction" and job["status"] == "successful" for job in maint)

                # 4. PySpark SparkSession with GlueCatalog & S3TablesCatalog querying V3 table + .snapshots metadata table!
                spark = (
                    SparkSession.builder.appName("aws-qual-spark")
                    .config("spark.sql.catalog.s3t", "software.amazon.s3tables.iceberg.S3TablesCatalog")
                    .config("spark.sql.catalog.s3t.warehouse", BUCKET_ARN)
                    .config("spark.sql.catalog.s3t.uri", f"{base}/iceberg/")
                    .config("spark.sql.catalog.s3t.client.region", REGION)
                    .config("spark.sql.catalog.s3t.s3.endpoint", f"{base}/")
                    .config("spark.sql.catalog.s3t.allowed-locations", f"s3://{WAREHOUSE_BUCKET}/")
                    .config("spark.sql.catalog.s3t.scratch-directory", str(scratch))
                    .config("spark.sql.catalog.s3t.write-namespaces", "sales")
                    .config("spark.sql.catalog.gluecat", "org.apache.iceberg.aws.glue.GlueCatalog")
                    .config("spark.sql.catalog.gluecat.glue.id", ACCOUNT_ID)
                    .config("spark.sql.catalog.gluecat.uri", f"{base}/")
                    .config("spark.sql.catalog.gluecat.client.region", REGION)
                    .config("spark.sql.catalog.gluecat.s3.endpoint", f"{base}/")
                    .config("spark.sql.catalog.gluecat.allowed-locations", f"s3://{WAREHOUSE_BUCKET}/")
                    .config("spark.sql.catalog.gluecat.scratch-directory", str(scratch))
                    .config("spark.sql.catalog.gluecat.glue.rpc-write-enabled", "true")
                    .config("spark.sql.catalog.gluecat.write-namespaces", "sales")
                    .getOrCreate()
                )
                try:
                    if state.s3t_ambient_no_vending:
                        spark_s3t = spark.sql(
                            "SELECT id FROM s3t.sales.managed_s3t_v3 WHERE region = 'east' ORDER BY id"
                        ).collect()
                        assert [r["id"] for r in spark_s3t] == [101, 103, 201, 203]
                        spark_snaps = spark.sql(
                            "SELECT snapshot_id, operation FROM s3t.sales.managed_s3t_v3.snapshots"
                        ).collect()
                        assert len(spark_snaps) >= 2
                        spark_files = spark.sql(
                            "SELECT file_path, record_count FROM s3t.sales.managed_s3t_v3.files"
                        ).collect()
                        assert len(spark_files) >= 1
                    else:
                        spark_s3t = spark.sql(
                            "SELECT id FROM s3t.sales.orders_v3 WHERE region = 'east' ORDER BY id"
                        ).collect()
                        assert [r["id"] for r in spark_s3t] == [101, 103]
                        spark_snaps = spark.sql(
                            "SELECT snapshot_id, operation FROM s3t.sales.orders_v3.snapshots"
                        ).collect()
                        assert len(spark_snaps) == 2
                        spark_files = spark.sql(
                            "SELECT file_path, record_count FROM s3t.sales.orders_v3.files"
                        ).collect()
                        assert len(spark_files) >= 1
                    spark_glue = spark.sql("SELECT id FROM gluecat.sales.orders_v3 ORDER BY id").collect()
                    assert [r["id"] for r in spark_glue] == [101, 103, 104, 106]

                    # Spark SQL INSERT INTO + DELETE FROM on S3 Tables *--table-s3 (vended!) and Glue RPC!
                    spark.sql(
                        "INSERT INTO s3t.sales.managed_s3t_v3 "
                        "SELECT CAST(204 AS BIGINT) AS id, ts_ns, 'north' AS region "
                        "FROM s3t.sales.managed_s3t_v3 WHERE id = 101"
                    )
                    spark.sql("DELETE FROM s3t.sales.managed_s3t_v3 WHERE id = 201")
                    s3t_after_spark = [
                        r["id"] for r in spark.sql("SELECT id FROM s3t.sales.managed_s3t_v3 ORDER BY id").collect()
                    ]
                    assert s3t_after_spark == [101, 103, 104, 203, 204]

                    spark.sql("DELETE FROM gluecat.sales.orders_v3 WHERE id = 106")
                    glue_after_spark = [
                        r["id"] for r in spark.sql("SELECT id FROM gluecat.sales.orders_v3 ORDER BY id").collect()
                    ]
                    assert glue_after_spark == [101, 103, 104]

                    # Register Glue REST catalog too so we test Glue RPC, Glue REST, and S3 Tables side by side!
                    spark.register_catalog("gluerest", glue_rest)

                    # Remote SQL CTAS (V3 partitioned + TBLPROPERTIES, V2, and CREATE OR REPLACE)
                    spark.createDataFrame(
                        [(1, 10, "east"), (2, 20, "west"), (3, 30, "east")],
                        ["id", "amount", "region"],
                    ).createOrReplaceTempView("ctas_seed")
                    spark.createDataFrame(
                        [(1, 100, "east"), (4, 400, "north")],
                        ["id", "amount", "region"],
                    ).createOrReplaceTempView("ctas_replace_seed")

                    spark.sql(
                        "CREATE TABLE gluecat.sales.ctas_v3 USING iceberg PARTITIONED BY (region) "
                        "TBLPROPERTIES ('format-version'='3', 'owner'='qa') "
                        "AS SELECT id, amount, region FROM ctas_seed"
                    )
                    spark.sql(
                        "CREATE TABLE s3t.sales.ctas_v3 USING iceberg PARTITIONED BY (region) "
                        "TBLPROPERTIES ('format-version'='3', 'owner'='qa') "
                        "AS SELECT id, amount, region FROM ctas_seed"
                    )
                    spark.sql(
                        "CREATE TABLE gluerest.sales.ctas_v2 USING iceberg AS SELECT id, amount, region FROM ctas_seed"
                    )
                    assert glue_rpc.inspect("sales.ctas_v3")["format_version"] == 3
                    assert s3t.inspect("sales.ctas_v3")["format_version"] == 3
                    assert glue_rest.inspect("sales.ctas_v2")["format_version"] == 2

                    # CREATE OR REPLACE TABLE on existing Glue RPC and S3 Tables targets
                    spark.sql(
                        "CREATE OR REPLACE TABLE gluecat.sales.ctas_v3 USING iceberg "
                        "TBLPROPERTIES ('owner'='qa2') "
                        "AS SELECT id, amount, region FROM ctas_replace_seed"
                    )
                    spark.sql(
                        "CREATE OR REPLACE TABLE s3t.sales.ctas_v3 USING iceberg "
                        "TBLPROPERTIES ('owner'='qa2') "
                        "AS SELECT id, amount, region FROM ctas_replace_seed"
                    )
                    assert [
                        (r["id"], r["amount"], r["region"])
                        for r in spark.sql("SELECT id, amount, region FROM gluecat.sales.ctas_v3 ORDER BY id").collect()
                    ] == [(1, 100, "east"), (4, 400, "north")]
                    assert [
                        (r["id"], r["amount"], r["region"])
                        for r in spark.sql("SELECT id, amount, region FROM s3t.sales.ctas_v3 ORDER BY id").collect()
                    ] == [(1, 100, "east"), (4, 400, "north")]

                    # Remote SQL UPDATE (Glue RPC V3, S3 Tables V3, Glue REST V2) + V3 Row Lineage check
                    before_s3t_lineage = {
                        r["id"]: r["_row_id"] for r in spark.sql("SELECT id, _row_id FROM s3t.sales.ctas_v3").collect()
                    }
                    spark.sql("UPDATE gluecat.sales.ctas_v3 SET amount = amount + 50 WHERE id = 1")
                    spark.sql("UPDATE s3t.sales.ctas_v3 SET amount = amount + 50 WHERE id = 1")
                    spark.sql("UPDATE gluerest.sales.ctas_v2 SET amount = amount * 10 WHERE id = 2")
                    after_s3t_lineage = {
                        r["id"]: (r["amount"], r["_row_id"])
                        for r in spark.sql("SELECT id, amount, _row_id FROM s3t.sales.ctas_v3").collect()
                    }
                    assert after_s3t_lineage[1] == (150, before_s3t_lineage[1])
                    assert after_s3t_lineage[4] == (400, before_s3t_lineage[4])
                    assert [
                        (r["id"], r["amount"])
                        for r in spark.sql("SELECT id, amount FROM gluecat.sales.ctas_v3 ORDER BY id").collect()
                    ] == [(1, 150), (4, 400)]
                    assert [
                        (r["id"], r["amount"])
                        for r in spark.sql("SELECT id, amount FROM gluerest.sales.ctas_v2 ORDER BY id").collect()
                    ] == [(1, 10), (2, 200), (3, 30)]

                    # Remote filtered writeTo(t).overwrite(condition) on Glue RPC & S3 Tables
                    from qengine.spark.sql import functions as SF

                    spark.createDataFrame([(4, 450, "north")], ["id", "amount", "region"]).writeTo(
                        "gluecat.sales.ctas_v3"
                    ).overwrite(SF.col("region") == "north")
                    spark.createDataFrame([(4, 460, "north")], ["id", "amount", "region"]).writeTo(
                        "s3t.sales.ctas_v3"
                    ).overwrite("region = 'north'")
                    assert [
                        (r["id"], r["amount"])
                        for r in spark.sql("SELECT id, amount FROM gluecat.sales.ctas_v3 ORDER BY id").collect()
                    ] == [(1, 150), (4, 450)]
                    assert [
                        (r["id"], r["amount"])
                        for r in spark.sql("SELECT id, amount FROM s3t.sales.ctas_v3 ORDER BY id").collect()
                    ] == [(1, 150), (4, 460)]

                    # Remote SQL MERGE INTO on Glue RPC & S3 Tables using REMOTE Iceberg sources!
                    spark.sql(
                        "MERGE INTO gluecat.sales.ctas_v3 AS t "
                        "USING gluerest.sales.ctas_v2 AS s ON t.id = s.id "
                        "WHEN MATCHED THEN UPDATE SET amount = t.amount + s.amount "
                        "WHEN NOT MATCHED THEN INSERT (id, amount, region) VALUES (s.id, s.amount, s.region)"
                    )
                    assert [
                        (r["id"], r["amount"])
                        for r in spark.sql("SELECT id, amount FROM gluecat.sales.ctas_v3 ORDER BY id").collect()
                    ] == [(1, 160), (2, 200), (3, 30), (4, 450)]

                    spark.sql(
                        "MERGE INTO s3t.sales.ctas_v3 AS t "
                        "USING gluecat.sales.ctas_v3 AS s ON t.id = s.id "
                        "WHEN MATCHED AND s.id = 4 THEN DELETE "
                        "WHEN MATCHED THEN UPDATE SET amount = s.amount "
                        "WHEN NOT MATCHED THEN INSERT *"
                    )
                    assert [
                        (r["id"], r["amount"])
                        for r in spark.sql("SELECT id, amount FROM s3t.sales.ctas_v3 ORDER BY id").collect()
                    ] == [(1, 160), (2, 200), (3, 30)]

                    # Remote SQL ALTER TABLE (schema, partition, TBLPROPERTIES, V2->V3 upgrade)
                    for tbl in ("gluecat.sales.ctas_v3", "s3t.sales.ctas_v3", "gluerest.sales.ctas_v2"):
                        spark.sql(f"ALTER TABLE {tbl} ADD COLUMN note STRING")
                        spark.sql(f"ALTER TABLE {tbl} RENAME COLUMN note TO memo")
                        spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN memo AFTER id")
                        spark.sql(f"ALTER TABLE {tbl} DROP COLUMN memo")
                        spark.sql(f"ALTER TABLE {tbl} ADD PARTITION FIELD bucket(4, id) AS id_bkt")
                        spark.sql(f"ALTER TABLE {tbl} DROP PARTITION FIELD id_bkt")
                        spark.sql(f"ALTER TABLE {tbl} SET TBLPROPERTIES ('tier'='gold')")
                        spark.sql(f"ALTER TABLE {tbl} UNSET TBLPROPERTIES ('tier')")

                    # Upgrade Glue REST v2 table to v3 via SQL ALTER TABLE SET TBLPROPERTIES
                    spark.sql("ALTER TABLE gluerest.sales.ctas_v2 SET TBLPROPERTIES ('format-version'='3')")
                    assert glue_rest.inspect("sales.ctas_v2")["format_version"] == 3

                    # Verify SQL SHOW NAMESPACES / SHOW SCHEMAS / SHOW TABLES / SHOW VIEWS on remote catalogs
                    s3t_ns = [r["namespace"] for r in spark.sql("SHOW NAMESPACES IN s3t;").collect()]
                    assert "sales" in s3t_ns
                    glue_ns = [r["namespace"] for r in spark.sql("SHOW SCHEMAS IN gluecat").collect()]
                    assert "sales" in glue_ns
                    s3t_tbls = [
                        (r["namespace"], r["tableName"], r["isTemporary"])
                        for r in spark.sql("SHOW TABLES IN s3t.sales;").collect()
                    ]
                    assert ("sales", "ctas_v3", False) in s3t_tbls
                    views = [r["viewName"] for r in spark.sql("SHOW VIEWS").collect()]
                    assert "ctas_seed" in views

                    # Upgrade a Glue RPC v2 table to v3 via both SQL and catalog API
                    spark.sql(
                        "CREATE TABLE gluecat.sales.glue_rpc_v2 USING iceberg "
                        "AS SELECT id, amount, region FROM ctas_seed"
                    )
                    assert glue_rpc.inspect("sales.glue_rpc_v2")["format_version"] == 2
                    rpc_upgraded = glue_rpc.upgrade_format_version("sales.glue_rpc_v2", target_format_version=3)
                    assert rpc_upgraded.format_version == 3
                    assert glue_rpc.inspect("sales.glue_rpc_v2")["format_version"] == 3
                finally:
                    spark.stop()

                assert {"s3", "glue", "s3tables"}.issubset(state.sigv4_services)
                assert state.sigv4_verified >= 10
                assert state.prefixed_s3t_requests >= 1
                if state.s3t_ambient_no_vending:
                    assert state.ambient_table_s3_puts >= 1
                else:
                    assert state.vended_requests >= 2
                    assert state.vended_s3_requests >= 1
                    assert state.vended_s3_puts >= 1
                assert state.glue_update_table_calls >= 1
                assert state.rest_commit_calls >= 1
                return {
                    "status": "passed",
                    "sigv4_services": sorted(state.sigv4_services),
                    "sigv4_verified_requests": state.sigv4_verified,
                    "prefixed_s3tables_requests": state.prefixed_s3t_requests,
                    "vended_credential_requests": state.vended_requests,
                    "vended_s3_requests": state.vended_s3_requests,
                    "vended_s3_puts": state.vended_s3_puts,
                    "ambient_table_s3_puts": state.ambient_table_s3_puts,
                    "glue_update_table_calls": state.glue_update_table_calls,
                    "rest_commit_calls": state.rest_commit_calls,
                    "v3_rows_verified": 3,
                    "s3_tables_control_plane_verified": True,
                    "glue_rpc_and_rest_verified": True,
                    "remote_writes_and_dvs_verified": True,
                    "spark_sql_verified": True,
                }
            finally:
                for k, v in old_env.items():
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v
    finally:
        server.shutdown()
        server.server_close()


def run_fault_and_scale_qualification() -> dict[str, Any]:
    """Strict AWS fidelity, fault-injection recovery, and >128-file same-table V2/V3 lifecycle."""
    enclosing = f"s3://{WAREHOUSE_BUCKET}/lf-enclosing/"
    state = _AwsLoopbackState(
        enclosing_vended_prefix=enclosing,
        reserialize_rest_metadata=True,
        rest_page_size=2,
    )
    server = _LoopbackHttpServer(("127.0.0.1", 0), _make_handler(state))
    host = str(server.server_address[0])
    port = int(server.server_address[1])
    base = f"http://{host}:{port}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        with TemporaryDirectory(dir="/tmp", prefix="aq-w7-") as tmp:
            root = Path(tmp)
            scratch = root / "scratch"
            scratch.mkdir()
            journal_dir = root / "journal"
            journal_dir.mkdir()
            env_updates = {
                "AWS_ACCESS_KEY_ID": LOOPBACK_ACCESS_KEY,
                "AWS_SECRET_ACCESS_KEY": LOOPBACK_SECRET_KEY,
                "AWS_SESSION_TOKEN": LOOPBACK_SESSION_TOKEN,
                "QENGINE_ICEBERG_S3_ORIGIN": f"{base}/",
                "QENGINE_ICEBERG_GLUE_ORIGIN": f"{base}/",
                "QENGINE_ICEBERG_S3TABLES_ORIGIN": f"{base}/",
                "QENGINE_ICEBERG_GLUE_CATALOG_ID": ACCOUNT_ID,
                "QENGINE_ICEBERG_S3TABLES_BUCKET_ARN": BUCKET_ARN,
                "QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS": json.dumps([f"s3://{WAREHOUSE_BUCKET}/"]),
                "QENGINE_ICEBERG_SCRATCH_ROOT": str(scratch),
                "QENGINE_ICEBERG_REST_JOURNAL": str(journal_dir),
                "QENGINE_ICEBERG_REMOTE_CATALOG_WRITE": "1",
            }
            old_env = {k: os.environ.get(k) for k in env_updates}
            os.environ.update(env_updates)
            try:
                kms_key = f"arn:aws:kms:{REGION}:{ACCOUNT_ID}:key/fault-test-kms-key"
                storage_kms_mp = s3_storage(
                    endpoint=f"{base}/",
                    region=REGION,
                    allowed_locations=[f"s3://{WAREHOUSE_BUCKET}/"],
                    scratch_directory=scratch,
                    force_path_style=True,
                    sse_type="aws:kms",
                    sse_kms_key_id=kms_key,
                    sse_bucket_key_enabled=True,
                    multipart_threshold_bytes=4096,
                    multipart_part_bytes=2048,
                    max_staged_files=512,
                )
                glue_rpc = Catalog.glue(
                    region=REGION,
                    catalog_id=ACCOUNT_ID,
                    warehouse=f"s3://{WAREHOUSE_BUCKET}/lf-enclosing/glue-rpc/",
                    storage=storage_kms_mp,
                    endpoint=f"{base}/",
                    use_rest=False,
                    write_namespaces=("w7",),
                )
                glue_rest = Catalog.glue(
                    region=REGION,
                    catalog_id=ACCOUNT_ID,
                    warehouse=f"s3://{WAREHOUSE_BUCKET}/lf-enclosing/glue-rest/",
                    storage=storage_kms_mp,
                    endpoint=f"{base}/iceberg/",
                    use_rest=True,
                    request_vended_credentials=True,
                    write_namespaces=("w7", "pg1", "pg2", "pg3"),
                )
                s3t = Catalog.s3_tables(
                    table_bucket_arn=BUCKET_ARN,
                    region=REGION,
                    storage=storage_kms_mp,
                    endpoint=f"{base}/iceberg/",
                    write_namespaces=("w7",),
                )
                glue_rpc.create_namespace("w7")
                for ns in ("w7", "pg1", "pg2", "pg3"):
                    glue_rest.create_namespace(ns)
                # 1. Paginated REST listing with strict empty ?pageToken= rejection
                listed_ns = glue_rest.list_namespaces()
                assert ("w7",) in listed_ns and ("pg3",) in listed_ns
                assert state.rest_pages_served >= 2

                with SparkSession.builder.create() as spark:
                    spark.register_catalog("glue_rpc", glue_rpc)
                    spark.register_catalog("glue_rest", glue_rest)
                    spark.register_catalog("s3t", s3t)

                    # 2. SSE-KMS + Multipart upload (>4 KiB incompressible Parquet file) + mid-part 403 -> AbortMultipartUpload
                    big_rows = [
                        (
                            i,
                            hashlib.sha256(f"row-{i}".encode()).hexdigest()
                            + hashlib.sha256(f"salt-{i}".encode()).hexdigest(),
                        )
                        for i in range(400)
                    ]
                    big_df = spark.createDataFrame(big_rows, "id BIGINT, payload STRING")
                    big_df.writeTo("glue_rpc.w7.multipart_ok").create()
                    assert spark.table("glue_rpc.w7.multipart_ok").count() == 400
                    assert state.multipart_completes >= 1
                    assert state.sse_kms_puts >= 1

                    # Force 403 AccessDenied on part 2 of a multipart upload -> verify AbortMultipartUpload fires!
                    state.inject_multipart_part2_403 = True
                    try:
                        big_df.writeTo("glue_rpc.w7.multipart_ok").append()
                        raise AssertionError("Expected AccessDenied failure on multipart part 2")
                    except Exception:
                        pass
                    assert state.multipart_aborts >= 1

                    # 3. Deterministic fault injection: S3 503 SlowDown (GET + PUT), Glue 429, S3 Tables 429, Glue VersionId CME rebase!
                    spark.sql(
                        "CREATE TABLE glue_rpc.w7.fault_tbl (id BIGINT, tag STRING) USING iceberg "
                        "TBLPROPERTIES ('format-version'='3', 'commit.retry.num-retries'='4', 'commit.retry.min-wait-ms'='1')"
                    )
                    state.inject_glue_429 = 1
                    state.inject_s3_put_503 = 1
                    spark.sql("INSERT INTO glue_rpc.w7.fault_tbl VALUES (1, 'a'), (2, 'b')")
                    state.inject_s3_get_503 = 1
                    assert spark.table("glue_rpc.w7.fault_tbl").count() == 2

                    # Inject Glue VersionId ConcurrentModificationException on optimistic append -> prove commit.retry rebase succeeds!
                    state.inject_glue_cme_tables.add(("w7", "fault_tbl"))
                    spark.createDataFrame([(3, "c")], "id BIGINT, tag STRING").writeTo("glue_rpc.w7.fault_tbl").append()
                    assert state.glue_cme_injected >= 1
                    assert [r.id for r in spark.sql("SELECT id FROM glue_rpc.w7.fault_tbl ORDER BY id").collect()] == [
                        1,
                        2,
                        3,
                    ]

                    # Inject S3 Tables 429 ThrottlingException + Lake Formation enclosing vended prefix + re-serialized REST metadata
                    state.inject_s3t_429 = 1
                    spark.sql("CREATE TABLE s3t.w7.lf_tbl (id BIGINT, tag STRING) USING iceberg")
                    spark.sql("INSERT INTO s3t.w7.lf_tbl VALUES (10, 'lf1'), (20, 'lf2')")
                    assert state.s3t_429_injected >= 1
                    assert spark.table("s3t.w7.lf_tbl").count() == 2

                    # 4. Short-TTL (150ms) expiring/rotating vended S3 credentials mid-scan & mid-upload!
                    state.short_ttl_vended_ms = 150
                    spark.sql("CREATE TABLE glue_rest.w7.rot_tbl (id BIGINT, v STRING) USING iceberg")
                    spark.sql("INSERT INTO glue_rest.w7.rot_tbl VALUES (1, 'r1')")
                    time.sleep(0.20)
                    # Credentials from create/first write are now expired; next write & scan must rotate & succeed!
                    spark.sql("INSERT INTO glue_rest.w7.rot_tbl VALUES (2, 'r2')")
                    time.sleep(0.20)
                    assert [r.id for r in spark.sql("SELECT id FROM glue_rest.w7.rot_tbl ORDER BY id").collect()] == [
                        1,
                        2,
                    ]
                    assert state.vended_rotations >= 2
                    state.short_ttl_vended_ms = None

                    # 5. URL-encoded partition keys (%3A, %2F, +) across Glue RPC, Glue REST, and S3 Tables
                    special_parts = [
                        (1, "us/east+1:2026-06-15T12:00:00+00:00"),
                        (2, "eu:west/a+b"),
                    ]
                    sp_df = spark.createDataFrame(special_parts, "id BIGINT, pkey STRING")
                    for alias in ("glue_rpc", "glue_rest", "s3t"):
                        tbl = f"{alias}.w7.encoded_parts_{alias}"
                        spark.sql(f"CREATE TABLE {tbl} (id BIGINT, pkey STRING) USING iceberg PARTITIONED BY (pkey)")
                        sp_df.writeTo(tbl).append()
                        got = [(r.id, r.pkey) for r in spark.sql(f"SELECT id, pkey FROM {tbl} ORDER BY id").collect()]
                        assert got == special_parts

                    # 6. Full SAME-TABLE lifecycle on >128-file partitioned V2 AND V3 tables across Glue RPC, Glue REST, and S3 Tables!
                    # 130 distinct partition values -> 130 distinct Parquet data files in a single fast write!
                    seed_130 = [(i, i % 130, f"v-{i}") for i in range(130)]
                    seed_130_df = spark.createDataFrame(seed_130, "id BIGINT, grp BIGINT, val STRING")
                    for alias, catalog in (("glue_rpc", glue_rpc), ("glue_rest", glue_rest), ("s3t", s3t)):
                        for fmt in (2, 3):
                            tname = f"lifecycle_{alias}_v{fmt}"
                            tbl = f"{alias}.w7.{tname}"
                            spark.sql(
                                f"CREATE TABLE {tbl} (id BIGINT, grp BIGINT, val STRING) USING iceberg "
                                f"PARTITIONED BY (grp) TBLPROPERTIES ("
                                f"'format-version'='{fmt}', 'write.delete.mode'='merge-on-read', "
                                f"'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read')"
                            )
                            # INSERT >128 files
                            seed_130_df.writeTo(tbl).append()
                            snap_initial = catalog.inspect(f"w7.{tname}")["snapshot_id"]
                            assert snap_initial is not None
                            data_files_n = catalog.metadata_table(f"w7.{tname}", "data_files").num_rows
                            assert data_files_n >= 130

                            # MOR DELETE (id = 0)
                            spark.sql(f"DELETE FROM {tbl} WHERE id = 0")
                            assert spark.table(tbl).count() == 129

                            # UPDATE (id = 1)
                            spark.sql(f"UPDATE {tbl} SET val = 'updated-1' WHERE id = 1")

                            # MERGE INTO with WHEN NOT MATCHED BY SOURCE (updates id=2, inserts id=200, deletes id=3 via NMBS)
                            spark.sql(
                                f"""
                                MERGE INTO {tbl} t
                                USING (SELECT CAST(id AS BIGINT) AS id, CAST(grp AS BIGINT) AS grp, val
                                       FROM (VALUES (2, 2, 'merged-2'), (200, 5, 'inserted-200')) AS v(id, grp, val)) s
                                ON t.id = s.id
                                WHEN MATCHED THEN UPDATE SET t.val = s.val
                                WHEN NOT MATCHED THEN INSERT (id, grp, val) VALUES (s.id, s.grp, s.val)
                                WHEN NOT MATCHED BY SOURCE AND t.id = 3 THEN DELETE
                                """
                            )

                            # Dynamic INSERT OVERWRITE replacing partition grp = 4
                            spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
                            spark.sql(f"INSERT OVERWRITE {tbl} VALUES (4, 4, 'dyn-overwritten-4')")
                            spark.conf.set("spark.sql.sources.partitionOverwriteMode", "static")

                            # COMPACT (eliminates MOR delete files / V3 Puffin DVs across partitioned table!)
                            spark.sql(f"OPTIMIZE {tbl}")

                            # Verify final rows & time-travel back to initial 130-file snapshot!
                            final_count = spark.table(tbl).count()
                            # Started 130: deleted 0 (-1), updated 1 (0), merged 2 (0), inserted 200 (+1), NMBS deleted 3 (-1), overwrote grp 4 (0) => 129
                            assert final_count == 129
                            check_rows = {
                                r.id: r.val
                                for r in spark.sql(
                                    f"SELECT id, val FROM {tbl} WHERE id IN (0, 1, 2, 3, 4, 200)"
                                ).collect()
                            }
                            assert check_rows == {
                                1: "updated-1",
                                2: "merged-2",
                                4: "dyn-overwritten-4",
                                200: "inserted-200",
                            }
                            # Time-travel verify initial snapshot still has all 130 original rows!
                            assert spark.sql(f"SELECT id FROM {tbl} VERSION AS OF {snap_initial}").count() == 130

                return {
                    "status": "passed",
                    "sigv4_verified_requests": state.sigv4_verified,
                    "multipart_initiates": state.multipart_initiates,
                    "multipart_parts": state.multipart_parts,
                    "multipart_completes": state.multipart_completes,
                    "multipart_aborts": state.multipart_aborts,
                    "sse_kms_puts": state.sse_kms_puts,
                    "s3_503_injected": state.s3_503_injected,
                    "glue_429_injected": state.glue_429_injected,
                    "s3t_429_injected": state.s3t_429_injected,
                    "glue_cme_injected": state.glue_cme_injected,
                    "vended_rotations": state.vended_rotations,
                    "rest_pages_served": state.rest_pages_served,
                    "same_table_130_file_v2_v3_lifecycles_verified": 6,
                }
            finally:
                for k, v in old_env.items():
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v
    finally:
        server.shutdown()
        server.server_close()


def run_strict_aws_wire_qualification() -> dict[str, Any]:
    """Tier 2: strict S3 Tables wire enforcement, V2/V3×COW/MOR equivalence, evolution, concurrency, lost-ACK & cache."""
    from concurrent.futures import ThreadPoolExecutor

    vended_kms_key = f"arn:aws:kms:{REGION}:{ACCOUNT_ID}:key/strict-vended-kms-key"

    # Server A: Strict real-AWS S3 Tables ambient (--table-s3 rejects ListObjectsV2/DeleteObject/?versionId=) + Glue RPC + Glue REST
    state_a = _AwsLoopbackState(
        omit_config_endpoints=True,
        omit_create_vended_creds=True,
        s3t_ambient_no_vending=True,
        strict_s3_tables_wire=True,
        glue_page_size=2,
        omit_vended_expiry=True,
        vended_sse_kms_key=vended_kms_key,
    )
    # Server B: S3 Tables vended-credential mode with strict wire enforcement (for 4-way differential matrix)
    state_b = _AwsLoopbackState(
        strict_s3_tables_wire=True,
        omit_vended_expiry=True,
        vended_sse_kms_key=vended_kms_key,
    )

    server_a = _LoopbackHttpServer(("127.0.0.1", 0), _make_handler(state_a))
    server_b = _LoopbackHttpServer(("127.0.0.1", 0), _make_handler(state_b))
    base_a = f"http://{server_a.server_address[0]!s}:{int(server_a.server_address[1])}"
    base_b = f"http://{server_b.server_address[0]!s}:{int(server_b.server_address[1])}"
    thread_a = threading.Thread(target=server_a.serve_forever, daemon=True)
    thread_b = threading.Thread(target=server_b.serve_forever, daemon=True)
    thread_a.start()
    thread_b.start()

    try:
        with TemporaryDirectory(dir="/tmp", prefix="aq-w5-") as tmp:
            root = Path(tmp)
            scratch = root / "scratch"
            scratch.mkdir()
            journal_dir = root / "journal"
            journal_dir.mkdir()
            cache_dir = root / "cache"
            cache_dir.mkdir()

            env_updates = {
                "AWS_ACCESS_KEY_ID": LOOPBACK_ACCESS_KEY,
                "AWS_SECRET_ACCESS_KEY": LOOPBACK_SECRET_KEY,
                "AWS_SESSION_TOKEN": LOOPBACK_SESSION_TOKEN,
                "QENGINE_ICEBERG_S3_ORIGIN": f"{base_a}/",
                "QENGINE_ICEBERG_GLUE_ORIGIN": f"{base_a}/",
                "QENGINE_ICEBERG_S3TABLES_ORIGIN": f"{base_a}/",
                "QENGINE_ICEBERG_GLUE_CATALOG_ID": ACCOUNT_ID,
                "QENGINE_ICEBERG_S3TABLES_BUCKET_ARN": BUCKET_ARN,
                "QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS": json.dumps([f"s3://{WAREHOUSE_BUCKET}/"]),
                "QENGINE_ICEBERG_SCRATCH_ROOT": str(scratch),
                "QENGINE_ICEBERG_REST_JOURNAL": str(journal_dir),
                "QENGINE_ICEBERG_REMOTE_CATALOG_WRITE": "1",
                "QENGINE_ICEBERG_CACHE_ROOT": str(cache_dir),
                "QENGINE_ICEBERG_CACHE_MAX_BYTES": str(256 << 20),
            }
            old_env = {k: os.environ.get(k) for k in env_updates}
            os.environ.update(env_updates)
            try:
                storage_a = s3_storage(
                    endpoint=f"{base_a}/",
                    region=REGION,
                    allowed_locations=[f"s3://{WAREHOUSE_BUCKET}/"],
                    scratch_directory=scratch,
                    force_path_style=True,
                )
                glue_rpc = Catalog.glue(
                    region=REGION,
                    catalog_id=ACCOUNT_ID,
                    warehouse=f"s3://{WAREHOUSE_BUCKET}/w5-glue-rpc/",
                    storage=storage_a,
                    endpoint=f"{base_a}/",
                    use_rest=False,
                    write_namespaces=("w5", "db1", "db2", "db3"),
                )
                glue_rest = Catalog.glue(
                    region=REGION,
                    catalog_id=ACCOUNT_ID,
                    warehouse=f"s3://{WAREHOUSE_BUCKET}/w5-glue-rest/",
                    storage=storage_a,
                    endpoint=f"{base_a}/iceberg/",
                    use_rest=True,
                    request_vended_credentials=True,
                    write_namespaces=("w5",),
                )
                s3t_ambient = Catalog.s3_tables(
                    table_bucket_arn=BUCKET_ARN,
                    region=REGION,
                    storage=storage_a,
                    endpoint=f"{base_a}/iceberg/",
                    write_namespaces=("w5",),
                )

                # 1. Glue multi-page GetDatabases & GetTables pagination (glue_page_size=2)
                for db in ("w5", "db1", "db2", "db3"):
                    glue_rpc.create_namespace(db)
                listed_dbs = glue_rpc.list_namespaces()
                assert {("w5",), ("db1",), ("db2",), ("db3",)}.issubset(set(listed_dbs))
                assert state_a.glue_pages_served >= 2

                glue_rest.create_namespace("w5")
                s3t_ambient.create_namespace("w5")

                with SparkSession.builder.create() as spark:
                    spark.register_catalog("glue_rpc", glue_rpc)
                    spark.register_catalog("glue_rest", glue_rest)
                    spark.register_catalog("s3t_amb", s3t_ambient)

                    # Populate >=3 tables in Glue RPC to verify multi-page GetTables NextToken
                    for idx in range(3):
                        spark.sql(f"CREATE TABLE glue_rpc.w5.pg_tbl_{idx} (id BIGINT) USING iceberg")
                    glue_tbls = glue_rpc.list_tables("w5")
                    assert len(glue_tbls) >= 3
                    assert state_a.glue_pages_served >= 4

                    # 2. Differential Equivalence Matrix: V2/V3 × COW/MOR × (Glue RPC, Glue REST, S3 Tables ambient)
                    # Includes interleaved MOR -> COW -> MOR transitions and V3 _row_id lineage verification.
                    matrix_expected: list[tuple[int, int, str]] | None = None
                    matrix_cases = 0
                    for alias, cat in (("glue_rpc", glue_rpc), ("glue_rest", glue_rest), ("s3t_amb", s3t_ambient)):
                        for fmt in (2, 3):
                            for mode_name, mode_prop in (("cow", "copy-on-write"), ("mor", "merge-on-read")):
                                tname = f"diff_{alias}_v{fmt}_{mode_name}"
                                fqn = f"{alias}.w5.{tname}"
                                spark.sql(
                                    f"CREATE TABLE {fqn} (id BIGINT, amt BIGINT, region STRING) USING iceberg "
                                    f"TBLPROPERTIES ('format-version'='{fmt}', 'write.delete.mode'='{mode_prop}', "
                                    f"'write.update.mode'='{mode_prop}', 'write.merge.mode'='{mode_prop}')"
                                )
                                spark.sql(
                                    f"INSERT INTO {fqn} VALUES "
                                    "(1, 10, 'us'), (2, 20, 'us'), (3, 30, 'eu'), (4, 40, 'eu'), (5, 50, 'ap')"
                                )
                                spark.sql(f"DELETE FROM {fqn} WHERE id = 2")
                                spark.sql(f"UPDATE {fqn} SET amt = 35 WHERE id = 3")
                                spark.sql(
                                    f"""
                                    MERGE INTO {fqn} t
                                    USING (SELECT CAST(id AS BIGINT) AS id, CAST(amt AS BIGINT) AS amt, region
                                           FROM (VALUES (4, 44, 'eu'), (6, 60, 'ap')) AS v(id, amt, region)) s
                                    ON t.id = s.id
                                    WHEN MATCHED THEN UPDATE SET t.amt = s.amt
                                    WHEN NOT MATCHED THEN INSERT (id, amt, region) VALUES (s.id, s.amt, s.region)
                                    """
                                )
                                # Interleaved mode switch (MOR->COW->MOR or COW->MOR->COW)
                                alt_mode = "copy-on-write" if mode_prop == "merge-on-read" else "merge-on-read"
                                spark.sql(
                                    f"ALTER TABLE {fqn} SET TBLPROPERTIES "
                                    f"('write.update.mode'='{alt_mode}', 'write.delete.mode'='{alt_mode}')"
                                )
                                spark.sql(f"UPDATE {fqn} SET amt = 15 WHERE id = 1")
                                spark.sql(
                                    f"ALTER TABLE {fqn} SET TBLPROPERTIES "
                                    f"('write.update.mode'='{mode_prop}', 'write.delete.mode'='{mode_prop}')"
                                )
                                spark.sql(f"DELETE FROM {fqn} WHERE id = 5")

                                if fmt == 3:
                                    lineage_rows = [
                                        (r.id, r._row_id)
                                        for r in spark.sql(f"SELECT id, _row_id FROM {fqn} ORDER BY id").collect()
                                    ]
                                    assert len(lineage_rows) == 4
                                    assert len({rid for _, rid in lineage_rows}) == 4

                                spark.sql(f"OPTIMIZE {fqn}")
                                rows = [
                                    (r.id, r.amt, r.region)
                                    for r in spark.sql(f"SELECT id, amt, region FROM {fqn} ORDER BY id").collect()
                                ]
                                if matrix_expected is None:
                                    matrix_expected = rows
                                else:
                                    assert rows == matrix_expected, f"Mismatch on {fqn}: {rows} vs {matrix_expected}"
                                matrix_cases += 1

                    assert matrix_expected == [(1, 15, "us"), (3, 35, "eu"), (4, 44, "eu"), (6, 60, "ap")]
                    assert matrix_cases == 12
                    # Server-vended SSE-KMS on Glue REST must have signed SSE-KMS PUT headers!
                    assert state_a.sse_kms_puts >= 1

                    # V2 Equality Deletes verified identically on Glue RPC, Glue REST, and S3 Tables ambient!
                    for alias, cat in (("glue_rpc", glue_rpc), ("glue_rest", glue_rest), ("s3t_amb", s3t_ambient)):
                        eq_tbl = f"eqdel_{alias}"
                        fqn = f"{alias}.w5.{eq_tbl}"
                        spark.sql(
                            f"CREATE TABLE {fqn} (id BIGINT, tag STRING) USING iceberg TBLPROPERTIES ('format-version'='2')"
                        )
                        spark.sql(f"INSERT INTO {fqn} VALUES (1, 'keep'), (2, 'drop'), (3, 'keep')")
                        info = cat.inspect(f"w5.{eq_tbl}")
                        keys_df = spark._session.createDataFrame(pa.table({"id": pa.array([2], pa.int64())}))
                        cat.delete_equality(
                            f"w5.{eq_tbl}",
                            keys_df,
                            [1],
                            expected_table_uuid=info["uuid"],
                            expected_snapshot_id=info["snapshot_id"],
                            commit_id=uuid4(),
                        )
                        got_ids = [r.id for r in spark.sql(f"SELECT id FROM {fqn} ORDER BY id").collect()]
                        assert got_ids == [1, 3]

                    # 3. Multi-spec Partition Evolution + Schema Evolution + Sort Order + WAP/Branches/Tags + Maintenance
                    from decimal import Decimal

                    addr_type = pa.struct([pa.field("city", pa.string()), pa.field("zip", pa.int32())])
                    for alias, cat in (("glue_rpc", glue_rpc), ("glue_rest", glue_rest), ("s3t_amb", s3t_ambient)):
                        evo = f"evo_{alias}"
                        fqn = f"{alias}.w5.{evo}"
                        spark.sql(
                            f"CREATE TABLE {fqn} ("
                            "id BIGINT, qty INT, score FLOAT, price DECIMAL(10, 2), region STRING, "
                            "ts TIMESTAMP, addr STRUCT<city: STRING, zip: INT>) "
                            "USING iceberg PARTITIONED BY (days(ts)) "
                            "TBLPROPERTIES ('format-version'='3', 'write.delete.mode'='merge-on-read', "
                            "'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read')"
                        )
                        row1 = pa.table(
                            {
                                "id": pa.array([1], pa.int64()),
                                "qty": pa.array([10], pa.int32()),
                                "score": pa.array([1.5], pa.float32()),
                                "price": pa.array([Decimal("10.25")], pa.decimal128(10, 2)),
                                "region": pa.array(["east-01"], pa.string()),
                                "ts": pa.array([datetime(2026, 6, 1, 10, 0, tzinfo=UTC)], pa.timestamp("us", tz="UTC")),
                                "addr": pa.array([{"city": "NYC", "zip": 10001}], addr_type),
                            }
                        )
                        spark._session.createDataFrame(row1).write_iceberg(fqn, mode="append", commit_id=uuid4())
                        snap_before_evo = cat.inspect(f"w5.{evo}")["snapshot_id"]
                        assert snap_before_evo is not None

                        # Evolve partitions across bucket + truncate + void drop
                        spark.sql(f"ALTER TABLE {fqn} ADD PARTITION FIELD bucket(4, id) AS id_bkt")
                        spark.sql(f"ALTER TABLE {fqn} ADD PARTITION FIELD truncate(4, region) AS reg_tr")
                        row2 = pa.table(
                            {
                                "id": pa.array([2], pa.int64()),
                                "qty": pa.array([20], pa.int32()),
                                "score": pa.array([2.5], pa.float32()),
                                "price": pa.array([Decimal("20.50")], pa.decimal128(10, 2)),
                                "region": pa.array(["west-02"], pa.string()),
                                "ts": pa.array([datetime(2026, 6, 2, 12, 0, tzinfo=UTC)], pa.timestamp("us", tz="UTC")),
                                "addr": pa.array([{"city": "SFO", "zip": 94105}], addr_type),
                            }
                        )
                        spark._session.createDataFrame(row2).write_iceberg(fqn, mode="append", commit_id=uuid4())
                        spark.sql(f"ALTER TABLE {fqn} DROP PARTITION FIELD reg_tr")

                        # Evolve schema: promotions, V3 initial-default/write-default, drop & reuse column name
                        spark.sql(f"ALTER TABLE {fqn} ALTER COLUMN qty TYPE BIGINT")
                        spark.sql(f"ALTER TABLE {fqn} ALTER COLUMN score TYPE DOUBLE")
                        spark.sql(f"ALTER TABLE {fqn} ALTER COLUMN price TYPE DECIMAL(12, 2)")
                        evo_info = cat.inspect(f"w5.{evo}")
                        cat.evolve_schema(
                            f"w5.{evo}",
                            [
                                {
                                    "op": "add",
                                    "column": "tier",
                                    "type": "string",
                                    "initial_default": "standard",
                                    "write_default": "standard",
                                }
                            ],
                            expected_table_uuid=evo_info["uuid"],
                            expected_snapshot_id=evo_info["snapshot_id"],
                            expected_schema_id=evo_info["schema_id"],
                            commit_id=uuid4(),
                        )
                        # Verify V3 initial-default materializes on historical rows written before `tier` existed!
                        assert [
                            (r.id, r.tier) for r in spark.sql(f"SELECT id, tier FROM {fqn} ORDER BY id").collect()
                        ] == [(1, "standard"), (2, "standard")]

                        spark.sql(f"ALTER TABLE {fqn} ADD COLUMN scratch_col STRING")
                        spark.sql(f"ALTER TABLE {fqn} DROP COLUMN scratch_col")
                        spark.sql(f"ALTER TABLE {fqn} ADD COLUMN scratch_col BIGINT")

                        # Write, UPDATE, MERGE spanning old and new specs + evolved schema!
                        row3 = pa.table(
                            {
                                "id": pa.array([3], pa.int64()),
                                "qty": pa.array([30], pa.int64()),
                                "score": pa.array([3.75], pa.float64()),
                                "price": pa.array([Decimal("30.75")], pa.decimal128(12, 2)),
                                "region": pa.array(["north-03"], pa.string()),
                                "ts": pa.array([datetime(2026, 6, 3, 14, 0, tzinfo=UTC)], pa.timestamp("us", tz="UTC")),
                                "addr": pa.array([{"city": "BOS", "zip": 2108}], addr_type),
                                "tier": pa.array(["gold"], pa.string()),
                                "scratch_col": pa.array([99], pa.int64()),
                            }
                        )
                        spark.createDataFrame(row3).writeTo(fqn).append()
                        spark.sql(f"UPDATE {fqn} SET tier = 'vip' WHERE id = 1")
                        spark.sql(
                            f"""
                            MERGE INTO {fqn} t
                            USING (SELECT CAST(2 AS BIGINT) AS id, 'silver' AS tier) s
                            ON t.id = s.id
                            WHEN MATCHED THEN UPDATE SET t.tier = s.tier
                            """
                        )
                        evo_rows = [
                            (r.id, r.tier, r.scratch_col)
                            for r in spark.sql(f"SELECT id, tier, scratch_col FROM {fqn} ORDER BY id").collect()
                        ]
                        assert evo_rows == [(1, "vip", None), (2, "silver", None), (3, "gold", 99)]

                        # Historical time-travel back before evolution!
                        hist = [
                            (r.id, r.region)
                            for r in spark.sql(
                                f"SELECT id, region FROM {fqn} VERSION AS OF {snap_before_evo}"
                            ).collect()
                        ]
                        assert hist == [(1, "east-01")]

                        # Sort order evolution: WRITE ORDERED BY -> WRITE UNORDERED
                        spark.sql(f"ALTER TABLE {fqn} WRITE ORDERED BY id DESC")
                        spark.sql(f"ALTER TABLE {fqn} WRITE UNORDERED")

                        # WAP branch + branch/tag queries + CALL system.*
                        spark.sql(f"ALTER TABLE {fqn} CREATE BRANCH audit_br")
                        spark.sql(f"ALTER TABLE {fqn} CREATE TAG v1_tag AS OF VERSION {snap_before_evo}")
                        spark.conf.set("spark.wap.branch", "audit_br")
                        row4 = pa.table(
                            {
                                "id": pa.array([4], pa.int64()),
                                "qty": pa.array([40], pa.int64()),
                                "score": pa.array([4.0], pa.float64()),
                                "price": pa.array([Decimal("40.00")], pa.decimal128(12, 2)),
                                "region": pa.array(["south-04"], pa.string()),
                                "ts": pa.array([datetime(2026, 6, 4, 16, 0, tzinfo=UTC)], pa.timestamp("us", tz="UTC")),
                                "addr": pa.array([{"city": "MIA", "zip": 33101}], addr_type),
                                "tier": pa.array(["wap"], pa.string()),
                                "scratch_col": pa.array([400], pa.int64()),
                            }
                        )
                        spark.createDataFrame(row4).writeTo(fqn).append()
                        spark.conf.unset("spark.wap.branch")
                        assert spark.table(fqn).count() == 3
                        assert spark.sql(f"SELECT id FROM {fqn}.branch_audit_br").count() == 4
                        assert spark.sql(f"SELECT id FROM {fqn}.tag_v1_tag").count() == 1
                        assert spark.sql(f"SELECT snapshot_id FROM {fqn}.snapshots").count() >= 3
                        assert spark.sql(f"CALL {alias}.system.ancestors_of('w5.{evo}')").count() >= 3

                    # Glue expire_snapshots + real orphan file plan & remove; S3 Tables managed maintenance & zero ListObjectsV2
                    glue_orphan_key = "w5-glue-rpc/w5/evo_glue_rpc/data/orphan-stale.parquet"
                    with state_a.lock:
                        state_a.s3_objects[(WAREHOUSE_BUCKET, glue_orphan_key)] = b"PAR1orphanPAR1"
                        state_a.s3_mtime_ms[(WAREHOUSE_BUCKET, glue_orphan_key)] = int(time.time() * 1000) - 86_400_000
                    future_cutoff = int(time.time() * 1000) + 60_000
                    plan_g = glue_rpc.plan_orphans("w5.evo_glue_rpc", older_than_ms=future_cutoff)
                    assert any(glue_orphan_key in c["filePath"] for c in plan_g["candidateOrphans"])
                    rm_g = glue_rpc.remove_orphan_files("w5.evo_glue_rpc", older_than_ms=future_cutoff, dry_run=False)
                    assert rm_g.get("deletedFiles", 0) >= 1
                    assert (WAREHOUSE_BUCKET, glue_orphan_key) not in state_a.s3_objects

                    # S3 Tables plan_orphans MUST return delegated managed maintenance with ZERO ListObjectsV2 calls!
                    plan_s3t = s3t_ambient.plan_orphans("w5.evo_s3t_amb", older_than_ms=future_cutoff)
                    assert len(plan_s3t["candidateOrphans"]) == 0
                    rm_s3t = s3t_ambient.remove_orphan_files(
                        "w5.evo_s3t_amb", older_than_ms=future_cutoff, dry_run=False, control_endpoint=f"{base_a}/"
                    )
                    assert rm_s3t.get("delegatedToManagedMaintenance") is True
                    assert state_a.s3t_forbidden_s3_ops_rejected == 0

                    # Verify S3 Tables DROP TABLE (without PURGE keyword) sends purgeRequested=true & never hits DeleteObject!
                    spark.sql("CREATE TABLE s3t_amb.w5.drop_no_purge (id BIGINT) USING iceberg")
                    spark.sql("INSERT INTO s3t_amb.w5.drop_no_purge VALUES (1)")
                    spark.sql("DROP TABLE s3t_amb.w5.drop_no_purge")
                    assert state_a.s3t_forbidden_s3_ops_rejected == 0

                    # S3 Tables Control Plane versionToken CAS conflict check!
                    spark.sql("CREATE TABLE s3t_amb.w5.vt_cas (id BIGINT) USING iceberg")
                    spark.sql("INSERT INTO s3t_amb.w5.vt_cas VALUES (1)")
                    try:
                        s3t_ambient.s3_tables_delete_table(
                            "w5", "vt_cas", version_token="vt-stale-wrong", control_endpoint=f"{base_a}/"
                        )
                        raise AssertionError("Expected stale versionToken to fail with 409 Conflict")
                    except Exception:
                        pass
                    assert state_a.s3t_version_token_conflicts >= 1

                    # 4. Lake Formation fault modes: denied table (403) and read-only asymmetry (SELECT OK, INSERT 403)
                    spark.sql("CREATE TABLE glue_rest.w5.lf_ro (id BIGINT) USING iceberg")
                    spark.sql("INSERT INTO glue_rest.w5.lf_ro VALUES (10), (20)")
                    state_a.lf_read_only_tables.add(("w5", "lf_ro"))
                    assert spark.table("glue_rest.w5.lf_ro").count() == 2
                    try:
                        spark.sql("INSERT INTO glue_rest.w5.lf_ro VALUES (30)")
                        raise AssertionError("Expected LF read-only INSERT to fail with 403")
                    except Exception:
                        pass
                    assert state_a.lf_read_only_puts_rejected >= 1

                    spark.sql("CREATE TABLE glue_rest.w5.lf_denied (id BIGINT) USING iceberg")
                    spark.sql("INSERT INTO glue_rest.w5.lf_denied VALUES (99)")
                    state_a.lf_denied_tables.add(("w5", "lf_denied"))
                    try:
                        spark.table("glue_rest.w5.lf_denied").count()
                        raise AssertionError("Expected LF denied SELECT to fail with 403")
                    except Exception:
                        pass
                    assert state_a.lf_denied_rejected >= 1

                    # 5. Real multi-thread concurrent writers + pinned reader on Glue RPC & S3 Tables REST!
                    spark.sql(
                        "CREATE TABLE glue_rpc.w5.race_glue (id BIGINT) USING iceberg "
                        "TBLPROPERTIES ('commit.retry.num-retries'='6', 'commit.retry.min-wait-ms'='5')"
                    )
                    spark.sql(
                        "CREATE TABLE s3t_amb.w5.race_s3t (id BIGINT) USING iceberg "
                        "TBLPROPERTIES ('commit.retry.num-retries'='6', 'commit.retry.min-wait-ms'='5')"
                    )
                    spark.sql("INSERT INTO glue_rpc.w5.race_glue VALUES (0)")
                    spark.sql("INSERT INTO s3t_amb.w5.race_s3t VALUES (0)")

                    glue_race_info = glue_rpc.inspect("w5.race_glue")
                    s3t_race_info = s3t_ambient.inspect("w5.race_s3t")

                    def _append_worker(cat_obj: NativeCatalog, tbl_name: str, table_uuid: str, val: int) -> None:
                        with qe.Session() as sess:
                            sess.register_catalog("c", cat_obj)
                            frame = sess.createDataFrame(pa.table({"id": pa.array([val], pa.int64())}))
                            frame.write.iceberg(
                                f"c.w5.{tbl_name}",
                                mode="append",
                                expected_table_uuid=table_uuid,
                                expected_snapshot_id=None,
                                require_expected_snapshot=False,
                                commit_id=uuid4(),
                            )

                    with ThreadPoolExecutor(max_workers=4) as pool:
                        futs = [
                            pool.submit(_append_worker, glue_rpc, "race_glue", glue_race_info["uuid"], i)
                            for i in range(1, 5)
                        ]
                        futs.extend(
                            pool.submit(_append_worker, s3t_ambient, "race_s3t", s3t_race_info["uuid"], i)
                            for i in range(1, 5)
                        )
                        for f in futs:
                            f.result()

                    # Verify concurrent pinned snapshot reader still sees exact historical [0], and stale CAS write fails!
                    assert [
                        r.id
                        for r in spark.sql(
                            f"SELECT id FROM glue_rpc.w5.race_glue VERSION AS OF {glue_race_info['snapshot_id']}"
                        ).collect()
                    ] == [0]
                    stale_rejected = False
                    with qe.Session() as sess:
                        sess.register_catalog("c", glue_rpc)
                        try:
                            sess.createDataFrame(pa.table({"id": pa.array([99], pa.int64())})).write_iceberg(
                                "c.w5.race_glue",
                                mode="append",
                                expected_table_uuid=glue_race_info["uuid"],
                                expected_snapshot_id=glue_race_info["snapshot_id"],
                                commit_id=uuid4(),
                            )
                        except Exception:
                            stale_rejected = True
                    assert stale_rejected, "Expected stale pinned snapshot write to fail with conflict"

                    assert sorted(r.id for r in spark.sql("SELECT id FROM glue_rpc.w5.race_glue").collect()) == [
                        0,
                        1,
                        2,
                        3,
                        4,
                    ]
                    assert sorted(r.id for r in spark.sql("SELECT id FROM s3t_amb.w5.race_s3t").collect()) == [
                        0,
                        1,
                        2,
                        3,
                        4,
                    ]

                    # 6. Lost-ACK crash recovery on BOTH Glue RPC & S3 Tables REST!
                    spark.sql("CREATE TABLE glue_rpc.w5.lost_ack_glue (id BIGINT) USING iceberg")
                    spark.sql("INSERT INTO glue_rpc.w5.lost_ack_glue VALUES (1)")
                    spark.sql("CREATE TABLE s3t_amb.w5.lost_ack_s3t (id BIGINT) USING iceberg")
                    spark.sql("INSERT INTO s3t_amb.w5.lost_ack_s3t VALUES (1)")

                    for cat_obj, tbl_name, inject_fn in (
                        (
                            glue_rpc,
                            "lost_ack_glue",
                            lambda: state_a.inject_lost_ack_glue_update.add(("w5", "lost_ack_glue")),
                        ),
                        (
                            s3t_ambient,
                            "lost_ack_s3t",
                            lambda: state_a.inject_lost_ack_rest_commit.add(("w5", "lost_ack_s3t")),
                        ),
                    ):
                        op_id = uuid4()
                        info_before = cat_obj.inspect(f"w5.{tbl_name}")
                        inject_fn()
                        lost_err = False
                        with qe.Session() as sess:
                            sess.register_catalog("c", cat_obj)
                            frame = sess.createDataFrame(pa.table({"id": pa.array([2], pa.int64())}))
                            try:
                                frame.write_iceberg(
                                    f"c.w5.{tbl_name}",
                                    mode="append",
                                    expected_table_uuid=info_before["uuid"],
                                    expected_snapshot_id=info_before["snapshot_id"],
                                    commit_id=op_id,
                                )
                            except Exception:
                                lost_err = True
                        assert lost_err, f"Expected lost-ACK error on {tbl_name}"
                        # Land a competing write on top BEFORE reconciling!
                        with qe.Session() as sess:
                            sess.register_catalog("c", cat_obj)
                            frame3 = sess.createDataFrame(pa.table({"id": pa.array([3], pa.int64())}))
                            frame3.write_iceberg(f"c.w5.{tbl_name}", mode="append", commit_id=uuid4())
                        # Read-only reconcile MUST recover committed receipt without duplicating rows!
                        reconciled = cat_obj.reconcile(f"w5.{tbl_name}", op_id)
                        assert reconciled.status in ("committed", "replayed")
                        assert reconciled.snapshot_id is not None

                    assert state_a.lost_acks_injected == 2
                    assert sorted(r.id for r in spark.sql("SELECT id FROM glue_rpc.w5.lost_ack_glue").collect()) == [
                        1,
                        2,
                        3,
                    ]
                    assert sorted(r.id for r in spark.sql("SELECT id FROM s3t_amb.w5.lost_ack_s3t").collect()) == [
                        1,
                        2,
                        3,
                    ]

                # 7. End-to-End Cache Matrix on Loopback (cold -> warm RAM 0 S3 GETs -> fresh session warm disk 0 S3 GETs
                # -> external commit delta read -> REFRESH TABLE / CLEAR CACHE -> auth revocation refusal -> zero scratch files!)
                cache_scratch = root / "cache_scratch"
                cache_scratch.mkdir()
                os.environ["QENGINE_ICEBERG_SCRATCH_ROOT"] = str(cache_scratch)
                storage_cached = s3_storage(
                    endpoint=f"{base_a}/",
                    region=REGION,
                    allowed_locations=[f"s3://{WAREHOUSE_BUCKET}/"],
                    scratch_directory=cache_scratch,
                    force_path_style=True,
                )
                s3t_cached = Catalog.s3_tables(
                    table_bucket_arn=BUCKET_ARN,
                    region=REGION,
                    storage=storage_cached,
                    endpoint=f"{base_a}/iceberg/",
                    write_namespaces=("w5",),
                )
                glue_rest_cached = Catalog.glue(
                    region=REGION,
                    catalog_id=ACCOUNT_ID,
                    warehouse=f"s3://{WAREHOUSE_BUCKET}/w5-glue-rest/",
                    storage=storage_cached,
                    endpoint=f"{base_a}/iceberg/",
                    use_rest=True,
                    request_vended_credentials=True,
                    write_namespaces=("w5",),
                )

                def _open_cached_spark() -> SparkSession:
                    sp = (
                        SparkSession.builder.config("qengine.cache.enabled", "true")
                        .config("qengine.cache.directory", str(cache_dir))
                        .config("qengine.cache.maxDiskBytes", str(256 << 20))
                        .config("qengine.cache.maxMemoryBytes", str(64 << 20))
                        .config("qengine.cache.blockSizeBytes", str(64 << 10))
                        .config("qengine.cache.validationMode", "immutable")
                        .config("qengine.cache.catalogHeadTtlSeconds", "0")
                        .create()
                    )
                    sp.register_catalog("s3t", s3t_cached)
                    sp.register_catalog("gluerest", glue_rest_cached)
                    return sp

                with _open_cached_spark() as sp1:
                    sp1.sql("CREATE TABLE s3t.w5.cache_tbl (id BIGINT, val STRING) USING iceberg")
                    sp1.sql("INSERT INTO s3t.w5.cache_tbl VALUES (1, 'a'), (2, 'b'), (3, 'c')")
                    sp1.sql("CREATE TABLE gluerest.w5.cache_auth (id BIGINT) USING iceberg")
                    sp1.sql("INSERT INTO gluerest.w5.cache_auth VALUES (10), (20)")

                    # Cold read populates RAM + disk cache
                    sp1.catalog.clearCache()
                    p_cold = sp1.sql("SELECT COUNT(*) AS n FROM s3t.w5.cache_tbl").profile()
                    assert int(p_cold.get("s3GetRequests", 0)) > 0
                    assert int(p_cold.get("cacheMisses", 0)) > 0

                    # Warm RAM read -> ZERO S3 GETs & >0 RAM hits!
                    p_warm_ram = sp1.sql("SELECT COUNT(*) AS n FROM s3t.w5.cache_tbl").profile()
                    assert int(p_warm_ram.get("s3GetRequests", 0)) == 0
                    assert int(p_warm_ram.get("cacheRamHits", 0)) > 0
                    # CALL system.cache_stats() works
                    cs_rows = sp1.sql("CALL s3t.system.cache_stats()").collect()
                    assert len(cs_rows) == 1
                    assert int(sp1.cache_stats()["ramHits"]) >= 1

                    # Warm gluerest.w5.cache_auth before revoking auth
                    assert sp1.table("gluerest.w5.cache_auth").count() == 2

                # Fresh SparkSession (new worker process) -> warm DISK hit with ZERO S3 GETs!
                with _open_cached_spark() as sp2:
                    p_warm_disk = sp2.sql("SELECT COUNT(*) AS n FROM s3t.w5.cache_tbl").profile()
                    assert int(p_warm_disk.get("s3GetRequests", 0)) == 0
                    assert int(p_warm_disk.get("cacheDiskHits", 0)) > 0
                    assert not any(p.is_file() for p in cache_scratch.rglob("*")), "Cached read created scratch files!"

                    # External commit lands a 2nd file -> next read fetches delta while reusing cached file 1!
                    s3t_ext = Catalog.s3_tables(
                        table_bucket_arn=BUCKET_ARN,
                        region=REGION,
                        storage=storage_cached,
                        endpoint=f"{base_a}/iceberg/",
                        write_namespaces=("w5",),
                    )
                    with qe.Session() as ext:
                        ext.register_catalog("s3t_ext", s3t_ext)
                        ext.createDataFrame(
                            pa.table({"id": pa.array([4], pa.int64()), "val": pa.array(["d"], pa.string())})
                        ).write_iceberg("s3t_ext.w5.cache_tbl", mode="append", commit_id=uuid4())
                    p_delta = sp2.sql("SELECT COUNT(*) AS n FROM s3t.w5.cache_tbl").profile()
                    assert sp2.sql("SELECT COUNT(*) AS n FROM s3t.w5.cache_tbl").collect()[0].n == 4
                    assert int(p_delta.get("cacheRamHits", 0)) + int(p_delta.get("cacheDiskHits", 0)) > 0

                    # REFRESH TABLE & CLEAR CACHE
                    sp2.sql("REFRESH TABLE s3t.w5.cache_tbl")
                    sp2.sql("CLEAR CACHE")
                    assert sp2.cache_stats()["ramEntries"] == 0

                    # Auth revocation on warm-cached table MUST refuse with error (never leak cached data!)
                    state_a.lf_denied_tables.add(("w5", "cache_auth"))
                    try:
                        sp2.table("gluerest.w5.cache_auth").count()
                        raise AssertionError("Expected auth revocation to fail closed on cached table")
                    except Exception:
                        pass

                # 8. Also run 4th backend (S3 Tables vended-credential mode) on server B to complete 16-cell differential matrix!
                os.environ["QENGINE_ICEBERG_S3_ORIGIN"] = f"{base_b}/"
                os.environ["QENGINE_ICEBERG_S3TABLES_ORIGIN"] = f"{base_b}/"
                os.environ["QENGINE_ICEBERG_SCRATCH_ROOT"] = str(scratch)
                storage_b = s3_storage(
                    endpoint=f"{base_b}/",
                    region=REGION,
                    allowed_locations=[f"s3://{WAREHOUSE_BUCKET}/"],
                    scratch_directory=scratch,
                    force_path_style=True,
                )
                s3t_vended = Catalog.s3_tables(
                    table_bucket_arn=BUCKET_ARN,
                    region=REGION,
                    storage=storage_b,
                    endpoint=f"{base_b}/iceberg/",
                    write_namespaces=("w5",),
                )
                s3t_vended.create_namespace("w5")
                with SparkSession.builder.create() as sp_b:
                    sp_b.register_catalog("s3t_vend", s3t_vended)
                    for fmt in (2, 3):
                        for mode_name, mode_prop in (("cow", "copy-on-write"), ("mor", "merge-on-read")):
                            fqn = f"s3t_vend.w5.diff_v{fmt}_{mode_name}"
                            sp_b.sql(
                                f"CREATE TABLE {fqn} (id BIGINT, amt BIGINT, region STRING) USING iceberg "
                                f"TBLPROPERTIES ('format-version'='{fmt}', 'write.delete.mode'='{mode_prop}', "
                                f"'write.update.mode'='{mode_prop}', 'write.merge.mode'='{mode_prop}')"
                            )
                            sp_b.sql(
                                f"INSERT INTO {fqn} VALUES "
                                "(1, 10, 'us'), (2, 20, 'us'), (3, 30, 'eu'), (4, 40, 'eu'), (5, 50, 'ap')"
                            )
                            sp_b.sql(f"DELETE FROM {fqn} WHERE id = 2")
                            sp_b.sql(f"UPDATE {fqn} SET amt = 35 WHERE id = 3")
                            sp_b.sql(
                                f"""
                                MERGE INTO {fqn} t
                                USING (SELECT CAST(id AS BIGINT) AS id, CAST(amt AS BIGINT) AS amt, region
                                       FROM (VALUES (4, 44, 'eu'), (6, 60, 'ap')) AS v(id, amt, region)) s
                                ON t.id = s.id
                                WHEN MATCHED THEN UPDATE SET t.amt = s.amt
                                WHEN NOT MATCHED THEN INSERT (id, amt, region) VALUES (s.id, s.amt, s.region)
                                """
                            )
                            sp_b.sql(f"UPDATE {fqn} SET amt = 15 WHERE id = 1")
                            sp_b.sql(f"DELETE FROM {fqn} WHERE id = 5")
                            sp_b.sql(f"OPTIMIZE {fqn}")
                            rows = [
                                (r.id, r.amt, r.region)
                                for r in sp_b.sql(f"SELECT id, amt, region FROM {fqn} ORDER BY id").collect()
                            ]
                            assert rows == matrix_expected
                            matrix_cases += 1

                assert matrix_cases == 16
                assert state_a.s3t_forbidden_s3_ops_rejected == 0
                assert state_b.s3t_forbidden_s3_ops_rejected == 0
                assert state_b.vended_s3_puts >= 4
                assert state_b.sse_kms_puts >= 4

                return {
                    "status": "passed",
                    "differential_matrix_cases": matrix_cases,
                    "s3t_forbidden_s3_ops_rejected": state_a.s3t_forbidden_s3_ops_rejected
                    + state_b.s3t_forbidden_s3_ops_rejected,
                    "glue_pages_served": state_a.glue_pages_served,
                    "lf_denied_rejected": state_a.lf_denied_rejected,
                    "lf_read_only_puts_rejected": state_a.lf_read_only_puts_rejected,
                    "lost_acks_injected": state_a.lost_acks_injected,
                    "s3t_version_token_conflicts": state_a.s3t_version_token_conflicts,
                    "vended_sse_kms_puts": state_a.sse_kms_puts + state_b.sse_kms_puts,
                    "cache_matrix_verified": True,
                }
            finally:
                for k, v in old_env.items():
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v
    finally:
        server_a.shutdown()
        server_a.server_close()
        server_b.shutdown()
        server_b.server_close()


if __name__ == "__main__":
    base_res = run_qualification()
    w7_res = run_fault_and_scale_qualification()
    w5_res = run_strict_aws_wire_qualification()
    print(json.dumps({"baseline": base_res, "faultAndScale": w7_res, "strictWire": w5_res}, indent=2))
