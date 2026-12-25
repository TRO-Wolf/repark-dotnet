"""Run native REST/local and REST/S3 reads against deterministic loopback Java-table mocks."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock, Thread
from typing import Any, cast
from urllib.parse import parse_qs, unquote, urlsplit

import pytest
from repark_dotnet import QueryError, Session
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.iceberg._remote import local_storage, remote_settings, s3_storage

_FIXTURE = Path(__file__).resolve().parents[1] / "fixtures/iceberg/v2-deletes"
_LOGICAL = "iceberg-fixture://v2-deletes/"
_STORAGE = "s3://fixture-bucket/warehouse/v2-deletes/"
_OBJECT = "/fixture-bucket/warehouse/v2-deletes/"
_TABLE = "shop.ns.table"
_REST_TOKEN = "fixture-catalog-only-token"
_SECRET = "fixture-only-secret"
_SESSION_TOKEN = "fixture-s3-only-session"
_GLUE_ACCOUNT = "123456789012"


@dataclass
class _Mock:
    objects: dict[str, bytes] = field(default_factory=dict)
    revision: int = 3
    metadata_relative: str | None = None
    range_fault: str | None = None
    corrupt_delete: bool = False
    corrupt_inventory: bool = False
    deny_s3: bool = False
    rest_requests: list[tuple[str, str, dict[str, str]]] = field(default_factory=list)
    s3_requests: list[tuple[str, str, dict[str, str]]] = field(default_factory=list)
    rest_uri: str = ""
    s3_uri: str = ""
    glue_account: str = _GLUE_ACCOUNT
    glue_error: bool = False
    glue_requests: list[tuple[str, dict[str, str], dict[str, Any]]] = field(default_factory=list)


@contextmanager
def _servers() -> Iterator[_Mock]:
    state = _Mock(
        objects={str(path.relative_to(_FIXTURE)): path.read_bytes() for path in _FIXTURE.rglob("*") if path.is_file()}
    )

    request_lock = Lock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, _format: str, *args: object) -> None:
            pass

        def response(self, status: int, body: bytes = b"", **headers: str) -> None:
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name.replace("_", "-"), value)
            if "Content_Length" not in headers:
                self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def do_HEAD(self) -> None:
            self.do_GET()

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 1024:
                self.response(400)
                return
            raw = self.rfile.read(length)
            body = json.loads(raw)
            headers = dict(self.headers.items())
            state.glue_requests.append((self.path, headers, body))
            if (
                self.path != "/"
                or self.headers.get("X-Amz-Target") != "AWSGlue.GetTable"
                or "/us-east-1/glue/aws4_request" not in self.headers.get("Authorization", "")
                or self.headers.get("x-amz-security-token") != _SESSION_TOKEN
                or self.headers.get("x-amz-content-sha256") != hashlib.sha256(raw).hexdigest()
                or body != {"CatalogId": _GLUE_ACCOUNT, "DatabaseName": "ns", "Name": "table"}
            ):
                self.response(403)
                return
            if state.glue_error:
                self.response(400, json.dumps({"__type": "AccessDeniedException", "Message": _SECRET}).encode())
                return
            relative = state.metadata_relative or f"metadata/v{state.revision}.metadata.json"
            self.response(
                200,
                json.dumps(
                    {
                        "Table": {
                            "CatalogId": state.glue_account,
                            "DatabaseName": "ns",
                            "Name": "table",
                            "TableType": "EXTERNAL_TABLE",
                            "Parameters": {"table_type": "ICEBERG", "metadata_location": _LOGICAL + relative},
                        }
                    }
                ).encode(),
                Content_Type="application/x-amz-json-1.1",
            )

        def do_GET(self) -> None:
            headers = dict(self.headers.items())
            if cast(ThreadingHTTPServer, self.server).server_port == urlsplit(state.rest_uri).port:
                state.rest_requests.append((self.command, self.path, headers))
                if self.headers.get("Authorization") != f"Bearer {_REST_TOKEN}":
                    self.response(403)
                elif self.path.split("?")[0] == "/v1/config":
                    self.response(
                        200, b'{"defaults":{},"overrides":{"prefix":"catalog"}}', Content_Type="application/json"
                    )
                elif self.path.split("?")[0] == "/v1/catalog/namespaces/ns/tables":
                    self.response(
                        200, b'{"identifiers":[{"namespace":["ns"],"name":"table"}]}', Content_Type="application/json"
                    )
                elif self.path == "/v1/catalog/namespaces/ns/tables/table":
                    relative = state.metadata_relative or f"metadata/v{state.revision}.metadata.json"
                    body = json.dumps(
                        {"metadata-location": _LOGICAL + relative, "metadata": json.loads(state.objects[relative])}
                    ).encode()
                    self.response(200, body, Content_Type="application/json")
                else:
                    self.response(404)
                return
            with request_lock:
                state.s3_requests.append((self.command, self.path, headers))
                range_fault = (
                    state.range_fault
                    if state.range_fault
                    and sum(
                        command == "GET" and "contracts/ranges/data.parquet" in path
                        for command, path, _ in state.s3_requests
                    )
                    > 1
                    else None
                )
            if (
                state.deny_s3
                or not self.headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256 ")
                or self.headers.get("x-amz-security-token") != _SESSION_TOKEN
            ):
                self.response(403)
                return
            parsed = urlsplit(self.path)
            relative = unquote(parsed.path.removeprefix(_OBJECT))
            if not parsed.path.startswith(_OBJECT) or relative not in state.objects:
                self.response(404)
                return
            body = state.objects[relative]
            etag = '"' + hashlib.sha256(body).hexdigest() + '"'
            version = "v-" + etag[1:9]
            identity = {"ETag": etag, "x_amz_version_id": version}
            if self.command == "HEAD":
                self.response(200, b"", Content_Length=str(len(body)), **identity)
                return
            if self.headers.get("If-Match") != etag:
                self.response(412)
                return
            if parse_qs(parsed.query).get("versionId") != [version]:
                self.response(404)
                return
            match = re.fullmatch(r"bytes=(\d+)-(\d+)", self.headers.get("Range", ""))
            if match is None:
                self.response(400)
                return
            start, end = map(int, match.groups())
            if not 0 <= start <= end < len(body):
                self.response(416)
                return
            if state.corrupt_inventory and relative.endswith(".avro") and start > 0:
                identity["x_amz_version_id"] = "unexpected-version"
            if state.corrupt_delete and relative == "delete/equality.parquet":
                identity["ETag"] = '"corrupt-after-pin"'
            payload = body[start : end + 1]
            fault = range_fault if relative == "contracts/ranges/data.parquet" else None
            result = {
                "Content_Range": f"bytes {start}-{end}/{len(body)}",
                "Content_Length": str(len(payload)),
                **identity,
            }
            if fault == "Body":
                payload = payload[:-1]
            elif fault == "ETag":
                result["ETag"] = '"changed"'
            elif fault == "VersionId":
                result["x_amz_version_id"] = "changed"
            elif fault == "ContentRange":
                result["Content_Range"] = f"bytes 0-0/{len(body)}"
            elif fault == "ContentLength":
                result["Content_Length"] = str(len(payload) + 1)
            self.response(206, payload, **result)

    servers = [ThreadingHTTPServer(("127.0.0.1", 0), Handler) for _ in range(2)]
    state.rest_uri, state.s3_uri = (f"http://127.0.0.1:{server.server_port}/" for server in servers)
    threads = [Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True) for server in servers]
    for thread in threads:
        thread.start()
    try:
        yield state
    finally:
        for server in servers:
            server.shutdown()
            server.server_close()
        for thread in threads:
            thread.join(timeout=5)
            assert not thread.is_alive()


@pytest.fixture
def remote(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[_Mock, Path]]:
    with _servers() as state:
        for key, value in {
            "REPARK_ICEBERG_REST_ORIGIN": state.rest_uri,
            "REPARK_ICEBERG_REST_TOKEN": _REST_TOKEN,
            "REPARK_ICEBERG_GLUE_ORIGIN": state.rest_uri,
            "REPARK_ICEBERG_GLUE_CATALOG_ID": _GLUE_ACCOUNT,
            "REPARK_ICEBERG_S3_ORIGIN": state.s3_uri,
            "REPARK_ICEBERG_S3_ALLOWED_LOCATIONS": json.dumps([_STORAGE]),
            "REPARK_ICEBERG_LOCAL_WAREHOUSE": str(_FIXTURE.absolute()),
            "REPARK_ICEBERG_SCRATCH_ROOT": str(tmp_path),
            "REPARK_ICEBERG_SCRATCH_MAX_BYTES": str(16 << 10),
            "AWS_ACCESS_KEY_ID": "FIXTUREACCESS",
            "AWS_SECRET_ACCESS_KEY": _SECRET,
            "AWS_SESSION_TOKEN": _SESSION_TOKEN,
        }.items():
            monkeypatch.setenv(key, value)
        monkeypatch.delenv("AWS_CREDENTIAL_EXPIRATION", raising=False)
        yield state, tmp_path / "scratch"


def _storage(state: _Mock, scratch: Path, s3: bool) -> dict[str, Any]:
    if not s3:
        return local_storage(_FIXTURE, logical_prefix=_LOGICAL)
    return s3_storage(
        endpoint=state.s3_uri,
        region="us-east-1",
        allowed_locations=[_STORAGE],
        scratch_directory=scratch,
        logical_prefix=_LOGICAL,
        storage_prefix=_STORAGE,
        max_scratch_bytes=16 << 10,
        max_staged_object_bytes=16 << 10,
        max_range_bytes=256,
    )


def _expected(section: str) -> list[list[object]]:
    return cast(list[list[object]], json.loads((_FIXTURE / "expected.json").read_text())[section]["orderedRows"])


@pytest.mark.parametrize("s3", [False, True])
@pytest.mark.parametrize("worker", [False, True])
def test_native_remote_reads_java_rows_and_keeps_credentials_out_of_plans(
    remote: tuple[_Mock, Path], s3: bool, worker: bool
) -> None:
    state, scratch = remote
    catalog = NativeCatalog.rest(state.rest_uri, storage=_storage(state, scratch, s3), name="shop")
    with Session(reuse_worker=worker) as session:
        session.register_catalog("shop", catalog)
        current = session.table(_TABLE)
        assert not any(".parquet" in path for _, path, _ in state.s3_requests)
        assert [[row["id"], row["value"]] for row in current.orderBy("id").collect()] == _expected("current")
        historical = session.read.iceberg(_TABLE, snapshot_id=1001)
        assert [[row["id"], row["value"]] for row in historical.orderBy("id").collect()] == _expected("historical")
        assert current.select("value").count() == 6
        serialized = json.dumps(current._plan)
        for secret in (_SECRET, _REST_TOKEN, _SESSION_TOKEN, "FIXTUREACCESS"):
            assert secret not in serialized
            assert secret not in repr(catalog)
    assert not scratch.exists() or not list(scratch.iterdir())
    assert all(
        headers.get("Authorization") == f"Bearer {_REST_TOKEN}" and "x-amz-security-token" not in headers
        for _, _, headers in state.rest_requests
    )
    assert all(
        _REST_TOKEN not in headers.get("Authorization", "") and headers.get("x-amz-security-token") == _SESSION_TOKEN
        for _, _, headers in state.s3_requests
    )


@pytest.mark.parametrize("s3", [False, True])
def test_native_remote_refresh_keeps_previous_pins(remote: tuple[_Mock, Path], s3: bool) -> None:
    state, scratch = remote
    with Session(reuse_worker=True) as session:
        session.register_catalog("shop", NativeCatalog.rest(state.rest_uri, storage=_storage(state, scratch, s3)))
        state.revision = 2
        old = session.table(_TABLE)
        state.revision = 3
        latest = session.table(_TABLE)
        assert old.count() == 8
        assert latest.count() == 6
        assert old.count() == 8
    assert not scratch.exists() or not list(scratch.iterdir())


@pytest.mark.parametrize("tamper", ["rest-origin", "s3-origin", "grants", "scratch", "quota", "inline-secret"])
def test_remote_plan_cannot_expand_trusted_host_policy(remote: tuple[_Mock, Path], tmp_path: Path, tamper: str) -> None:
    state, scratch = remote
    with Session() as session:
        session.register_catalog("shop", NativeCatalog.rest(state.rest_uri, storage=_storage(state, scratch, True)))
        frame = session.table(_TABLE)
        settings = frame._plan["remote"]
        if tamper == "rest-origin":
            settings["uri"] = state.s3_uri
        elif tamper == "s3-origin":
            settings["storage"]["endpoint"] = state.rest_uri
        elif tamper == "grants":
            settings["storage"]["allowedLocations"] = ["s3://fixture-bucket/"]
        elif tamper == "scratch":
            settings["storage"]["scratchDirectory"] = str(tmp_path.parent / "outside-remote-scratch")
        elif tamper == "quota":
            settings["storage"]["maxScratchBytes"] = 32 << 10
        else:
            settings["storage"]["secretAccessKey"] = "injected-plaintext"
        before = len(state.rest_requests), len(state.s3_requests)
        with pytest.raises(QueryError) as error:
            frame.collect()
        assert (len(state.rest_requests), len(state.s3_requests)) == before
        assert _SECRET not in str(error.value) and _REST_TOKEN not in str(error.value)
        assert "injected-plaintext" not in str(error.value)
    assert not scratch.exists() or not list(scratch.iterdir())


def test_remote_corrupt_delete_fails_closed_and_cleans_staging(remote: tuple[_Mock, Path]) -> None:
    state, scratch = remote
    with Session() as session:
        session.register_catalog("shop", NativeCatalog.rest(state.rest_uri, storage=_storage(state, scratch, True)))
        frame = session.table(_TABLE)
        state.corrupt_delete = True
        with pytest.raises(QueryError, match="pinned object"):
            frame.limit(1).collect()
    assert not list(scratch.iterdir())


def test_remote_scan_rechecks_s3_authorization(remote: tuple[_Mock, Path]) -> None:
    state, scratch = remote
    with Session() as session:
        session.register_catalog("shop", NativeCatalog.rest(state.rest_uri, storage=_storage(state, scratch, True)))
        frame = session.table(_TABLE)
        state.deny_s3 = True
        with pytest.raises(QueryError, match="denied"):
            frame.collect()
    assert not list(scratch.iterdir())


def test_remote_requires_trusted_origins_before_sending_credentials(
    remote: tuple[_Mock, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    state, scratch = remote
    monkeypatch.delenv("REPARK_ICEBERG_REST_ORIGIN")
    with Session() as session:
        session.register_catalog("shop", NativeCatalog.rest(state.rest_uri, storage=_storage(state, scratch, True)))
        with pytest.raises(QueryError, match="trusted process origin"):
            session.table(_TABLE)
    assert not state.rest_requests and not state.s3_requests


def test_remote_settings_do_not_accept_inline_credentials() -> None:
    with pytest.raises(ValueError, match="embedded credentials"):
        remote_settings("https://user:secret@example.com/", storage={"kind": "local", "warehouse": "/tmp"})
    with pytest.raises(ValueError, match="credential-bearing"):
        remote_settings("https://catalog.example/", storage={"kind": "local", "warehouse": "/tmp", "token": "inline"})


@pytest.mark.parametrize("worker", [False, True])
def test_native_glue_reads_java_table_with_signed_account_and_keeps_secrets_out_of_plans(
    remote: tuple[_Mock, Path], worker: bool
) -> None:
    state, scratch = remote
    catalog = NativeCatalog.glue(
        region="us-east-1",
        catalog_id=_GLUE_ACCOUNT,
        endpoint=state.rest_uri,
        storage=_storage(state, scratch, True),
        name="shop",
    )
    with Session(reuse_worker=worker) as session:
        session.register_catalog("shop", catalog)
        current = session.table(_TABLE)
        assert not any(".parquet" in path for _, path, _ in state.s3_requests)
        assert [[row["id"], row["value"]] for row in current.orderBy("id").collect()] == _expected("current")
        historical = session.read.iceberg(_TABLE, snapshot_id=1001)
        assert [[row["id"], row["value"]] for row in historical.orderBy("id").collect()] == _expected("historical")
        serialized = json.dumps(current._plan)
        for secret in (_SECRET, _REST_TOKEN, _SESSION_TOKEN, "FIXTUREACCESS"):
            assert secret not in serialized and secret not in repr(catalog)
    assert state.glue_requests and not state.rest_requests
    assert all(
        body["CatalogId"] == _GLUE_ACCOUNT
        and body["DatabaseName"] == "ns"
        and body["Name"] == "table"
        and "/us-east-1/glue/aws4_request" in headers["Authorization"]
        and _REST_TOKEN not in headers["Authorization"]
        for _, headers, body in state.glue_requests
    )
    assert all("/us-east-1/s3/aws4_request" in headers["Authorization"] for _, _, headers in state.s3_requests)
    assert not scratch.exists() or not list(scratch.iterdir())


@pytest.mark.parametrize("fault", ["missing-origin", "missing-account", "wrong-account", "response-account", "denied"])
def test_native_glue_enforces_trusted_origin_account_and_redacts_failures(
    remote: tuple[_Mock, Path], monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    state, scratch = remote
    if fault == "missing-origin":
        monkeypatch.delenv("REPARK_ICEBERG_GLUE_ORIGIN")
    elif fault == "missing-account":
        monkeypatch.delenv("REPARK_ICEBERG_GLUE_CATALOG_ID")
    elif fault == "wrong-account":
        monkeypatch.setenv("REPARK_ICEBERG_GLUE_CATALOG_ID", "999999999999")
    elif fault == "response-account":
        state.glue_account = "999999999999"
    else:
        state.glue_error = True
    with Session() as session:
        session.register_catalog(
            "shop",
            NativeCatalog.glue(
                region="us-east-1",
                catalog_id=_GLUE_ACCOUNT,
                endpoint=state.rest_uri,
                storage=_storage(state, scratch, True),
            ),
        )
        with pytest.raises(QueryError) as failure:
            session.table(_TABLE)
        for secret in (_SECRET, _SESSION_TOKEN, _REST_TOKEN, "FIXTUREACCESS"):
            assert secret not in str(failure.value)
    assert not state.s3_requests
    if fault in {"missing-origin", "missing-account", "wrong-account"}:
        assert not state.glue_requests
    assert not scratch.exists() or not list(scratch.iterdir())


def test_spark_glue_catalog_configuration_executes_native_query(remote: tuple[_Mock, Path]) -> None:
    from repark_dotnet.spark.sql import SparkSession

    state, scratch = remote
    with (
        SparkSession.builder.config("spark.sql.catalog.shop", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.shop.type", "glue")
        .config("spark.sql.catalog.shop.glue.id", _GLUE_ACCOUNT)
        .config("spark.sql.catalog.shop.client.region", "us-east-1")
        .config("spark.sql.catalog.shop.uri", state.rest_uri)
        .config("spark.sql.catalog.shop.s3.endpoint", state.s3_uri)
        .config("spark.sql.catalog.shop.s3.max-concurrent-requests", "2")
        .config("spark.sql.catalog.shop.allowed-locations", _STORAGE)
        .config("spark.sql.catalog.shop.scratch-directory", str(scratch))
        .config("spark.sql.catalog.shop.scratch-max-bytes", str(16 << 10))
        .config("spark.sql.catalog.shop.logical-prefix", _LOGICAL)
        .config("spark.sql.catalog.shop.storage-prefix", _STORAGE)
        .create()
    ) as spark:
        assert [[row.id, row.value] for row in spark.table(_TABLE).orderBy("id").collect()] == _expected("current")
        assert spark.sql(f"SELECT COUNT(*) AS n FROM {_TABLE}").collect()[0].n == 6
    assert state.glue_requests and not state.rest_requests
    assert not scratch.exists() or not list(scratch.iterdir())


@pytest.mark.parametrize(
    "setting,value",
    [
        ("s3.max-concurrent-requests", "0"),
        ("s3.max-concurrent-requests", "33"),
        ("glue.id", "not-an-account"),
        ("local-warehouse", str(_FIXTURE)),
        ("write-namespaces", "ns"),
    ],
)
def test_spark_glue_rejects_invalid_account_storage_and_write_settings(setting: str, value: str) -> None:
    from repark_dotnet.spark.sql import SparkSession

    builder = (
        SparkSession.builder.config("spark.sql.catalog.shop.type", "glue")
        .config("spark.sql.catalog.shop.glue.id", _GLUE_ACCOUNT)
        .config("spark.sql.catalog.shop.client.region", "us-east-1")
        .config("spark.sql.catalog.shop.s3.endpoint", "https://s3.us-east-1.amazonaws.com/")
        .config("spark.sql.catalog.shop.allowed-locations", _STORAGE)
        .config("spark.sql.catalog.shop.scratch-directory", "/tmp/glue-test-scratch")
        .config("spark.sql.catalog.shop." + setting, value)
    )
    with pytest.raises(ValueError if setting != "write-namespaces" else PermissionError):
        builder.create()


def _inventory_catalog(state: _Mock, scratch: Path, kind: str) -> NativeCatalog:
    storage = _storage(state, scratch, kind != "rest-local")
    if kind == "glue":
        return NativeCatalog.glue(
            region="us-east-1", catalog_id=_GLUE_ACCOUNT, endpoint=state.rest_uri, storage=storage
        )
    return NativeCatalog.rest(state.rest_uri, storage=storage)


@pytest.mark.parametrize("kind", ["rest-local", "rest-s3", "glue"])
def test_remote_inventory_pins_one_revision_without_opening_parquet(remote: tuple[_Mock, Path], kind: str) -> None:
    state, scratch = remote
    catalog = _inventory_catalog(state, scratch, kind)
    expected = json.loads(state.objects["metadata/v3.metadata.json"])
    with catalog.file_pages("ns.table", page_size=2) as pages:
        assert (pages.table_uuid, pages.snapshot_id) == (expected["table-uuid"], 1002)
        assert pages.metadata_sha256 == hashlib.sha256(state.objects["metadata/v3.metadata.json"]).hexdigest()
        first = next(pages)
        state.revision = 2
        rest = list(pages)
        assert [len(first), *[len(page) for page in rest]] == [2, 2, 1]
        files = first + tuple(item for page in rest for item in page)
    assert sorted(item["content"] for item in files) == [0, 0, 0, 1, 2]
    assert len({item["file_path"] for item in files}) == len(files)
    assert all(item["file_path"].startswith(_LOGICAL) for item in files)
    if kind == "glue":
        assert len(state.glue_requests) == 1 and not state.rest_requests
    else:
        assert sum(path.endswith("/tables/table") for _, path, _ in state.rest_requests) == 1
    historical = catalog.files("ns.table")
    assert len(historical) == 2
    state.revision = 3
    assert catalog.files(("ns", "table"), snapshot_id=1001) == historical
    assert catalog.files("ns.table") == files
    assert bool(state.s3_requests) == (kind != "rest-local")
    assert not any(".parquet" in path for _, path, _ in state.s3_requests)
    assert not scratch.exists() or not list(scratch.iterdir())


@pytest.mark.parametrize("kind", ["rest-s3", "glue"])
def test_remote_inventory_rejects_unauthorized_storage_before_network(
    remote: tuple[_Mock, Path], kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    state, scratch = remote
    catalog = _inventory_catalog(state, scratch, kind)
    monkeypatch.setenv("REPARK_ICEBERG_S3_ALLOWED_LOCATIONS", '["s3://other/warehouse/"]')
    with pytest.raises(QueryError, match="grants"):
        catalog.file_pages("ns.table")
    assert not state.glue_requests and not state.rest_requests and not state.s3_requests


def test_remote_inventory_handles_early_close_empty_and_missing_snapshots(remote: tuple[_Mock, Path]) -> None:
    state, scratch = remote
    catalog = _inventory_catalog(state, scratch, "glue")
    with catalog.file_pages("ns.table", page_size=1) as pages:
        assert len(next(pages)) == 1
    assert list(pages) == []
    state.revision = 1
    with catalog.file_pages("ns.table") as empty:
        assert empty.snapshot_id is None and list(empty) == []
    with pytest.raises(QueryError):
        catalog.file_pages("ns.table", snapshot_id=1002)
    assert not scratch.exists() or not list(scratch.iterdir())


def test_remote_inventory_rejects_changed_manifest_range_and_redacts_errors(remote: tuple[_Mock, Path]) -> None:
    state, scratch = remote
    catalog = _inventory_catalog(state, scratch, "rest-s3")
    state.corrupt_inventory = True
    with pytest.raises(QueryError) as caught:
        catalog.files("ns.table")
    assert any(".avro" in path and verb == "GET" for verb, path, _ in state.s3_requests)
    assert not any(".parquet" in path for _, path, _ in state.s3_requests)
    for private in (_SECRET, _SESSION_TOKEN, _REST_TOKEN, "FIXTUREACCESS", _STORAGE, _LOGICAL, state.s3_uri):
        assert private not in str(caught.value)
    assert not scratch.exists() or not list(scratch.iterdir())


@pytest.mark.parametrize("limit", [0, -1, 33, True, 1.25, "2"])
def test_s3_request_limit_must_be_a_bounded_integer(tmp_path: Path, limit: object) -> None:
    with pytest.raises(ValueError, match="max_concurrent_requests"):
        s3_storage(
            endpoint="http://127.0.0.1:1234/",
            region="us-east-1",
            allowed_locations=[_STORAGE],
            scratch_directory=tmp_path,
            max_concurrent_requests=cast(int, limit),
        )


@pytest.mark.parametrize("limit", [1, 4, 32])
def test_native_request_limit_roundtrips_through_remote_scan(remote: tuple[_Mock, Path], limit: int) -> None:
    state, scratch = remote
    storage = s3_storage(
        endpoint=state.s3_uri,
        region="us-east-1",
        allowed_locations=[_STORAGE],
        scratch_directory=scratch,
        logical_prefix=_LOGICAL,
        storage_prefix=_STORAGE,
        max_scratch_bytes=16 << 10,
        max_staged_object_bytes=16 << 10,
        max_range_bytes=256,
        max_concurrent_requests=limit,
    )
    with Session() as session:
        session.register_catalog("shop", NativeCatalog.rest(state.rest_uri, storage=storage))
        frame = session.table(_TABLE)
        assert frame._plan["remote"]["storage"]["maxConcurrentRequests"] == limit
        assert [[row["id"], row["value"]] for row in frame.orderBy("id").collect()] == _expected("current")
    assert not scratch.exists() or not list(scratch.iterdir())
