"""Check that pinned jars come from a verified cache or mirror, against a loopback server."""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import threading
from collections.abc import Iterator
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "spark" / "fetch_jar.sh"
MAVEN_PATH = "org/example/demo/1.0/demo-1.0.jar"
PAYLOAD = b"pinned jar bytes"
DIGEST = hashlib.sha256(PAYLOAD).hexdigest()
# Nothing listens on port 1, so curl fails at once without a retry.
UNREACHABLE = "http://127.0.0.1:1"

pytestmark = pytest.mark.skipif(
    any(shutil.which(tool) is None for tool in ("bash", "curl", "sha256sum")),
    reason="fetch_jar.sh needs bash, curl and sha256sum",
)


class _QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        pass


@pytest.fixture
def server(tmp_path: Path) -> Iterator[tuple[str, Path]]:
    root = tmp_path / "www"
    root.mkdir()
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), partial(_QuietHandler, directory=str(root)))
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}", root
    finally:
        httpd.shutdown()
        thread.join()


def publish(root: Path, mirror: str, data: bytes) -> None:
    target = root / mirror / MAVEN_PATH
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(data)


def fetch(dest: Path, mirrors: list[str], cache: Path | None = None) -> subprocess.CompletedProcess[str]:
    env = {key: value for key, value in os.environ.items() if not key.lower().endswith("_proxy")}
    env["REPARK_MAVEN_MIRRORS"] = " ".join(mirrors)
    env.pop("REPARK_JAR_CACHE", None)
    env.pop("QENGINE_MAVEN_MIRRORS", None)
    env.pop("QENGINE_JAR_CACHE", None)
    if cache is not None:
        env["REPARK_JAR_CACHE"] = str(cache)
    return subprocess.run(
        ["bash", str(SCRIPT), str(dest), MAVEN_PATH, DIGEST], env=env, capture_output=True, text=True, timeout=120
    )


def test_falls_back_to_the_next_mirror_and_caches_the_copy(tmp_path: Path, server: tuple[str, Path]) -> None:
    url, root = server
    publish(root, "second", PAYLOAD)
    dest, cache = tmp_path / "demo.jar", tmp_path / "cache"
    result = fetch(dest, [UNREACHABLE, f"{url}/first", f"{url}/second"], cache)
    assert result.returncode == 0, result.stderr
    assert dest.read_bytes() == PAYLOAD
    assert (cache / "demo-1.0.jar").read_bytes() == PAYLOAD
    assert result.stderr.count("No verified demo-1.0.jar") == 2


def test_rejects_bytes_that_do_not_match_the_pinned_digest(tmp_path: Path, server: tuple[str, Path]) -> None:
    url, root = server
    publish(root, "tampered", b"other bytes")
    dest, cache = tmp_path / "demo.jar", tmp_path / "cache"
    result = fetch(dest, [f"{url}/tampered"], cache)
    assert result.returncode == 1
    assert sorted(path.name for path in tmp_path.iterdir()) == ["www"]

    publish(root, "verified", PAYLOAD)
    assert fetch(dest, [f"{url}/tampered", f"{url}/verified"], cache).returncode == 0
    assert dest.read_bytes() == PAYLOAD


def test_uses_a_verified_cached_copy_without_the_network(tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    cache.mkdir()
    (cache / "demo-1.0.jar").write_bytes(PAYLOAD)
    dest = tmp_path / "demo.jar"
    result = fetch(dest, [UNREACHABLE], cache)
    assert result.returncode == 0, result.stderr
    assert dest.read_bytes() == PAYLOAD


def test_replaces_a_cached_copy_with_the_wrong_digest(tmp_path: Path, server: tuple[str, Path]) -> None:
    url, root = server
    publish(root, "verified", PAYLOAD)
    cache = tmp_path / "cache"
    cache.mkdir()
    (cache / "demo-1.0.jar").write_bytes(b"corrupt")
    dest = tmp_path / "demo.jar"
    result = fetch(dest, [f"{url}/verified"], cache)
    assert result.returncode == 0, result.stderr
    assert dest.read_bytes() == PAYLOAD
    assert (cache / "demo-1.0.jar").read_bytes() == PAYLOAD
