"""One disposable REST table and scoped native host grants for offline integration tests."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Protocol
from unittest.mock import patch

import pyarrow as pa
from qengine.iceberg import Catalog, s3_storage

NAME = "lab.orders"
IDENTIFIER = "remote." + NAME
SCHEMA = pa.schema([("id", pa.int64()), ("item", pa.string())])
_BUCKET = "qengine-lab"
_WAREHOUSE = f"s3://{_BUCKET}/warehouse"
_LOCATION = f"{_WAREHOUSE}/lab/orders"


def require_loopback(uri: str) -> None:
    if not re.fullmatch(r"http://127[.]0[.]0[.]1:[0-9]+/?", uri):
        raise RuntimeError("Only disposable loopback endpoints are permitted")


class FixtureBucket(Protocol):
    def put_object(self, *, Bucket: str, Key: str, Body: bytes, IfNoneMatch: str = ...) -> object: ...

    def get_object(self, *, Bucket: str, Key: str, VersionId: str) -> dict[str, Any]: ...

    def list_object_versions(self, *, Bucket: str) -> dict[str, Any]: ...


def versioned_bucket(endpoint: str) -> FixtureBucket:
    require_loopback(endpoint)
    import boto3

    s3 = boto3.client(
        "s3", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test"
    )
    s3.create_bucket(Bucket=_BUCKET)
    s3.put_bucket_versioning(Bucket=_BUCKET, VersioningConfiguration={"Status": "Enabled"})
    if s3.get_bucket_versioning(Bucket=_BUCKET)["Status"] != "Enabled":
        raise RuntimeError("Versioning is disabled")
    return s3


@contextmanager
def host_grant(
    root: Path, endpoint: str, uri: str, identity: str, temp: Path, *, max_staged_files: int = 64
) -> Iterator[Callable[[], Catalog]]:
    """Bind this JVM or protocol fixture by exact table UUID and canonical origin."""
    require_loopback(uri)
    require_loopback(endpoint)
    with patch.dict(os.environ):
        os.environ.update(
            TMPDIR=str(temp),
            AWS_ACCESS_KEY_ID="test",
            AWS_SECRET_ACCESS_KEY="test",
            QENGINE_ICEBERG_REST_ORIGIN=uri,
            QENGINE_ICEBERG_S3_ORIGIN=endpoint,
            QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS=json.dumps([_WAREHOUSE + "/"]),
            QENGINE_ICEBERG_SCRATCH_ROOT=str(root),
            QENGINE_ICEBERG_REST_JOURNAL=str(root),
            QENGINE_ICEBERG_REST_WRITE_TABLE=json.dumps(
                {
                    "identifier": NAME.split("."),
                    "tableUuid": identity,
                    "location": _LOCATION,
                    "warehouse": _WAREHOUSE,
                    "uri": uri,
                }
            ),
        )
        os.environ.pop("AWS_SESSION_TOKEN", None)
        os.environ.pop("AWS_CREDENTIAL_EXPIRATION", None)
        os.environ.pop("QENGINE_ICEBERG_REST_TOKEN", None)

        def connect() -> Catalog:
            return Catalog.rest(
                uri=uri,
                warehouse=_WAREHOUSE,
                write_namespaces=["lab"],
                storage=s3_storage(
                    endpoint=endpoint,
                    region="us-east-1",
                    allowed_locations=[_WAREHOUSE + "/"],
                    scratch_directory=root / "stage",
                    max_staged_files=max_staged_files,
                ),
            )

        yield connect
