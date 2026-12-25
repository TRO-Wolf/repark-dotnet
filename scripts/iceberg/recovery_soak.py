"""Kill an Iceberg consumer after real commits and prove contiguous restart effects."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections import Counter
from collections.abc import Mapping
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Any, NoReturn, TypedDict
from uuid import uuid4

import pyarrow as pa
from repark_dotnet import Session, _transport
from repark_dotnet import functions as F
from repark_dotnet.iceberg import NativeCatalog, WriteReceipt, pipeline


class _SoakEpoch(TypedDict):
    checkpoint: str
    stream_id: str
    source_uuid: str
    target_uuid: str
    after_snapshot_id: int
    through_snapshot_id: int
    expected_snapshot_id: int | None
    transform_revision: str


def execute(root: Path, epoch: _SoakEpoch, fault: str | None = None) -> WriteReceipt:
    catalog = NativeCatalog.local(root, write_namespaces=["lab"])
    with Session() as session:
        session.register_catalog("local", catalog)
        if fault == "lost_ack":
            original = _transport.text_result

            def submit(request: Mapping[str, Any], **kwargs: Any) -> str:
                response = original(request, **kwargs)
                if request["action"] == "icebergWrite":
                    # The host committed, but the caller never consumes its receipt.
                    os._exit(71)
                return response

            _transport.text_result = submit
        elif fault == "before_cursor":
            pipeline._advance = lambda *_: os._exit(72)
        elif fault == "after_cursor":
            advance = pipeline._advance

            def persist(directory: Path, epoch: pipeline._DrainEpoch, receipt: WriteReceipt) -> NoReturn:
                advance(directory, epoch, receipt)
                os._exit(73)

            pipeline._advance = persist
        return pipeline.drain_appends(
            session, "local.lab.source", "local.lab.sink", **epoch, transform=lambda data: data.filter(F.col("id") >= 0)
        )


def run(root: Path, count: int) -> None:
    start = perf_counter()
    catalog = NativeCatalog.local(root, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    schema = pa.schema([("id", pa.int64())])
    source = catalog.create_table("lab.source", schema=schema)
    target = catalog.create_table("lab.sink", schema=schema)

    def append(values: list[int], base: int | None) -> int:
        with Session() as writer:
            writer.register_catalog("local", catalog)
            snapshot = (
                writer.createDataFrame({"id": values})
                .write.iceberg("local.lab.source", mode="append", expected_snapshot_id=base, commit_id=uuid4())
                .snapshot_id
            )
            if snapshot is None:
                raise RuntimeError("Missing source append snapshot")
            return snapshot

    through = append([-1], None)
    stream = str(uuid4())
    expected_snapshot_id: int | None = None
    expected: Counter[int] = Counter()
    faults: Counter[str] = Counter()
    for i in range(count):
        after = through
        values = [-1] if i % 4 == 3 else [i, i, -1]
        through = append(values, after)
        assert after is not None and through is not None
        options: _SoakEpoch = {
            "checkpoint": str(root / "checkpoint"),
            "stream_id": stream,
            "source_uuid": source.table_uuid,
            "target_uuid": target.table_uuid,
            "after_snapshot_id": after,
            "through_snapshot_id": through,
            "expected_snapshot_id": expected_snapshot_id,
            "transform_revision": "soak-v1",
        }
        fault, code = [("lost_ack", 71), ("before_cursor", 72), ("after_cursor", 73), ("before_cursor", 72)][i % 4]
        child = subprocess.run(
            [sys.executable, __file__, "--child", str(root), fault, json.dumps(options)],
            timeout=90,
            env={**os.environ, "TMPDIR": str(root)},
        )
        if child.returncode != code:
            raise RuntimeError(f"Epoch {i} exited with {child.returncode}, expected {code}")
        faults[fault] += 1
        receipt = execute(root, options)
        replay = execute(root, options)
        if receipt != replay or receipt.status != ("unchanged" if len(values) == 1 else "replayed"):
            raise RuntimeError(f"Epoch {i} replay mismatch")
        expected_snapshot_id = receipt.snapshot_id
        expected.update(n for n in values if n >= 0)
        with Session() as reader:
            reader.register_catalog("local", NativeCatalog.local(root))
            actual = Counter(reader.table("local.lab.sink").toArrow()["id"].to_pylist())
        if (
            catalog.inspect("lab.sink")["snapshot_id"] != receipt.snapshot_id
            or len(catalog.snapshots("lab.sink")) != len(expected)
            or actual != expected
        ):
            raise RuntimeError(f"Epoch {i} produced missing or duplicate effects")
    print(
        json.dumps(
            {
                "passed": True,
                "epochs": count,
                "crashes": dict(faults),
                "rows": sum(expected.values()),
                "sink_snapshots": len(expected),
                "unchanged": count - len(expected),
                "scratch_bytes": sum(p.stat().st_size for p in root.rglob("*") if p.is_file()),
                "seconds": perf_counter() - start,
            }
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--epochs", type=int, default=8)
    parser.add_argument("--child", nargs=3, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.child:
        work, stage, payload = args.child
        execute(Path(work), json.loads(payload), stage)
    else:
        if not 1 <= args.epochs <= 1000:
            parser.error("epochs must be between 1 and 1000")
        with TemporaryDirectory(prefix="repark-iceberg-recovery-") as work:
            run(Path(work), args.epochs)
