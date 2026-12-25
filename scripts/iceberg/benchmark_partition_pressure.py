"""Exercise repeated buffer eviction in a disposable warehouse with rotating hot partitions.

Each wave streams 72 MiB of nested strings at the default width. Arrow staging
uses temporary disk proportional to the input. Run under watch_resources.py.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Iterator
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from _partition_skew import COLD, HOT, HOT_ROWS, NAME, TABLE, WIDTH, seed
from repark_dotnet import Session
from repark_dotnet.iceberg import Catalog

WAVE = COLD + HOT_ROWS
BATCH = 256


def batches(waves: int, width: int) -> Iterator[pa.RecordBatch]:
    """Alternate two disjoint sets of hot keys and revisit all cold keys on every wave."""
    for wave in range(waves):
        base = 1 + wave * WAVE
        hot = COLD + wave % 2 * HOT
        notes = [chr(65 + wave % 2 * HOT + i) * width for i in range(HOT)]
        for offset in range(-COLD, HOT_ROWS, BATCH):
            # The first batch includes both cold and hot rows.
            end = min(offset + BATCH, HOT_ROWS)
            ids = pa.array(range(base + COLD + offset, base + COLD + end), type=pa.int64())
            zones = pa.array([COLD + i if i < 0 else hot + i % HOT for i in range(offset, end)], type=pa.int32())
            text = pa.array([None if i < 0 else notes[i % HOT] for i in range(offset, end)], type=pa.string())
            detail = pa.StructArray.from_arrays([ids, text], names=["sequence", "note"])
            yield pa.record_batch([ids, zones, detail], names=["id", "zone", "detail"])


def verify(session: Session, waves: int, width: int) -> None:
    """Check every ID exactly once without collecting or sorting the wide table."""
    seen = bytearray(1 + waves * WAVE)
    payloads = [chr(65 + i) * width for i in range(2 * HOT)]
    with session.read.iceberg(TABLE).iter_batches() as stream:
        for batch in stream:
            batch.validate(full=True)
            assert batch.column(0).equals(batch.column(2).field("sequence"))
            zones: list[int] = []
            notes: list[str | None] = []
            for key in batch.column(0).to_pylist():
                assert 0 <= key < len(seen) and not seen[key]
                seen[key] = 1
                wave, index = divmod(key - 1, WAVE)
                if key == 0 or index < COLD:
                    zones.append(-1 if key == 0 else index)
                    notes.append(None)
                else:
                    position = (index - COLD) % HOT + HOT * (wave % 2)
                    zones.append(COLD + position)
                    notes.append(payloads[position])
            assert batch.column(1).equals(pa.array(zones, type=pa.int32()))
            assert batch.column(2).null_count == 0
            assert batch.column(2).field("note").equals(pa.array(notes, type=pa.string()))
    assert all(seen)


def measure(waves: int, width: int = WIDTH) -> dict[str, object]:
    if not 2 <= waves <= 64 or not 1 <= width <= WIDTH:
        raise ValueError("Use 2–64 waves and 1–6144 bytes per hot value")
    with TemporaryDirectory() as directory, Session(timeout_seconds=600) as session:
        root = Path(directory)
        catalog = Catalog.local(root, name="lab", write_namespaces=["ns"])
        catalog.create_namespace("ns")
        session.register_catalog("lab", catalog)
        schema = next(batches(1, width)).schema
        initial = pa.Table.from_pylist([{"id": 0, "zone": -1, "detail": {"sequence": 0, "note": None}}], schema=schema)
        pin = seed(catalog, initial)
        before = set(root.rglob("*.parquet"))
        start = perf_counter()
        frame = session.createDataFrame(pa.RecordBatchReader.from_batches(schema, batches(waves, width)))
        staged = perf_counter()
        receipt = frame.write.iceberg(TABLE, mode="append", expected_snapshot_id=pin, commit_id=uuid4())
        written = perf_counter()
        assert receipt.status == "committed" and receipt.rows == WAVE * waves
        files = set(root.rglob("*.parquet")) - before
        footers = [pq.read_metadata(path) for path in files]
        assert len(files) >= COLD + 2 * HOT and sum(f.num_rows for f in footers) == receipt.rows
        assert len(catalog.snapshots(NAME)) == 2
        verify(session, waves, width)
        return dict(
            version=version("repark-dotnet"),
            waves=waves,
            rows=receipt.rows,
            hot_payload_bytes=HOT_ROWS * width * waves,
            partitions=COLD + 2 * HOT,
            files=len(files),
            groups=sum(f.num_row_groups for f in footers),
            staging_seconds=staged - start,
            write_seconds=written - staged,
            verify_seconds=perf_counter() - written,
            all_values_match=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--waves", type=int, default=2)
    print(json.dumps(measure(parser.parse_args().waves)))
