"""Sort a wide IPC input larger than the worker's measured peak working set."""

from __future__ import annotations

import argparse
import json
import math
import platform
import resource
import tempfile
from pathlib import Path
from time import perf_counter
from typing import TYPE_CHECKING

import pyarrow as pa
from repark_dotnet import Session

if TYPE_CHECKING:
    from repark_dotnet import DataFrame


def cents(event: int) -> int:
    return (event * 1_000_003) % 500_009 - 250_000


def memo(event: int, width: int) -> str:
    prefix = f"event={event:012d}|account={event // 8:012d}|"
    note = (
        "warehouse dispatch;route=west;currency=USD;"
        if event % 2
        else "online order fulfilled;route=east;currency=CAD;"
    )
    return (prefix + note * (width // len(note) + 1))[:width]


def write_input(path: Path, events: int, copies: int, width: int, batch_size: int) -> None:
    rows = events * copies
    step = 104729
    while math.gcd(step, rows) != 1:
        step += 2
    schema = pa.schema(
        [("account_id", pa.int64()), ("event_id", pa.int64()), ("amount_cents", pa.int64()), ("memo", pa.string())]
    )
    with path.open("xb") as out, pa.ipc.new_stream(out, schema) as writer:
        for start in range(0, rows, batch_size):
            ids = [((i * step + 71) % rows) // copies for i in range(start, min(rows, start + batch_size))]
            writer.write_batch(
                pa.RecordBatch.from_arrays(
                    [
                        pa.array([i // 8 for i in ids]),
                        pa.array(ids),
                        pa.array([cents(i) for i in ids]),
                        pa.array([memo(i, width) for i in ids]),
                    ],
                    schema=schema,
                )
            )


def verify(query: DataFrame, events: int, copies: int, width: int) -> int:
    rows = 0
    with query.iter_batches() as reader:
        for batch in reader:
            arguments = (batch.column(i).to_pylist() for i in range(4))
            for account, event, amount, note in zip(*arguments, strict=True):
                # Each event occurs exactly 'copies' times, including the partial last account.
                position = rows // copies
                first = position // 8 * 8
                expected = min(events, first + 8) - 1 - (position % 8)
                if (
                    account != first // 8
                    or event != expected
                    or amount != cents(expected)
                    or note != memo(expected, width)
                ):
                    raise ValueError(f"Incorrect row, multiplicity or ordering at output position {rows}")
                rows += 1
    if rows != events * copies:
        raise ValueError(f"Expected {events * copies} rows, got {rows}")
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=262144, help="unique event IDs")
    parser.add_argument("--copies", type=int, default=2, help="exact copies per event")
    parser.add_argument("--payload-bytes", type=int, default=1024, help="retained UTF-8 bytes per row")
    parser.add_argument("--batch-rows", type=int, default=512)
    parser.add_argument("--memory-mib", type=int, default=24, help="native operator-state limit")
    parser.add_argument("--spill-mib", type=int, default=8192, help="simultaneous spill allowance")
    parser.add_argument(
        "--min-input-ratio",
        type=float,
        default=2.0,
        help="minimum input bytes / largest measured worker RSS; use 0 for a smoke test",
    )
    parser.add_argument("--work-dir", type=Path, default=None, help="parent for isolated temporary files")
    args = parser.parse_args()
    if min(args.events, args.copies, args.payload_bytes, args.batch_rows, args.memory_mib, args.spill_mib) < 1:
        parser.error("sizes and counts must be positive")
    if not math.isfinite(args.min_input_ratio) or args.min_input_ratio < 0:
        parser.error("--min-input-ratio must be finite and nonnegative")

    with tempfile.TemporaryDirectory(prefix="repark-dotnet-out-of-core-", dir=args.work_dir) as folder:
        root = Path(folder)
        path, spill = root / "events.arrows", root / "spill"
        spill.mkdir()
        started = perf_counter()
        write_input(path, args.events, args.copies, args.payload_bytes, args.batch_rows)
        generation = perf_counter() - started
        input_bytes = path.stat().st_size
        with Session(
            batch_size=args.batch_rows,
            max_state_rows=2**31 - 1,
            max_memory_bytes=args.memory_mib * 1024**2,
            max_spill_bytes=args.spill_mib * 1024**2,
            spill_directory=spill,
        ) as session:
            session.read.arrow(path).createOrReplaceTempView("events")
            query = session.sql(
                "SELECT account_id, event_id, amount_cents, memo FROM events ORDER BY account_id ASC, event_id DESC"
            )
            profile = query.profile()
            if (
                profile["outputRows"] != args.events * args.copies
                or profile["spillRuns"] < 2
                or profile["peakSpillBytes"] <= 0
                or profile["spillBytesWritten"] < profile["peakSpillBytes"]
                or profile["peakMemoryBytes"] > args.memory_mib * 1024**2
                or profile["currentMemoryBytes"]
                or profile["currentSpillBytes"]
                or any(spill.iterdir())
            ):
                raise ValueError(f"Unexpected spill, accounting or profile output: {profile}")
            started = perf_counter()
            count = verify(query, args.events, args.copies, args.payload_bytes)
            checked = perf_counter() - started
        leftovers = len(list(spill.iterdir()))
        if leftovers:
            raise ValueError(f"Found {leftovers} spill entries after verification")
        # This script starts exactly two native children. Linux reports maximum
        # child ru_maxrss in KiB, covering the execute pass and the profile pass.
        child_peak = None
        if platform.system() == "Linux":
            child_peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss * 1024
        peak = max(profile["hostPeakWorkingSetBytes"], child_peak or 0)
        ratio = input_bytes / peak
        report = {
            "inputBytes": input_bytes,
            "payloadBytesPerRow": args.payload_bytes,
            "uniqueEvents": args.events,
            "copiesPerEvent": args.copies,
            "verifiedRows": count,
            "inputGenerationSeconds": round(generation, 3),
            "executeAndVerifySeconds": round(checked, 3),
            "retainedStateLimitBytes": args.memory_mib * 1024**2,
            "maxChildRssBytes": child_peak,
            "inputToMaxWorkerRss": round(ratio, 3),
            "spillEntriesAfterVerification": leftovers,
            "python": platform.python_version(),
            "pyarrow": pa.__version__,
            "profile": profile,
        }
        print(json.dumps(report, indent=2), flush=True)
        if ratio < args.min_input_ratio:
            raise SystemExit(f"Input / worker peak RSS {ratio:.2f} below required {args.min_input_ratio:.2f}")


if __name__ == "__main__":
    main()
