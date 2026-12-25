"""Verify checkpoint recovery after coordinator loss during window publication and ordered merge."""

from __future__ import annotations

import argparse
import json
import multiprocessing
import os
import signal
import tempfile
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
from repark_dotnet import Window, _distributed_stages, shuffle
from repark_dotnet import functions as F
from repark_dotnet.distributed import scan
from repark_dotnet.jobs import Partition

if TYPE_CHECKING:
    from repark_dotnet._distributed_stages import DistributedJobResult
    from repark_dotnet._job_checkpoint import PartitionResult
    from repark_dotnet.distributed import DistributedPlan


def plan(root: Path) -> DistributedPlan:
    parts = [Partition(str(i), root / f"source-{i}", "ipc") for i in range(4)]
    return (
        scan(parts)
        .group_by("key")
        .agg(F.max("value").alias("value"))
        .window("next_key", F.lead("key", 1, -1).over(Window.partitionBy("value").orderBy("key")))
        .order_by(F.col("value").desc(), "key")
        .limit(80)
    )


def run(root: Path) -> DistributedJobResult:
    result = plan(root).run(
        root / "checkpoint", reducers=4, max_workers=1, batch_size=13, max_state_rows=3, max_memory_bytes=256 << 10
    )
    assert isinstance(result, _distributed_stages.DistributedJobResult)
    return result


def receipts(root: Path) -> dict[str, bytes]:
    return {str(path.relative_to(root)): path.read_bytes() for path in root.rglob("winner/commit.json")}


def interrupt_window(root: Path) -> None:
    execute = shuffle._local_plan

    def inject(*args: Any, **kwargs: Any) -> str:
        result = execute(*args, **kwargs)
        if (
            args[5].get("op") == "withColumn"
            and (root / "checkpoint/stages/stage-0000/rank/part-00000000/winner").is_dir()
        ):
            # The subprocess already closed the Arrow file. Only the coordinator
            # can turn that output into an authoritative checkpoint winner.
            os.kill(os.getpid(), signal.SIGKILL)
        return result

    shuffle._local_plan = inject
    run(root)
    raise AssertionError("Window pre-publication fault was not triggered")


def interrupt_merge(root: Path) -> None:
    merge = _distributed_stages._merge

    def inject(
        parts: Sequence[PartitionResult],
        writer: pa.ipc.RecordBatchStreamWriter,
        schema: pa.Schema,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        if (root / "checkpoint/stages/stage-0001/merge-00/part-00000000/winner").exists():
            batch = pa.RecordBatch.from_arrays(
                [pa.array([1] * 1024, type=field.type) for field in schema], schema=schema
            )
            writer.write_batch(batch)
            os.kill(os.getpid(), signal.SIGKILL)
        return merge(parts, writer, schema, *args, **kwargs)

    _distributed_stages._merge = inject
    run(root)
    raise AssertionError("Fault was not triggered")


def crash(root: Path, target: Callable[[Path], None]) -> None:
    child = multiprocessing.get_context("spawn").Process(target=target, args=(root,))
    child.start()
    try:
        child.join(timeout=60)
        if child.exitcode != -signal.SIGKILL:
            raise RuntimeError(f"Expected coordinator SIGKILL, got {child.exitcode}")
    finally:
        if child.is_alive():
            child.kill()
            child.join()
        child.close()


def qualify(root: Path) -> dict[str, Any]:
    for partition in range(4):
        keys = list(range(partition * 73, (partition + 1) * 73))
        table = pa.table({"key": keys, "value": [key % 23 for key in keys]})
        with pa.ipc.new_stream(str(root / f"source-{partition}"), table.schema) as writer:
            writer.write_table(table, max_chunksize=11)
    checkpoint = root / "checkpoint"
    crash(root, interrupt_window)
    assert not (checkpoint / "complete.json").exists()
    (pending,) = checkpoint.glob("stages/stage-0000/rank/part-00000001/.attempt-*")
    assert (pending / "result.arrows").stat().st_size > 0
    original = receipts(checkpoint)
    assert "stages/stage-0000/rank/part-00000000/winner/commit.json" in original
    crash(root, interrupt_merge)
    assert not pending.exists()
    assert not (checkpoint / "complete.json").exists()
    (draft,) = checkpoint.glob("stages/stage-0001/merge-00/part-00000001/.attempt-*")
    assert (draft / "result.arrows").stat().st_size > 0
    before = receipts(checkpoint)
    assert all(before[name] == value for name, value in original.items())
    result = run(root)
    after = receipts(checkpoint)
    assert before and len(after) > len(before)
    assert all(after[name] == value for name, value in before.items())
    assert not draft.exists()
    assert (checkpoint / "complete.json").is_file()
    rows = [row for batch in result.iter_batches() for row in batch.to_pylist()]
    actual = [row["key"] for row in rows]
    assert all(row["next_key"] == (key + 23 if key + 23 < 292 else -1) for key, row in zip(actual, rows))
    assert not list(checkpoint.rglob(".attempt-*"))
    assert actual == sorted(range(292), key=lambda key: (-(key % 23), key))[:80]
    return {
        "status": "passed",
        "preserved_before_window_retry": len(original),
        "preserved_winners": len(before),
        "new_winners": len(after) - len(before),
        "ordered_rows": len(actual),
    }


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run qualification with assertions enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sequential-worker-loss", action="store_true", help="Opt in to three real native worker losses and resume"
    )
    parser.add_argument(
        "--rows-per-partition", type=int, default=257, help="73–8192 synthetic rows per partition in the opt-in drill"
    )
    args = parser.parse_args()
    if not 73 <= args.rows_per_partition <= 8192:
        parser.error("Use 73–8192 rows per partition")
    with tempfile.TemporaryDirectory(prefix="repark-ordered-loss-") as directory:
        if args.sequential_worker_loss:
            from qualify_worker_loss import qualify as qualify_workers

            result = qualify_workers(Path(directory), args.rows_per_partition)
        else:
            result = qualify(Path(directory))
        print(json.dumps(result, indent=2))
