"""Interrupt local SQL MERGE during spill, during Parquet staging, or after publication.

Run on Linux under scripts/iceberg/offline.sh. Only disposable tables are created.
The prepublication cases kill the one native child started by this drill. The
postpublication case discards a real successful response before Python receives it.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
from collections.abc import Callable, Mapping
from contextlib import ExitStack
from dataclasses import asdict, dataclass
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile
from time import monotonic, sleep
from typing import Any, Literal
from unittest.mock import patch
from uuid import UUID, uuid4

from qengine import _transport
from qengine.iceberg import CommitUnknown, NativeCatalog, WriteReceipt
from qengine.spark.sql import SparkSession

Phase = Literal["spill", "parquet", "ack"]
_PHASES: tuple[Phase, ...] = ("spill", "parquet", "ack")
_TABLE = "lab.sales.orders"
_NAME = "sales.orders"
_ROWS = 80_000


@dataclass(frozen=True)
class Result:
    phase: Phase
    observed_bytes: int
    head_advanced: bool
    original_fenced: bool
    receipt_recovered: bool
    unreferenced_parquet_after_kill: int
    live_attempts_protected: int
    recovered_attempts: int
    recovered_files: int
    recovered_bytes: int
    scratch_empty: bool
    final_rows: int
    replay_verified: bool


def _observed_bytes(pid: int, phase: Phase, scratch: Path, staging: Path) -> int:
    # The PID belongs to our unreaped Popen child. Do not enumerate sibling
    # processes or use executable names to choose the recipient of a signal.
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        try:
            path = Path(os.readlink(fd))
            if phase == "spill":
                matches = path.is_relative_to(scratch) and path.name == "source.sqlite (deleted)"
            else:
                matches = path.is_relative_to(staging) and path.suffix == ".parquet"
            if matches:
                size = fd.stat().st_size
                if size >= 8192:
                    return size
        except FileNotFoundError:
            continue
    return 0


def _kill_writer(
    request: Mapping[str, Any], phase: Phase, scratch: Path, staging: Path, check_live: Callable[[], None]
) -> int:
    with ExitStack() as resources, TemporaryFile() as packet, TemporaryFile() as output:
        packet.write(_transport._request_bytes(request, resources))
        packet.seek(0)
        # A killed .NET host cannot remove its own diagnostic pipes. Keep
        # them out of the spill directory and reap the host before cleanup.
        host_temp = resources.enter_context(TemporaryDirectory(dir=scratch.parent))
        with subprocess.Popen(
            _transport._host_command(),
            stdin=packet,
            stdout=output,
            stderr=output,
            env={**os.environ, "TMPDIR": host_temp},
        ) as host:
            try:
                deadline = monotonic() + 120
                while host.poll() is None and monotonic() < deadline:
                    size = _observed_bytes(host.pid, phase, scratch, staging)
                    if size:
                        if phase == "parquet":
                            host.send_signal(signal.SIGSTOP)
                            _, status = os.waitpid(host.pid, os.WUNTRACED)
                            if not os.WIFSTOPPED(status):
                                raise AssertionError("The writer exited before the lease check")
                            check_live()
                        host.kill()
                        if host.wait(timeout=10) != -signal.SIGKILL:
                            raise AssertionError("The writer exited before the requested interruption")
                        return size
                    sleep(0.003)
                output.seek(0)
                raise AssertionError(f"Writer did not reach {phase}. Host output {output.read(1024)!r}")
            finally:
                if host.poll() is None:
                    host.kill()
                    host.wait(timeout=10)


def _expect_unknown(submit: Callable[[], object]) -> None:
    try:
        submit()
    except CommitUnknown:
        return
    raise AssertionError("Expected an unacknowledged Iceberg operation")


def run_case(phase: Phase) -> Result:
    if phase not in _PHASES:
        raise ValueError(f"Unknown phase {phase!r}")
    if phase != "ack" and (sys.platform != "linux" or not Path("/proc/self/fd").is_dir()):
        raise RuntimeError("Writer interruption requires Linux procfs")

    with TemporaryDirectory(prefix="qengine-merge-recovery-") as directory:
        root = Path(directory).resolve()
        scratch, catalog_root = root / "scratch", root / "catalog"
        staging = catalog_root / ".qengine-merge-staging-v1"
        warehouse = catalog_root / "warehouse"
        scratch.mkdir()
        catalog = NativeCatalog.local(catalog_root, write_namespaces=["sales"])
        catalog.create_namespace("sales")
        builder = SparkSession.builder.config("qengine.maxStateRows", 128).config(
            "qengine.spillDirectory", str(scratch)
        )
        with builder.create() as spark:
            spark.register_catalog("lab", catalog)
            spark.range(64).writeTo(_TABLE).create()
            pinned = spark.table(_TABLE)
            source = spark.range(_ROWS)
            head = catalog.inspect(_NAME)
            files = catalog.files(_NAME)
            original = set(warehouse.rglob("*.parquet"))
            operation = uuid4()

            def submit(commit: UUID) -> WriteReceipt:
                return catalog._row_mutation(
                    source._frame,
                    ("sales", "orders"),
                    mode="sqlMerge",
                    target_alias="t",
                    source_alias="s",
                    merge_clause=("t.id=s.id WHEN MATCHED THEN UPDATE SET id=-1-t.id WHEN NOT MATCHED THEN INSERT *"),
                    commit_id=commit,
                    expected_table_uuid=head["uuid"],
                    expected_snapshot_id=head["snapshot_id"],
                    expected_schema_id=head["schema_id"],
                    expected_spec_id=head["spec_id"],
                    require_expected_snapshot=True,
                )

            original_call = _transport.text_result
            intercepted = 0
            observed = 0

            live = 0

            def check_live() -> None:
                nonlocal live
                original_call(
                    {
                        "version": 3,
                        "queryId": str(uuid4()),
                        "action": "icebergFence",
                        "options": {},
                        "identifier": ["sales", "orders"],
                        "operationId": str(operation),
                        **catalog._write_settings("sales"),
                    }
                )
                for apply in (False, True):
                    result = catalog.recover_merge_staging(_NAME, operation, apply=apply)
                    assert result.active_attempts == 1 and result.eligible_files == result.deleted_attempts == 0, result
                    live = result.active_attempts

            def interrupt(request: Mapping[str, Any]) -> str:
                nonlocal observed, intercepted
                if request["action"] != "icebergRowMutation" or request["operationId"] != str(operation):
                    return original_call(request)
                intercepted += 1
                if phase == "ack":
                    reply = json.loads(original_call(request))
                    if reply["operationId"] != str(operation) or reply["snapshotId"] == head["snapshot_id"]:
                        raise AssertionError("No publication to acknowledge")
                else:
                    observed = _kill_writer(request, phase, scratch, staging, check_live)
                # Deliver the same failure code as a lost child to the normal
                # receipt decoder. The real local fence and reconciliation run.
                raise _transport.QueryError("host_failed", "Injected loss of the native writer response")

            with patch.object(_transport, "text_result", interrupt):
                _expect_unknown(lambda: submit(operation))
            assert intercepted == 1 and not list(scratch.iterdir())
            interrupted_head = catalog.inspect(_NAME)
            advanced = interrupted_head["snapshot_id"] != head["snapshot_id"]
            assert advanced == (phase == "ack")
            orphans = 0
            preview = catalog.recover_merge_staging(_NAME, operation)
            assert preview.table_uuid == head["uuid"] and not preview.applied and preview.deleted_files == 0
            private_files = list(staging.rglob("*.parquet")) if staging.exists() else []
            assert preview.eligible_files == len(private_files)
            assert preview.eligible_bytes == sum(path.stat().st_size for path in private_files)
            recovered = catalog.recover_merge_staging(_NAME, operation, apply=True)
            assert recovered.deleted_attempts == preview.eligible_attempts
            assert (
                recovered.deleted_files == preview.eligible_files and recovered.deleted_bytes == preview.eligible_bytes
            )
            assert all(not path.exists() for path in private_files)
            assert catalog.recover_merge_staging(_NAME, operation, apply=True).deleted_attempts == 0
            if phase == "ack":
                assert recovered.deleted_attempts == 0
                receipt = catalog.reconcile(_NAME, operation)
                assert isinstance(receipt, WriteReceipt) and receipt.snapshot_id == interrupted_head["snapshot_id"]
            else:
                assert interrupted_head == head and catalog.files(_NAME) == files
                _expect_unknown(lambda: catalog.reconcile(_NAME, operation))
                _expect_unknown(lambda: submit(operation))
                assert catalog.inspect(_NAME) == head and catalog.files(_NAME) == files
                orphans = len(set(warehouse.rglob("*.parquet")) - original)
                assert orphans == 0
                if phase == "parquet":
                    assert live == 1 and recovered.deleted_files >= 1 and recovered.deleted_bytes >= observed
                # We own this isolated table and just fenced the terminated writer.
                # The original ID stays uncertain. A new ID is a separate operation.
                operation = uuid4()
                receipt = submit(operation)
            current = catalog.inspect(_NAME)
            assert receipt.snapshot_id == current["snapshot_id"] and receipt.commit_id == str(operation)
            assert len(current["history"]) == len(head["history"]) + 1
            replay = submit(operation)
            assert replay.status == "replayed" and replay.snapshot_id == receipt.snapshot_id
            assert catalog.inspect(_NAME) == current and catalog.files(_NAME, snapshot_id=head["snapshot_id"]) == files
            assert sorted(row.id for row in pinned.collect()) == list(range(64))
            assert sorted(row.id for row in spark.table(_TABLE).collect()) == [*range(-64, 0), *range(64, _ROWS)]
            assert not list(scratch.iterdir())
            return Result(
                phase,
                observed,
                advanced,
                not advanced,
                advanced,
                orphans,
                live,
                recovered.deleted_attempts,
                recovered.deleted_files,
                recovered.deleted_bytes,
                True,
                _ROWS,
                True,
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase", choices=["all", *_PHASES], default="all")
    args = parser.parse_args()
    phases = [p for p in _PHASES if args.phase in ("all", p)]
    print(json.dumps({"version": version("qengine"), "cases": [asdict(run_case(p)) for p in phases]}))


if __name__ == "__main__":
    main()
