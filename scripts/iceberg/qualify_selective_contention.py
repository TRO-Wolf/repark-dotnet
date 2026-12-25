"""Two native SQL writers select disjoint files on one pinned Java REST snapshot."""

from __future__ import annotations

import argparse
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from uuid import uuid4

import pytest
from qualify_java_sql_merge import Evidence, Rows, _control, run_sql_merge
from qualify_selective_merge import _PREFIX, _hashes, _seed
from repark_dotnet.iceberg import CommitUnknown, IcebergConflict, WriteReceipt
from repark_dotnet.spark.sql import SparkSession
from rest_fixture import NAME, SCHEMA, host_grant


def _race(root: Path, endpoint: str, evidence: Evidence, identity: str) -> dict[str, object]:
    winner = int((root / "selective").read_text().split()[2])
    initial: Rows = [(i, f"v{i}") for i in range(1024)]
    seed, originals = _seed(root, evidence, initial)
    assert len(originals) == 8
    keys = [7, 900]
    operations = [uuid4(), uuid4()]
    loser = 1 - winner
    # Pause after staging the loser's complete plan. Both writers then submit real
    # conditional requests against the same parent, even for disjoint file sets.
    held, release = Event(), Event()
    first_put = evidence.uploads.total + 1

    def barrier(phase: str, number: int) -> bool:
        if phase == "before" and number == first_put:
            held.set()
            if not release.wait(30):
                raise TimeoutError("Timed out waiting for the winning commit")
        return False

    with host_grant(root, endpoint, evidence.uri, identity, evidence.staging.root) as connect:

        def write(index: int) -> None:
            with SparkSession.builder.create() as spark:
                spark.register_catalog("remote", connect())
                spark.createDataFrame([(keys[index], "changed")], SCHEMA).createOrReplaceTempView("changes")
                spark.sql(
                    _PREFIX + "WHEN MATCHED THEN UPDATE SET item = s.item",
                    commit_id=operations[index],
                    expected_table_uuid=identity,
                ).collect()

        with ThreadPoolExecutor(max_workers=1) as pool:
            evidence.uploads.barrier = barrier
            pending = pool.submit(write, loser)
            try:
                assert held.wait(15), "First writer never reached its first PUT"
                _control(evidence.uri, "lose-ack", post=True)
                with pytest.raises(CommitUnknown):
                    write(winner)
            finally:
                release.set()
                evidence.uploads.barrier = None
            with pytest.raises(IcebergConflict):
                pending.result(timeout=30)

        with evidence.no_publication():
            receipt = connect().reconcile(NAME, operations[winner])
            assert isinstance(receipt, WriteReceipt) and receipt.rows == 1
            write(winner)
            assert connect().reconcile(NAME, operations[winner]) == receipt
            with pytest.raises(IcebergConflict):
                write(loser)
        initial[keys[winner]] = (keys[winner], "changed")
        evidence.retain(receipt, operations[winner], initial)
    state = _control(evidence.uri, "state")
    assert state["posts"] == 2 and state["conflicts"] == state["dropped"] == 1
    assert evidence.staging.attempts == 2 and _hashes(evidence) == originals
    requests = [json.loads(line) for line in (root / "requests.jsonl").read_text().splitlines()]
    for request in requests:
        (pin,) = (item for item in request["requirements"] if item["type"] == "assert-ref-snapshot-id")
        assert pin["snapshot-id"] == int(seed)
    (root / "removed").write_text(f"s3://repark-lab/warehouse/lab/orders/data/seed-{keys[winner] // 128}.parquet\n")
    (root / "expectations.tsv").write_text("\n".join(evidence.expectations) + "\n")
    return {**state, "winner": winner, "replay_posts": 0, "replay_puts": 0, "replay_stages": 0}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jars", required=True, type=Path)
    parser.add_argument("--winner", required=True, type=int, choices=[0, 1])
    args = parser.parse_args()
    with TemporaryDirectory() as temp:
        root = Path(temp)
        (root / "selective").write_text(f"race 8 {args.winner}")
        print(json.dumps(run_sql_merge(root, args.jars, _race), sort_keys=True))
