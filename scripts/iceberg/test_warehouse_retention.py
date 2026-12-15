"""Exercise the installed native retention inventory and its disposable warehouse drill."""

from __future__ import annotations

import json
import signal
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pytest
from _native_delete_fixture import NativeDeleteFixture, NativeFile
from qengine import QueryError
from qengine.iceberg import NativeCatalog, local_storage
from qualify_warehouse_retention import main, run


def test_retention_is_read_only_and_counts_declared_lengths_without_parquet_reads(tmp_path: Path) -> None:
    fixture = NativeDeleteFixture(tmp_path, "test", "events", pa.schema([("id", pa.int64())]))
    data = NativeFile((fixture.directory / "a.parquet").as_uri(), 8, 512)
    position = NativeFile((fixture.directory / "b.parquet").as_uri(), 2, 128, content=1)
    equality = NativeFile((fixture.directory / "c.parquet").as_uri(), 1, 256, content=2, equality_ids=[1])
    fixture.publish([data], [position, equality])
    catalog = NativeCatalog.local(tmp_path)
    result = catalog.retention_inventory("test.events")
    assert result == catalog.retention_inventory(("test", "events"))
    assert result["table_uuid"] == fixture.uuid
    assert result["snapshot_id"] == fixture.counter and result["snapshot_count"] == 1
    assert len(result["metadata_sha256"]) == 64 and result["file_visits"] == 3
    assert result["current"] == {"data_files": 1, "data_bytes": 512, "delete_files": 2, "delete_bytes": 384}
    assert not any(result["other_heads"].values()) and not any(result["history_only"].values())
    assert str(tmp_path) not in json.dumps(result)
    metadata = catalog.metadata_inventory(
        "test.events", pinned_snapshot_ids=[fixture.counter], expected_metadata_sha256=result["metadata_sha256"]
    )
    assert metadata["metadata_sha256"] == result["metadata_sha256"]
    assert not any(metadata["pinned"].values()) and not any(metadata["previous_only"].values())
    assert metadata["manifest_visits"] == 2
    current = metadata["current"]
    assert current["manifest_lists"] == current["data_manifests"] == current["delete_manifests"] == 1
    assert current["manifest_list_bytes"] + current["data_manifest_bytes"] + current["delete_manifest_bytes"] == sum(
        p.stat().st_size for p in fixture.metadata.glob("*.avro")
    )
    assert str(tmp_path) not in json.dumps(metadata)
    with pytest.raises(QueryError, match="metadata changed"):
        catalog.metadata_inventory("test.events", expected_metadata_sha256="0" * 64)
    with pytest.raises(QueryError, match="Unknown Iceberg snapshot pin"):
        catalog.metadata_inventory("test.events", pinned_snapshot_ids=[fixture.counter + 1])


def test_statistics_inventory_checks_local_lengths_without_reading_contents(tmp_path: Path) -> None:
    fixture = NativeDeleteFixture(tmp_path, "test", "events", pa.schema([("id", pa.int64())]))
    fixture.publish([NativeFile((fixture.directory / "row.parquet").as_uri(), 1, 32)], [])
    snapshot = fixture.counter
    revision = fixture.metadata / f"{snapshot}.metadata.json"
    doc = json.loads(revision.read_text())
    stats = fixture.metadata / "stats.puffin"
    partition = fixture.metadata / "partition.parquet"
    stats.write_bytes(b"opaque")
    partition.write_bytes(b"partition")
    doc["statistics"] = [
        {
            "snapshot-id": snapshot,
            "statistics-path": stats.as_uri(),
            "file-size-in-bytes": 6,
            "file-footer-size-in-bytes": 2,
            "blob-metadata": [],
        }
    ]
    doc["partition-statistics"] = [
        {"snapshot-id": snapshot, "statistics-path": partition.as_uri(), "file-size-in-bytes": 9}
    ]
    revision.write_text(json.dumps(doc))
    inventory = fixture.catalog.metadata_inventory("test.events", pinned_snapshot_ids=[snapshot])
    assert inventory["statistics_visits"] == 2
    assert inventory["current_statistics"] == {"files": 1, "bytes": 6, "partition_files": 1, "partition_bytes": 9}
    assert not any(inventory["previous_only_statistics"].values())
    assert str(tmp_path) not in json.dumps(inventory) and "puffin" not in json.dumps(inventory)
    partition.write_bytes(b"short")
    with pytest.raises(QueryError, match="statistics file size"):
        fixture.catalog.metadata_inventory("test.events")


def test_invalid_pins_are_rejected_before_dispatch(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path)
    with patch.object(NativeCatalog, "_inspect") as inspect:
        for pins in ([0], [-1], [True], [2**63], [1, 1], range(1, 1002)):
            with pytest.raises(ValueError):
                catalog.metadata_inventory("test.events", pinned_snapshot_ids=pins)
        inspect.assert_not_called()


def test_retention_empty_and_remote_refusal(tmp_path: Path) -> None:
    catalog = NativeCatalog.local(tmp_path, write_namespaces=["lab"])
    catalog.create_namespace("lab")
    catalog.create_table("lab.empty", schema=pa.schema([("id", pa.int64())]))
    empty = catalog.retention_inventory("lab.empty")
    assert empty["snapshot_id"] is None and empty["snapshot_count"] == empty["file_visits"] == 0
    assert not any(empty["current"].values())
    metadata = catalog.metadata_inventory("lab.empty")
    assert metadata["snapshot_id"] is None and metadata["snapshot_count"] == metadata["manifest_visits"] == 0
    assert metadata["current_metadata_bytes"] > 0 and metadata["previous_metadata_bytes"] == 0
    remote = NativeCatalog.rest("http://127.0.0.1:1", storage=local_storage(tmp_path))
    with patch.object(NativeCatalog, "_inspect") as inspect, pytest.raises(NotImplementedError, match="local"):
        remote.retention_inventory("lab.empty")
    inspect.assert_not_called()
    with patch.object(NativeCatalog, "_inspect") as inspect, pytest.raises(NotImplementedError, match="local"):
        remote.metadata_inventory("lab.empty")
    inspect.assert_not_called()


def test_full_warehouse_history_survives_later_compactions(tmp_path: Path) -> None:
    output = tmp_path / "evidence.json"
    result = run(output, 2, 4)
    assert json.loads(output.read_text()) == result
    assert result["status"] == "passed" and result["cleanup_complete"]
    assert result["verified_snapshots"] == result["unique_files"] == 6
    assert result["replayed_compactions"] == 2
    first, last = result["cycles"]
    assert first["inventory"]["table_uuid"] == last["inventory"]["table_uuid"]
    assert last["inventory"]["history_only"]["data_files"] == 5
    metadata = result["metadata_inventory"]
    assert metadata["previous_metadata_files"] == metadata["snapshot_count"] == 6
    assert metadata["manifest_visits"] == 19
    assert metadata["current"]["data_manifests"] == 4
    assert metadata["history_only"]["manifest_lists"] == 4
    assert metadata["pinned"]["manifest_lists"] == 1
    assert last["rows"] == 32 and last["metadata_bytes"] > first["metadata_bytes"] > 0


def test_failure_keeps_original_evidence_and_releases_warehouse(tmp_path: Path) -> None:
    output = tmp_path / "evidence.json"
    with patch("qualify_warehouse_retention.exercise", side_effect=RuntimeError("stop")) as exercise:
        with pytest.raises(RuntimeError, match="stop"):
            run(output, 1, 1)
    assert not exercise.call_args.args[0].exists()
    result = json.loads(output.read_text())
    assert result["status"] == "failed" and result["cleanup_complete"]
    with pytest.raises(FileExistsError):
        run(output, 1, 1)
    assert json.loads(output.read_text()) == result


def test_supervisor_termination_unwinds_the_owned_fixture(tmp_path: Path) -> None:
    output = tmp_path / "terminated.json"
    prior = signal.getsignal(signal.SIGTERM)
    with (
        patch("sys.argv", ["retention", "--report", str(output)]),
        patch(
            "qualify_warehouse_retention.exercise", side_effect=lambda *_: signal.raise_signal(signal.SIGTERM)
        ) as task,
        pytest.raises(KeyboardInterrupt),
    ):
        main()
    assert signal.getsignal(signal.SIGTERM) == prior
    assert not task.call_args.args[0].exists()
    result = json.loads(output.read_text())
    assert result["status"] == "failed" and result["cleanup_complete"]


@pytest.mark.parametrize("cycles,rows", [(0, 1), (101, 1), (2, 0), (100, 251)])
def test_workload_limits_precede_setup(tmp_path: Path, cycles: int, rows: int) -> None:
    output = tmp_path / "result.json"
    with pytest.raises(ValueError):
        run(output, cycles, rows)
    assert not output.exists()
