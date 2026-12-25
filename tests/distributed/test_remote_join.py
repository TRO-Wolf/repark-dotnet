"""Independent two-input transfer, admission and equality semantics of remote join workers."""

from __future__ import annotations

import hashlib
from pathlib import Path
from time import monotonic, sleep
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest
from repark_dotnet.jobs import JobError
from repark_dotnet.remote import WorkerLimits

InputFile = tuple[Path, dict[str, Any]]

if TYPE_CHECKING:
    from repark_dotnet._remote_wire import Wire
    from repark_dotnet.remote import ReducerServer, RemoteReducerPool

    from tests.conftest import ServiceFactory


def write(path: Path, table: pa.Table) -> InputFile:
    with pa.ipc.new_stream(str(path), table.schema) as writer:
        writer.write_table(table, max_chunksize=4)
    return path, {
        "bytes": path.stat().st_size,
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "rows": table.num_rows,
    }


def pair(tmp_path: Path) -> tuple[InputFile, InputFile]:
    return (
        write(tmp_path / "left.arrows", pa.table({"k": [1, 1, 2, None], "l": ["a", "b", "c", "d"]})),
        write(
            tmp_path / "right.arrows",
            pa.table(
                {"k": [1, 1, 3, None], "r": ["A", "B", "C", "D"]},
                schema=pa.schema([("k", pa.int64()), pa.field("r", pa.string(), nullable=False)]),
            ),
        ),
    )


def join(
    pool: RemoteReducerPool, left: InputFile, right: InputFile, output: Path, how: str = "left", **options: int
) -> str:
    return pool.join(
        0,
        left[0],
        right[0],
        output,
        keys=["k"],
        how=how,
        options=options,
        check=lambda: None,
        expected_left_sha256=left[1]["sha256"],
        expected_left_rows=left[1]["rows"],
        expected_right_sha256=right[1]["sha256"],
        expected_right_rows=right[1]["rows"],
    )


def request(
    pool: RemoteReducerPool, left: InputFile, right: InputFile, options: dict[str, Any] | None = None
) -> dict[str, Any]:
    return {
        "version": 1,
        "action": "join",
        "build": pool.identity,
        "keys": ["k"],
        "how": "inner",
        "left_input": left[1],
        "right_input": right[1],
        "options": options or {},
    }


def clean(server: ReducerServer) -> None:
    deadline = monotonic() + 3
    while any(server.scratch.iterdir()) or server._scratch_reserved:
        assert monotonic() < deadline, "A join retained private bytes or its scratch reservation"
        sleep(0.01)


@pytest.mark.parametrize("how", ["inner", "left"])
def test_remote_equijoin_preserves_duplicates_nulls_and_right_nullability(
    tmp_path: Path, reducer_services: ServiceFactory, how: str
) -> None:
    pool, (server,) = reducer_services()
    left, right = pair(tmp_path)
    out = tmp_path / "result"
    join(pool, left, right, out, how, spill=True, batchSize=2, maxStateRows=2)
    with pa.ipc.open_stream(out) as reader:
        result = reader.read_all()
    expected: list[tuple[int | None, str, str | None]] = [(1, "a", "A"), (1, "a", "B"), (1, "b", "A"), (1, "b", "B")]
    if how == "left":
        expected.extend([(2, "c", None), (None, "d", None)])
    rows = sorted(zip(*(c.to_pylist() for c in result.columns)), key=lambda row: (row[1], row[2] or ""))
    assert result.column_names == ["k", "l", "r"] and rows == expected
    assert result.schema.field("r").nullable == (how == "left")
    clean(server)


@pytest.mark.parametrize(
    "damage", ["missing-metadata", "missing-file", "wrong-digest", "wrong-row-count", "unsupported-how"]
)
def test_second_input_is_required_and_verified_before_native_join(
    tmp_path: Path, reducer_services: ServiceFactory, damage: str
) -> None:
    pool, (server,) = reducer_services()
    left, right = pair(tmp_path)
    output = tmp_path / "output"
    if damage in ("missing-metadata", "unsupported-how"):
        message = request(pool, left, right)
        if damage == "missing-metadata":
            del message["right_input"]
        else:
            message["how"] = "cross"
        with pool._connection(pool.endpoints[0], 3, lambda: None) as wire:
            wire.send_header(message)
            assert wire.header()["code"] == "invalid_request"
    else:
        if damage == "missing-file":
            right[0].unlink()
        elif damage == "wrong-digest":
            right[1]["sha256"] = "0" * 64
        else:
            right[1]["rows"] += 1
        with pytest.raises(JobError) as failure:
            join(pool, left, right, output)
        assert failure.value.code == ("input_changed" if damage == "missing-file" else "integrity_error")
    assert not output.exists()
    clean(server)


def test_second_input_per_file_and_combined_transfer_caps_apply_before_upload(
    tmp_path: Path, reducer_services: ServiceFactory
) -> None:
    pool, (server,) = reducer_services()
    left, _ = pair(tmp_path)
    right = write(tmp_path / "long.arrows", pa.table({"k": [1], "r": ["large" * 1000]}))
    total = left[1]["bytes"] + right[1]["bytes"]
    for limits in (
        WorkerLimits(max_input_bytes=right[1]["bytes"] - 1),
        WorkerLimits(max_transfer_bytes=total),
        WorkerLimits(max_scratch_bytes=total + 511),
    ):
        server.limits = limits
        with pool._connection(pool.endpoints[0], 3, lambda: None) as wire:
            wire.send_header(request(pool, left, right, {"maxOutputBytes": 512}))
            response = wire.header()
            assert response["status"] == "error" and response["code"] == "resource_limit"
        clean(server)


def test_second_coordinator_file_lost_after_first_upload_reclaims_left_stage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, reducer_services: ServiceFactory
) -> None:
    pool, (server,) = reducer_services()
    left, right = pair(tmp_path)
    response = pool._response

    def remove_second(wire: Wire, status: str) -> dict[str, Any]:
        message = response(wire, status)
        if status == "upload" and message.get("side") == "right_input":
            right[0].unlink()
        return message

    monkeypatch.setattr(pool, "_response", remove_second)
    with pytest.raises(JobError) as failure:
        join(pool, left, right, tmp_path / "output")
    assert failure.value.code == "input_changed" and not (tmp_path / "output").exists()
    clean(server)


def test_interrupted_second_upload_releases_shared_scratch_budget(
    tmp_path: Path, reducer_services: ServiceFactory
) -> None:
    left, right = pair(tmp_path)
    cap = 65536
    total = left[1]["bytes"] + right[1]["bytes"]
    pool, (server,) = reducer_services(limits=WorkerLimits(max_scratch_bytes=total + cap))
    message = request(pool, left, right, {"maxOutputBytes": cap})
    with pool._connection(pool.endpoints[0], 3, lambda: None) as wire:
        wire.send_header(message)
        assert wire.header()["side"] == "left_input"
        with left[0].open("rb") as stream:
            wire.send_file(stream, left[1]["bytes"])
        assert wire.header()["side"] == "right_input"
        wire.send(b"part")
        with pytest.raises(JobError) as busy:
            join(pool, left, right, tmp_path / "out", maxOutputBytes=cap)
        assert busy.value.code == "worker_busy" and busy.value.retryable
    clean(server)
    assert join(pool, left, right, tmp_path / "out", maxOutputBytes=cap)
    clean(server)


def test_duplicate_join_result_respects_output_and_remaining_network_cap(
    tmp_path: Path, reducer_services: ServiceFactory
) -> None:
    pool, (server,) = reducer_services()
    left = write(tmp_path / "left.arrows", pa.table({"k": [1] * 40, "l": list(range(40))}))
    right = write(tmp_path / "right.arrows", pa.table({"k": [1] * 40, "r": list(range(40))}))
    size = left[1]["bytes"] + right[1]["bytes"]
    for limits in (WorkerLimits(max_output_bytes=3000), WorkerLimits(max_transfer_bytes=size + 3000)):
        server.limits = limits
        with pytest.raises(JobError) as failure:
            join(pool, left, right, tmp_path / "out", batchSize=8)
        assert failure.value.code == "resource_limit" and not (tmp_path / "out").exists()
        clean(server)
