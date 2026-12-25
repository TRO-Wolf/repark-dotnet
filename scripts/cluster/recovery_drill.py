"""Verify aggregation, replay and equijoins across two independent Linux guests."""

from __future__ import annotations

import argparse
import json
import select
import shlex
import signal
import socket
import socketserver
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from decimal import Decimal
from pathlib import Path
from threading import Event, Thread
from types import FrameType
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
from guests import ssh
from installed import installed_artifact
from inventory import worker_lease, workers
from repark_dotnet import Session
from repark_dotnet import functions as F
from repark_dotnet.jobs import Partition
from repark_dotnet.remote import RemoteReducerPool
from repark_dotnet.shuffle import run_grouped_aggregate

if TYPE_CHECKING:
    from pyspark.sql import SparkSession as NativeSparkSession
    from repark_dotnet import DataFrame
    from repark_dotnet.shuffle import GroupedJobResult, JoinedJobResult


def require(value: object, message: str) -> None:
    if not value:
        raise RuntimeError(message)


def pool_for(state: Path, proxy: int | None = None) -> RemoteReducerPool:
    guests = workers(state)
    endpoints = [
        (
            "127.0.0.1" if proxy and i == 1 else g.get("host", "127.0.0.1"),
            proxy if proxy and i == 1 else g["port"],
            g.get("tlsName", g["name"] + ".test"),
        )
        for i, g in enumerate(guests)
    ]
    return RemoteReducerPool(
        endpoints,
        ca=state / "ca.pem",
        cert=state / "coordinator.pem",
        key=state / "coordinator.key",
    )


def dataset(folder: Path) -> None:
    folder.mkdir()
    schema = pa.schema(
        [
            ("region", pa.string()),
            ("tier", pa.decimal128(6, 2)),
            ("charge", pa.decimal128(12, 2)),
        ]
    )
    for shard in range(4):
        # Every input row has an exact duplicate, with hot, sparse and null keys across files.
        ids = [i // 2 + 32768 * shard for i in range(65536)]
        rows = pa.Table.from_arrays(
            [
                pa.array([None if i % 31 == 0 else "hot" if i % 5 else f"region-{i % 47}" for i in ids]),
                pa.array(
                    [None if i % 17 == 0 else Decimal(100 if i % 5 else i % 13).scaleb(-2) for i in ids],
                    type=schema[1].type,
                ),
                pa.array(
                    [None if i % 11 == 0 else Decimal((i * 19) % 90001 - 45000).scaleb(-2) for i in ids],
                    type=schema[2].type,
                ),
            ],
            schema=schema,
        )
        pq.write_table(rows, folder / f"source-{shard}.parquet", row_group_size=8192)


def parts(work: Path) -> list[Partition]:
    return [Partition(p.stem, p, "parquet") for p in sorted((work / "sources").glob("*.parquet"))]


def metrics() -> list[F._Metric]:
    return [
        F.count().alias("n"),
        F.count("charge").alias("known"),
        F.sum("charge").alias("total"),
        F.avg("charge").alias("mean"),
        F.min("charge").alias("low"),
        F.max("charge").alias("high"),
    ]


def job(work: Path, name: str, backend: RemoteReducerPool | None) -> GroupedJobResult:
    return run_grouped_aggregate(
        parts(work),
        work / name,
        keys=["region", "tier"],
        metrics=metrics(),
        reducers=2,
        max_workers=2,
        backend=backend,
        timeout_seconds=90,
    )


def sorted_table(table: pa.Table) -> pa.Table:
    return table.sort_by([("region", "ascending"), ("tier", "ascending")])


def result_table(result: GroupedJobResult) -> pa.Table:
    tables = []
    for reducer in result.reducers:
        with pa.ipc.open_stream(reducer.path) as reader:
            tables.append(reader.read_all())
    return sorted_table(pa.concat_tables(tables))


def join_sources(work: Path) -> dict[str, list[Partition]]:
    """Both sides span two shards, repeat the hot key and include composite null keys."""
    decimal = pa.decimal128(6, 2)
    sides = {}
    for side, sizes, value in (
        ("left", (4096, 4096), "quantity"),
        ("right", (32, 32), "label"),
    ):
        folder = work / side
        folder.mkdir()
        partitions = []
        for shard, size in enumerate(sizes):
            ids = [i // 2 + shard * (size // 2) for i in range(size)]
            regions = [None if i % 19 == 0 else "hot" if i % 3 else f"r{i % 17}" for i in ids]
            tiers = [
                None if i % 11 == 0 else Decimal(1 if region == "hot" else i % 7) for i, region in zip(ids, regions)
            ]
            values = [i % 23 for i in ids] if side == "left" else [f"class-{i % 9}" for i in ids]
            table = pa.table(
                {
                    "region": regions,
                    "tier": pa.array(tiers, type=decimal),
                    value: values,
                }
            )
            path = folder / f"part-{shard}.parquet"
            pq.write_table(table, path)
            partitions.append(Partition(path.stem, path, "parquet"))
        sides[side] = partitions
    return sides


def join_references(
    session: Session, spark: NativeSparkSession, sides: dict[str, list[Partition]], work: Path
) -> dict[str, pa.Table]:
    keys = ["region", "tier"]

    def scan_shards(shards: list[Partition]) -> DataFrame:
        return session.read.parquet(shards[0].path).unionAll(session.read.parquet(shards[1].path))

    native_left, native_right = (scan_shards(sides[side]) for side in ("left", "right"))
    spark_left, spark_right = (spark.read.parquet(str(work / side)) for side in ("left", "right"))
    oracles = {}
    for how in ("inner", "left"):
        native = native_left.join(native_right, keys, how).toArrow()
        order = [(column, "ascending") for column in native.column_names]
        native = native.sort_by(order)
        oracle = spark_left.join(spark_right, keys, how).toArrow().sort_by(order)
        require(
            native.equals(oracle),
            f"{how} join differs between Spark and single-node RePark",
        )
        oracles[how] = native
    require(len(oracles["inner"]) > 8192, "Expected many-to-many duplicates")
    require(len(oracles["left"]) > len(oracles["inner"]), "Expected unmatched left keys")
    return oracles


def verify_joins(
    work: Path, sides: dict[str, list[Partition]], oracles: dict[str, pa.Table], backend: RemoteReducerPool | None
) -> dict[str, Any]:
    from repark_dotnet.shuffle import run_partitioned_join

    report = {}
    for how, expected in oracles.items():

        def submit() -> JoinedJobResult:
            return run_partitioned_join(
                sides["left"],
                sides["right"],
                work / f"join-{how}",
                keys=["region", "tier"],
                how=how,
                reducers=2,
                max_workers=2,
                backend=backend,
                timeout_seconds=90,
            )

        result = submit()
        output = pa.Table.from_batches(result.iter_batches()).sort_by([(c, "ascending") for c in expected.column_names])
        require(
            output.equals(expected),
            f"Distributed {how} join differs from both reference engines",
        )
        require(len({r.worker for r in result.reducers}) == 2, "Join did not use both hosts")
        require(
            sum(r.left_rows for r in result.reducers) == 8192 and sum(r.right_rows for r in result.reducers) == 64,
            "Join input accounting disagrees with source",
        )
        replay = submit()
        require(result.reducers == replay.reducers, f"{how} join replaced winners on replay")
        report[how] = {
            "outputRows": len(output),
            "nullExtendedRows": output["label"].null_count,
            "reducers": [
                {
                    "bucket": r.bucket,
                    "worker": r.worker,
                    "leftRows": r.left_rows,
                    "rightRows": r.right_rows,
                    "leftBytes": r.left_bytes,
                    "rightBytes": r.right_bytes,
                    "outputRows": r.rows,
                    "outputBytes": r.bytes,
                    "elapsedSeconds": r.elapsed_seconds,
                    "attempt": r.attempt,
                }
                for r in result.reducers
            ],
        }
    return report


def references(work: Path, sides: dict[str, list[Partition]]) -> tuple[pa.Table, str, dict[str, pa.Table]]:
    from pyspark.sql import SparkSession

    with Session() as session:
        tables = [session.read.parquet(p.path) for p in parts(work)]
        frame = tables[0]
        for t in tables[1:]:
            frame = frame.unionAll(t)
        native = sorted_table(frame.groupBy("region", "tier").agg(*metrics()).toArrow())
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("repark-shuffle-acceptance")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        spark.read.parquet(str(work / "sources")).createOrReplaceTempView("source")
        oracle = sorted_table(
            spark.sql("""SELECT region,tier,COUNT(*) AS n,COUNT(charge) AS known,
                  SUM(charge) AS total,AVG(charge) AS mean,MIN(charge) AS low,MAX(charge) AS high
                  FROM source GROUP BY region,tier""").toArrow()
        )
        require(
            native.equals(oracle),
            "Spark schema or values differ from single-process RePark",
        )
        with Session() as session:
            join_oracles = join_references(session, spark, sides, work)
        return native, spark.version, join_oracles
    finally:
        spark.stop()


@contextmanager
def gated_connection(destination: tuple[str, int]) -> Iterator[tuple[int, Event]]:
    """Forward TLS unchanged. Hold an in-flight upload until the supervisor kills its worker."""
    paused, release = Event(), Event()

    class Relay(socketserver.BaseRequestHandler):
        def handle(self) -> None:
            try:
                with socket.create_connection(destination, timeout=5) as upstream:
                    sent = 0
                    while True:
                        ready, _, _ = select.select([self.request, upstream], [], [], 1)
                        for origin in ready:
                            block = origin.recv(32768)
                            if not block:
                                return
                            if origin is upstream:
                                self.request.sendall(block)
                            else:
                                upstream.sendall(block)
                                sent += len(block)
                                if sent >= 768 * 1024 and not release.is_set():
                                    paused.set()
                                    release.wait(60)
            except OSError:
                return

    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Relay) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server.server_address[1], paused
        finally:
            release.set()
            server.shutdown()
            thread.join()


def receipts(checkpoint: Path, label: str) -> dict[str, Any]:
    return {
        p.parent.parent.name: json.loads(p.read_bytes())
        for p in sorted((checkpoint / label).glob("part-*/winner/commit.json"))
    }


def wait_for(check: Callable[[], bool], process: subprocess.Popen, description: str) -> None:
    deadline = time.monotonic() + 45
    while not check():
        if process.poll() is not None:
            raise RuntimeError(f"Coordinator exited {process.returncode} before {description}")
        if time.monotonic() >= deadline:
            raise TimeoutError(description)
        time.sleep(0.05)


def restore_worker(state: Path, worker: dict[str, Any], physical: bool, unit: str) -> None:
    restart = (
        f"sudo -n systemctl start {unit}" if physical else (state / worker["name"] / "service-command").read_text()
    )
    # The failed attempt may have lost its SSH acknowledgement before the signal arrived.
    ssh(
        state,
        worker,
        f"if ! systemctl is-active --quiet {unit}; then "
        f"sudo -n systemctl reset-failed {unit} >/dev/null 2>&1 || true; {restart}; fi",
    )


@contextmanager
def exclusive_drill(state: Path) -> Iterator[None]:
    with worker_lease(state, fault_injection=True):
        previous = signal.getsignal(signal.SIGTERM)

        def stop(signum: int, frame: FrameType | None) -> None:
            raise SystemExit(128 + signum)

        signal.signal(signal.SIGTERM, stop)
        try:
            yield
        finally:
            signal.signal(signal.SIGTERM, previous)


def run(state: Path, work: Path, wheel: Path, expected_topology: str | None = None) -> dict[str, Any]:
    artifact = installed_artifact(wheel)
    work.mkdir(parents=True, exist_ok=False)
    dataset(work / "sources")
    sides = join_sources(work)
    reference, spark_version, join_oracles = references(work, sides)
    local = job(work, "local", None)
    require(
        result_table(local).equals(reference),
        "Local shuffle failed reference comparison",
    )
    require(
        len({r.worker for r in local.reducers}) == 2,
        "Expected two local reducer processes",
    )
    guests = workers(state)
    identities = pool_for(state).ready()
    require(
        [w["workerHost"] for w in identities] == [g["name"] for g in guests],
        "TLS endpoints did not identify the expected guest hosts",
    )
    guest_artifacts = []
    verifier = Path(__file__).with_name("installed.py").read_text()
    for guest in guests:
        result = ssh(
            state,
            guest,
            "stage/env/bin/python - " + shlex.quote("stage/" + wheel.name),
            input=verifier,
            capture_output=True,
            text=True,
        )
        verified = json.loads(result.stdout)
        require(
            verified == artifact,
            "Worker installation differs from the coordinator wheel",
        )
        guest_artifacts.append(verified)
    boots = []
    for g in guests:
        boot = ssh(
            state,
            g,
            "cat /proc/sys/kernel/random/boot_id",
            capture_output=True,
            text=True,
        ).stdout.strip()
        boots.append(boot)
    require(len(set(boots)) == 2, "The worker hosts share a boot ID")
    physical = "host" in guests[0]
    topology = "two-physical-hosts" if physical else "two-kvm-guests"
    require(
        expected_topology is None or expected_topology == topology,
        "Inventory does not match requested topology",
    )
    for g in guests:
        detected = ssh(state, g, "systemd-detect-virt || true", capture_output=True, text=True).stdout.strip()
        require(
            detected == "none" if physical else detected in ("kvm", "qemu"),
            f"Declared {topology} disagrees with virtualization reported by {g['name']}: {detected}",
        )
    unit = "repark-pilot-reducer.service" if physical else "repark-reducer.service"
    remote = work / "remote"
    with ExitStack() as cleanup:
        with gated_connection((guests[1].get("host", "127.0.0.1"), guests[1]["port"])) as (
            port,
            paused,
        ):
            child = subprocess.Popen(
                [
                    sys.executable,
                    __file__,
                    "--state",
                    str(state),
                    "--work",
                    str(work),
                    "--coordinator",
                    "--proxy",
                    str(port),
                ]
            )
            try:
                wait_for(paused.is_set, child, "a partial network upload")
                wait_for(
                    lambda: len(receipts(remote, "reducers")) == 1,
                    child,
                    "one committed reducer",
                )
                maps, exchanges, winners = (receipts(remote, label) for label in ("maps", "exchanges", "reducers"))
                require(
                    len(maps) == 4 and len(exchanges) == 2 and list(winners) == ["part-00000000"],
                    "Incorrect checkpoint at fault",
                )
                transferred = ssh(
                    state,
                    guests[1],
                    "find stage/scratch -name input.arrows -printf '%s\\n'",
                    capture_output=True,
                    text=True,
                ).stdout.split()
                require(
                    len(transferred) == 1,
                    "Expected one staging file on the second guest",
                )
                partial = int(transferred[0])
                require(
                    0 < partial < exchanges["part-00000001"]["bytes"],
                    "Did not interrupt a partial transfer",
                )
                pid = int(
                    ssh(
                        state,
                        guests[1],
                        f"systemctl show --value --property=MainPID {unit}",
                        capture_output=True,
                        text=True,
                    ).stdout
                )
                require(
                    pid > 1 and pid == identities[1]["servicePid"],
                    "Service PID differs from authenticated test worker",
                )
                cleanup.callback(restore_worker, state, guests[1], physical, unit)
                ssh(state, guests[1], f"kill -KILL {pid}")
                ssh(
                    state,
                    guests[1],
                    f"for i in 1 2 3 4 5; do test ! -d /proc/{pid} && exit 0; sleep .2; done; exit 1",
                )
                child.kill()
                require(
                    child.wait(timeout=10) == -signal.SIGKILL,
                    "Coordinator was not killed as intended",
                )
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait()
        require(
            not (remote / "complete.json").exists(),
            "Incomplete reducer published global success",
        )
    backend = pool_for(state)
    deadline = time.monotonic() + 20
    while True:
        try:
            restarted = backend.ready()
            break
        except Exception:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.25)
    require(
        restarted[0] == identities[0],
        "The committed reducer service changed during replay",
    )
    require(
        restarted[1]["servicePid"] != identities[1]["servicePid"]
        and restarted[1]["workerHost"] == identities[1]["workerHost"],
        "The interrupted service did not restart on the expected guest",
    )
    resumed = job(work, "remote", backend)
    require(
        result_table(resumed).equals(reference),
        "Recovered global schema or grouped values differ",
    )
    for label, old in (("maps", maps), ("exchanges", exchanges), ("reducers", winners)):
        now = receipts(remote, label)
        require(
            all(now[k] == v for k, v in old.items()),
            f"Committed {label} changed during replay",
        )
    require(
        sum(r.input_rows for r in resumed.reducers) == 262144,
        "Reducer input count differs from source",
    )
    require(
        sum(reference.column("n").to_pylist()) == 262144,
        "Lost or duplicated group members",
    )
    require(
        len(set(r.worker for r in resumed.reducers)) == 2 and (remote / "complete.json").is_file(),
        "Global commit missing",
    )
    for guest in guests:
        require(
            not ssh(
                state,
                guest,
                "find stage/scratch -name '.attempt-*' -print -quit",
                capture_output=True,
                text=True,
            ).stdout,
            "Guest has orphaned attempt files after restart",
        )
    joins = verify_joins(work, sides, join_oracles, backend)
    return {
        "status": "passed",
        "topology": topology,
        "injectedFault": "reducer process and coordinator process killed during transfer",
        "coordinatorArtifact": artifact,
        "guestArtifacts": guest_artifacts,
        "joins": joins,
        "verifiedRows": 262144,
        "groups": len(reference),
        "sparkVersion": spark_version,
        "localReducerProcesses": [r.worker for r in local.reducers],
        "guestBootIds": boots,
        "workersBeforeFault": identities,
        "workersAfterRestart": restarted,
        "bytesStagedAtWorkerKill": partial,
        "interruptedBucketBytes": exchanges["part-00000001"]["bytes"],
        "retainedMapAttempts": [m["attempt"] for m in maps.values()],
        "retainedExchangeAttempts": [m["attempt"] for m in exchanges.values()],
        "retainedReducerAttempt": winners["part-00000000"]["attempt"],
        "reducers": [
            {
                "bucket": r.bucket,
                "attempt": r.attempt,
                "worker": r.worker,
                "inputRows": r.input_rows,
                "inputBytes": r.input_bytes,
                "outputRows": r.rows,
                "outputBytes": r.bytes,
                "elapsedSeconds": r.elapsed_seconds,
            }
            for r in resumed.reducers
        ],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--expected-topology", choices=("two-kvm-guests", "two-physical-hosts"))
    parser.add_argument("--work", required=True, type=Path)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--wheel", type=Path, help="Installed coordinator and worker release wheel")
    parser.add_argument("--coordinator", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--proxy", type=int, help=argparse.SUPPRESS)
    opts = parser.parse_args()
    if opts.coordinator:
        job(opts.work.resolve(), "remote", pool_for(opts.state.resolve(), opts.proxy))
    else:
        if opts.wheel is None:
            parser.error("the supervisor requires --wheel")
        with exclusive_drill(opts.state.resolve()):
            report = run(
                opts.state.resolve(),
                opts.work.resolve(),
                opts.wheel.resolve(),
                opts.expected_topology,
            )
        text = json.dumps(report, indent=2) + "\n"
        if opts.report:
            opts.report.parent.mkdir(parents=True, exist_ok=True)
            opts.report.write_text(text)
        print(text, end="")
