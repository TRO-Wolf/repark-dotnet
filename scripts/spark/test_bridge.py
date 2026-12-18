from __future__ import annotations

import json
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import NoReturn, TypedDict, cast
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from classic import classic
from compare import assert_result
from fixtures import (
    EXPECTED_ORDERS,
    EXPECTED_TOTALS,
    ORDER_DDL,
    ORDER_PARTS,
    ORDER_QUERY,
    fixture_digest,
    order_fixture,
)
from pyspark import RDD
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

_TaskInfo = TypedDict("_TaskInfo", {"Task ID": int, "Partition ID": int, "Attempt": int, "Executor ID": str})
_TaskEndReason = TypedDict("_TaskEndReason", {"Reason": str})
_TaskEnd = TypedDict(
    "_TaskEnd",
    {"Event": str, "Stage ID": int, "Task Info": _TaskInfo, "Task End Reason": _TaskEndReason},
)


class _Receipt(TypedDict):
    input_rows: int
    output_rows: int
    input_batches: int
    output_batches: int
    stage_id: int
    partition_id: int
    attempt_number: int
    task_attempt_id: int
    hostname: str
    worker_pid: int
    query_id: str
    native_sha256: str
    staged_bytes: int
    transport: str
    input_columns: list[str]


@contextmanager
def no_driver_collection(frame: DataFrame) -> Iterator[None]:
    def forbidden(*args: object, **kwargs: object) -> NoReturn:
        raise AssertionError("Bridge execution attempted driver collection")

    with ExitStack() as stack:
        for frame_type in {DataFrame, type(frame)}:
            for method in (
                "collect",
                "toLocalIterator",
                "toPandas",
                "toArrow",
                "_collect_as_arrow",
                "take",
                "head",
                "first",
            ):
                if hasattr(frame_type, method):
                    stack.enter_context(patch.object(frame_type, method, forbidden))
        for method in ("collect", "toLocalIterator", "take"):
            stack.enter_context(patch.object(RDD, method, forbidden))
        yield


def read_result(path: Path, columns: Sequence[str]) -> list[tuple[object, ...]]:
    return [
        tuple(row[column] for column in columns)
        for file in sorted(path.glob("part-*.parquet"))
        for row in pq.read_table(file).to_pylist()
    ]


def finished_task_events(directory: Path) -> Iterator[_TaskEnd]:
    for path in directory.rglob("*"):
        if path.is_file() and not path.name.startswith(".") and path.suffix != ".crc":
            with path.open() as stream:
                for line in stream:
                    event: _TaskEnd = json.loads(line)
                    if event["Event"] == "SparkListenerTaskEnd":
                        yield event


def assert_receipts(
    event_logs: Path,
    receipt_dir: Path,
    partitions: int,
    executions: int,
    executor_count: int,
) -> tuple[list[_Receipt], list[str]]:
    receipts: list[_Receipt] = [json.loads(path.read_text()) for path in receipt_dir.glob("*.json")]
    assert len(receipts) == partitions * executions
    task_events = {
        (event["Stage ID"], event["Task Info"]["Task ID"]): event for event in finished_task_events(event_logs)
    }
    stages: dict[int, dict[int, _Receipt]] = {}
    executors = set()
    worker_pids = set()
    assert len({item["query_id"] for item in receipts}) == len(receipts)
    assert len({item["native_sha256"] for item in receipts}) == 1
    for item in receipts:
        assert len(item["native_sha256"]) == 64 and int(item["native_sha256"], 16)
        assert item["hostname"] and item["worker_pid"] > 0
        stage_id, task_id = item["stage_id"], item["task_attempt_id"]
        task = task_events[stage_id, task_id]
        assert task["Task End Reason"]["Reason"] == "Success"
        info = task["Task Info"]
        assert item["partition_id"] == info["Partition ID"]
        assert item["attempt_number"] == info["Attempt"] == 0
        executors.add(info["Executor ID"])
        worker_pids.add((item["hostname"], item["worker_pid"]))
        stage = stages.setdefault(stage_id, {})
        assert item["partition_id"] not in stage
        stage[item["partition_id"]] = item
    assert len(executors) >= executor_count
    assert len(worker_pids) >= 2
    assert len(stages) == executions
    for stage in stages.values():
        assert set(stage) == set(range(partitions))
        for index, rows in enumerate(ORDER_PARTS):
            assert stage[index]["input_rows"] == len(rows)
            assert stage[index]["input_batches"] == (len(rows) + 1) // 2
            assert stage[index]["output_rows"] == sum(amount is not None and amount > 0 for _, amount in rows)
            assert stage[index]["staged_bytes"] <= 2 << 20
    return receipts, sorted(executors)


def test_bridge_parquet_projection_and_shuffle(evidence: Path, pytestconfig: pytest.Config) -> None:
    from qengine.spark.bridge import map_sql

    master = pytestconfig.getoption("--spark-master")
    with classic(evidence, "bridge-orders", master) as (spark, directory, _):
        spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "2")
        path = order_fixture(directory / "orders")
        parts = [spark.read.parquet(str(file)) for file in sorted(path.glob("*.parquet"))]
        orders = parts[0].union(parts[1]).union(parts[2]).union(parts[3])
        assert orders.rdd.getNumPartitions() == len(ORDER_PARTS)
        reference = orders.where(F.col("amount") > 0).select("customer_id", "amount")
        totals = reference.groupBy("customer_id").sum("amount")
        expected_rows = [tuple(row) for row in reference.collect()]
        expected_totals = [tuple(row) for row in totals.collect()]
        assert_result(reference.schema, EXPECTED_ORDERS, reference.schema, expected_rows)
        assert_result(totals.schema, EXPECTED_TOTALS, totals.schema, expected_totals)
        receipts_dir = directory / "attempts"
        with no_driver_collection(orders):
            mapped = map_sql(
                orders, ORDER_QUERY, output_schema=ORDER_DDL, max_stage_bytes=2 << 20, evidence_dir=receipts_dir
            )
            assert isinstance(mapped, DataFrame)
            mapped.write.parquet(str(directory / "mapped"))
            reduced = mapped.groupBy("customer_id").sum("amount")
            reduced.write.parquet(str(directory / "totals"))
        assert_result(reference.schema, expected_rows, mapped.schema, read_result(directory / "mapped", mapped.columns))
        assert_result(
            totals.schema, expected_totals, reduced.schema, read_result(directory / "totals", reduced.columns)
        )
        plan = reduced._jdf.queryExecution().executedPlan().toString()
        assert "MapInArrow" in plan
        assert "Exchange hashpartitioning" in plan
    receipts, executors = assert_receipts(
        directory / "events", receipts_dir, 4, 2, 2 if master.startswith("local-cluster") else 1
    )
    (directory / "verification.json").write_text(
        json.dumps(
            {
                "fixture_sha256": fixture_digest(path),
                "spark_plan": plan,
                "schema": mapped.schema.jsonValue(),
                "aggregation_schema": reduced.schema.jsonValue(),
                "attempts": len(receipts),
                "executors": executors,
            },
            indent=2,
        )
        + "\n"
    )


def test_bridge_typed_rows_and_zero_output(evidence: Path, pytestconfig: pytest.Config) -> None:
    from qengine.spark.bridge import map_sql

    with classic(evidence, "bridge-types", pytestconfig.getoption("--spark-master")) as (spark, directory, _):
        ddl = (
            "i INT, n BIGINT, d DOUBLE, b BOOLEAN, s STRING, day DATE, "
            "p DECIMAL(10,4), instant TIMESTAMP_LTZ, wall TIMESTAMP_NTZ"
        )
        rows = [
            (
                -(2**31),
                2**53 + 1,
                -1.25,
                True,
                "β",
                date(1969, 12, 31),
                Decimal("999999.0123"),
                datetime(1969, 12, 31, 23, 59, 59, 999999),
                datetime(2000, 2, 29, 7, 8, 9, 1),
            ),
            (None,) * 9,
        ]
        frame = spark.createDataFrame(rows, schema=ddl).repartition(2)
        actual = map_sql(frame, "SELECT * FROM input", output_schema=ddl, max_stage_bytes=2 << 20)
        assert_result(frame.schema, rows, actual.schema, map(tuple, actual.collect()))
        empty = map_sql(frame, "SELECT * FROM input WHERE n < 0", output_schema=ddl, max_stage_bytes=2 << 20)
        assert_result(frame.schema, [], empty.schema, empty.collect())
        (directory / "schema.json").write_text(actual.schema.json() + "\n")


def test_bridge_rejects_malformed_and_nonlocal_plans(evidence: Path, pytestconfig: pytest.Config) -> None:
    from qengine import QueryError
    from qengine.spark.bridge import map_sql

    with classic(evidence, "bridge-reject", pytestconfig.getoption("--spark-master")) as (spark, directory, _):
        frame = spark.createDataFrame([(1, 2)], ORDER_DDL)
        attempts = directory / "attempts"
        for query, schema in (
            ("SELECT FROM input", ORDER_DDL),
            ("SELECT customer_id, amount FROM another_relation", ORDER_DDL),
            ("SELECT customer_id, amount FROM input LIMIT 1", ORDER_DDL),
            ("SELECT customer_id, amount FROM input ORDER BY amount", ORDER_DDL),
            ("SELECT DISTINCT customer_id, amount FROM input", ORDER_DDL),
            ("SELECT customer_id, SUM(amount) AS amount FROM input GROUP BY customer_id", ORDER_DDL),
            ("SELECT customer_id, amount FROM input", "customer_id BIGINT, amount STRING"),
            ("SELECT customer_id, amount FROM input", "amount BIGINT, customer_id BIGINT"),
            ("SELECT customer_id, amount FROM input", "customer_id BIGINT NOT NULL, amount BIGINT"),
        ):
            with pytest.raises((ValueError, QueryError), match=r".+"):
                map_sql(frame, query, output_schema=schema, max_stage_bytes=2 << 20, evidence_dir=attempts)
        with pytest.raises(TypeError, match=r"Unsupported Spark field .*array"):
            map_sql(
                spark.createDataFrame([([1],)], "nested ARRAY<INT>"),
                "SELECT * FROM input",
                output_schema="nested ARRAY<INT>",
                max_stage_bytes=2 << 20,
                evidence_dir=attempts,
            )
        assert not list(attempts.glob("*.json"))
        assert not list(finished_task_events(directory / "events"))


def test_bridge_retry_deduplicates_output(evidence: Path, pytestconfig: pytest.Config) -> None:
    from pyspark import TaskContext
    from qengine.spark.bridge import map_sql

    master = pytestconfig.getoption("--spark-master")
    if master == "local[2]":
        master = "local[2,2]"  # Two attempts per task in in-process local mode.

    def fail_once(batches: Iterable[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        task = TaskContext.get()
        assert task is not None, "mapInArrow requires a Spark task"
        if task.partitionId() == 0 and task.attemptNumber() == 0:
            for _ in batches:
                pass
            raise RuntimeError("Injected downstream failure after draining QEngine partition")
        yield from batches

    with classic(evidence, "bridge-retry", master) as (spark, directory, _):
        path = order_fixture(directory / "orders")
        frames = [spark.read.parquet(str(file)) for file in sorted(path.glob("*.parquet"))]
        orders = frames[0].union(frames[1]).union(frames[2]).union(frames[3])
        receipts_dir = directory / "attempts"
        with no_driver_collection(orders):
            mapped = map_sql(
                orders, ORDER_QUERY, output_schema=ORDER_DDL, max_stage_bytes=2 << 20, evidence_dir=receipts_dir
            )
            failing = mapped.mapInArrow(fail_once, mapped.schema)
            reduced = failing.groupBy("customer_id").sum("amount")
            reduced.write.parquet(str(directory / "totals"))
        assert_result(
            reduced.schema, EXPECTED_TOTALS, reduced.schema, read_result(directory / "totals", reduced.columns)
        )
    task_events = {
        (event["Stage ID"], event["Task Info"]["Task ID"]): event
        for event in finished_task_events(directory / "events")
    }
    receipts: list[_Receipt] = [json.loads(path.read_text()) for path in receipts_dir.glob("*.json")]
    assert len(receipts) == len(ORDER_PARTS) + 1
    retries = [item for item in receipts if item["partition_id"] == 0]
    assert sorted(item["attempt_number"] for item in retries) == [0, 1]
    failed, successful = sorted(retries, key=lambda item: item["attempt_number"])

    def reason(item: _Receipt) -> _TaskEndReason:
        return task_events[item["stage_id"], item["task_attempt_id"]]["Task End Reason"]

    assert "Injected downstream failure" in str(reason(failed))
    assert reason(successful)["Reason"] == "Success"
    winners = [item for item in receipts if reason(item)["Reason"] == "Success"]
    assert {item["partition_id"] for item in winners} == set(range(len(ORDER_PARTS)))
    assert sum(item["output_rows"] for item in winners) == len(EXPECTED_ORDERS)
    assert not list((directory / "scratch").rglob("qengine-partition-*"))
    (directory / "verification.json").write_text(
        json.dumps(
            {
                "fixture_sha256": fixture_digest(path),
                "failed_attempt": failed,
                "winning_attempts": winners,
            },
            indent=2,
        )
        + "\n"
    )


def test_bridge_adaptive_coalescing(evidence: Path, pytestconfig: pytest.Config) -> None:
    from qengine.spark.bridge import map_sql

    with classic(evidence, "bridge-adaptive", pytestconfig.getoption("--spark-master")) as (spark, directory, _):
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.parallelismFirst", "false")
        path = order_fixture(directory / "orders")
        frames = [spark.read.parquet(str(file)) for file in sorted(path.glob("*.parquet"))]
        orders = frames[0].union(frames[1]).union(frames[2]).union(frames[3])
        with no_driver_collection(orders):
            mapped = map_sql(
                orders,
                ORDER_QUERY,
                output_schema=ORDER_DDL,
                max_stage_bytes=2 << 20,
                evidence_dir=directory / "attempts",
            )
            reduced = mapped.groupBy("customer_id").sum("amount")
            reduced.write.parquet(str(directory / "totals"))
        assert_result(
            reduced.schema, EXPECTED_TOTALS, reduced.schema, read_result(directory / "totals", reduced.columns)
        )
    coalesced = any(
        "SparkListenerSQLAdaptiveExecutionUpdate" in line and "AQEShuffleRead coalesced" in line
        for log in (directory / "events").glob("[!.]*")
        for line in log.read_text().splitlines()
    )
    assert coalesced, "Spark's event log must record an actual coalesced downstream shuffle"
    assert len(list((directory / "attempts").glob("*.json"))) == len(ORDER_PARTS)


def test_cancel_spark_job_after_native_stage(evidence: Path, pytestconfig: pytest.Config) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from time import monotonic, sleep

    from pyspark import TaskContext
    from qengine.spark.bridge import map_sql

    # The gate opens only after the worker has drained the upstream native stream.
    # A bounded delay leaves time to send the real Spark job-group cancellation.
    def delay_partition(batches: Iterable[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
        buffered = list(batches)
        task = TaskContext.get()
        assert task is not None, "mapInArrow requires a Spark task"
        if task.partitionId() == 0:
            (directory / "downstream-ready").touch()
            sleep(12)
        yield from buffered

    with classic(evidence, "bridge-cancel", pytestconfig.getoption("--spark-master")) as (spark, directory, _):
        frame = spark.createDataFrame([(1, 2), (2, 4)], ORDER_DDL).coalesce(1)
        receipts = directory / "attempts"
        mapped = map_sql(frame, ORDER_QUERY, output_schema=ORDER_DDL, max_stage_bytes=2 << 20, evidence_dir=receipts)
        delayed = mapped.mapInArrow(delay_partition, mapped.schema)
        destination = directory / "cancelled-output"

        def write() -> None:
            context = spark.sparkContext
            context.setJobGroup("cancelled-bridge", "Cancel after QEngine worker completion", interruptOnCancel=True)
            try:
                delayed.write.parquet(str(destination))
            finally:
                # Spark documents None as the argument that clears a local property.
                set_local_property = cast(Callable[[str, str | None], None], context.setLocalProperty)
                set_local_property("spark.jobGroup.id", None)
                set_local_property("spark.job.description", None)
                set_local_property("spark.job.interruptOnCancel", None)

        with ThreadPoolExecutor(max_workers=1) as pool:
            action = pool.submit(write)
            deadline = monotonic() + 35
            try:
                while not (directory / "downstream-ready").exists() and not action.done() and monotonic() < deadline:
                    sleep(0.1)
                assert (directory / "downstream-ready").exists(), "Spark did not reach the downstream cancellation gate"
            finally:
                spark.sparkContext.cancelJobGroup("cancelled-bridge")
            with pytest.raises(Exception, match=r"(?i)cancelled"):
                action.result(timeout=20)
        assert len(list(receipts.glob("*.json"))) == 1
        assert not (destination / "_SUCCESS").exists()
        assert not list((directory / "scratch").rglob("qengine-partition-*"))
        assert spark.range(2).count() == 2


def test_bridge_enforces_framed_stage_bytes(evidence: Path, pytestconfig: pytest.Config) -> None:
    from py4j.protocol import Py4JJavaError
    from pyspark.errors import PythonException
    from qengine.spark.bridge import map_sql

    with classic(evidence, "bridge-quota", pytestconfig.getoption("--spark-master")) as (spark, directory, _):
        # This row fits by payload width. The complete IPC stream exceeds the limit.
        frame = spark.createDataFrame([(1, 2)], ORDER_DDL).coalesce(1)
        receipts = directory / "attempts"
        mapped = map_sql(frame, ORDER_QUERY, output_schema=ORDER_DDL, max_stage_bytes=32, evidence_dir=receipts)
        destination = directory / "rejected-output"
        with pytest.raises((PythonException, Py4JJavaError), match=r"Arrow IPC staging exceeded its 32-byte limit"):
            mapped.write.parquet(str(destination))
        assert not (destination / "_SUCCESS").exists()
        assert not list(receipts.glob("*.json"))
    failed = [
        event
        for event in finished_task_events(directory / "events")
        if "Arrow IPC staging exceeded its 32-byte limit" in str(event["Task End Reason"])
    ]
    assert failed
    assert not list((directory / "scratch").rglob("qengine-partition-*"))


@contextmanager
def _loopback_speculation_cluster(directory: Path) -> Iterator[tuple[str, str]]:
    """Start a loopback Spark standalone master and two workers on distinct 127.0.0.x hosts."""
    import os
    import shutil
    import socket
    import subprocess
    from time import monotonic, sleep

    import pyspark

    def free_port(host: str) -> int:
        with socket.socket() as sock:
            sock.bind((host, 0))
            return int(sock.getsockname()[1])

    java_home = os.environ.get("JAVA_HOME")
    java = str(Path(java_home) / "bin" / "java") if java_home else (shutil.which("java") or "java")
    spark_home = Path(pyspark.__file__).resolve().parent
    jars = str(spark_home / "jars" / "*")
    scala_version = "2.12" if pyspark.__version__.startswith("3.5.") else "2.13"
    cluster_dir = directory / "cluster"
    cluster_dir.mkdir(parents=True, exist_ok=True)
    mport, mweb = free_port("127.0.0.1"), free_port("127.0.0.1")
    jvm_opts = [
        "-Xmx256m",
        "-Dspark.ui.enabled=false",
        "-Dspark.master.rest.enabled=false",
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens=java.base/java.util=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    ]
    base_env = dict(
        os.environ,
        SPARK_HOME=str(spark_home),
        SPARK_SCALA_VERSION=scala_version,
        SPARK_LOCAL_IP="127.0.0.1",
        SPARK_IDENT_STRING="qengine-spec",
    )
    master_url = f"spark://127.0.0.1:{mport}"
    procs: list[subprocess.Popen[bytes]] = []
    master_log = cluster_dir / "master.log"
    with ExitStack() as stack:
        try:
            m_err = stack.enter_context(master_log.open("wb"))
            procs.append(
                subprocess.Popen(
                    [
                        java,
                        *jvm_opts,
                        "-cp",
                        jars,
                        "org.apache.spark.deploy.master.Master",
                        "--host",
                        "127.0.0.1",
                        "--port",
                        str(mport),
                        "--webui-port",
                        str(mweb),
                    ],
                    env=base_env,
                    stdout=subprocess.DEVNULL,
                    stderr=m_err,
                )
            )
            deadline = monotonic() + 20.0
            while monotonic() < deadline:
                if master_log.exists() and "New state: ALIVE" in master_log.read_text(errors="replace"):
                    break
                if procs[0].poll() is not None:
                    raise RuntimeError(f"Standalone master exited early: {master_log.read_text(errors='replace')}")
                sleep(0.05)
            for idx, host in ((1, "127.0.0.1"), (2, "127.0.0.2")):
                wdir = cluster_dir / f"worker-{idx}"
                wdir.mkdir()
                wlog = stack.enter_context((cluster_dir / f"worker-{idx}.log").open("wb"))
                wenv = dict(base_env, SPARK_LOCAL_IP=host, SPARK_WORKER_DIR=str(wdir))
                procs.append(
                    subprocess.Popen(
                        [
                            java,
                            *jvm_opts,
                            "-cp",
                            jars,
                            "org.apache.spark.deploy.worker.Worker",
                            "--host",
                            host,
                            "--webui-port",
                            str(free_port(host)),
                            "--cores",
                            "1",
                            "--memory",
                            "512m",
                            "--work-dir",
                            str(wdir),
                            master_url,
                        ],
                        env=wenv,
                        stdout=subprocess.DEVNULL,
                        stderr=wlog,
                    )
                )
            while monotonic() < deadline:
                text = master_log.read_text(errors="replace")
                if "127.0.0.1" in text and "127.0.0.2" in text and text.count("Registering worker") >= 2:
                    break
                sleep(0.05)
            else:
                raise TimeoutError(
                    f"Workers did not register with standalone master:\n{master_log.read_text(errors='replace')}"
                )
            yield master_url, str(spark_home)
        finally:
            for proc in reversed(procs):
                if proc.poll() is None:
                    proc.terminate()
            for proc in reversed(procs):
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def test_bridge_speculation(evidence: Path, pytestconfig: pytest.Config) -> None:
    from time import monotonic, sleep

    from pyspark import TaskContext
    from qengine.spark.bridge import map_sql

    speculation_configs = {
        "spark.speculation": "true",
        "spark.speculation.interval": "100ms",
        "spark.speculation.quantile": "0.5",
        "spark.speculation.multiplier": "1.0",
        "spark.speculation.minTaskRuntime": "100ms",
        "spark.speculation.task.duration.threshold": "300ms",
    }
    cluster_root = evidence / "bridge-speculation-cluster"
    with _loopback_speculation_cluster(cluster_root) as (master, worker_home):
        speculation_configs["spark.home"] = worker_home
        with classic(evidence, "bridge-speculation", master, configs=speculation_configs) as (spark, directory, _):
            path = order_fixture(directory / "orders")
            frames = [spark.read.parquet(str(file)) for file in sorted(path.glob("*.parquet"))]
            orders = frames[0].union(frames[1]).union(frames[2]).union(frames[3])
            spec_done = str(directory / "spec-winner")
            attempts_dir = directory / "attempts"

            def slow_first_attempt(batches: Iterable[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
                task = TaskContext.get()
                if task is None:
                    raise RuntimeError("mapInArrow requires a Spark task")
                if task.partitionId() == 3 and task.attemptNumber() == 0:
                    deadline = monotonic() + 8.0
                    while not Path(spec_done).exists() and monotonic() < deadline:
                        sleep(0.05)
                elif task.partitionId() == 3 and task.attemptNumber() > 0:
                    Path(spec_done).touch()
                yield from batches

            with no_driver_collection(orders):
                paced = orders.mapInArrow(slow_first_attempt, orders.schema)
                mapped = map_sql(
                    paced, ORDER_QUERY, output_schema=ORDER_DDL, max_stage_bytes=2 << 20, evidence_dir=attempts_dir
                )
                reduced = mapped.groupBy("customer_id").sum("amount")
                reduced.write.parquet(str(directory / "totals"))
            assert_result(
                reduced.schema, EXPECTED_TOTALS, reduced.schema, read_result(directory / "totals", reduced.columns)
            )
    events = list(finished_task_events(directory / "events"))
    part3_attempts = [
        event for event in events if event["Task Info"]["Partition ID"] == 3 and event["Task Info"]["Attempt"] > 0
    ]
    assert part3_attempts, "Expected Spark to launch a speculative duplicate task attempt on partition 3"
    assert not list((directory / "scratch").rglob("qengine-partition-*"))


def test_bridge_worker_cancellation(evidence: Path, pytestconfig: pytest.Config) -> None:
    import os
    from concurrent.futures import ThreadPoolExecutor
    from time import monotonic, sleep

    from pyspark import TaskContext
    from qengine.spark.bridge import map_sql

    def active_native_children(parent_pid: int) -> list[int]:
        found: list[int] = []
        for proc in Path("/proc").glob("[0-9]*"):
            try:
                pid = int(proc.name)
                stat = (proc / "stat").read_text().rsplit(")", 1)[1].split()
                if int(stat[1]) != parent_pid:
                    continue
                exe = (proc / "exe").readlink().name
                if "QEngine" in exe or "dotnet" in exe:
                    found.append(pid)
            except (OSError, ValueError, IndexError):
                continue
        return found

    with classic(evidence, "bridge-worker-cancel", pytestconfig.getoption("--spark-master")) as (spark, directory, _):
        spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "1")
        frame = spark.createDataFrame([(1, 2), (2, 4)], ORDER_DDL).coalesce(1)
        gate_path = str(directory / "worker-active")
        receipts = directory / "attempts"

        def hold_mid_stream(batches: Iterable[pa.RecordBatch]) -> Iterator[pa.RecordBatch]:
            task = TaskContext.get()
            if task is None:
                raise RuntimeError("mapInArrow requires a Spark task")
            for index, batch in enumerate(batches):
                yield batch
                if index == 0 and task.partitionId() == 0:
                    Path(gate_path).write_text(str(os.getpid()))
                    deadline = monotonic() + 15.0
                    while monotonic() < deadline:
                        sleep(0.1)

        held = frame.mapInArrow(hold_mid_stream, frame.schema)
        mapped = map_sql(
            held,
            ORDER_QUERY,
            output_schema=ORDER_DDL,
            transport="stream",
            max_stage_bytes=2 << 20,
            evidence_dir=receipts,
        )
        destination = directory / "cancelled-active-output"

        def write() -> None:
            context = spark.sparkContext
            context.setJobGroup(
                "cancelled-bridge-active", "Cancel while native stream is active", interruptOnCancel=True
            )
            try:
                mapped.write.parquet(str(destination))
            finally:
                set_local_property = cast(Callable[[str, str | None], None], context.setLocalProperty)
                set_local_property("spark.jobGroup.id", None)
                set_local_property("spark.job.description", None)
                set_local_property("spark.job.interruptOnCancel", None)

        with ThreadPoolExecutor(max_workers=1) as pool:
            action = pool.submit(write)
            deadline = monotonic() + 35
            try:
                while not Path(gate_path).exists() and not action.done() and monotonic() < deadline:
                    sleep(0.1)
                assert Path(gate_path).exists(), "Spark did not reach the active-native cancellation gate"
                # Give stream_partition a brief moment to spawn QEngine.Cli for batch 0 before cancelling.
                sleep(0.3)
            finally:
                spark.sparkContext.cancelJobGroup("cancelled-bridge-active")
            with pytest.raises(Exception, match=r"(?i)cancelled"):
                action.result(timeout=20)
        worker_pid = int(Path(gate_path).read_text().strip())
        reap_deadline = monotonic() + 5.0
        while active_native_children(worker_pid) and monotonic() < reap_deadline:
            sleep(0.1)
        assert not active_native_children(worker_pid), "Orphan native QEngine child survived worker cancellation"
        assert not (destination / "_SUCCESS").exists()
        assert not list((directory / "scratch").rglob("qengine-partition-*"))
        assert spark.range(2).count() == 2
