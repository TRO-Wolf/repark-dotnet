"""A bounded Classic Spark session with event logs and environment evidence."""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING, TypedDict

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class ClassicSettings(TypedDict):
    defaults: dict[str, str | None]
    explicit: dict[str, str | None]
    application_id: str
    master: str | None
    parallelism: int
    cpu_affinity: list[int]
    spark_version: str
    session_startup_seconds: float
    jvm_default_zone: str
    java_version: str
    scala_version: str


if TYPE_CHECKING:
    ClassicFixture = tuple[SparkSession, Path, ClassicSettings]


JVM_PROFILES = {"3.5.8": ("17", "2.12"), "4.3.0": ("21", "2.13")}


SQL_SETTINGS = {
    "spark.sql.ansi.enabled": "true",
    "spark.sql.caseSensitive": "false",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.timestampType": "TIMESTAMP_LTZ",
    "spark.sql.decimalOperations.allowPrecisionLoss": "true",
    "spark.sql.shuffle.partitions": "4",
    "spark.sql.adaptive.enabled": "false",
}


@contextmanager
def classic(
    evidence: Path, name: str, master: str = "local[2]", *, configs: Mapping[str, str] | None = None
) -> Iterator[ClassicFixture]:
    from pyspark.sql import SparkSession

    directory = evidence / name
    directory.mkdir()
    event_logs = directory / "events"
    event_logs.mkdir()
    scratch = directory / "scratch"
    scratch.mkdir()
    builder = (
        SparkSession.builder.master(master)
        .appName(name)
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "512m")
        .config("spark.executor.cores", "1")
        .config("spark.executorEnv.TMPDIR", str(scratch))
        .config("spark.python.worker.reuse", "true")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.compress", "false")
        .config("spark.eventLog.rolling.enabled", "false")
        .config("spark.eventLog.dir", event_logs.as_uri())
        .config("spark.sql.warehouse.dir", (directory / "warehouse").as_uri())
    )
    if configs:
        for key, value in configs.items():
            builder = builder.config(key, value)
    started = monotonic()
    session = builder.getOrCreate()
    startup_seconds = monotonic() - started
    try:
        session.sparkContext.setLogLevel("ERROR")
        defaults = {key: session.conf.get(key) for key in SQL_SETTINGS}
        for key, value in SQL_SETTINGS.items():
            session.conf.set(key, value)
        jvm = session._jvm
        assert jvm is not None, "Classic Spark requires a JVM gateway"
        settings: ClassicSettings = {
            "defaults": defaults,
            "explicit": {key: session.conf.get(key) for key in SQL_SETTINGS},
            "application_id": session.sparkContext.applicationId,
            "master": session.sparkContext.master,
            "parallelism": session.sparkContext.defaultParallelism,
            "cpu_affinity": list(sorted(os.sched_getaffinity(0))),
            "spark_version": session.version,
            "session_startup_seconds": startup_seconds,
            "jvm_default_zone": jvm.java.util.TimeZone.getDefault().getID(),
            "java_version": jvm.System.getProperty("java.version"),
            "scala_version": jvm.scala.util.Properties.versionNumberString(),
        }
        (directory / "settings.json").write_text(json.dumps(settings, indent=2) + "\n")
        java, scala = JVM_PROFILES[session.version]
        assert settings["java_version"].split(".")[0] == java
        assert settings["scala_version"].startswith(scala + ".")
        yield session, directory, settings
    finally:
        session.stop()
