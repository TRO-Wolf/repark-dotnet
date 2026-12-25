"""A bounded, synthetic hot/cold partition fixture shared by JDBC and writer checks."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc
from repark_dotnet import Session
from repark_dotnet.iceberg import NativeCatalog
from repark_dotnet.spark.sql import SparkSession as NativeSparkSession

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

COLD = 96
HOT = 12
WIDTH = 6144
HOT_ROWS = HOT * 1024
NAME = "ns.skewed_events"
TABLE = f"lab.{NAME}"


def fixture(width: int = WIDTH) -> pa.Table:
    """Cold keys bracket interleaved wide rows. No key reaches 8 MiB at the default width."""
    ids = pa.array(range(1 + 2 * COLD + HOT_ROWS), type=pa.int64())
    zones = [-1, *range(COLD), *(COLD + i % HOT for i in range(HOT_ROWS)), *range(COLD)]
    notes = pa.array([None] * (1 + COLD) + [chr(65 + i) * width for i in range(HOT)] * 1024 + [""] * COLD)
    detail = pa.StructArray.from_arrays([ids, notes], names=["sequence", "note"])
    return pa.table({"id": ids, "zone": pa.array(zones, type=pa.int32()), "detail": detail})


def seed(catalog: NativeCatalog, data: pa.Table) -> int:
    with NativeSparkSession.builder.create() as native:
        native.register_catalog("lab", catalog)
        native.createDataFrame(data.slice(0, 1)).writeTo(TABLE).using("iceberg").partitionedBy("zone").create()
    pin = catalog.inspect(NAME)["snapshot_id"]
    assert pin is not None
    return pin


def verify_partition_skew(catalog: NativeCatalog, spark: SparkSession) -> dict[str, int]:
    """Read native files with Spark, including cold keys split across the input stream."""
    data = fixture()
    pin = seed(catalog, data)
    with Session(timeout_seconds=180) as engine:
        engine.register_catalog("lab", catalog)
        operation = uuid4()
        for status, width in (("committed", 256), ("replayed", 1021)):
            frame = engine.createDataFrame(data.slice(1).to_reader(max_chunksize=width))
            receipt = frame.write.iceberg(TABLE, mode="append", expected_snapshot_id=pin, commit_id=operation)
            assert receipt.status == status and receipt.rows == len(data) - 1
        actual = engine.read.iceberg(TABLE).toArrow()
        actual.validate(full=True)
        assert actual.take(pc.sort_indices(actual["id"])).equals(data)
    reader = spark.newSession()
    rows = reader.sql(f"""
        SELECT zone, count(*) AS n, sum(length(detail.note)) AS chars,
               count(detail.note) AS present, sum(CASE WHEN id = detail.sequence THEN 0 ELSE 1 END) AS bad
        FROM {TABLE} GROUP BY zone
    """).collect()
    expected: dict[int, tuple[int, int | None, int, int]] = {-1: (1, None, 0, 0)}
    expected.update({i: (2, 0, 1, 0) for i in range(COLD)})
    expected.update({COLD + i: (1024, 1024 * WIDTH, 1024, 0) for i in range(HOT)})
    assert {r.zone: (r.n, r.chars, r.present, r.bad) for r in rows} == expected
    assert len(catalog.snapshots(NAME)) == 2
    return {"rows": len(data), "partitions": len(rows), "files": len(catalog.files(NAME)), "width": WIDTH}
