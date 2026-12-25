"""Run a restartable regional revenue report on two committed source versions."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa
from repark_dotnet import Session, SnapshotPipeline, load_snapshot
from repark_dotnet.jobs import Partition, run_query_job


def report(root: Path) -> list[dict[str, Any]]:
    source, clean = root / "sales", root / "posted"
    schema = pa.schema([("region", pa.string()), ("amount", pa.decimal128(16, 2)), ("posted", pa.bool_())])
    days = [[("East", "50.10", True), ("West", "19.90", False)], [("West", "70.00", True), ("East", "-3.20", True)]]
    with Session(timeout_seconds=30) as session:
        for i, values in enumerate(days):
            rows = [
                {"region": region, "amount": Decimal(amount), "posted": posted} for region, amount, posted in values
            ]
            session.createDataFrame(rows, schema).write.snapshot(
                source, "append" if i else "create", expected_version=i
            )
        pipeline = SnapshotPipeline(
            source, clean, "SELECT region, amount FROM input WHERE posted", transform_revision="posted-sales-v1"
        )
        first_drain = pipeline.drain(session)
        repeated_drain = pipeline.drain(session)
        assert first_drain.commits_written == len(days) and repeated_drain.commits_written == 0
        table = load_snapshot(clean)
        parts = [Partition(path.stem, path, "parquet") for path in table.fragments]
        settings: dict[str, Any] = {
            "partitions": parts,
            "checkpoint": root / f"report-{table.version}",
            "max_workers": 2,
            "timeout_seconds": 30,
            "reduce_sql": "SELECT region, SUM(subtotal) AS net FROM input GROUP BY region ORDER BY net DESC, region",
        }
        map_sql = "SELECT region, SUM(amount) AS subtotal FROM input GROUP BY region"
        first = run_query_job(map_sql, **settings)
        resumed = run_query_job(map_sql, **settings)
        assert resumed.result.attempt == first.result.attempt
        rows = session.read.arrow(resumed.result.path).collect()
        assert rows == [{"region": "West", "net": Decimal("70.00")}, {"region": "East", "net": Decimal("46.90")}]
        return rows


if __name__ == "__main__":
    with TemporaryDirectory() as work:
        print(report(Path(work)))
