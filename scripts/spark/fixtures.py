"""Deterministic Arrow fixtures shared by the local Classic profiles."""

from __future__ import annotations

from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ORDER_PARTS = (
    ((1, 2), (1, 2), (2, -1), (3, None), (None, 8), (4, 0)),
    ((1, 5), (2, 6), (2, 6), (3, -5), (None, None), (5, 1)),
    ((1, 13), (2, -4), (3, 7), (3, 11), (None, 8), (5, -9)),
    (),
)
ORDER_SCHEMA = pa.schema([("customer_id", pa.int64()), ("amount", pa.int64())])
ORDER_DDL = "customer_id BIGINT, amount BIGINT"
ORDER_QUERY = "SELECT customer_id, amount FROM input WHERE amount > 0"
ORDER_QUERIES = {
    "positive": "SELECT customer_id, amount FROM orders WHERE amount > 0",
    "missing": "SELECT customer_id, amount FROM orders WHERE customer_id IS NULL OR amount IS NULL",
    "credits": "SELECT customer_id AS account, -amount AS credit FROM orders WHERE amount < 0",
    "totals": "SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id",
    "counts": "SELECT customer_id, COUNT(*) AS n, COUNT(amount) AS known FROM orders GROUP BY customer_id",
    "distinct": "SELECT DISTINCT customer_id, amount FROM orders",
}
EXPECTED_ORDERS = [row for part in ORDER_PARTS for row in part if row[1] is not None and row[1] > 0]
EXPECTED_TOTALS = [(1, 22), (2, 12), (3, 18), (None, 16), (5, 1)]


def order_fixture(path: Path) -> Path:
    path.mkdir()
    for index, rows in enumerate(ORDER_PARTS):
        table = pa.Table.from_pylist([dict(zip(ORDER_SCHEMA.names, row)) for row in rows], schema=ORDER_SCHEMA)
        pq.write_table(table, path / f"part-{index}.parquet", row_group_size=2)
    return path


def fixture_digest(path: str | Path) -> str:
    digest = sha256()
    for file in sorted(Path(path).rglob("*.parquet")):
        digest.update(file.relative_to(path).as_posix().encode() + b"\0")
        digest.update(sha256(file.read_bytes()).digest())
    return digest.hexdigest()
