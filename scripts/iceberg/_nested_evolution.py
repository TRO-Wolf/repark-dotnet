"""Shared, independently specified before/after rows for native and JVM evolution checks."""

from __future__ import annotations

import pyarrow as pa
from repark_dotnet.iceberg import SchemaChange

NAME = "ns.evolved_orders"
TABLE = f"lab.{NAME}"
ORIGINAL = pa.schema(
    [
        ("id", pa.int64()),
        ("customer", pa.struct([("code", pa.int32()), ("old", pa.string())])),
        ("items", pa.list_(pa.struct([("qty", pa.int32()), ("sku", pa.string())]))),
        ("lookup", pa.map_(pa.string(), pa.struct([("label", pa.string()), ("scores", pa.list_(pa.int32()))]))),
        ("counts", pa.map_(pa.string(), pa.int32())),
    ]
)
EVOLVED = pa.schema(
    [
        ("id", pa.int64()),
        ("buyer", pa.struct([("number", pa.int64()), ("old", pa.string())])),
        ("items", pa.list_(pa.struct([("sku", pa.string()), ("note", pa.string()), ("quantity", pa.int64())]))),
        ("lookup", pa.map_(pa.string(), pa.struct([("scores", pa.list_(pa.int64())), ("title", pa.string())]))),
        ("counts", pa.map_(pa.string(), pa.int64())),
    ]
)
CHANGES: list[SchemaChange] = [
    {"op": "rename", "column": "customer", "to": "buyer"},
    {"op": "rename", "column": "customer.code", "to": "number"},
    {"op": "promote", "column": "customer.code", "type": "long"},
    {"op": "drop", "column": "customer.old"},
    {"op": "add", "column": "customer.old", "type": "string"},
    {"op": "rename", "column": "items.element.qty", "to": "quantity"},
    {"op": "promote", "column": "items.element.qty", "type": "long"},
    {"op": "move_first", "column": "items.element.sku"},
    {"op": "add", "column": "items.element.note", "type": "string"},
    {"op": "move_before", "column": "items.element.note", "relative_to": "items.element.qty"},
    {"op": "rename", "column": "lookup.value.label", "to": "title"},
    {"op": "move_after", "column": "lookup.value.label", "relative_to": "lookup.value.scores"},
    {"op": "promote", "column": "lookup.value.scores.element", "type": "long"},
    {"op": "promote", "column": "counts.value", "type": "long"},
]


def batch(start: int, stop: int, *, evolved: bool) -> pa.Table:
    rows = []
    for i in range(start, stop):
        new = i >= 12
        number = 2**34 + i if new else i
        customer = {"number" if evolved else "code": number, "old": f"reused-{i}" if new else None}
        if not evolved:
            customer["old"] = f"retired-{i}"
        item: dict[str, object] = {"sku": f"s-{i}", "quantity" if evolved else "qty": number}
        if new:
            item["note"] = f"new-{i}"
        entry = {"title" if evolved else "label": f"α-{i}", "scores": [number, None] if i % 2 else []}
        rows.append(
            {
                "id": i,
                "buyer" if evolved else "customer": None if i % 4 == 0 else customer,
                "items": None if i % 4 == 0 else [] if i % 4 == 1 else [None, item, item],
                "lookup": None if i % 4 == 1 else {} if i % 4 == 0 else {"k": entry, "n": None},
                "counts": {"x": number, "y": None} if i % 2 else {},
            }
        )
    return pa.Table.from_pylist(rows, schema=EVOLVED if evolved else ORIGINAL)
