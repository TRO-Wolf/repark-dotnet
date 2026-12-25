"""Independent row oracle for legacy Parquet names and complex evolution."""

from __future__ import annotations

import pyarrow as pa
from repark_dotnet.iceberg import SchemaChange

NAME = "ns.legacy_mapping"
TABLE = f"lab.{NAME}"
DDL = "id BIGINT, customer STRUCT<code:INT,old:STRING>, items ARRAY<STRUCT<qty:INT,sku:STRING>>, lookup MAP<STRING,STRUCT<label:STRING,scores:ARRAY<INT>>>, counts MAP<STRING,INT>"
EXTRA = pa.struct([("flags", pa.list_(pa.bool_())), ("labels", pa.map_(pa.string(), pa.int64()))])
HISTORY = pa.list_(pa.struct([("sequence", pa.int64()), ("note", pa.string())]))
SCHEMA = pa.schema(
    [
        ("id", pa.int64()),
        ("buyer", pa.struct([("number", pa.int64()), ("old", pa.string())])),
        ("items", pa.list_(pa.struct([("sku", pa.string()), ("quantity", pa.int64()), ("extra", EXTRA)]))),
        (
            "lookup",
            pa.map_(
                pa.string(), pa.struct([("scores", pa.list_(pa.int64())), ("title", pa.string()), ("history", HISTORY)])
            ),
        ),
        ("counts", pa.map_(pa.string(), pa.int64())),
    ]
)
CHANGES: list[SchemaChange] = [
    {"op": "rename", "column": "customer", "to": "buyer"},
    {"op": "rename", "column": "customer.code", "to": "number"},
    {"op": "promote", "column": "customer.code", "type": "long"},
    {"op": "rename", "column": "items.element.qty", "to": "quantity"},
    {"op": "promote", "column": "items.element.qty", "type": "long"},
    {"op": "move_first", "column": "items.element.sku"},
    {
        "op": "add",
        "column": "items.element.extra",
        "type": {
            "type": "struct",
            "fields": [
                {"name": "flags", "type": {"type": "list", "element": "boolean"}},
                {"name": "labels", "type": {"type": "map", "key": "string", "value": "long"}},
            ],
        },
    },
    {"op": "rename", "column": "lookup.value.label", "to": "title"},
    {"op": "move_after", "column": "lookup.value.label", "relative_to": "lookup.value.scores"},
    {"op": "promote", "column": "lookup.value.scores.element", "type": "long"},
    {
        "op": "add",
        "column": "lookup.value.history",
        "type": {
            "type": "list",
            "element": {
                "type": "struct",
                "fields": [
                    {"name": "sequence", "type": "long"},
                    {"name": "note", "type": "string"},
                ],
            },
        },
    },
    {"op": "promote", "column": "counts.value", "type": "long"},
]


def batch(start: int, stop: int) -> pa.Table:
    """Old values have no added subtree; new values exercise all collection states."""
    rows: list[dict[str, object]] = []
    for i in range(start, stop):
        value = 2**34 + i if i >= 12 else i
        item = {
            "sku": f"s-{i}",
            "quantity": value,
            "extra": None
            if i < 12
            else {
                "flags": [True, None, False],
                "labels": {"雪": value, "null": None},
            },
        }
        entry = {
            "scores": [value, None] if i % 2 else [],
            "title": f"α-{i}",
            "history": None if i < 12 else [None, {"sequence": value, "note": "café"}],
        }
        rows.append(
            {
                "id": i,
                "buyer": None if i % 4 == 0 else {"number": value, "old": f"retired-{i}"},
                "items": None if i % 4 == 0 else [] if i % 4 == 1 else [None, item, item],
                "lookup": None if i % 4 == 1 else {} if i % 4 == 0 else {"k": entry, "n": None},
                "counts": {"x": value, "y": None} if i % 2 else {},
            }
        )
    return pa.Table.from_pylist(rows, schema=SCHEMA)
