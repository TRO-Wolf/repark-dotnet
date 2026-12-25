"""Shared DataFrame formatting for REPL, show(), printSchema(), and Jupyter HTML display."""

from __future__ import annotations

import html
from collections.abc import Sequence
from typing import TYPE_CHECKING

import pyarrow as pa

if TYPE_CHECKING:
    from .spark.sql.types import DataType, StructType


def _truncate(value: str, width: int) -> str:
    if width <= 0 or len(value) <= width:
        return value
    return value[: max(0, width - 3)] + "." * min(width, 3)


def format_repr_schema(fields: Sequence[tuple[str, str]]) -> str:
    body = ", ".join(f"{name}: {dtype}" for name, dtype in fields)
    return f"DataFrame[{body}]"


def _arrow_tree_lines(field: pa.Field, prefix: str, lines: list[str]) -> None:
    dtype = field.type
    nullable = "true" if field.nullable else "false"
    if pa.types.is_struct(dtype):
        lines.append(f"{prefix}-- {field.name}: struct (nullable = {nullable})")
        for idx in range(dtype.num_fields):
            _arrow_tree_lines(dtype.field(idx), prefix + "    |", lines)
    elif pa.types.is_list(dtype) or pa.types.is_large_list(dtype) or pa.types.is_fixed_size_list(dtype):
        lines.append(f"{prefix}-- {field.name}: array (nullable = {nullable})")
        _arrow_tree_lines(
            pa.field("element", dtype.value_type, nullable=dtype.value_field.nullable), prefix + "    |", lines
        )
    elif pa.types.is_map(dtype):
        lines.append(f"{prefix}-- {field.name}: map (nullable = {nullable})")
        _arrow_tree_lines(pa.field("key", dtype.key_type, nullable=False), prefix + "    |", lines)
        _arrow_tree_lines(
            pa.field("value", dtype.item_type, nullable=dtype.item_field.nullable), prefix + "    |", lines
        )
    else:
        lines.append(f"{prefix}-- {field.name}: {dtype} (nullable = {nullable})")


def format_arrow_schema_tree(schema: pa.Schema) -> str:
    lines = ["root"]
    for field in schema:
        _arrow_tree_lines(field, " |", lines)
    return "\n".join(lines)


def _spark_tree_lines(name: str, dtype: DataType, nullable: bool, prefix: str, lines: list[str]) -> None:
    from .spark.sql import types as T

    flag = "true" if nullable else "false"
    if isinstance(dtype, T.StructType):
        lines.append(f"{prefix}-- {name}: struct (nullable = {flag})")
        for field in dtype:
            _spark_tree_lines(field.name, field.dataType, field.nullable, prefix + "    |", lines)
    elif isinstance(dtype, T.ArrayType):
        lines.append(f"{prefix}-- {name}: array (nullable = {flag})")
        _spark_tree_lines("element", dtype.elementType, dtype.containsNull, prefix + "    |", lines)
    elif isinstance(dtype, T.MapType):
        lines.append(f"{prefix}-- {name}: map (nullable = {flag})")
        _spark_tree_lines("key", dtype.keyType, False, prefix + "    |", lines)
        _spark_tree_lines("value", dtype.valueType, dtype.valueContainsNull, prefix + "    |", lines)
    else:
        lines.append(f"{prefix}-- {name}: {dtype.simpleString()} (nullable = {flag})")


def format_spark_schema_tree(schema: StructType) -> str:
    lines = ["root"]
    for field in schema:
        _spark_tree_lines(field.name, field.dataType, field.nullable, " |", lines)
    return "\n".join(lines)


def format_text_table(
    columns: Sequence[str],
    rows: Sequence[Sequence[object]],
    *,
    truncate: int = 20,
    has_more: bool = False,
    max_rows: int | None = None,
) -> str:
    lines = [" | ".join(columns)]
    for row in rows:
        values = ["NULL" if value is None else _truncate(str(value), truncate) for value in row]
        lines.append(" | ".join(values))
    if has_more and max_rows is not None:
        unit = "row" if max_rows == 1 else "rows"
        lines.append(f"only showing top {max_rows} {unit}")
    return "\n".join(lines)


def format_vertical_table(
    columns: Sequence[str],
    rows: Sequence[Sequence[object]],
    *,
    truncate: int = 20,
    has_more: bool = False,
    max_rows: int | None = None,
) -> str:
    if not rows:
        if has_more and max_rows is not None:
            unit = "row" if max_rows == 1 else "rows"
            return f"only showing top {max_rows} {unit}"
        return "(0 rows)"
    name_width = max((len(name) for name in columns), default=0)
    lines: list[str] = []
    for idx, row in enumerate(rows):
        lines.append(f"-RECORD {idx}-----")
        for name, value in zip(columns, row):
            text = "NULL" if value is None else _truncate(str(value), truncate)
            lines.append(f" {name.ljust(name_width)} | {text}")
    if has_more and max_rows is not None:
        unit = "row" if max_rows == 1 else "rows"
        lines.append(f"only showing top {max_rows} {unit}")
    return "\n".join(lines)


def format_html_table(
    columns: Sequence[str],
    types: Sequence[str],
    rows: Sequence[Sequence[object]],
    *,
    truncate: int = 20,
    has_more: bool = False,
    max_rows: int = 20,
) -> str:
    headers = "".join(
        f'<th style="text-align:left;padding:4px 8px;border-bottom:2px solid #999;">'
        f"<div>{html.escape(name)}</div>"
        f'<div style="font-weight:normal;font-size:0.85em;opacity:0.7;">{html.escape(dtype)}</div>'
        f"</th>"
        for name, dtype in zip(columns, types)
    )
    body_rows: list[str] = []
    for row in rows:
        cells = []
        for value in row:
            if value is None:
                cells.append('<td style="padding:4px 8px;font-style:italic;opacity:0.65;">NULL</td>')
            else:
                text = _truncate(str(value), truncate)
                cells.append(f'<td style="padding:4px 8px;">{html.escape(text)}</td>')
        body_rows.append(f'<tr style="border-bottom:1px solid #ddd;">{"".join(cells)}</tr>')
    footer_text = (
        f"only showing top {max_rows} {'row' if max_rows == 1 else 'rows'}"
        if has_more
        else f"{len(rows)} {'row' if len(rows) == 1 else 'rows'}"
    )
    return (
        '<div style="overflow-x:auto;">'
        '<table style="border-collapse:collapse;font-family:var(--jp-code-font-family,monospace);font-size:0.9em;">'
        f"<thead><tr>{headers}</tr></thead>"
        f"<tbody>{''.join(body_rows)}</tbody>"
        "</table>"
        f'<div style="font-size:0.85em;opacity:0.75;margin-top:4px;">{html.escape(footer_text)}</div>'
        "</div>"
    )


def format_html_notice(message: str) -> str:
    return (
        f'<pre style="font-family:var(--jp-code-font-family,monospace);font-size:0.9em;">{html.escape(message)}</pre>'
    )
