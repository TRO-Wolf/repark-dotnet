"""Bind WriterV2 and SQL partition declarations to the same native creation packet."""

from __future__ import annotations

import re
from collections.abc import Iterable
from unicodedata import category

_PARAMETERIZED = re.compile(r"(bucket|truncate)\[([1-9][0-9]{0,9})\]")


def _partition_fields(columns: Iterable[tuple[str, str]]) -> tuple[dict[str, str], ...]:
    """Validate the declaration. The host resolves field IDs and checks source types."""
    fields: list[dict[str, str]] = []
    names: set[str] = set()
    for source, transform in columns:
        if len(fields) >= 1024:
            raise ValueError("Provide between 1 and 1024 partition fields")
        if not source or source.strip() != source or any(category(c) == "Cc" for c in source):
            raise ValueError("Expected a nonempty partition source without surrounding whitespace or controls")
        if transform not in {"identity", "year", "month", "day", "hour"}:
            match = _PARAMETERIZED.fullmatch(transform)
            if match is None or int(match[2]) >= 2**31:
                raise ValueError("Expected a partition transform with a positive 32-bit width")
        suffix = "trunc" if transform.startswith("truncate[") else transform.partition("[")[0]
        name = source if transform == "identity" else f"{source}_{suffix}"
        if name in names:
            raise ValueError(f"Duplicate partition field name {name!r}")
        names.add(name)
        fields.append({"op": "add", "name": name, "sourceColumn": source, "transform": transform})
    if not fields:
        raise ValueError("Provide between 1 and 1024 partition fields")
    return tuple(fields)
