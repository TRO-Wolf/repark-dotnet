"""Compare typed row sets without discarding duplicates or float bit patterns."""

from __future__ import annotations

import struct
from collections import Counter
from collections.abc import Hashable, Iterable, Mapping


def row_key(value: object) -> Hashable:
    if isinstance(value, Mapping):
        return tuple((name, row_key(item)) for name, item in value.items())
    if isinstance(value, (tuple, list)):
        return tuple(row_key(item) for item in value)
    if isinstance(value, float):
        return (float, struct.pack("!d", value))
    return (type(value), value)


def assert_result(
    expected_schema: object,
    expected_rows: Iterable[object],
    actual_schema: object,
    actual_rows: Iterable[object],
    *,
    ordered: bool = False,
) -> None:
    if actual_schema != expected_schema:
        raise AssertionError(f"Schema differs: expected {expected_schema}, got {actual_schema}")
    expected = list(map(row_key, expected_rows))
    actual = list(map(row_key, actual_rows))
    if ordered:
        assert actual == expected, "Ordered rows differ"
    else:
        missing = Counter(expected) - Counter(actual)
        extra = Counter(actual) - Counter(expected)
        assert not (missing or extra), f"Row multiplicities differ: missing {missing}, extra {extra}"
