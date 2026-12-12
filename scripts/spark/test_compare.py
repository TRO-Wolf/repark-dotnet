from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from compare import assert_result


def test_comparator_accepts_unordered_matching_duplicates() -> None:
    assert_result("id BIGINT", [(1,), (1,), (2,)], "id BIGINT", [(2,), (1,), (1,)])


def test_comparator_rejects_types_and_nullability() -> None:
    for schema in ("id DOUBLE", "id BIGINT NOT NULL"):
        with pytest.raises(AssertionError, match="Schema differs"):
            assert_result("id BIGINT", [(1,)], schema, [(1,)])


def test_comparator_rejects_duplicate_count() -> None:
    with pytest.raises(AssertionError, match="Row multiplicities differ"):
        assert_result("id BIGINT", [(1,), (1,), (2,)], "id BIGINT", [(1,), (2,), (2,)])


def test_comparator_rejects_timestamp_difference() -> None:
    stamp = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    with pytest.raises(AssertionError, match="Row multiplicities differ"):
        assert_result("stamp TIMESTAMP", [(stamp,)], "stamp TIMESTAMP", [(stamp + timedelta(microseconds=1),)])


def test_comparator_rejects_order_difference() -> None:
    with pytest.raises(AssertionError, match="Ordered rows differ"):
        assert_result("id BIGINT", [(1,), (2,)], "id BIGINT", [(2,), (1,)], ordered=True)
