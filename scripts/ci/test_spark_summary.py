"""Verify the versioned JDBC evidence contract without a running JVM."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    # scripts/spark is an explicit module root for the profile type checks.
    from summarize import verify_sql_history
else:
    from scripts.spark.summarize import verify_sql_history


def _writes() -> dict[str, object]:
    return {
        "native_snapshot_ids": [7, 3, 2, 8, 6],
        "spark_snapshot_ids": [12, 10, 11, 13, 14],
        "operations": ["append"] * 4 + ["overwrite"],
        "rows": [4, 6, 7, 8, 1],
        "spark_by_name_sql": True,
    }


def test_legacy_history_is_not_current_sql_evidence() -> None:
    history = {"sql_snapshots": [7, 3, 2]}
    verify_sql_history(history, (0, 72))
    with pytest.raises(ValueError, match="snapshot IDs"):
        verify_sql_history(history, (0, 73))


def test_complete_sql_history_requires_independent_spark_control() -> None:
    history: dict[str, object] = {"sql_snapshots": [7, 3, 2, 8, 6]}
    with pytest.raises(ValueError, match="SQL write comparison"):
        verify_sql_history(history, (0, 87))
    verify_sql_history({**history, "sql_writes": _writes()}, (0, 73))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("native_snapshot_ids", [7, 3, 8, 2, 6]),
        ("spark_snapshot_ids", [1, 2, 3, 4, 4]),
        ("spark_snapshot_ids", [1, 2, 3, 4]),
        ("operations", ["append"] * 5),
        ("rows", [4, 6, 7, 8, 2]),
        ("spark_by_name_sql", False),
    ],
)
def test_changed_history_is_rejected(field: str, value: object) -> None:
    writes = _writes()
    writes[field] = value
    with pytest.raises(ValueError, match="SQL write comparison"):
        verify_sql_history({"sql_snapshots": [7, 3, 2, 8, 6], "sql_writes": writes}, (0, 87))
