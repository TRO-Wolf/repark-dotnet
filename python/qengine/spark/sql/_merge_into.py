"""Fluent PySpark/Iceberg V2 DataFrame.mergeInto(...) builder lowered to native C# sqlMerge."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, cast
from uuid import UUID, uuid4

from ... import functions as _core
from ...iceberg._types import CommitId

if TYPE_CHECKING:
    from .dataframe import DataFrame
    from .functions import Column


_BINARY_SQL_OPS = {
    "eq": "=",
    "ne": "!=",
    "lt": "<",
    "le": "<=",
    "gt": ">",
    "ge": ">=",
    "and": "AND",
    "or": "OR",
    "add": "+",
    "sub": "-",
    "mul": "*",
    "div": "/",
    "mod": "%",
}


def _quote_ident(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _quote_col_ref(name: str) -> str:
    return ".".join(_quote_ident(part) for part in name.split("."))


def _lit_to_sql(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    if isinstance(value, datetime):
        return f"TIMESTAMP '{value.isoformat(sep=' ')}'"
    if isinstance(value, date):
        return f"DATE '{value.isoformat()}'"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    raise NotImplementedError(f"Unsupported literal type {type(value).__name__} in mergeInto expression")


def _expr_to_sql(expr: Mapping[str, object]) -> str:
    if "col" in expr:
        return _quote_col_ref(str(expr["col"]))
    if "lit" in expr:
        return _lit_to_sql(expr["lit"])
    op = expr.get("op")
    if isinstance(op, str) and op in _BINARY_SQL_OPS:
        left = _expr_to_sql(cast(Mapping[str, object], expr["left"]))
        right = _expr_to_sql(cast(Mapping[str, object], expr["right"]))
        return f"({left} {_BINARY_SQL_OPS[op]} {right})"
    if op == "not":
        arg = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        return f"(NOT {arg})"
    if op == "neg":
        arg = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        return f"(-{arg})"
    if op == "isNull":
        arg = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        return f"({arg} IS NULL)"
    if op == "isNotNull":
        arg = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        return f"({arg} IS NOT NULL)"
    if op == "getField":
        arg = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        return f"{arg}.{_quote_ident(str(expr['field']))}"
    if op == "in":
        left = _expr_to_sql(cast(Mapping[str, object], expr["left"]))
        args = ", ".join(_expr_to_sql(cast(Mapping[str, object], a)) for a in cast(list[object], expr["args"]))
        return f"({left} IN ({args}))"
    if op == "coalesce":
        args = ", ".join(_expr_to_sql(cast(Mapping[str, object], a)) for a in cast(list[object], expr["args"]))
        return f"COALESCE({args})"
    if op == "cast":
        arg = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        return f"CAST({arg} AS {expr['type']})"
    raise NotImplementedError(f"Unsupported Column expression {op!r} in mergeInto; pass a SQL string instead")


def _to_sql(expr: _core.Column | str) -> str:
    if isinstance(expr, str):
        if not expr.strip():
            raise ValueError("Expected a nonempty SQL expression")
        return expr.strip()
    if isinstance(expr, _core.Column):
        return _expr_to_sql(expr._expr)
    raise TypeError("Expected a Column or SQL expression string")


class _WhenMatchedBuilder:
    def __init__(self, writer: MergeIntoWriter, condition: str | None) -> None:
        self._writer = writer
        self._condition = condition

    def _prefix(self) -> str:
        return f"WHEN MATCHED AND ({self._condition}) THEN" if self._condition else "WHEN MATCHED THEN"

    def updateAll(self) -> MergeIntoWriter:
        self._writer._clauses.append(f"{self._prefix()} UPDATE SET *")
        return self._writer

    def update(self, assignments: Mapping[str, Column | _core.Column | str]) -> MergeIntoWriter:
        if not assignments:
            raise ValueError("update() requires at least one column assignment")
        sets = ", ".join(f"{_quote_ident(k)} = {_to_sql(v)}" for k, v in assignments.items())
        self._writer._clauses.append(f"{self._prefix()} UPDATE SET {sets}")
        return self._writer

    def delete(self) -> MergeIntoWriter:
        self._writer._clauses.append(f"{self._prefix()} DELETE")
        return self._writer

    update_all = updateAll


class _WhenNotMatchedBuilder:
    def __init__(self, writer: MergeIntoWriter, condition: str | None) -> None:
        self._writer = writer
        self._condition = condition

    def _prefix(self) -> str:
        return f"WHEN NOT MATCHED AND ({self._condition}) THEN" if self._condition else "WHEN NOT MATCHED THEN"

    def insertAll(self) -> MergeIntoWriter:
        self._writer._clauses.append(f"{self._prefix()} INSERT *")
        return self._writer

    def insert(self, assignments: Mapping[str, Column | _core.Column | str]) -> MergeIntoWriter:
        if not assignments:
            raise ValueError("insert() requires at least one column assignment")
        cols = ", ".join(_quote_ident(k) for k in assignments)
        vals = ", ".join(_to_sql(v) for v in assignments.values())
        self._writer._clauses.append(f"{self._prefix()} INSERT ({cols}) VALUES ({vals})")
        return self._writer

    insert_all = insertAll


class _WhenNotMatchedBySourceBuilder:
    def __init__(self, writer: MergeIntoWriter, condition: str | None) -> None:
        self._writer = writer
        self._condition = condition

    def _prefix(self) -> str:
        if self._condition:
            return f"WHEN NOT MATCHED BY SOURCE AND ({self._condition}) THEN"
        return "WHEN NOT MATCHED BY SOURCE THEN"

    def update(self, assignments: Mapping[str, Column | _core.Column | str]) -> MergeIntoWriter:
        if not assignments:
            raise ValueError("update() requires at least one column assignment")
        sets = ", ".join(f"{_quote_ident(k)} = {_to_sql(v)}" for k, v in assignments.items())
        self._writer._clauses.append(f"{self._prefix()} UPDATE SET {sets}")
        return self._writer

    def delete(self) -> MergeIntoWriter:
        self._writer._clauses.append(f"{self._prefix()} DELETE")
        return self._writer


class MergeIntoWriter:
    """Fluent Iceberg MERGE INTO builder backed by QEngine's native C# sqlMerge engine."""

    def __init__(self, source: DataFrame, table: str, condition: Column | _core.Column | str) -> None:
        if not isinstance(table, str) or not table.strip():
            raise ValueError("mergeInto requires a target table identifier")
        self._source = source
        self._table = table.strip()
        self._condition = _to_sql(condition)
        self._clauses: list[str] = []

    def whenMatched(self, condition: Column | _core.Column | str | None = None) -> _WhenMatchedBuilder:
        return _WhenMatchedBuilder(self, _to_sql(condition) if condition is not None else None)

    def whenNotMatched(self, condition: Column | _core.Column | str | None = None) -> _WhenNotMatchedBuilder:
        return _WhenNotMatchedBuilder(self, _to_sql(condition) if condition is not None else None)

    def whenNotMatchedBySource(
        self, condition: Column | _core.Column | str | None = None
    ) -> _WhenNotMatchedBySourceBuilder:
        return _WhenNotMatchedBySourceBuilder(self, _to_sql(condition) if condition is not None else None)

    def merge(
        self,
        *,
        commit_id: CommitId | None = None,
        expected_table_uuid: str | UUID | None = None,
    ) -> None:
        if not self._clauses:
            raise ValueError("mergeInto requires at least one whenMatched/whenNotMatched clause")
        spark = self._source.sparkSession
        view_name = f"_qengine_merge_src_{uuid4().hex}"
        self._source.createOrReplaceTempView(view_name)
        try:
            target_sql = ".".join(_quote_ident(part) for part in self._table.split("."))
            query = (
                f"MERGE INTO {target_sql} AS target "
                f"USING {_quote_ident(view_name)} AS source "
                f"ON {self._condition} " + " ".join(self._clauses)
            )
            spark.sql(query, commit_id=commit_id, expected_table_uuid=expected_table_uuid)
        finally:
            spark.catalog.dropTempView(view_name)

    when_matched = whenMatched
    when_not_matched = whenNotMatched
    when_not_matched_by_source = whenNotMatchedBySource
