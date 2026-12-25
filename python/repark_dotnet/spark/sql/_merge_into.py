"""Fluent PySpark/Iceberg V2 DataFrame.mergeInto(...) builder lowered to native C# sqlMerge."""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import date, datetime, timedelta, timezone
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
}


def _quote_ident(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _parse_dotted_identifier(raw: str) -> tuple[str, ...]:
    """Split a dotted identifier while respecting optional backtick quoting."""
    text = raw.strip()
    if not text:
        raise ValueError("Expected a nonempty identifier")
    parts: list[str] = []
    i = 0
    n = len(text)
    while i < n:
        if text[i] == "`":
            i += 1
            buf: list[str] = []
            closed = False
            while i < n:
                if text[i] == "`":
                    if i + 1 < n and text[i + 1] == "`":
                        buf.append("`")
                        i += 2
                    else:
                        i += 1
                        closed = True
                        break
                else:
                    buf.append(text[i])
                    i += 1
            if not closed or not buf:
                raise ValueError(f"Malformed quoted identifier {raw!r}")
            parts.append("".join(buf))
            if i < n:
                if text[i] != ".":
                    raise ValueError(f"Unexpected character in identifier {raw!r}")
                i += 1
                if i == n:
                    raise ValueError(f"Trailing '.' in identifier {raw!r}")
        else:
            dot = text.find(".", i)
            seg = text[i:] if dot == -1 else text[i:dot]
            seg = seg.strip()
            if not seg or "`" in seg:
                raise ValueError(f"Malformed identifier {raw!r}")
            parts.append(seg)
            if dot == -1:
                break
            i = dot + 1
            if i == n:
                raise ValueError(f"Trailing '.' in identifier {raw!r}")
    return tuple(parts)


def _quote_col_ref(name: str) -> str:
    if "." in name:
        prefix, rest = name.split(".", 1)
        if prefix in ("target", "source") and rest:
            return f"{_quote_ident(prefix)}.{_quote_ident(rest)}"
    return _quote_ident(name)


def _quote_assignment_lhs(name: str) -> str:
    parts = _parse_dotted_identifier(name)
    if len(parts) == 1:
        return _quote_ident(parts[0])
    if len(parts) == 2 and parts[0] == "target":
        return f"{_quote_ident(parts[0])}.{_quote_ident(parts[1])}"
    raise ValueError(f"Invalid MERGE assignment target column {name!r}")


def _typed_lit_to_sql(payload: Mapping[str, object]) -> str:
    kind = payload.get("type")
    if kind == "decimal128":
        unscaled = int(str(payload["unscaled"]))
        scale = int(str(payload["scale"]))
        dec = Decimal(unscaled).scaleb(-scale)
        return f"{dec:f}BD"
    if kind == "date32":
        days = int(str(payload["days"]))
        day = date(1970, 1, 1) + timedelta(days=days)
        return f"DATE '{day.isoformat()}'"
    if kind == "timestamp":
        tz = str(payload.get("timezone") or "")
        if tz != "UTC":
            raise NotImplementedError(
                "Naive timestamp_ntz literals are unsupported in mergeInto SQL; pass a UTC datetime or SQL string"
            )
        unit = str(payload.get("unit") or "us")
        raw_val = int(str(payload["value"]))
        if unit == "us":
            dt = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=raw_val)
        elif unit == "ms":
            dt = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=raw_val)
        elif unit == "s":
            dt = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=raw_val)
        else:
            raise NotImplementedError(f"Unsupported timestamp unit {unit!r} in mergeInto literal")
        return f"TIMESTAMP '{dt.strftime('%Y-%m-%d %H:%M:%S.%f')}Z'"
    if kind in ("float32", "float64"):
        raw = str(payload.get("value") or "").lower()
        if raw in ("nan", "inf", "+inf", "-inf", "infinity", "+infinity", "-infinity"):
            raise ValueError("Non-finite float literals are unsupported in mergeInto SQL")
        return repr(float(raw))
    raise NotImplementedError(f"Unsupported typed literal {kind!r} in mergeInto expression")


def _lit_to_sql(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise NotImplementedError("Non-finite Decimal literals are unsupported in mergeInto")
        return f"{value:f}BD"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise NotImplementedError("Non-finite float literals are unsupported in mergeInto")
        return repr(value)
    if isinstance(value, datetime):
        if value.utcoffset() is None:
            raise NotImplementedError(
                "Naive datetime literals are unsupported in mergeInto SQL; pass a UTC datetime or SQL string"
            )
        utc = value.astimezone(timezone.utc)
        return f"TIMESTAMP '{utc.strftime('%Y-%m-%d %H:%M:%S.%f')}Z'"
    if isinstance(value, date):
        return f"DATE '{value.isoformat()}'"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, Mapping):
        return _typed_lit_to_sql(cast(Mapping[str, object], value))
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
    if op == "negate":
        arg = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        return f"(-{arg})"
    if op == "isnull":
        arg = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        return f"({arg} IS NULL)"
    if op == "isnotnull":
        arg = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        return f"({arg} IS NOT NULL)"
    if op == "if":
        cond = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        when_true = _expr_to_sql(cast(Mapping[str, object], expr["left"]))
        when_false = _expr_to_sql(cast(Mapping[str, object], expr["right"]))
        return f"(CASE WHEN {cond} THEN {when_true} ELSE {when_false} END)"
    if op == "getField":
        arg = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        return f"{arg}.{_quote_ident(str(expr['field']))}"
    if op == "in":
        target = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        raw_args = cast(list[object], expr["args"])
        if not raw_args:
            return "FALSE"
        args = ", ".join(_expr_to_sql(cast(Mapping[str, object], a)) for a in raw_args)
        return f"({target} IN ({args}))"
    if op == "coalesce":
        args = ", ".join(_expr_to_sql(cast(Mapping[str, object], a)) for a in cast(list[object], expr["args"]))
        return f"COALESCE({args})"
    if op == "cast":
        arg = _expr_to_sql(cast(Mapping[str, object], expr["arg"]))
        dtype = str(expr["type"])
        if dtype == "decimal" and "precision" in expr and "scale" in expr:
            dtype = f"DECIMAL({expr['precision']}, {expr['scale']})"
        return f"CAST({arg} AS {dtype})"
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
        return f"WHEN MATCHED AND ({self._condition}\n) THEN" if self._condition else "WHEN MATCHED THEN"

    def updateAll(self) -> MergeIntoWriter:
        return self._writer._with_clause(f"{self._prefix()} UPDATE SET *")

    def update(self, assignments: Mapping[str, Column | _core.Column | str]) -> MergeIntoWriter:
        if not assignments:
            raise ValueError("update() requires at least one column assignment")
        sets = ", ".join(f"{_quote_assignment_lhs(k)} = {_to_sql(v)}" for k, v in assignments.items())
        return self._writer._with_clause(f"{self._prefix()} UPDATE SET {sets}")

    def delete(self) -> MergeIntoWriter:
        return self._writer._with_clause(f"{self._prefix()} DELETE")

    update_all = updateAll


class _WhenNotMatchedBuilder:
    def __init__(self, writer: MergeIntoWriter, condition: str | None) -> None:
        self._writer = writer
        self._condition = condition

    def _prefix(self) -> str:
        return f"WHEN NOT MATCHED AND ({self._condition}\n) THEN" if self._condition else "WHEN NOT MATCHED THEN"

    def insertAll(self) -> MergeIntoWriter:
        return self._writer._with_clause(f"{self._prefix()} INSERT *")

    def insert(self, assignments: Mapping[str, Column | _core.Column | str]) -> MergeIntoWriter:
        if not assignments:
            raise ValueError("insert() requires at least one column assignment")
        cols = ", ".join(_quote_ident(k) for k in assignments)
        vals = ", ".join(_to_sql(v) for v in assignments.values())
        return self._writer._with_clause(f"{self._prefix()} INSERT ({cols}) VALUES ({vals})")

    insert_all = insertAll


class _WhenNotMatchedBySourceBuilder:
    def __init__(self, writer: MergeIntoWriter, condition: str | None) -> None:
        self._writer = writer
        self._condition = condition

    def _prefix(self) -> str:
        return (
            f"WHEN NOT MATCHED BY SOURCE AND ({self._condition}\n) THEN"
            if self._condition
            else "WHEN NOT MATCHED BY SOURCE THEN"
        )

    def update(self, assignments: Mapping[str, Column | _core.Column | str]) -> MergeIntoWriter:
        if not assignments:
            raise ValueError("update() requires at least one column assignment")
        sets = ", ".join(f"{_quote_assignment_lhs(k)} = {_to_sql(v)}" for k, v in assignments.items())
        return self._writer._with_clause(f"{self._prefix()} UPDATE SET {sets}")

    def delete(self) -> MergeIntoWriter:
        return self._writer._with_clause(f"{self._prefix()} DELETE")


def _arrow_type_to_iceberg_str(dtype: object) -> str:
    import pyarrow as pa

    assert isinstance(dtype, pa.DataType)
    if pa.types.is_boolean(dtype):
        return "boolean"
    if pa.types.is_int8(dtype) or pa.types.is_int16(dtype) or pa.types.is_int32(dtype):
        return "int"
    if pa.types.is_int64(dtype):
        return "long"
    if pa.types.is_float32(dtype):
        return "float"
    if pa.types.is_float64(dtype):
        return "double"
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return "string"
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
        return "binary"
    if pa.types.is_date32(dtype):
        return "date"
    if pa.types.is_timestamp(dtype):
        return "timestamptz" if dtype.tz else "timestamp"
    if pa.types.is_decimal128(dtype):
        return f"decimal({dtype.precision},{dtype.scale})"
    raise NotImplementedError(f"Schema evolution does not support Arrow type {dtype!r}")


class MergeIntoWriter:
    """Immutable fluent Iceberg MERGE INTO builder backed by QEngine's native C# sqlMerge engine."""

    def __init__(
        self,
        source: DataFrame,
        table: str,
        condition: Column | _core.Column | str,
        *,
        _clauses: tuple[str, ...] = (),
        _compiled_condition: str | None = None,
        _schema_evolution: bool = False,
    ) -> None:
        if not isinstance(table, str) or not table.strip():
            raise ValueError("mergeInto requires a target table identifier")
        self._source = source
        self._table = table.strip()
        self._table_parts = _parse_dotted_identifier(self._table)
        self._condition = _compiled_condition if _compiled_condition is not None else _to_sql(condition)
        self._clauses = _clauses
        self._schema_evolution = _schema_evolution

    def _with_clause(self, clause: str) -> MergeIntoWriter:
        return MergeIntoWriter(
            self._source,
            self._table,
            self._condition,
            _clauses=(*self._clauses, clause),
            _compiled_condition=self._condition,
            _schema_evolution=self._schema_evolution,
        )

    def withSchemaEvolution(self) -> MergeIntoWriter:
        """Automatically evolve the target table schema with new nullable columns from the source."""
        return MergeIntoWriter(
            self._source,
            self._table,
            self._condition,
            _clauses=self._clauses,
            _compiled_condition=self._condition,
            _schema_evolution=True,
        )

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
            raise ValueError("mergeInto requires at least one whenMatched/whenNotMatched/whenNotMatchedBySource clause")
        spark = self._source.sparkSession
        if self._schema_evolution:
            from ...iceberg import SchemaChange
            from ...iceberg._catalog import resolve_catalog

            catalog, parts = resolve_catalog(spark._session, self._table_parts)
            head = catalog.inspect(parts)
            snap = catalog.inspect_snapshot(parts)
            target_cols = {f["name"] for f in snap["current_schema"]["fields"]}
            src_arrow = self._source._frame.schema
            additions: list[SchemaChange] = [
                {"op": "add", "column": fld.name, "type": _arrow_type_to_iceberg_str(fld.type)}
                for fld in src_arrow
                if fld.name not in target_cols
            ]
            if additions:
                catalog.evolve_schema(
                    parts,
                    additions,
                    expected_table_uuid=head["uuid"],
                    expected_snapshot_id=head["snapshot_id"],
                    expected_schema_id=head["schema_id"],
                    commit_id=uuid4(),
                )
        view_name = f"_qengine_merge_src_{uuid4().hex}"
        self._source.createOrReplaceTempView(view_name)
        try:
            target_sql = ".".join(_quote_ident(part) for part in self._table_parts)
            clauses_sql = "\n".join(self._clauses)
            query = (
                f"MERGE INTO {target_sql} AS target\n"
                f"USING {_quote_ident(view_name)} AS source\n"
                f"ON ({self._condition}\n)\n{clauses_sql}"
            )
            spark.sql(query, commit_id=commit_id, expected_table_uuid=expected_table_uuid)
        finally:
            spark.catalog.dropTempView(view_name)

    when_matched = whenMatched
    when_not_matched = whenNotMatched
    when_not_matched_by_source = whenNotMatchedBySource
    with_schema_evolution = withSchemaEvolution
