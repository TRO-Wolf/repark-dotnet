"""A bounded SQL write envelope; SELECT planning and publication remain native.

Only the explicitly parsed forms below can publish. In particular, keywords in
quoted identifiers, string literals and comments cannot terminate the envelope
or introduce a second statement. Unsupported Spark DDL/DML clauses fail before
any native write request is submitted.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from ... import diagnostics
from ... import functions as F
from ._partition import _partition_fields
from .dataframe import DataFrame

if TYPE_CHECKING:
    import pyarrow as pa

    from ...iceberg import NativeCatalog, PartitionChange, SchemaChange, SortFieldSpec
    from ...iceberg._types import CommitId
    from .session import SparkSession


_TOKEN = re.compile(
    r"(?P<quoted>`(?:``|[^`])*`)|(?P<string>'(?:''|[^'])*')|"
    r"(?P<number>(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?(?:[bB][dD])?)|"
    r"(?P<word>[A-Za-z_][A-Za-z_0-9]*)|(?P<symbol>=>|<=|>=|<>|!=|[.(),;/*%+=<>:\[\]-])"
)
_SPACE = re.compile(r"\s+")
_LINE_COMMENT = re.compile(r"--[^\r\n]*")


@dataclass(frozen=True)
class _Token:
    kind: str
    text: str
    offset: int


def _skip_trivia(query: str, offset: int) -> int:
    if query.startswith("--", offset):
        match = _LINE_COMMENT.match(query, offset)
        assert match is not None
        return match.end()
    if query.startswith("/*", offset):
        end = query.find("*/", offset + 2)
        if end < 0 or "/*" in query[offset + 2 : end]:
            raise ValueError("Unterminated or nested SQL block comment")
        return end + 2
    match = _SPACE.match(query, offset)
    return match.end() if match is not None else offset


def _starts_write(query: str) -> bool:
    offset = 0
    while offset < len(query):
        end = _skip_trivia(query, offset)
        if end == offset:
            break
        offset = end
    match = _TOKEN.match(query, offset)
    return (
        match is not None
        and match.lastgroup == "word"
        and match.group().upper()
        in (
            "INSERT",
            "CREATE",
            "ALTER",
            "DELETE",
            "UPDATE",
            "MERGE",
            "SHOW",
            "DROP",
            "DESCRIBE",
            "DESC",
            "USE",
            "TRUNCATE",
            "CALL",
            "OPTIMIZE",
            "CLEAR",
            "REFRESH",
        )
    )


def _lex(query: str) -> tuple[str, list[_Token]]:
    if len(query) > 1 << 20 or len(query.encode("utf-8")) > 1 << 20:
        raise ValueError("SQL write exceeds the 1 MiB text limit")
    tokens: list[_Token] = []
    cleaned: list[str] = []
    offset = 0
    while offset < len(query):
        end = _skip_trivia(query, offset)
        if end != offset:
            # Preserve offsets and newlines while removing comments the native
            # SELECT dialect does not accept. Never examine quoted token text.
            cleaned.append(re.sub(r"[^\r\n]", " ", query[offset:end]))
            offset = end
            continue
        match = _TOKEN.match(query, offset)
        if match is None:
            raise ValueError(f"Unexpected SQL character at offset {offset}")
        tokens.append(_Token(match.lastgroup or "", match.group(), offset))
        if len(tokens) > 4096:
            raise ValueError("SQL write exceeds the 4096-token limit")
        cleaned.append(match.group())
        offset = match.end()
    if tokens and tokens[-1].text == ";" and tokens[-1].kind == "symbol":
        tokens.pop()
    if any(token.kind == "symbol" and token.text == ";" for token in tokens):
        raise ValueError("SQL writes accept exactly one statement")
    tokens.append(_Token("end", "", len(query)))
    return "".join(cleaned), tokens


class _Envelope:
    def __init__(self, query: str) -> None:
        self.query, self.tokens = _lex(query)
        self.index = 0

    @property
    def current(self) -> _Token:
        return self.tokens[self.index]

    def take(self, text: str) -> bool:
        token = self.current
        if token.kind in ("word", "symbol") and token.text.upper() == text:
            self.index += 1
            return True
        return False

    def expect(self, text: str) -> None:
        if not self.take(text):
            raise NotImplementedError(f"Expected {text} at SQL offset {self.current.offset}")

    def identifier(self) -> str:
        token = self.current
        if token.kind not in ("word", "quoted"):
            raise ValueError(f"Expected an identifier at SQL offset {token.offset}")
        self.index += 1
        name = token.text[1:-1].replace("``", "`") if token.kind == "quoted" else token.text
        if not name or any(ord(char) < 32 or ord(char) == 127 for char in name):
            raise ValueError("Expected a nonempty identifier without control characters")
        return name

    def _resolve_parts(self, parts: list[str], spark: SparkSession | None) -> tuple[str, ...]:
        if any("." in part for part in parts):
            raise ValueError("Expected catalog.namespace.table with separate identifier components")
        if spark is not None:
            from ...iceberg._catalog import resolve_table_identifier

            if len(parts) >= 3 and parts[0] in spark._session._catalogs:
                return tuple(parts)
            if spark._current_catalog is not None and spark._current_catalog in spark._session._catalogs:
                if len(parts) == 2:
                    return (spark._current_catalog, parts[0], parts[1])
                if len(parts) == 1 and spark._current_namespace:
                    return (spark._current_catalog, *spark._current_namespace, parts[0])
                if len(parts) >= 3:
                    try:
                        alias, resolved = resolve_table_identifier(spark._session, tuple(parts))
                        return (alias, *resolved)
                    except ValueError:
                        return tuple(parts)
        if len(parts) >= 3:
            return tuple(parts)
        raise ValueError("Expected catalog.namespace.table with separate identifier components")

    def target(self, spark: SparkSession | None = None) -> tuple[str, ...]:
        parts = [self.identifier()]
        while self.take("."):
            parts.append(self.identifier())
        return self._resolve_parts(parts, spark)

    def target_with_branch(self, spark: SparkSession | None = None) -> tuple[tuple[str, ...], str | None]:
        parts = [self.identifier()]
        while self.take("."):
            parts.append(self.identifier())
        branch: str | None = None
        if len(parts) >= 2 and parts[-1].startswith("branch_"):
            suffix = parts[-1][len("branch_") :]
            if suffix:
                branch = suffix
                parts = parts[:-1]
        return self._resolve_parts(parts, spark), branch

    def field_path(self) -> tuple[str, ...]:
        parts = [self.identifier()]
        while self.take("."):
            parts.append(self.identifier())
        if any("." in part for part in parts):
            raise ValueError("Column paths require separate identifier components without literal dots")
        return tuple(parts)

    def alias(self, default: str, following: str) -> str:
        if self.take("AS"):
            return self.identifier()
        token = self.current
        if token.kind == "quoted" or (token.kind == "word" and token.text.upper() != following):
            return self.identifier()
        return default

    def primitive_type(self) -> str:
        token = self.current
        if token.kind != "word":
            raise ValueError(f"Expected a primitive Spark type at SQL offset {token.offset}")
        self.index += 1
        name = token.text.upper()
        if name in ("DECIMAL", "DEC", "NUMERIC"):
            precision, scale = 10, 0
            if self.take("("):
                precision = self.unsigned_integer()
                if self.take(","):
                    scale = self.unsigned_integer()
                self.expect(")")
            if not 1 <= precision <= 38 or not 0 <= scale <= precision:
                raise ValueError("DECIMAL requires 1 <= precision <= 38 and 0 <= scale <= precision")
            return f"decimal({precision},{scale})"
        # TIMESTAMP follows this facade's UTC TimestampType; TIMESTAMP_NTZ
        # follows TimestampNTZType. Iceberg spells those timestamptz/timestamp.
        types = {
            "INT": "int",
            "INTEGER": "int",
            "BIGINT": "long",
            "LONG": "long",
            "FLOAT": "float",
            "REAL": "float",
            "DOUBLE": "double",
            "BOOLEAN": "boolean",
            "BOOL": "boolean",
            "STRING": "string",
            "BINARY": "binary",
            "DATE": "date",
            "TIMESTAMP": "timestamptz",
            "TIMESTAMP_LTZ": "timestamptz",
            "TIMESTAMP_NTZ": "timestamp",
        }
        if name not in types:
            raise NotImplementedError(f"Unsupported primitive Spark type {token.text!r}")
        return types[name]

    def unsigned_integer(self) -> int:
        token = self.current
        if token.kind != "number" or not token.text.isascii() or not token.text.isdigit():
            raise ValueError(f"Expected an unsigned integer at SQL offset {token.offset}")
        self.index += 1
        return int(token.text)

    def finish(self) -> None:
        if self.current.kind != "end":
            raise NotImplementedError(f"Unexpected SQL clause at SQL offset {self.current.offset}")

    def columns(self) -> tuple[str, ...] | None:
        if not self.take("("):
            return None
        names = [self.identifier()]
        while self.take(","):
            names.append(self.identifier())
        self.expect(")")
        if len(set(names)) != len(names):
            raise ValueError("INSERT column list contains duplicate columns")
        return tuple(names)

    def string_literal(self) -> str:
        token = self.current
        if token.kind != "string":
            raise ValueError(f"Expected a single-quoted string literal at SQL offset {token.offset}")
        self.index += 1
        value = token.text[1:-1].replace("''", "'")
        if any(ord(char) < 32 or ord(char) == 127 for char in value):
            raise ValueError("String literal cannot contain control characters")
        return value

    def property_value(self) -> str:
        token = self.current
        if token.kind == "string":
            return self.string_literal()
        if token.kind == "symbol" and token.text in ("+", "-"):
            sign = token.text
            self.index += 1
            num = self.current
            if num.kind != "number":
                raise ValueError(f"Expected a numeric property literal after {sign!r} at SQL offset {num.offset}")
            self.index += 1
            return sign + num.text
        if token.kind == "number":
            self.index += 1
            return token.text
        if token.kind == "word" and token.text.upper() in ("TRUE", "FALSE"):
            self.index += 1
            return token.text.lower()
        raise ValueError(f"Expected a string, numeric, or boolean property literal at SQL offset {token.offset}")

    def property_map(self) -> dict[str, str]:
        self.expect("(")
        props: dict[str, str] = {}
        while True:
            key = self.string_literal()
            if not key or key != key.strip():
                raise ValueError("Expected a nonempty table property key")
            self.expect("=")
            value = self.property_value()
            if key in props:
                raise ValueError(f"Duplicate table property {key!r}")
            props[key] = value
            if not self.take(","):
                break
        self.expect(")")
        return props

    def column_defs(self) -> list[tuple[str, str, bool]]:
        self.expect("(")
        cols: list[tuple[str, str, bool]] = []
        seen: set[str] = set()
        while True:
            col_name = self.identifier()
            if col_name in seen:
                raise ValueError(f"Duplicate column {col_name!r} in CREATE TABLE")
            seen.add(col_name)
            col_type = self.primitive_type()
            nullable = True
            if self.take("NOT"):
                self.expect("NULL")
                nullable = False
            elif self.take("NULL"):
                nullable = True
            if self.take("COMMENT"):
                raise NotImplementedError("Column COMMENT clauses are not persisted by CREATE TABLE")
            cols.append((col_name, col_type, nullable))
            if not self.take(","):
                break
        self.expect(")")
        return cols

    def property_keys(self) -> tuple[str, ...]:
        self.expect("(")
        keys: list[str] = []
        while True:
            key = self.string_literal()
            if not key or key != key.strip():
                raise ValueError("Expected a nonempty table property key")
            if key not in keys:
                keys.append(key)
            if not self.take(","):
                break
        self.expect(")")
        return tuple(keys)

    def partition_term(self) -> tuple[str, str]:
        token = self.current
        source = self.identifier()
        transform = "identity"
        if self.take("("):
            function = token.text.lower() if token.kind == "word" else ""
            if function in ("bucket", "truncate"):
                width = self.unsigned_integer()
                self.expect(",")
                source = self.identifier()
                transform = f"{function}[{width}]"
            elif function in ("years", "months", "days", "hours"):
                source = self.identifier()
                transform = function[:-1]
            else:
                raise NotImplementedError(f"Unsupported partition transform {token.text!r}")
            self.expect(")")
        if "." in source:
            raise ValueError("SQL partition sources require a top-level column without literal dots")
        return source, transform

    def partition(self) -> tuple[dict[str, str], ...] | None:
        if not self.take("PARTITIONED"):
            return None
        self.expect("BY")
        self.expect("(")
        fields: list[tuple[str, str]] = []
        while True:
            fields.append(self.partition_term())
            if not self.take(","):
                break
        self.expect(")")
        return _partition_fields(fields)

    def select(self) -> str:
        if self.current.kind != "word" or self.current.text.upper() not in ("SELECT", "WITH", "VALUES"):
            raise NotImplementedError(
                "Iceberg SQL writes require a native SELECT, WITH, or VALUES query; extra clauses are unsupported"
            )
        return self.query[self.current.offset :]

    def parenthesized_sql(self) -> str:
        self.expect("(")
        start = self.current.offset
        depth = 1
        while self.current.kind != "end":
            tok = self.current
            if tok.kind == "symbol" and tok.text == "(":
                depth += 1
            elif tok.kind == "symbol" and tok.text == ")":
                depth -= 1
                if depth == 0:
                    end = tok.offset
                    self.index += 1
                    sub = self.query[start:end].strip()
                    if not sub:
                        raise ValueError("Expected a nonempty SQL subquery inside parentheses")
                    return sub
            self.index += 1
        raise ValueError("Unterminated '(' in SQL subquery")

    def delete_predicate(self) -> str:
        if not self.take("WHERE"):
            if self.current.kind != "end":
                raise NotImplementedError(f"Unsupported DELETE clause at SQL offset {self.current.offset}")
            return "true"
        return self.remaining_clause("DELETE WHERE requires a predicate")

    def remaining_clause(self, empty_message: str) -> str:
        if self.current.kind == "end":
            raise ValueError(empty_message)
        # Only the envelope is parsed here. Native binding owns the predicate
        # and assignment grammar, types and SQL three-valued truth semantics.
        start = self.current.offset
        last = self.tokens[-2]
        return self.query[start : last.offset + len(last.text)]


def _alter_changes(envelope: _Envelope) -> list[SchemaChange]:
    changes: list[SchemaChange] = []
    if envelope.take("ADD"):
        if not envelope.take("COLUMN"):
            envelope.expect("COLUMNS")
        parenthesized = envelope.take("(")
        while True:
            path = envelope.field_path()
            changes.append({"op": "add", "column": ".".join(path), "type": envelope.primitive_type()})
            if not parenthesized or not envelope.take(","):
                break
        if parenthesized:
            envelope.expect(")")
    elif envelope.take("RENAME"):
        envelope.expect("COLUMN")
        path = envelope.field_path()
        envelope.expect("TO")
        name = envelope.identifier()
        if "." in name:
            raise ValueError("RENAME COLUMN requires a bare sibling name without literal dots")
        changes.append({"op": "rename", "column": ".".join(path), "to": name})
    elif envelope.take("DROP"):
        envelope.expect("COLUMN")
        changes.append({"op": "drop", "column": ".".join(envelope.field_path())})
    else:
        envelope.expect("ALTER")
        envelope.expect("COLUMN")
        path = envelope.field_path()
        column = ".".join(path)
        if envelope.take("TYPE"):
            changes.append({"op": "promote", "column": column, "type": envelope.primitive_type()})
        elif envelope.take("FIRST"):
            changes.append({"op": "move_first", "column": column})
        else:
            envelope.expect("AFTER")
            sibling = envelope.field_path()
            # Spark permits a bare sibling; the native packet always carries a
            # full path. A supplied qualified path must name the same parent.
            if len(sibling) == 1:
                sibling = (*path[:-1], *sibling)
            if path[:-1] != sibling[:-1]:
                raise ValueError("AFTER must name a sibling column")
            changes.append({"op": "move_after", "column": column, "relative_to": ".".join(sibling)})
    envelope.finish()
    return changes


def _execute_alter(spark: SparkSession, envelope: _Envelope) -> DataFrame:
    from ...iceberg._catalog import resolve_catalog
    from ._iceberg_sql_ddl import try_execute_extended_alter

    envelope.expect("TABLE")
    identifier = envelope.target(spark)
    extended_result = try_execute_extended_alter(spark, envelope, identifier)
    if extended_result is not None:
        return extended_result
    kind: str
    schema_changes: list[SchemaChange] | None = None
    partition_changes: list[PartitionChange] | None = None
    prop_updates: dict[str, str] | None = None
    prop_removals: tuple[str, ...] | None = None
    if envelope.take("SET"):
        envelope.expect("TBLPROPERTIES")
        prop_updates = envelope.property_map()
        envelope.finish()
        kind = "set_properties"
    elif envelope.take("UNSET"):
        envelope.expect("TBLPROPERTIES")
        if envelope.take("IF"):
            envelope.expect("EXISTS")
        prop_removals = envelope.property_keys()
        envelope.finish()
        kind = "unset_properties"
    elif envelope.current.kind == "word" and envelope.current.text.upper() in ("ADD", "DROP"):
        saved = envelope.index
        is_add = envelope.take("ADD")
        if not is_add:
            envelope.take("DROP")
        if envelope.take("PARTITION"):
            envelope.expect("FIELD")
            source, transform = envelope.partition_term()
            default_name = _partition_fields(((source, transform),))[0]["name"]
            if is_add:
                name = envelope.identifier() if envelope.take("AS") else default_name
                partition_changes = [{"op": "add", "name": name, "source_column": source, "transform": transform}]
            else:
                partition_changes = [{"op": "remove", "name": default_name}]
            envelope.finish()
            kind = "partition"
        else:
            envelope.index = saved
            schema_changes = _alter_changes(envelope)
            kind = "schema"
    else:
        schema_changes = _alter_changes(envelope)
        kind = "schema"

    catalog, parts = resolve_catalog(spark._session, identifier)
    catalog._write_settings(".".join(parts[:-1]))
    result = DataFrame(spark, spark.range(0)._frame._transform("project", columns=[]))
    with spark._session._lock:
        if ".".join(identifier) in spark._session._views:
            raise NotImplementedError("ALTER TABLE cannot target a temporary view")
        head = catalog.inspect(parts)
        if kind == "schema":
            assert schema_changes is not None
            catalog.evolve_schema(
                parts,
                schema_changes,
                expected_table_uuid=head["uuid"],
                expected_snapshot_id=head["snapshot_id"],
                expected_schema_id=head["schema_id"],
                commit_id=uuid4(),
            )
        elif kind == "partition":
            assert partition_changes is not None
            catalog.evolve_partition(
                parts,
                partition_changes,
                expected_table_uuid=head["uuid"],
                expected_snapshot_id=head["snapshot_id"],
                expected_schema_id=head["schema_id"],
                expected_spec_id=head["spec_id"],
                commit_id=uuid4(),
            )
        elif kind == "set_properties":
            assert prop_updates is not None
            catalog.set_properties(
                parts,
                prop_updates,
                expected_table_uuid=head["uuid"],
                expected_snapshot_id=head["snapshot_id"],
                commit_id=uuid4(),
            )
        else:
            assert prop_removals is not None
            catalog.unset_properties(
                parts,
                prop_removals,
                expected_table_uuid=head["uuid"],
                expected_snapshot_id=head["snapshot_id"],
                commit_id=uuid4(),
            )
    return result


def _execute_row_mutation(spark: SparkSession, envelope: _Envelope, mode: str) -> DataFrame:
    from ...iceberg._catalog import resolve_catalog

    if mode == "delete":
        envelope.expect("FROM")
    identifier = envelope.target(spark)
    target_alias: str | None = None
    predicate: str | None = None
    update_clause: str | None = None
    if mode == "delete":
        if envelope.take("AS"):
            target_alias = envelope.identifier()
        elif (
            envelope.current.kind in ("word", "quoted")
            and envelope.current.text.upper() != "WHERE"
            and envelope.current.kind != "end"
        ):
            target_alias = envelope.identifier()
        predicate = envelope.delete_predicate()
    else:
        if envelope.take("AS"):
            target_alias = envelope.identifier()
        elif envelope.current.kind in ("word", "quoted") and envelope.current.text.upper() != "SET":
            target_alias = envelope.identifier()
        envelope.expect("SET")
        update_clause = envelope.remaining_clause("UPDATE SET requires assignments")
    wap_branch = spark.conf.get("spark.wap.branch", "").strip() or None
    catalog, parts = resolve_catalog(spark._session, identifier)
    if catalog._remote_json is not None and mode != "delete":
        catalog._merge_write_settings(".".join(parts[:-1]))
    else:
        catalog._write_settings(".".join(parts[:-1]))
    inert = spark.range(0)._frame
    result = DataFrame(spark, inert._transform("project", columns=[]))
    with spark._session._lock:
        if ".".join(identifier) in spark._session._views:
            raise NotImplementedError(f"{mode.upper()} cannot target a temporary view")
        head = catalog.inspect(parts)
        raw_props = head.get("properties")
        props = raw_props if isinstance(raw_props, dict) else {}
        if mode == "delete":
            delete_mode = str(props.get("write.delete.mode", "")).strip().lower()
            raw_fmt = head.get("format_version", 2)
            fmt_ver = raw_fmt if isinstance(raw_fmt, int) else 2
            use_mor = delete_mode == "merge-on-read" or (
                delete_mode == "" and catalog._remote_json is not None and fmt_ver >= 3
            )
            if use_mor:
                assert predicate is not None
                catalog.delete_where(
                    parts,
                    predicate,
                    expected_table_uuid=head["uuid"],
                    expected_snapshot_id=head["snapshot_id"],
                    commit_id=uuid4(),
                    target_alias=target_alias,
                    branch=wap_branch,
                    options=dict(spark._session._options),
                )
                return result
        catalog._row_mutation(
            inert,
            parts,
            mode=mode,
            predicate=predicate,
            update_clause=update_clause,
            target_alias=target_alias,
            commit_id=uuid4(),
            expected_table_uuid=head["uuid"],
            expected_snapshot_id=head["snapshot_id"],
            expected_schema_id=head["schema_id"],
            expected_spec_id=head["spec_id"],
            require_expected_snapshot=True,
            branch=wap_branch,
        )
    return result


@diagnostics._phase("python.merge.bind_execute")
def _execute_merge(spark: SparkSession, envelope: _Envelope, operation: UUID, expected_uuid: UUID | None) -> DataFrame:
    from ...iceberg import IcebergConflict
    from ...iceberg._catalog import resolve_catalog

    envelope.expect("INTO")
    identifier = envelope.target(spark)
    target_alias = envelope.alias(identifier[-1], "USING")
    envelope.expect("USING")
    subquery_sql: str | None = None
    source: tuple[str, ...] = ()
    subquery_col_aliases: tuple[str, ...] | None = None
    if envelope.current.kind == "symbol" and envelope.current.text == "(":
        subquery_sql = envelope.parenthesized_sql()
        source_alias = envelope.alias("__merge_source", "ON")
        if envelope.current.kind == "symbol" and envelope.current.text == "(":
            subquery_col_aliases = envelope.columns()
    else:
        source = envelope.field_path()
        source_alias = envelope.alias(source[-1], "ON")
    envelope.expect("ON")
    # The native host owns ON and action binding. Pass the offset-preserving
    # clause through without parsing any action expressions in Python.
    merge_clause = envelope.remaining_clause("MERGE ON requires a condition and actions")
    wap_branch = spark.conf.get("spark.wap.branch", "").strip() or None
    catalog, parts = resolve_catalog(spark._session, identifier)
    catalog._merge_write_settings(".".join(parts[:-1]))
    result = DataFrame(spark, spark.range(0)._frame._transform("project", columns=[]))
    with spark._session._lock:
        if ".".join(identifier) in spark._session._views:
            raise NotImplementedError("MERGE cannot target a temporary view")
        if subquery_sql is not None:
            frame = spark._session.sql(subquery_sql)
            if subquery_col_aliases is not None:
                src_names = spark._session._analyze(frame._plan).names
                if len(src_names) != len(subquery_col_aliases):
                    raise ValueError("MERGE USING subquery column alias count differs from subquery output")
                frame = frame.select(*(F.col(s).alias(a) for s, a in zip(src_names, subquery_col_aliases)))
        else:
            source_name = ".".join(source)
            is_view = source_name in spark._session._views
            if not is_view:
                resolve_catalog(spark._session, source)
            # Session.table preserves a temp view's actual plan and pins a native
            # Iceberg source before publication, including a read of this target.
            frame = spark.table(source_name)._frame if is_view else spark._session.read.iceberg(source)
        head = catalog.inspect(parts)
        if expected_uuid is not None and UUID(head["uuid"]) != expected_uuid:
            raise IcebergConflict("The MERGE target no longer has the recorded table UUID")
        catalog._row_mutation(
            frame,
            parts,
            mode="sqlMerge",
            merge_clause=merge_clause,
            target_alias=target_alias,
            source_alias=source_alias,
            commit_id=operation,
            expected_table_uuid=head["uuid"],
            expected_snapshot_id=head["snapshot_id"],
            expected_schema_id=head["schema_id"],
            expected_spec_id=head["spec_id"],
            require_expected_snapshot=True,
            rebind_target_snapshot=catalog._remote_json is not None,
            branch=wap_branch,
        )
    return result


def _iceberg_type_to_arrow(type_name: str) -> pa.DataType:
    import pyarrow as pa

    if type_name.startswith("decimal(") and type_name.endswith(")"):
        p_str, s_str = type_name[8:-1].split(",", 1)
        return pa.decimal128(int(p_str), int(s_str))
    mapping: dict[str, pa.DataType] = {
        "int": pa.int32(),
        "long": pa.int64(),
        "float": pa.float32(),
        "double": pa.float64(),
        "boolean": pa.bool_(),
        "string": pa.string(),
        "binary": pa.binary(),
        "date": pa.date32(),
        "timestamptz": pa.timestamp("us", tz="UTC"),
        "timestamp": pa.timestamp("us"),
    }
    if type_name not in mapping:
        raise NotImplementedError(f"Unsupported column type {type_name!r} in CREATE TABLE")
    return mapping[type_name]


def _resolve_namespace_target(spark: SparkSession, parts: tuple[str, ...]) -> tuple[str, tuple[str, ...]]:
    with spark._session._lock:
        catalogs = spark._session._catalogs
        if len(parts) >= 2 and parts[0] in catalogs:
            return parts[0], parts[1:]
        if spark._current_catalog is not None and spark._current_catalog in catalogs:
            return spark._current_catalog, parts
        if len(catalogs) == 1:
            return next(iter(catalogs)), parts
    raise ValueError("Specify catalog.namespace, e.g. CREATE NAMESPACE <catalog>.<namespace>")


def _execute_use(spark: SparkSession, envelope: _Envelope) -> DataFrame:
    explicit_catalog = envelope.take("CATALOG")
    explicit_ns = not explicit_catalog and (
        envelope.take("NAMESPACE") or envelope.take("SCHEMA") or envelope.take("DATABASE")
    )
    parts = envelope.field_path()
    envelope.finish()
    with spark._session._lock:
        catalogs = spark._session._catalogs
        if explicit_catalog:
            if len(parts) != 1 or parts[0] not in catalogs:
                raise ValueError(f"Unknown catalog {'.'.join(parts)!r}")
            spark._current_catalog = parts[0]
            spark._current_namespace = None
        elif explicit_ns:
            if spark._current_catalog is None:
                if len(parts) >= 2 and parts[0] in catalogs:
                    spark._current_catalog = parts[0]
                    spark._current_namespace = parts[1:]
                elif len(catalogs) == 1:
                    spark._current_catalog = next(iter(catalogs))
                    spark._current_namespace = parts
                else:
                    raise ValueError("Specify a catalog before USE NAMESPACE, e.g. USE <catalog>.<namespace>")
            else:
                if len(parts) >= 2 and parts[0] in catalogs:
                    spark._current_catalog = parts[0]
                    spark._current_namespace = parts[1:]
                else:
                    spark._current_namespace = parts
        else:
            if len(parts) == 1 and parts[0] in catalogs:
                spark._current_catalog = parts[0]
                spark._current_namespace = None
            elif len(parts) >= 2 and parts[0] in catalogs:
                spark._current_catalog = parts[0]
                spark._current_namespace = parts[1:]
            elif spark._current_catalog is not None:
                spark._current_namespace = parts
            else:
                raise ValueError(f"Unknown catalog {parts[0]!r}")
    return DataFrame(spark, spark.range(0)._frame._transform("project", columns=[]))


def _require_remote_catalog_write(catalog: NativeCatalog) -> None:
    if catalog._remote_json is None:
        return
    effective_env = catalog._host_env if catalog._host_env is not None else os.environ
    if effective_env.get("QENGINE_ICEBERG_REMOTE_CATALOG_WRITE") != "1":
        raise PermissionError("Remote catalog DDL requires QENGINE_ICEBERG_REMOTE_CATALOG_WRITE=1")


def _validate_create_empty_partition(
    schema_cols: list[tuple[str, str, bool]], initial_partition: tuple[dict[str, str], ...] | None
) -> None:
    if not initial_partition:
        return
    col_types = {name: dtype for name, dtype, _ in schema_cols}
    seen_names: set[str] = set()
    seen_time_sources: set[str] = set()
    for pf in initial_partition:
        src = pf.get("sourceColumn") or pf["source_column"]
        transform = pf["transform"]
        name = pf["name"]
        if src not in col_types:
            raise ValueError(f"Unknown partition source column {src!r}")
        if name in seen_names:
            raise ValueError(f"Duplicate partition field name {name!r}")
        seen_names.add(name)
        if name in col_types and (transform != "identity" or name != src):
            raise ValueError(f"Partition field {name!r} conflicts with a table column")
        src_type = col_types[src]
        if transform in ("year", "month", "day"):
            if src_type not in ("date", "timestamp", "timestamptz"):
                raise ValueError(f"Partition transform {transform!r} is incompatible with column type {src_type!r}")
            if src in seen_time_sources:
                raise ValueError("Only one time partition transform per source column is supported")
            seen_time_sources.add(src)
        elif transform == "hour":
            if src_type not in ("timestamp", "timestamptz"):
                raise ValueError(f"Partition transform 'hour' is incompatible with column type {src_type!r}")
            if src in seen_time_sources:
                raise ValueError("Only one time partition transform per source column is supported")
            seen_time_sources.add(src)
        elif transform.startswith("bucket[") and transform.endswith("]"):
            width = int(transform[7:-1])
            if width <= 0:
                raise ValueError("Bucket count must be positive")
            if src_type not in (
                "int",
                "long",
                "date",
                "timestamp",
                "timestamptz",
                "string",
                "binary",
            ) and not src_type.startswith("decimal("):
                raise ValueError(f"Partition transform {transform!r} is incompatible with column type {src_type!r}")
        elif transform.startswith("truncate[") and transform.endswith("]"):
            width = int(transform[9:-1])
            if width <= 0:
                raise ValueError("Truncate width must be positive")
            if src_type not in ("int", "long", "string", "binary") and not src_type.startswith("decimal("):
                raise ValueError(f"Partition transform {transform!r} is incompatible with column type {src_type!r}")


def _format_iceberg_type(node: object) -> str:
    if isinstance(node, str):
        return node
    if isinstance(node, dict):
        kind = node.get("kind") or node.get("type")
        if kind == "list":
            elem = node.get("element_type", node.get("element"))
            return f"array<{_format_iceberg_type(elem)}>"
        if kind == "map":
            key = node.get("key_type", node.get("key"))
            val = node.get("value_type", node.get("value"))
            return f"map<{_format_iceberg_type(key)},{_format_iceberg_type(val)}>"
        if kind == "struct":
            fields = node.get("fields", ())
            inner = ",".join(f"{f['name']}:{_format_iceberg_type(f['type'])}" for f in fields)
            return f"struct<{inner}>"
    return str(node)


def _execute_drop(spark: SparkSession, envelope: _Envelope) -> DataFrame:
    from ...iceberg._catalog import resolve_catalog

    result = DataFrame(spark, spark.range(0)._frame._transform("project", columns=[]))
    if envelope.take("NAMESPACE") or envelope.take("SCHEMA") or envelope.take("DATABASE"):
        if_exists = False
        if envelope.take("IF"):
            envelope.expect("EXISTS")
            if_exists = True
        parts = envelope.field_path()
        envelope.finish()
        with spark._session._lock:
            alias, ns_parts = _resolve_namespace_target(spark, parts)
            catalog = spark._session._catalogs[alias]
            ns_text = ".".join(ns_parts)
            catalog._write_settings(ns_text)
            _require_remote_catalog_write(catalog)
            if if_exists and not catalog.namespace_exists(ns_parts):
                return result
            catalog.drop_namespace(ns_parts)
        return result

    if envelope.take("VIEW"):
        if_exists = False
        if envelope.take("IF"):
            envelope.expect("EXISTS")
            if_exists = True
        view_parts = envelope.field_path()
        envelope.finish()
        view_name = ".".join(view_parts)
        dropped = spark.catalog.dropTempView(view_name)
        if not dropped and not if_exists:
            raise KeyError(f"No such view {view_name!r}")
        return result

    envelope.expect("TABLE")
    if_exists = False
    if envelope.take("IF"):
        envelope.expect("EXISTS")
        if_exists = True
    raw_parts = envelope.field_path()
    purge = envelope.take("PURGE")
    envelope.finish()

    with spark._session._lock:
        if len(raw_parts) == 1 and raw_parts[0] in spark._session._views:
            spark.catalog.dropTempView(raw_parts[0])
            return result
        catalog, parts = resolve_catalog(spark._session, raw_parts)
        catalog._write_settings(".".join(parts[:-1]))
        _require_remote_catalog_write(catalog)
        if if_exists and not catalog.table_exists(parts):
            return result
        catalog.drop_table(parts, purge=purge)
    return result


def _execute_describe(spark: SparkSession, envelope: _Envelope) -> DataFrame:
    import pyarrow as pa

    from ...iceberg._catalog import resolve_table_identifier
    from ._iceberg_sql_ddl import execute_describe_namespace

    if envelope.take("NAMESPACE") or envelope.take("SCHEMA") or envelope.take("DATABASE"):
        return execute_describe_namespace(spark, envelope)
    envelope.take("TABLE")
    extended = envelope.take("EXTENDED") or envelope.take("FORMATTED")
    raw_parts = envelope.field_path()
    envelope.finish()

    full_name = ".".join(raw_parts)
    rows_out: list[tuple[str, str, str]] = []
    with spark._session._lock:
        if full_name in spark._session._views:
            view_df = spark.table(full_name)
            rows_out = [(f.name, f.dataType.simpleString(), "") for f in view_df.schema.fields]
        else:
            alias, parts = resolve_table_identifier(spark._session, raw_parts)
            catalog = spark._session._catalogs[alias]
            info = catalog.describe(parts)
            for fld in info["fields"]:
                rows_out.append((str(fld["name"]), _format_iceberg_type(fld["type"]), str(fld.get("doc") or "")))
            partition_fields = info.get("partition_fields")
            if isinstance(partition_fields, (list, tuple)) and partition_fields:
                rows_out.append(("", "", ""))
                rows_out.append(("# Partition Information", "", ""))
                rows_out.append(("# col_name", "data_type", "comment"))
                for pf in partition_fields:
                    rows_out.append((str(pf["name"]), str(pf["transform"]), ""))
            if extended:
                rows_out.append(("", "", ""))
                rows_out.append(("# Detailed Table Information", "", ""))
                rows_out.append(("Catalog", alias, ""))
                rows_out.append(("Namespace", ".".join(parts[:-1]), ""))
                rows_out.append(("Table", parts[-1], ""))
                rows_out.append(("Format", "iceberg", ""))
                rows_out.append(("Format Version", str(info["format_version"]), ""))
                rows_out.append(("Table UUID", str(info["uuid"]), ""))
                rows_out.append(("Current Snapshot ID", str(info["snapshot_id"]), ""))
                rows_out.append(("Location", str(info["location"]), ""))
                props = info.get("properties")
                if isinstance(props, dict) and props:
                    formatted = ", ".join(f"{k}={v}" for k, v in sorted(props.items()))
                    rows_out.append(("Table Properties", f"[{formatted}]", ""))
    table = pa.table(
        {
            "col_name": pa.array([r[0] for r in rows_out], pa.string()),
            "data_type": pa.array([r[1] for r in rows_out], pa.string()),
            "comment": pa.array([r[2] for r in rows_out], pa.string()),
        }
    )
    return spark.createDataFrame(table)


def _safe_namespace_exists(catalog: NativeCatalog, parts: tuple[str, ...]) -> bool:
    try:
        return catalog.namespace_exists(parts)
    except Exception:
        return False


def _execute_show(spark: SparkSession, envelope: _Envelope) -> DataFrame:
    import pyarrow as pa

    from ._iceberg_sql_ddl import execute_show_extended

    extended_show = execute_show_extended(spark, envelope)
    if extended_show is not None:
        return extended_show

    if envelope.take("CATALOGS"):
        envelope.finish()
        rows = spark.catalog.listCatalogs()
        table = pa.table({"catalog": pa.array(rows, pa.string())})
        return spark.createDataFrame(table)

    if envelope.take("NAMESPACES") or envelope.take("SCHEMAS"):
        parts: tuple[str, ...] = ()
        if envelope.take("IN") or envelope.take("FROM"):
            parts = envelope.field_path()
        envelope.finish()
        with spark._session._lock:
            catalogs = spark._session._catalogs
            if not parts:
                if spark._current_catalog is not None and spark._current_catalog in catalogs:
                    catalog = catalogs[spark._current_catalog]
                elif len(catalogs) == 1:
                    catalog = next(iter(catalogs.values()))
                else:
                    raise ValueError("Specify a catalog, e.g. SHOW NAMESPACES IN <catalog>")
                parent: tuple[str, ...] | None = None
            else:
                alias = parts[0]
                if alias in catalogs:
                    catalog = catalogs[alias]
                    parent = parts[1:] if len(parts) > 1 else None
                elif (
                    spark._current_catalog is not None
                    and spark._current_catalog in catalogs
                    and _safe_namespace_exists(catalogs[spark._current_catalog], parts)
                ):
                    catalog = catalogs[spark._current_catalog]
                    parent = parts
                else:
                    raise ValueError(f"Unknown catalog {alias!r}")
            rows = sorted(".".join(ns) for ns in catalog.list_namespaces(parent))
        table = pa.table({"namespace": pa.array(rows, pa.string())})
        return spark.createDataFrame(table)

    if envelope.take("TABLES"):
        parts = ()
        if envelope.take("IN") or envelope.take("FROM"):
            parts = envelope.field_path()
        envelope.finish()
        with spark._session._lock:
            if not parts:
                rows_ns: list[str] = []
                rows_name: list[str] = []
                rows_temp: list[bool] = []
                if (
                    spark._current_catalog is not None
                    and spark._current_catalog in spark._session._catalogs
                    and spark._current_namespace
                ):
                    catalog = spark._session._catalogs[spark._current_catalog]
                    ns_text = ".".join(spark._current_namespace)
                    for name in sorted(catalog.list_tables(ns_text)):
                        rows_ns.append(ns_text)
                        rows_name.append(name)
                        rows_temp.append(False)
                for name in sorted(spark._session._views.keys()):
                    rows_ns.append("")
                    rows_name.append(name)
                    rows_temp.append(True)
                table = pa.table(
                    {
                        "namespace": pa.array(rows_ns, pa.string()),
                        "tableName": pa.array(rows_name, pa.string()),
                        "isTemporary": pa.array(rows_temp, pa.bool_()),
                    }
                )
                return spark.createDataFrame(table)
            catalogs = spark._session._catalogs
            if len(parts) == 1:
                if spark._current_catalog is not None and spark._current_catalog in catalogs:
                    catalog = catalogs[spark._current_catalog]
                elif len(catalogs) == 1:
                    catalog = next(iter(catalogs.values()))
                else:
                    raise ValueError("Specify catalog and namespace, e.g. SHOW TABLES IN <catalog>.<namespace>")
                ns_text = parts[0]
            else:
                alias = parts[0]
                if alias in catalogs:
                    catalog = catalogs[alias]
                    ns_text = ".".join(parts[1:])
                elif (
                    spark._current_catalog is not None
                    and spark._current_catalog in catalogs
                    and _safe_namespace_exists(catalogs[spark._current_catalog], parts)
                ):
                    catalog = catalogs[spark._current_catalog]
                    ns_text = ".".join(parts)
                else:
                    raise ValueError(f"Unknown catalog {alias!r}")
            table_names = sorted(catalog.list_tables(ns_text))
        table = pa.table(
            {
                "namespace": pa.array([ns_text] * len(table_names), pa.string()),
                "tableName": pa.array(table_names, pa.string()),
                "isTemporary": pa.array([False] * len(table_names), pa.bool_()),
            }
        )
        return spark.createDataFrame(table)

    if envelope.take("VIEWS"):
        envelope.finish()
        with spark._session._lock:
            view_names = sorted(spark._session._views.keys())
        table = pa.table(
            {
                "namespace": pa.array([""] * len(view_names), pa.string()),
                "viewName": pa.array(view_names, pa.string()),
                "isTemporary": pa.array([True] * len(view_names), pa.bool_()),
            }
        )
        return spark.createDataFrame(table)

    raise NotImplementedError(f"Unsupported SHOW clause at SQL offset {envelope.current.offset}")


@diagnostics._phase("python.sql.write_envelope_execute")
def execute_write(
    spark: SparkSession, query: str, *, commit_id: CommitId | None = None, expected_table_uuid: str | UUID | None = None
) -> DataFrame | None:
    """Execute a supported statement eagerly, or leave a read query to Session.sql."""
    spark._session._check_open()
    if not isinstance(query, str) or not _starts_write(query):
        if commit_id is not None or expected_table_uuid is not None:
            raise ValueError("commit_id and expected_table_uuid are supported only for Iceberg MERGE")
        return None
    envelope = _Envelope(query)
    if envelope.take("CLEAR"):
        envelope.expect("CACHE")
        envelope.finish()
        spark.catalog.clearCache()
        return DataFrame(spark, spark.range(0)._frame._transform("project", columns=[]))
    if envelope.take("REFRESH"):
        envelope.expect("TABLE")
        refresh_target = ".".join(envelope.field_path())
        envelope.finish()
        spark.catalog.refreshTable(refresh_target)
        return DataFrame(spark, spark.range(0)._frame._transform("project", columns=[]))
    if envelope.take("MERGE"):
        operation = uuid4() if commit_id is None else UUID(str(commit_id))
        if operation.int == 0:
            raise ValueError("commit_id must be a nonempty UUID")
        expected_uuid = UUID(str(expected_table_uuid)) if expected_table_uuid is not None else None
        return _execute_merge(spark, envelope, operation, expected_uuid)
    if commit_id is not None or expected_table_uuid is not None:
        raise ValueError("commit_id and expected_table_uuid are supported only for Iceberg MERGE")
    if envelope.take("SHOW"):
        return _execute_show(spark, envelope)
    if envelope.take("USE"):
        return _execute_use(spark, envelope)
    if envelope.take("DROP"):
        return _execute_drop(spark, envelope)
    if envelope.take("DESCRIBE") or envelope.take("DESC"):
        return _execute_describe(spark, envelope)
    if envelope.take("ALTER"):
        return _execute_alter(spark, envelope)
    if envelope.take("TRUNCATE"):
        from ._iceberg_sql_ddl import execute_truncate

        return execute_truncate(spark, envelope)
    if envelope.take("CALL"):
        from ._iceberg_sql_ddl import execute_call

        return execute_call(spark, envelope)
    if envelope.take("OPTIMIZE"):
        from ._iceberg_sql_ddl import execute_optimize

        return execute_optimize(spark, envelope)
    if envelope.take("DELETE"):
        return _execute_row_mutation(spark, envelope, "delete")
    if envelope.take("UPDATE"):
        return _execute_row_mutation(spark, envelope, "update")
    columns: tuple[str, ...] | None = None
    by_name = False
    initial_partition: tuple[dict[str, str], ...] | None = None
    or_replace = False
    if_not_exists = False
    requested_format_version: int | None = None
    table_properties: dict[str, str] | None = None
    create_arrow_schema: pa.Schema | None = None
    location: str | None = None
    write_order: list[SortFieldSpec] | None = None
    static_partition: dict[str, tuple[str, object]] | None = None
    target_branch: str | None = spark.conf.get("spark.wap.branch", "").strip() or None
    if envelope.take("INSERT"):
        if envelope.take("INTO"):
            mode = "append"
        else:
            envelope.expect("OVERWRITE")
            mode = (
                "overwritePartitions"
                if spark.conf.get("spark.sql.sources.partitionOverwriteMode", "static") == "dynamic"
                else "overwrite"
            )
        envelope.take("TABLE")
        identifier, suffix_branch = envelope.target_with_branch(spark)
        if suffix_branch is not None:
            target_branch = suffix_branch
        if envelope.take("PARTITION"):
            envelope.expect("(")
            static_partition = {}
            while True:
                pcol = envelope.identifier()
                envelope.expect("=")
                ptok = envelope.current
                if ptok.kind == "string":
                    sval = envelope.string_literal()
                    static_partition[pcol] = ("'" + sval.replace("'", "''") + "'", sval)
                elif ptok.kind == "number":
                    envelope.index += 1
                    static_partition[pcol] = (ptok.text, int(ptok.text) if ptok.text.isdigit() else float(ptok.text))
                elif ptok.kind == "word" and ptok.text.upper() in ("TRUE", "FALSE"):
                    envelope.index += 1
                    bval = ptok.text.upper() == "TRUE"
                    static_partition[pcol] = ("TRUE" if bval else "FALSE", bval)
                elif ptok.kind == "word" and ptok.text.upper() == "DATE":
                    envelope.index += 1
                    dstr = envelope.string_literal()
                    static_partition[pcol] = (f"DATE '{dstr}'", dstr)
                else:
                    raise ValueError(f"Expected a static partition literal at SQL offset {ptok.offset}")
                if not envelope.take(","):
                    break
            envelope.expect(")")
        columns = envelope.columns()
        if columns is not None and static_partition is not None:
            raise ValueError("INSERT static PARTITION cannot be combined with a column list")
        if envelope.take("BY"):
            envelope.expect("NAME")
            if columns is not None or static_partition is not None:
                raise ValueError("INSERT BY NAME cannot be combined with a column list or static PARTITION clause")
            by_name = True
    else:
        envelope.expect("CREATE")
        if envelope.take("NAMESPACE") or envelope.take("SCHEMA") or envelope.take("DATABASE"):
            ns_if_not_exists = False
            if envelope.take("IF"):
                envelope.expect("NOT")
                envelope.expect("EXISTS")
                ns_if_not_exists = True
            ns_raw = envelope.field_path()
            ns_props: dict[str, str] | None = None
            if envelope.take("WITH"):
                if not (envelope.take("DBPROPERTIES") or envelope.take("PROPERTIES")):
                    raise NotImplementedError(f"Expected PROPERTIES at SQL offset {envelope.current.offset}")
                ns_props = envelope.property_map()
            envelope.finish()
            result = DataFrame(spark, spark.range(0)._frame._transform("project", columns=[]))
            with spark._session._lock:
                alias, ns_parts = _resolve_namespace_target(spark, ns_raw)
                ns_cat = spark._session._catalogs[alias]
                ns_text = ".".join(ns_parts)
                ns_cat._write_settings(ns_text)
                _require_remote_catalog_write(ns_cat)
                if ns_props and ns_cat._remote_json is None:
                    raise NotImplementedError("Local Iceberg catalogs do not support namespace properties")
                if ns_if_not_exists and ns_cat._remote_json is not None and ns_cat.namespace_exists(ns_parts):
                    return result
                if ns_cat._remote_json is not None:
                    ns_cat.create_namespace(ns_parts, if_not_exists=ns_if_not_exists, properties=ns_props)
                else:
                    ns_cat.create_namespace(ns_text, if_not_exists=ns_if_not_exists)
            return result

        if envelope.take("OR"):
            envelope.expect("REPLACE")
            or_replace = True
        envelope.expect("TABLE")
        if envelope.take("IF"):
            envelope.expect("NOT")
            envelope.expect("EXISTS")
            if or_replace:
                raise ValueError("CREATE OR REPLACE TABLE cannot be combined with IF NOT EXISTS")
            if_not_exists = True
        identifier = envelope.target(spark)
        if envelope.current.kind == "symbol" and envelope.current.text == "(":
            from ._iceberg_sql_ddl import parse_column_defs_arrow

            create_arrow_schema = parse_column_defs_arrow(envelope)
        seen_using = False
        table_comment: str | None = None
        while True:
            if not seen_using and envelope.take("USING"):
                envelope.expect("ICEBERG")
                seen_using = True
            elif (
                initial_partition is None
                and envelope.current.kind == "word"
                and envelope.current.text.upper() == "PARTITIONED"
            ):
                initial_partition = envelope.partition()
            elif table_comment is None and envelope.take("COMMENT"):
                table_comment = envelope.string_literal()
            elif location is None and envelope.take("LOCATION"):
                location = envelope.string_literal()
            elif write_order is None and envelope.take("WRITE"):
                from ._iceberg_sql_ddl import parse_write_ordered_by

                write_order = parse_write_ordered_by(envelope)
            elif table_properties is None and envelope.take("TBLPROPERTIES"):
                raw_props = envelope.property_map()
                if "format-version" in raw_props:
                    raw_ver = raw_props.pop("format-version")
                    if raw_ver not in ("2", "3"):
                        raise ValueError("Iceberg format-version property must be '2' or '3'")
                    requested_format_version = int(raw_ver)
                table_properties = raw_props
            else:
                break
        if table_comment is not None:
            table_properties = {**(table_properties or {}), "comment": table_comment}
        if create_arrow_schema is not None:
            envelope.finish()
            mode = "createEmpty"
        else:
            envelope.expect("AS")
            mode = "create"
    from ...iceberg import IcebergConflict
    from ...iceberg._catalog import resolve_catalog

    source_sql = "" if mode == "createEmpty" else envelope.select()
    catalog, parts = resolve_catalog(spark._session, identifier)
    # Check publication authority before resolving or evaluating the source.
    catalog._write_settings(".".join(parts[:-1]))
    effective_env = catalog._host_env if catalog._host_env is not None else os.environ
    if (
        catalog._remote_json is not None
        and mode in ("create", "createEmpty")
        and effective_env.get("QENGINE_ICEBERG_REMOTE_CATALOG_WRITE") != "1"
    ):
        raise PermissionError("Remote writes require a pre-existing table")
    # Allocate the result before publication: there must be no post-commit stage
    # allocation whose failure could make an acknowledged SQL write ambiguous.
    result = DataFrame(spark, spark.range(0)._frame._transform("project", columns=[]))
    with spark._session._lock:
        if mode == "createEmpty":
            assert create_arrow_schema is not None
            if if_not_exists and catalog.table_exists(parts):
                return result
            if or_replace and catalog.table_exists(parts):
                catalog.replace_table(
                    parts,
                    schema=create_arrow_schema,
                    commit_id=uuid4(),
                    format_version=requested_format_version,
                    initial_partition=initial_partition,
                    table_properties=table_properties,
                    options=dict(spark._session._options),
                )
            else:
                catalog.create_table(
                    parts,
                    schema=create_arrow_schema,
                    commit_id=uuid4(),
                    format_version=requested_format_version if requested_format_version is not None else 2,
                    initial_partition=initial_partition,
                    table_properties=table_properties,
                    location=location,
                )
            if write_order:
                head = catalog.inspect(parts)
                catalog.evolve_sort_order(
                    parts,
                    write_order,
                    expected_table_uuid=head["uuid"],
                    expected_snapshot_id=head["snapshot_id"],
                    expected_schema_id=head["schema_id"],
                    commit_id=uuid4(),
                )
        elif mode == "create":
            if if_not_exists and catalog.table_exists(parts):
                return result
            frame = spark._session.sql(source_sql)
            if or_replace and catalog.table_exists(parts):
                catalog.replace_table(
                    parts,
                    frame=frame,
                    commit_id=uuid4(),
                    format_version=requested_format_version,
                    initial_partition=initial_partition,
                    table_properties=table_properties,
                )
            else:
                catalog._write(
                    frame,
                    parts,
                    mode=mode,
                    commit_id=uuid4(),
                    initial_partition=initial_partition,
                    format_version=requested_format_version if requested_format_version is not None else 2,
                    table_properties=table_properties,
                )
            if write_order:
                head = catalog.inspect(parts)
                catalog.evolve_sort_order(
                    parts,
                    write_order,
                    expected_table_uuid=head["uuid"],
                    expected_snapshot_id=head["snapshot_id"],
                    expected_schema_id=head["schema_id"],
                    commit_id=uuid4(),
                )
        else:
            head = catalog.inspect(parts)
            target = catalog.inspect_snapshot(parts)
            pin = target["pin"]
            if (head["uuid"], head["snapshot_id"], head["schema_id"]) != (
                pin["table_uuid"],
                pin["snapshot_id"],
                pin["schema_id"],
            ):
                raise IcebergConflict("Iceberg target changed while binding SQL INSERT")
            fields = target["current_schema"]["fields"]
            target_names = tuple(field["name"] for field in fields)
            if static_partition is not None:
                unknown = set(static_partition).difference(target_names)
                if unknown:
                    raise ValueError(f"INSERT PARTITION references unknown column(s): {sorted(unknown)}")
                frame = spark._session.sql(source_sql)
                source_names = spark._session._analyze(frame._plan).names
                non_part_names = tuple(n for n in target_names if n not in static_partition)
                if len(source_names) == len(non_part_names):
                    select_exprs = [F.col(s).alias(t) for s, t in zip(source_names, non_part_names)]
                    for pcol, (_, pval) in static_partition.items():
                        select_exprs.append(F.lit(pval).alias(pcol))
                    frame = frame.select(*select_exprs).select(*(F.col(n) for n in target_names))
                elif len(source_names) == len(target_names):
                    frame = frame.select(*(F.col(s).alias(t) for s, t in zip(source_names, target_names)))
                else:
                    raise ValueError("INSERT PARTITION SELECT column count does not match target table")
                pred_sql = " AND ".join(f"`{k}` = {sql_lit}" for k, (sql_lit, _) in static_partition.items())
                if mode == "append":
                    catalog._write(
                        frame,
                        parts,
                        mode="append",
                        commit_id=uuid4(),
                        expected_table_uuid=head["uuid"],
                        expected_snapshot_id=head["snapshot_id"],
                        expected_schema_id=head["schema_id"],
                        expected_spec_id=head["spec_id"],
                        require_expected_snapshot=True,
                        branch=target_branch,
                    )
                else:
                    catalog._row_mutation(
                        frame,
                        parts,
                        mode="overwriteWhere",
                        predicate=pred_sql,
                        commit_id=uuid4(),
                        expected_table_uuid=head["uuid"],
                        expected_snapshot_id=head["snapshot_id"],
                        expected_schema_id=head["schema_id"],
                        expected_spec_id=head["spec_id"],
                        require_expected_snapshot=True,
                        branch=target_branch,
                    )
                return result
            names = target_names if columns is None else columns
            if columns is not None:
                listed = set(columns)
                if listed.difference(target_names):
                    raise ValueError("INSERT column list contains a column absent from the target")
                if any(field["required"] and field["name"] not in listed for field in fields):
                    raise ValueError("INSERT column list omits a required target column")
            frame = spark._session.sql(source_sql)
            source_names = spark._session._analyze(frame._plan).names
            if by_name:
                # Spark 3.5 requires every field for BY NAME, including nullable
                # targets. The native writer already binds by exact field name.
                supplied = set(source_names)
                if len(supplied) != len(source_names):
                    raise ValueError("INSERT BY NAME SELECT contains duplicate output names")
                if supplied.difference(target_names):
                    raise ValueError("INSERT BY NAME SELECT contains a column absent from the target")
                if len(supplied) != len(target_names):
                    if any(field["required"] and field["name"] not in supplied for field in fields):
                        raise ValueError("INSERT BY NAME SELECT omits a required target column")
                    raise ValueError("INSERT BY NAME SELECT omits a target column")
            else:
                if len(source_names) != len(names):
                    raise ValueError("INSERT SELECT must supply one value per target column")
                # SQL INSERT is positional even when SELECT aliases match different
                # target fields. The native Iceberg writer itself binds by name.
                frame = frame.select(*(F.col(source).alias(name) for source, name in zip(source_names, names)))
            catalog._write(
                frame,
                parts,
                mode=mode,
                commit_id=uuid4(),
                expected_table_uuid=head["uuid"],
                expected_snapshot_id=head["snapshot_id"],
                expected_schema_id=head["schema_id"],
                expected_spec_id=head["spec_id"],
                require_expected_snapshot=True,
                branch=target_branch,
            )
    return result
