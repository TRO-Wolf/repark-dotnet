"""Spark SQL Iceberg DDL extensions: recursive types, branch/tag/rename/sort ALTER, TRUNCATE, SHOW, DESCRIBE NAMESPACE, CALL & OPTIMIZE."""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Literal
from uuid import uuid4

import pyarrow as pa

from .dataframe import DataFrame

if TYPE_CHECKING:
    from ...iceberg import NativeCatalog, RefOptions, SortFieldSpec
    from ._iceberg_sql import _Envelope
    from .session import SparkSession


def _parse_iso_to_ms(text: str) -> int:
    s = text.strip()
    if s.lstrip("-").isascii() and s.lstrip("-").isdigit():
        return int(s)
    normalized = s.replace(" ", "T")
    if normalized.endswith(("Z", "z")):
        normalized = normalized[:-1] + "+00:00"
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return int(dt.timestamp() * 1000)


def parse_spark_type_to_arrow(envelope: _Envelope) -> tuple[pa.DataType, dict[bytes, bytes]]:
    """Recursively parse a Spark SQL DDL type (including ARRAY/MAP/STRUCT/UUID/FIXED/VARIANT/TIMESTAMP_NTZ/NS)."""
    token = envelope.current
    if token.kind != "word":
        raise ValueError(f"Expected a Spark SQL type at SQL offset {token.offset}")
    envelope.index += 1
    name = token.text.upper()

    if name == "ARRAY":
        envelope.expect("<")
        elem_type, elem_meta = parse_spark_type_to_arrow(envelope)
        envelope.expect(">")
        return pa.list_(pa.field("element", elem_type, nullable=True, metadata=elem_meta or None)), {}

    if name == "MAP":
        envelope.expect("<")
        key_type, _ = parse_spark_type_to_arrow(envelope)
        envelope.expect(",")
        val_type, val_meta = parse_spark_type_to_arrow(envelope)
        envelope.expect(">")
        return (
            pa.map_(
                pa.field("key", key_type, nullable=False),
                pa.field("value", val_type, nullable=True, metadata=val_meta or None),
            ),
            {},
        )

    if name == "STRUCT":
        envelope.expect("<")
        fields: list[pa.Field] = []
        seen: set[str] = set()
        if not (envelope.current.kind == "symbol" and envelope.current.text == ">"):
            while True:
                fname = envelope.identifier()
                if fname in seen:
                    raise ValueError(f"Duplicate STRUCT field {fname!r}")
                seen.add(fname)
                envelope.take(":")
                ftype, fmeta = parse_spark_type_to_arrow(envelope)
                nullable = True
                if envelope.take("NOT"):
                    envelope.expect("NULL")
                    nullable = False
                elif envelope.take("NULL"):
                    nullable = True
                meta = dict(fmeta)
                if envelope.take("COMMENT"):
                    meta[b"comment"] = envelope.string_literal().encode("utf-8")
                fields.append(pa.field(fname, ftype, nullable=nullable, metadata=meta or None))
                if not envelope.take(","):
                    break
        envelope.expect(">")
        return pa.struct(fields), {}

    if name in ("DECIMAL", "DEC", "NUMERIC"):
        precision, scale = 10, 0
        if envelope.take("("):
            precision = envelope.unsigned_integer()
            if envelope.take(","):
                scale = envelope.unsigned_integer()
            envelope.expect(")")
        if not 1 <= precision <= 38 or not 0 <= scale <= precision:
            raise ValueError("DECIMAL requires 1 <= precision <= 38 and 0 <= scale <= precision")
        return pa.decimal128(precision, scale), {}

    if name in ("VARCHAR", "CHAR"):
        if envelope.take("("):
            length = envelope.unsigned_integer()
            if length <= 0:
                raise ValueError(f"{name} length must be positive")
            envelope.expect(")")
        return pa.string(), {}

    if name == "UUID":
        return pa.binary(16), {b"ICEBERG:type": b"uuid"}

    if name == "FIXED":
        if envelope.take("("):
            width = envelope.unsigned_integer()
            envelope.expect(")")
        elif envelope.take("["):
            width = envelope.unsigned_integer()
            envelope.expect("]")
        else:
            raise ValueError("FIXED requires a byte length, e.g. FIXED(16)")
        if width <= 0:
            raise ValueError("FIXED length must be positive")
        return pa.binary(width), {}

    if name == "VARIANT":
        return pa.binary(), {b"ICEBERG:type": b"variant"}

    primitives: dict[str, pa.DataType] = {
        "TINYINT": pa.int32(),
        "BYTE": pa.int32(),
        "SMALLINT": pa.int32(),
        "SHORT": pa.int32(),
        "INT": pa.int32(),
        "INTEGER": pa.int32(),
        "BIGINT": pa.int64(),
        "LONG": pa.int64(),
        "FLOAT": pa.float32(),
        "REAL": pa.float32(),
        "DOUBLE": pa.float64(),
        "BOOLEAN": pa.bool_(),
        "BOOL": pa.bool_(),
        "STRING": pa.string(),
        "BINARY": pa.binary(),
        "DATE": pa.date32(),
        "TIMESTAMP": pa.timestamp("us", tz="UTC"),
        "TIMESTAMP_LTZ": pa.timestamp("us", tz="UTC"),
        "TIMESTAMP_NTZ": pa.timestamp("us"),
        "TIMESTAMP_NS": pa.timestamp("ns", tz="UTC"),
        "TIMESTAMP_NTZ_NS": pa.timestamp("ns"),
    }
    if name not in primitives:
        raise NotImplementedError(f"Unsupported Spark SQL type {token.text!r}")
    return primitives[name], {}


def parse_column_defs_arrow(envelope: _Envelope) -> pa.Schema:
    """Parse CREATE TABLE (col type [NOT NULL] [COMMENT '...'], ...) into an Arrow schema with metadata."""
    envelope.expect("(")
    fields: list[pa.Field] = []
    seen: set[str] = set()
    while True:
        col_name = envelope.identifier()
        if col_name in seen:
            raise ValueError(f"Duplicate column {col_name!r} in CREATE TABLE")
        seen.add(col_name)
        col_type, col_meta = parse_spark_type_to_arrow(envelope)
        nullable = True
        if envelope.take("NOT"):
            envelope.expect("NULL")
            nullable = False
        elif envelope.take("NULL"):
            nullable = True
        meta = dict(col_meta)
        if envelope.take("COMMENT"):
            meta[b"comment"] = envelope.string_literal().encode("utf-8")
        fields.append(pa.field(col_name, col_type, nullable=nullable, metadata=meta or None))
        if not envelope.take(","):
            break
    envelope.expect(")")
    return pa.schema(fields)


def parse_write_ordered_by(envelope: _Envelope) -> list[SortFieldSpec]:
    """Parse [LOCAL|GLOBAL] ORDERED BY col [ASC|DESC] [NULLS FIRST|LAST], ... or UNORDERED."""
    if envelope.take("UNORDERED"):
        return []
    if envelope.take("LOCAL") or envelope.take("GLOBAL"):
        pass
    envelope.expect("ORDERED")
    envelope.expect("BY")
    wrapped = envelope.take("(")
    specs: list[SortFieldSpec] = []
    while True:
        col = envelope.identifier()
        direction: Literal["asc", "desc"] = "asc"
        if envelope.take("ASC"):
            direction = "asc"
        elif envelope.take("DESC"):
            direction = "desc"
        null_order: Literal["nulls-first", "nulls-last"] = "nulls-first" if direction == "asc" else "nulls-last"
        if envelope.take("NULLS"):
            if envelope.take("FIRST"):
                null_order = "nulls-first"
            else:
                envelope.expect("LAST")
                null_order = "nulls-last"
        specs.append(
            {
                "source_column": col,
                "transform": "identity",
                "direction": direction,
                "null_order": null_order,
            }
        )
        if not envelope.take(","):
            break
    if wrapped:
        envelope.expect(")")
    return specs


def _duration_to_ms(amount: int, unit: str) -> int:
    u = unit.upper()
    if u in ("DAY", "DAYS"):
        return amount * 86_400_000
    if u in ("HOUR", "HOURS"):
        return amount * 3_600_000
    if u in ("MINUTE", "MINUTES"):
        return amount * 60_000
    if u in ("SECOND", "SECONDS"):
        return amount * 1_000
    raise ValueError(f"Unsupported retention duration unit {unit!r}")


def _parse_ref_retention(envelope: _Envelope, *, is_branch: bool) -> RefOptions | None:
    opts: RefOptions = {}
    if envelope.take("RETAIN"):
        num = envelope.unsigned_integer()
        unit = envelope.identifier()
        opts["max_ref_age_ms"] = _duration_to_ms(num, unit)
    if is_branch and envelope.take("WITH"):
        envelope.expect("SNAPSHOT")
        envelope.expect("RETENTION")
        first_num = envelope.unsigned_integer()
        first_unit = envelope.identifier().upper()
        if first_unit in ("SNAPSHOT", "SNAPSHOTS"):
            opts["min_snapshots_to_keep"] = first_num
            if envelope.current.kind == "number":
                second_num = envelope.unsigned_integer()
                second_unit = envelope.identifier()
                opts["max_snapshot_age_ms"] = _duration_to_ms(second_num, second_unit)
        else:
            opts["max_snapshot_age_ms"] = _duration_to_ms(first_num, first_unit)
    return opts or None


def try_execute_extended_alter(
    spark: SparkSession,
    envelope: _Envelope,
    identifier: tuple[str, ...],
) -> DataFrame | None:
    """Handle ALTER TABLE ... CREATE/REPLACE/DROP BRANCH/TAG, RENAME TO, WRITE [UN]ORDERED BY."""
    from ...iceberg._catalog import resolve_catalog

    saved = envelope.index
    result = DataFrame(spark, spark.range(0)._frame._transform("project", columns=[]))

    # ALTER TABLE tbl RENAME TO new_tbl
    if envelope.take("RENAME"):
        if envelope.take("TO"):
            dest_parts = envelope.field_path()
            envelope.finish()
            catalog, src_parts = resolve_catalog(spark._session, identifier)
            # Allow unqualified or namespace-qualified rename target within the same catalog.
            if len(dest_parts) >= 3 and dest_parts[0] in spark._session._catalogs:
                dest_cat, dst = resolve_catalog(spark._session, dest_parts)
                if dest_cat is not catalog:
                    raise ValueError("ALTER TABLE RENAME TO cannot move a table across different catalogs")
            elif len(dest_parts) == 2:
                dst = dest_parts
            elif len(dest_parts) == 1:
                dst = (*src_parts[:-1], dest_parts[0])
            else:
                dst = dest_parts
            catalog.rename_table(src_parts, dst)
            return result
        envelope.index = saved
        return None

    # ALTER TABLE tbl WRITE [LOCAL|GLOBAL] ORDERED BY ... | WRITE UNORDERED
    if envelope.take("WRITE"):
        sort_fields = parse_write_ordered_by(envelope)
        envelope.finish()
        catalog, parts = resolve_catalog(spark._session, identifier)
        catalog._write_settings(".".join(parts[:-1]))
        with spark._session._lock:
            head = catalog.inspect(parts)
            catalog.evolve_sort_order(
                parts,
                sort_fields,
                expected_table_uuid=head["uuid"],
                expected_snapshot_id=head["snapshot_id"],
                expected_schema_id=head["schema_id"],
                commit_id=uuid4(),
            )
        return result

    # ALTER TABLE tbl CREATE [OR REPLACE] BRANCH|TAG ... / REPLACE BRANCH|TAG ... / DROP BRANCH|TAG ...
    is_create = envelope.take("CREATE")
    is_replace = False
    is_drop = False
    if is_create:
        if envelope.take("OR"):
            envelope.expect("REPLACE")
            is_replace = True
    elif envelope.take("REPLACE"):
        is_replace = True
    elif envelope.take("DROP"):
        is_drop = True
    else:
        return None

    if envelope.take("BRANCH"):
        ref_kind = "branch"
    elif envelope.take("TAG"):
        ref_kind = "tag"
    else:
        envelope.index = saved
        return None

    if is_drop:
        if_exists = False
        if envelope.take("IF"):
            envelope.expect("EXISTS")
            if_exists = True
        ref_name = envelope.identifier()
        envelope.finish()
        catalog, parts = resolve_catalog(spark._session, identifier)
        catalog._write_settings(".".join(parts[:-1]))
        with spark._session._lock:
            head = catalog.inspect(parts)
            if ref_kind == "branch":
                catalog.drop_branch(parts, ref_name, if_exists=if_exists, expected_table_uuid=head["uuid"])
            else:
                catalog.drop_tag(parts, ref_name, if_exists=if_exists, expected_table_uuid=head["uuid"])
        return result

    if_not_exists = False
    if is_create and not is_replace and envelope.take("IF"):
        envelope.expect("NOT")
        envelope.expect("EXISTS")
        if_not_exists = True
    ref_name = envelope.identifier()
    snap_id: int | None = None
    if envelope.take("AS"):
        envelope.expect("OF")
        envelope.expect("VERSION")
        snap_id = envelope.unsigned_integer()
    ref_opts = _parse_ref_retention(envelope, is_branch=(ref_kind == "branch"))
    envelope.finish()

    catalog, parts = resolve_catalog(spark._session, identifier)
    catalog._write_settings(".".join(parts[:-1]))
    with spark._session._lock:
        head = catalog.inspect(parts)
        target_snap = snap_id if snap_id is not None else head["snapshot_id"]
        if target_snap is None:
            raise ValueError(f"Cannot create {ref_kind} {ref_name!r} on a table with no current snapshot")
        if if_not_exists and ref_name in head["refs"]:
            return result
        if ref_kind == "branch":
            if is_replace and (not is_create or ref_name in head["refs"]):
                catalog.replace_branch(parts, ref_name, target_snap, options=ref_opts, expected_table_uuid=head["uuid"])
            else:
                catalog.create_branch(parts, ref_name, target_snap, options=ref_opts, expected_table_uuid=head["uuid"])
        else:
            max_ref_age = ref_opts.get("max_ref_age_ms") if ref_opts is not None else None
            if is_replace and (not is_create or ref_name in head["refs"]):
                catalog.replace_tag(
                    parts, ref_name, target_snap, max_ref_age_ms=max_ref_age, expected_table_uuid=head["uuid"]
                )
            else:
                catalog.create_tag(
                    parts, ref_name, target_snap, max_ref_age_ms=max_ref_age, expected_table_uuid=head["uuid"]
                )
    return result


def execute_truncate(spark: SparkSession, envelope: _Envelope) -> DataFrame:
    from ...iceberg._catalog import resolve_catalog

    envelope.expect("TABLE")
    identifier = envelope.target(spark)
    envelope.finish()
    catalog, parts = resolve_catalog(spark._session, identifier)
    catalog._write_settings(".".join(parts[:-1]))
    result = DataFrame(spark, spark.range(0)._frame._transform("project", columns=[]))
    with spark._session._lock:
        head = catalog.inspect(parts)
        current_df = spark._session.read.iceberg(identifier)
        empty_arrow = pa.Table.from_batches([], schema=current_df.schema)
        empty_frame = spark._session.createDataFrame(empty_arrow)
        catalog._write(
            empty_frame,
            parts,
            mode="overwrite",
            commit_id=uuid4(),
            expected_table_uuid=head["uuid"],
            expected_snapshot_id=head["snapshot_id"],
            expected_schema_id=head["schema_id"],
            expected_spec_id=head["spec_id"],
            require_expected_snapshot=True,
        )
    return result


def execute_show_extended(spark: SparkSession, envelope: _Envelope) -> DataFrame | None:
    """Handle SHOW TBLPROPERTIES, SHOW PARTITIONS, and SHOW CREATE TABLE."""
    from ...iceberg._catalog import resolve_table_identifier
    from ._iceberg_sql import _format_iceberg_type

    if envelope.take("TBLPROPERTIES"):
        raw_parts = envelope.field_path()
        prop_key: str | None = None
        if envelope.take("("):
            prop_key = envelope.string_literal()
            envelope.expect(")")
        envelope.finish()
        with spark._session._lock:
            alias, parts = resolve_table_identifier(spark._session, raw_parts)
            info = spark._session._catalogs[alias].describe(parts)
            props = info.get("properties")
            prop_map = dict(props) if isinstance(props, dict) else {}
        if prop_key is not None:
            val = prop_map.get(prop_key, f"Table {'.'.join(raw_parts)} does not have property: {prop_key}")
            tbl = pa.table({"key": pa.array([prop_key], pa.string()), "value": pa.array([str(val)], pa.string())})
        else:
            items = sorted(prop_map.items())
            tbl = pa.table(
                {
                    "key": pa.array([k for k, _ in items], pa.string()),
                    "value": pa.array([str(v) for _, v in items], pa.string()),
                }
            )
        return spark.createDataFrame(tbl)

    if envelope.take("PARTITIONS"):
        raw_parts = envelope.field_path()
        envelope.finish()
        with spark._session._lock:
            alias, parts = resolve_table_identifier(spark._session, raw_parts)
            part_tbl = spark._session._catalogs[alias].metadata_table(parts, "partitions")
        return spark.createDataFrame(part_tbl)

    if envelope.take("CREATE"):
        envelope.expect("TABLE")
        raw_parts = envelope.field_path()
        envelope.finish()
        with spark._session._lock:
            alias, parts = resolve_table_identifier(spark._session, raw_parts)
            info = spark._session._catalogs[alias].describe(parts)
        cols = []
        for fld in info["fields"]:
            null_str = " NOT NULL" if fld.get("required") else ""
            doc = fld.get("doc")
            doc_str = f" COMMENT '{str(doc).replace(chr(39), chr(39) * 2)}'" if doc else ""
            cols.append(f"  `{fld['name']}` {_format_iceberg_type(fld['type'])}{null_str}{doc_str}")
        stmt = f"CREATE TABLE {alias}.{'.'.join(parts)} (\n" + ",\n".join(cols) + "\n)\nUSING iceberg"
        pfields = info.get("partition_fields")
        if isinstance(pfields, (list, tuple)) and pfields:
            terms = []
            for pf in pfields:
                t = str(pf["transform"])
                src = str(pf.get("source_column") or pf["name"])
                if t == "identity":
                    terms.append(src)
                elif t in ("year", "month", "day", "hour"):
                    terms.append(f"{t}s({src})")
                elif t.startswith(("bucket[", "truncate[")) and t.endswith("]"):
                    fn, width = t[:-1].split("[", 1)
                    terms.append(f"{fn}({width}, {src})")
                else:
                    terms.append(src)
            stmt += f"\nPARTITIONED BY ({', '.join(terms)})"
        props = dict(info.get("properties") or {}) if isinstance(info.get("properties"), dict) else {}
        props.setdefault("format-version", str(info["format_version"]))
        prop_str = ", ".join(f"'{k}' = '{v}'" for k, v in sorted(props.items()))
        stmt += f"\nTBLPROPERTIES ({prop_str})"
        return spark.createDataFrame(pa.table({"createtab_stmt": pa.array([stmt], pa.string())}))

    return None


def execute_describe_namespace(spark: SparkSession, envelope: _Envelope) -> DataFrame:
    from ._iceberg_sql import _resolve_namespace_target

    extended = envelope.take("EXTENDED")
    raw_parts = envelope.field_path()
    envelope.finish()
    with spark._session._lock:
        alias, ns_parts = _resolve_namespace_target(spark, raw_parts)
        cat = spark._session._catalogs[alias]
        if not cat.namespace_exists(ns_parts):
            raise KeyError(f"Namespace {'.'.join(ns_parts)!r} does not exist in catalog {alias!r}")
        rows = [
            ("Catalog Name", alias),
            ("Namespace Name", ".".join(ns_parts)),
        ]
        if extended:
            rows.append(("Properties", "{}"))
    return spark.createDataFrame(
        pa.table(
            {
                "info_name": pa.array([r[0] for r in rows], pa.string()),
                "info_value": pa.array([r[1] for r in rows], pa.string()),
            }
        )
    )


def execute_optimize(spark: SparkSession, envelope: _Envelope) -> DataFrame:
    from ...iceberg._catalog import resolve_catalog

    identifier = envelope.target(spark)
    envelope.finish()
    catalog, parts = resolve_catalog(spark._session, identifier)
    return _run_compaction_procedure(spark, catalog, parts)


def _run_compaction_procedure(
    spark: SparkSession, catalog: NativeCatalog, parts: tuple[str, ...], *, target_file_size: int = 128 << 20
) -> DataFrame:
    head = catalog.inspect(parts)
    receipt = catalog.compact(
        parts,
        expected_table_uuid=head["uuid"],
        expected_snapshot_id=head["snapshot_id"],
        expected_schema_id=head["schema_id"],
        commit_id=uuid4(),
        small_file_bytes=target_file_size,
        options=dict(spark._session._options),
    )
    return spark.createDataFrame(
        pa.table(
            {
                "rewritten_data_files_count": pa.array([receipt.input_files or 0], pa.int64()),
                "added_data_files_count": pa.array([receipt.output_files or 0], pa.int64()),
                "rewritten_rows_count": pa.array([receipt.rows], pa.int64()),
            }
        )
    )


def _parse_call_arg_value(envelope: _Envelope) -> object:
    tok = envelope.current
    if tok.kind == "string":
        return envelope.string_literal()
    if tok.kind == "word" and tok.text.upper() == "TIMESTAMP":
        envelope.index += 1
        return ("timestamp", _parse_iso_to_ms(envelope.string_literal()))
    if tok.kind == "word" and tok.text.upper() == "NULL":
        envelope.index += 1
        return None
    if tok.kind == "word" and tok.text.upper() in ("TRUE", "FALSE"):
        envelope.index += 1
        return tok.text.upper() == "TRUE"
    if tok.kind == "symbol" and tok.text in ("+", "-"):
        sign = -1 if tok.text == "-" else 1
        envelope.index += 1
        return sign * envelope.unsigned_integer()
    if tok.kind == "number":
        envelope.index += 1
        return int(tok.text) if tok.text.isdigit() else float(tok.text)
    raise ValueError(f"Unsupported CALL argument literal at SQL offset {tok.offset}")


def execute_call(spark: SparkSession, envelope: _Envelope) -> DataFrame:
    """Execute CALL [catalog.]system.<procedure>(arg => val, ...) Iceberg stored procedures."""
    from ...iceberg._catalog import resolve_catalog

    proc_parts = envelope.field_path()
    if len(proc_parts) == 3 and proc_parts[1].lower() == "system":
        catalog_alias: str | None = proc_parts[0]
        proc_name = proc_parts[2].lower()
    elif len(proc_parts) == 2 and proc_parts[0].lower() == "system":
        catalog_alias = spark._current_catalog
        proc_name = proc_parts[1].lower()
    else:
        raise NotImplementedError(f"Unsupported CALL procedure {'.'.join(proc_parts)!r}; expected [cat.]system.<proc>")

    envelope.expect("(")
    pos_args: list[object] = []
    kw_args: dict[str, object] = {}
    if not (envelope.current.kind == "symbol" and envelope.current.text == ")"):
        while True:
            if (
                envelope.current.kind == "word"
                and envelope.index + 1 < len(envelope.tokens)
                and envelope.tokens[envelope.index + 1].kind == "symbol"
                and envelope.tokens[envelope.index + 1].text == "=>"
            ):
                arg_name = envelope.identifier().lower()
                envelope.expect("=>")
                kw_args[arg_name] = _parse_call_arg_value(envelope)
            else:
                pos_args.append(_parse_call_arg_value(envelope))
            if not envelope.take(","):
                break
    envelope.expect(")")
    envelope.finish()

    def _get(name: str, pos_idx: int, default: object = None) -> object:
        if name in kw_args:
            return kw_args[name]
        if pos_idx < len(pos_args):
            return pos_args[pos_idx]
        return default

    def _resolve_tbl(raw_tbl: object) -> tuple[NativeCatalog, tuple[str, ...]]:
        if not isinstance(raw_tbl, str) or not raw_tbl.strip():
            raise ValueError(f"Procedure {proc_name} requires a table name string")
        raw_parts = tuple(p.strip().strip("`") for p in raw_tbl.strip().split("."))
        if catalog_alias is not None and raw_parts[0] not in spark._session._catalogs:
            return resolve_catalog(spark._session, (catalog_alias, *raw_parts))
        return resolve_catalog(spark._session, raw_parts)

    def _to_ms(val: object) -> int:
        if isinstance(val, tuple) and len(val) == 2 and val[0] == "timestamp":
            return int(val[1])
        if isinstance(val, int):
            return val
        if isinstance(val, str):
            return _parse_iso_to_ms(val)
        raise ValueError(f"Expected a timestamp string or epoch ms integer, got {val!r}")

    def _to_int(val: object, name: str) -> int:
        if isinstance(val, bool) or not isinstance(val, (int, str)):
            raise ValueError(f"Procedure {proc_name} requires an integer for {name}")
        return int(val)

    if proc_name == "cache_stats":
        stats = spark.cache_stats()
        return spark.createDataFrame(
            pa.table(
                {
                    "enabled": pa.array([bool(stats["enabled"])], pa.bool_()),
                    "ram_entries": pa.array([int(stats["ramEntries"])], pa.int64()),
                    "ram_bytes": pa.array([int(stats["ramBytes"])], pa.int64()),
                    "max_ram_bytes": pa.array([int(stats["maxRamBytes"])], pa.int64()),
                    "disk_entries": pa.array([int(stats["diskEntries"])], pa.int64()),
                    "disk_bytes": pa.array([int(stats["diskBytes"])], pa.int64()),
                    "max_disk_bytes": pa.array([int(stats["maxDiskBytes"])], pa.int64()),
                    "ram_hits": pa.array([int(stats["ramHits"])], pa.int64()),
                    "disk_hits": pa.array([int(stats["diskHits"])], pa.int64()),
                    "misses": pa.array([int(stats["misses"])], pa.int64()),
                    "evictions": pa.array([int(stats["evictions"])], pa.int64()),
                    "bytes_from_ram": pa.array([int(stats["bytesFromRam"])], pa.int64()),
                    "bytes_from_disk": pa.array([int(stats["bytesFromDisk"])], pa.int64()),
                    "bytes_from_s3": pa.array([int(stats["bytesFromS3"])], pa.int64()),
                    "s3_head_requests": pa.array([int(stats["s3HeadRequests"])], pa.int64()),
                    "s3_get_requests": pa.array([int(stats["s3GetRequests"])], pa.int64()),
                    "catalog_requests": pa.array([int(stats["catalogRequests"])], pa.int64()),
                }
            )
        )

    if proc_name == "rewrite_data_files":
        cat, parts = _resolve_tbl(_get("table", 0))
        return _run_compaction_procedure(spark, cat, parts)

    if proc_name == "expire_snapshots":
        cat, parts = _resolve_tbl(_get("table", 0))
        older_raw = _get("older_than", 1)
        older_ms = _to_ms(older_raw) if older_raw is not None else int(time.time() * 1000)
        retain_last = _to_int(_get("retain_last", 2, 1), "retain_last")
        res = cat.expire_snapshots(parts, older_than_ms=older_ms, retain_last=retain_last, dry_run=False)
        return spark.createDataFrame(
            pa.table(
                {
                    "deleted_data_files_count": pa.array([int(res["deletedDataFiles"])], pa.int64()),
                    "deleted_delete_files_count": pa.array([int(res["deletedDeleteFiles"])], pa.int64()),
                    "deleted_manifest_files_count": pa.array([int(res["deletedManifestFiles"])], pa.int64()),
                    "expired_snapshots_count": pa.array([int(res["expiredSnapshotCount"])], pa.int64()),
                }
            )
        )

    if proc_name == "remove_orphan_files":
        cat, parts = _resolve_tbl(_get("table", 0))
        older_raw = _get("older_than", 1)
        older_ms = _to_ms(older_raw) if older_raw is not None else int((time.time() - 86400 * 3) * 1000)
        dry_run = bool(_get("dry_run", 2, False))
        res = cat.remove_orphan_files(parts, older_than_ms=older_ms, dry_run=dry_run)
        candidates = res["plan"]["candidateOrphans"]
        return spark.createDataFrame(
            pa.table({"orphan_file_location": pa.array([str(c["filePath"]) for c in candidates], pa.string())})
        )

    if proc_name == "rollback_to_snapshot":
        cat, parts = _resolve_tbl(_get("table", 0))
        snap_id = _to_int(_get("snapshot_id", 1), "snapshot_id")
        head = cat.inspect(parts)
        prev = head["snapshot_id"]
        rec = cat.rollback_to_snapshot(parts, snap_id, expected_table_uuid=head["uuid"])
        return spark.createDataFrame(
            pa.table(
                {
                    "previous_snapshot_id": pa.array([prev], pa.int64()),
                    "current_snapshot_id": pa.array([rec.snapshot_id], pa.int64()),
                }
            )
        )

    if proc_name == "rollback_to_timestamp":
        cat, parts = _resolve_tbl(_get("table", 0))
        ts_ms = _to_ms(_get("timestamp", 1))
        head = cat.inspect(parts)
        prev = head["snapshot_id"]
        rec = cat.rollback_to_timestamp(parts, ts_ms, expected_table_uuid=head["uuid"])
        return spark.createDataFrame(
            pa.table(
                {
                    "previous_snapshot_id": pa.array([prev], pa.int64()),
                    "current_snapshot_id": pa.array([rec.snapshot_id], pa.int64()),
                }
            )
        )

    if proc_name == "set_current_snapshot":
        cat, parts = _resolve_tbl(_get("table", 0))
        head = cat.inspect(parts)
        prev = head["snapshot_id"]
        snap_arg = _get("snapshot_id", 1)
        ref_arg = _get("ref", 2)
        if snap_arg is not None:
            target_snap = _to_int(snap_arg, "snapshot_id")
        elif isinstance(ref_arg, str):
            if ref_arg not in head["refs"]:
                raise KeyError(f"Unknown Iceberg ref {ref_arg!r}")
            target_snap = int(head["refs"][ref_arg].snapshot_id)
        else:
            raise ValueError("set_current_snapshot requires snapshot_id or ref")
        rec = cat.rollback_to_snapshot(parts, target_snap, require_ancestor=False, expected_table_uuid=head["uuid"])
        return spark.createDataFrame(
            pa.table(
                {
                    "previous_snapshot_id": pa.array([prev], pa.int64()),
                    "current_snapshot_id": pa.array([rec.snapshot_id], pa.int64()),
                }
            )
        )

    if proc_name == "cherrypick_snapshot":
        cat, parts = _resolve_tbl(_get("table", 0))
        snap_id = _to_int(_get("snapshot_id", 1), "snapshot_id")
        head = cat.inspect(parts)
        rec = cat.cherry_pick(parts, snap_id, expected_table_uuid=head["uuid"])
        return spark.createDataFrame(
            pa.table(
                {
                    "source_snapshot_id": pa.array([snap_id], pa.int64()),
                    "current_snapshot_id": pa.array([rec.snapshot_id], pa.int64()),
                }
            )
        )

    if proc_name == "fast_forward":
        cat, parts = _resolve_tbl(_get("table", 0))
        from_br = str(_get("branch", 1))
        to_br = str(_get("to", 2))
        head = cat.inspect(parts)
        prev_ref = head["refs"].get(from_br)
        prev = prev_ref.snapshot_id if prev_ref is not None else None
        rec = cat.fast_forward(parts, from_br, to_br, expected_table_uuid=head["uuid"])
        return spark.createDataFrame(
            pa.table(
                {
                    "branch_updated": pa.array([from_br], pa.string()),
                    "previous_ref": pa.array([prev], pa.int64()),
                    "updated_ref": pa.array([rec.snapshot_id], pa.int64()),
                }
            )
        )

    if proc_name == "ancestors_of":
        cat, parts = _resolve_tbl(_get("table", 0))
        snaps = cat.metadata_table(parts, "snapshots").to_pylist()
        by_id = {int(s["snapshot_id"]): s for s in snaps}
        start_arg = _get("snapshot_id", 1)
        cursor: int | None = (
            _to_int(start_arg, "snapshot_id") if start_arg is not None else cat.inspect(parts)["snapshot_id"]
        )
        ids: list[int] = []
        ts_list: list[object] = []
        seen: set[int] = set()
        while cursor is not None and cursor not in seen and cursor in by_id:
            seen.add(cursor)
            row = by_id[cursor]
            ids.append(cursor)
            ts_list.append(row.get("committed_at"))
            parent = row.get("parent_id")
            cursor = int(parent) if parent is not None else None
        return spark.createDataFrame(
            pa.table({"snapshot_id": pa.array(ids, pa.int64()), "timestamp": pa.array(ts_list)})
        )

    raise NotImplementedError(f"Unsupported Iceberg system procedure {proc_name!r}")
