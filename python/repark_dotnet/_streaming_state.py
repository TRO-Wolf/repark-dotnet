"""Event-time watermarks, compact algebraic state, and Iceberg MERGE helpers for Structured Streaming."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import pyarrow as pa

from . import functions as F
from ._job_checkpoint import arrow_rows
from .dataframe import DataFrame, _arrow_cast_name

if TYPE_CHECKING:
    from .session import Session

_MICROSECONDS_PER_DAY = 86_400_000_000
_ALGEBRAIC_FNS = frozenset({"count", "sum", "avg", "min", "max"})
_POST_AGG_OPS = frozenset({"project", "withColumn", "drop", "filter", "sort", "limit", "renameColumns"})
_UNSUPPORTED_PRE_AGG_OPS = frozenset({"aggregate", "maskedAggregate", "distinct", "limit", "slice", "withRowIndex"})
_MAX_MERGE_KEYS = 8


@dataclass(frozen=True)
class WatermarkSpec:
    event_time: str
    delay_us: int


@dataclass(frozen=True)
class StatefulAggPlan:
    pre_agg_plan: dict[str, Any]
    keys: tuple[str, ...]
    metrics: tuple[dict[str, Any], ...]
    post_agg_ops: tuple[dict[str, Any], ...]
    window_col: str | None
    algebraic: bool
    pre_agg_schema: pa.Schema


def extract_watermark(plan: Mapping[str, Any]) -> WatermarkSpec | None:
    """Locate a single withWatermark operator anywhere in the streaming plan."""
    found: list[WatermarkSpec] = []
    stack: list[Mapping[str, Any]] = [plan]
    seen: set[int] = set()
    while stack:
        node = stack.pop()
        ident = id(node)
        if ident in seen:
            continue
        seen.add(ident)
        op = node.get("op")
        if op == "withWatermark":
            found.append(WatermarkSpec(str(node["eventTime"]), int(node["delayThresholdUs"])))
        for key in ("input", "left", "right", "subquery", "scalarSubquery", "existsSubquery", "inSubquery"):
            child = node.get(key)
            if isinstance(child, Mapping):
                stack.append(child)
        if op == "sql" and isinstance(node.get("views"), Mapping):
            for view in node["views"].values():
                if isinstance(view, Mapping):
                    stack.append(view)
    if len(found) > 1:
        raise ValueError("Only one withWatermark operator is supported per streaming query")
    return found[0] if found else None


def plan_has_aggregate(plan: Mapping[str, Any], session: Session | None = None) -> bool:
    """Return True if the plan contains any aggregation operator above a stream source."""
    stack: list[Mapping[str, Any]] = [plan]
    seen: set[int] = set()
    while stack:
        node = stack.pop()
        ident = id(node)
        if ident in seen:
            continue
        seen.add(ident)
        op = node.get("op")
        if op == "aggregate":
            return True
        if op == "sql" and session is not None and isinstance(node.get("text"), str):
            try:
                parsed = session._parse_sql(node["text"])
                if plan_has_aggregate(parsed, None):
                    return True
            except Exception:
                pass
            views = node.get("views")
            if isinstance(views, Mapping):
                for view in views.values():
                    if isinstance(view, Mapping):
                        stack.append(view)
            continue
        for key in ("input", "left", "right"):
            child = node.get(key)
            if isinstance(child, Mapping):
                stack.append(child)
    return False


def _is_window_expr_on(expr: Mapping[str, Any], event_time_names: set[str]) -> bool:
    op = expr.get("op")
    if op == "timeWindow":
        arg = expr.get("arg")
        return isinstance(arg, Mapping) and arg.get("col") in event_time_names
    if op == "explode":
        inner = expr.get("arg")
        if isinstance(inner, Mapping) and inner.get("op") == "timeWindows":
            arg = inner.get("arg")
            return isinstance(arg, Mapping) and arg.get("col") in event_time_names
    return False


def _contains_window_expr(value: object) -> bool:
    if isinstance(value, list):
        return any(_contains_window_expr(item) for item in value)
    if not isinstance(value, Mapping):
        return False
    if "window" in value:
        return True
    return any(_contains_window_expr(v) for v in value.values())


def _has_stream_leaf(plan: Mapping[str, Any]) -> bool:
    stack: list[Mapping[str, Any]] = [plan]
    seen: set[int] = set()
    while stack:
        node = stack.pop()
        ident = id(node)
        if ident in seen:
            continue
        seen.add(ident)
        op = node.get("op")
        if op == "streamSource":
            return True
        for key in ("input", "left", "right", "subquery", "scalarSubquery", "existsSubquery", "inSubquery"):
            child = node.get(key)
            if isinstance(child, Mapping):
                stack.append(child)
        if op == "sql" and isinstance(node.get("views"), Mapping):
            for view in node["views"].values():
                if isinstance(view, Mapping):
                    stack.append(view)
    return False


def _has_unsupported_pre_agg_ops(plan: Mapping[str, Any], session: Session | None = None) -> bool:
    """Return True if the streaming lineage below an aggregate contains stateful/order-dependent ops."""
    stack: list[Mapping[str, Any]] = [plan]
    seen: set[int] = set()
    while stack:
        node = stack.pop()
        ident = id(node)
        if ident in seen:
            continue
        seen.add(ident)
        if not _has_stream_leaf(node):
            continue
        op = node.get("op")
        if op in _UNSUPPORTED_PRE_AGG_OPS:
            return True
        if op in ("project", "withColumn", "filter"):
            for expr_key in ("columns", "expr", "predicate"):
                if expr_key in node and _contains_window_expr(node[expr_key]):
                    return True
        if op == "sql":
            text = node.get("text")
            if session is not None and isinstance(text, str):
                try:
                    parsed = session._parse_sql(text)
                except Exception:
                    return True
                # Check parsed SQL AST conservatively whenever any view is a stream.
                sql_stack: list[Mapping[str, Any]] = [parsed]
                sql_seen: set[int] = set()
                while sql_stack:
                    sn = sql_stack.pop()
                    sid = id(sn)
                    if sid in sql_seen:
                        continue
                    sql_seen.add(sid)
                    sop = sn.get("op")
                    if sop in _UNSUPPORTED_PRE_AGG_OPS:
                        return True
                    for ek in ("columns", "expr", "predicate", "having", "where"):
                        if ek in sn and _contains_window_expr(sn[ek]):
                            return True
                    for ck in ("input", "left", "right", "subquery", "scalarSubquery", "existsSubquery", "inSubquery"):
                        sc = sn.get(ck)
                        if isinstance(sc, Mapping):
                            sql_stack.append(sc)
            views = node.get("views")
            if isinstance(views, Mapping):
                for view in views.values():
                    if isinstance(view, Mapping):
                        stack.append(view)
            continue
        for key in ("input", "left", "right"):
            child = node.get(key)
            if isinstance(child, Mapping):
                stack.append(child)
    return False


def _find_time_window_col(
    pre_agg_plan: Mapping[str, Any], agg_keys: Sequence[str], event_time: str, session: Session
) -> str | None:
    """Detect if any grouping key is a timeWindow/timeWindows struct derived from event_time."""
    chain: list[Mapping[str, Any]] = []
    cur: Mapping[str, Any] | None = pre_agg_plan
    while isinstance(cur, Mapping):
        chain.append(cur)
        op = cur.get("op")
        if op == "streamSource":
            break
        nxt = cur.get("input")
        cur = nxt if isinstance(nxt, Mapping) else None
    chain.reverse()

    event_cols: set[str] = {event_time}
    window_cols: set[str] = set()
    for node in chain:
        op = node.get("op")
        if op == "withWatermark":
            ev_name = node.get("eventTime")
            if isinstance(ev_name, str):
                event_cols.add(ev_name)
        elif op == "withColumn":
            name = str(node["name"])
            expr = node.get("expr")
            if isinstance(expr, Mapping):
                if _is_window_expr_on(expr, event_cols):
                    window_cols.add(name)
                    event_cols.discard(name)
                elif set(expr) == {"col"} and expr["col"] in window_cols:
                    window_cols.add(name)
                    event_cols.discard(name)
                elif set(expr) == {"col"} and expr["col"] in event_cols:
                    event_cols.add(name)
                    window_cols.discard(name)
                else:
                    window_cols.discard(name)
                    event_cols.discard(name)
        elif op == "project" and isinstance(node.get("columns"), list):
            next_win: set[str] = set()
            next_ev: set[str] = set()
            for item in node["columns"]:
                if not isinstance(item, Mapping):
                    continue
                name = str(item.get("name", ""))
                expr = item.get("expr")
                if not isinstance(expr, Mapping):
                    continue
                if _is_window_expr_on(expr, event_cols):
                    aliases = expr.get("aliases")
                    out_name = str(aliases[0]) if isinstance(aliases, list) and aliases else name
                    next_win.add(out_name)
                elif set(expr) == {"col"}:
                    src = str(expr["col"])
                    if src in window_cols:
                        next_win.add(name)
                    if src in event_cols:
                        next_ev.add(name)
            window_cols = next_win
            event_cols = next_ev
        elif op == "drop" and isinstance(node.get("columns"), list):
            for dropped in node["columns"]:
                window_cols.discard(str(dropped))
                event_cols.discard(str(dropped))
        elif op == "renameColumns" and isinstance(node.get("names"), list):
            child = node.get("input")
            new_names = [str(n) for n in node["names"]]
            if isinstance(child, dict):
                old_names = DataFrame(session, child).schema.names
                if len(old_names) == len(new_names):
                    mapping = dict(zip(old_names, new_names, strict=True))
                    window_cols = {mapping[c] for c in window_cols if c in mapping}
                    event_cols = {mapping[c] for c in event_cols if c in mapping}
                else:
                    window_cols.clear()
                    event_cols.clear()
            else:
                window_cols.clear()
                event_cols.clear()

    for key in agg_keys:
        if key in window_cols:
            return key
    return None


def extract_stateful_agg(
    plan: dict[str, Any], session: Session, watermark: WatermarkSpec | None
) -> StatefulAggPlan | None:
    """Decompose a top-level (or post-op-wrapped) aggregate plan for incremental stateful execution."""
    post_ops: list[dict[str, Any]] = []
    cur: dict[str, Any] = plan
    while cur.get("op") in _POST_AGG_OPS and isinstance(cur.get("input"), dict):
        post_op = {k: v for k, v in cur.items() if k != "input"}
        if _contains_window_expr(post_op):
            return None
        post_ops.append(post_op)
        cur = cast(dict[str, Any], cur["input"])
    if cur.get("op") != "aggregate":
        return None
    pre_agg_plan = cast(dict[str, Any], cur["input"])
    if _has_unsupported_pre_agg_ops(pre_agg_plan, session):
        return None
    keys = tuple(str(k) for k in cur["keys"])
    metrics = tuple(dict(m) for m in cur["metrics"])
    post_ops.reverse()
    pre_agg_schema = DataFrame(session, pre_agg_plan).schema
    window_col = _find_time_window_col(pre_agg_plan, keys, watermark.event_time, session) if watermark else None

    algebraic = True
    for m in metrics:
        fn = str(m.get("fn", ""))
        if fn not in _ALGEBRAIC_FNS or "expr" in m or "orderExpr" in m or "orderBy" in m:
            algebraic = False
            break
        col_name = m.get("column")
        if fn != "count" and not isinstance(col_name, str):
            algebraic = False
            break
        if fn == "avg":
            if not isinstance(col_name, str) or pa.types.is_decimal(pre_agg_schema.field(col_name).type):
                algebraic = False
                break

    return StatefulAggPlan(
        pre_agg_plan=pre_agg_plan,
        keys=keys,
        metrics=metrics,
        post_agg_ops=tuple(post_ops),
        window_col=window_col,
        algebraic=algebraic,
        pre_agg_schema=pre_agg_schema,
    )


def _timestamp_literal_expr(micros: int, field_type: pa.DataType) -> dict[str, Any]:
    if pa.types.is_date32(field_type):
        days = micros // _MICROSECONDS_PER_DAY
        return {"lit": {"type": "date32", "days": days}}
    if pa.types.is_timestamp(field_type):
        tz = field_type.tz or ""
        return {"lit": {"type": "timestamp", "unit": "us", "timezone": tz, "value": micros}}
    raise TypeError(f"Unsupported eventTime type for watermark filter: {field_type}")


def substitute_watermark(
    plan: dict[str, Any],
    cutoff_us: int | None,
    field_type: pa.DataType | None,
    *,
    drop_null_event_time: bool = True,
) -> dict[str, Any]:
    """Lower every withWatermark node to a native C# filter (or transparent passthrough when cutoff is None)."""
    memo: dict[int, dict[str, Any]] = {}

    def visit(node: dict[str, Any]) -> dict[str, Any]:
        ident = id(node)
        if ident in memo:
            return memo[ident]
        op = node.get("op")
        if op == "withWatermark":
            child = visit(cast(dict[str, Any], node["input"]))
            event_col = str(node["eventTime"])
            if cutoff_us is None:
                if not drop_null_event_time:
                    memo[ident] = child
                    return child
                not_null: dict[str, Any] = {
                    "op": "filter",
                    "input": child,
                    "predicate": {"op": "isnotnull", "arg": {"col": event_col}},
                }
                memo[ident] = not_null
                return not_null
            assert field_type is not None
            filtered: dict[str, Any] = {
                "op": "filter",
                "input": child,
                "predicate": {
                    "op": "gt",
                    "left": {"col": event_col},
                    "right": _timestamp_literal_expr(cutoff_us, field_type),
                },
            }
            memo[ident] = filtered
            return filtered
        changed = False
        out: dict[str, Any] = dict(node)
        for key in ("input", "left", "right", "subquery", "scalarSubquery", "existsSubquery", "inSubquery"):
            if key in node and isinstance(node[key], dict):
                replaced = visit(node[key])
                if replaced is not node[key]:
                    out[key] = replaced
                    changed = True
        if op == "sql" and isinstance(node.get("views"), dict):
            new_views: dict[str, dict[str, Any]] = {}
            views_changed = False
            for name, view in node["views"].items():
                replaced = visit(view)
                new_views[name] = replaced
                if replaced is not view:
                    views_changed = True
            if views_changed:
                out["views"] = new_views
                changed = True
        result = out if changed else node
        memo[ident] = result
        return result

    return visit(plan)


def replace_watermark(plan: dict[str, Any], replacement: dict[str, Any]) -> dict[str, Any]:
    """Replace every withWatermark node in plan with a concrete replacement plan."""
    memo: dict[int, dict[str, Any]] = {}

    def visit(node: dict[str, Any]) -> dict[str, Any]:
        ident = id(node)
        if ident in memo:
            return memo[ident]
        op = node.get("op")
        if op == "withWatermark":
            memo[ident] = replacement
            return replacement
        changed = False
        out: dict[str, Any] = dict(node)
        for key in ("input", "left", "right", "subquery", "scalarSubquery", "existsSubquery", "inSubquery"):
            if key in node and isinstance(node[key], dict):
                replaced = visit(node[key])
                if replaced is not node[key]:
                    out[key] = replaced
                    changed = True
        if op == "sql" and isinstance(node.get("views"), dict):
            new_views: dict[str, dict[str, Any]] = {}
            views_changed = False
            for name, view in node["views"].items():
                replaced = visit(view)
                new_views[name] = replaced
                if replaced is not view:
                    views_changed = True
            if views_changed:
                out["views"] = new_views
                changed = True
        result = out if changed else node
        memo[ident] = result
        return result

    return visit(plan)


def filter_windowed_pre_agg(
    concrete_pre_agg_plan: dict[str, Any],
    agg_plan: StatefulAggPlan,
    effective_watermark_us: int | None,
    *,
    has_watermark: bool,
) -> dict[str, Any]:
    """Apply Spark watermark-on-window-end late-data filtering (and non-null window filter) after windowing."""
    window_col = agg_plan.window_col
    if not has_watermark or window_col is None:
        return concrete_pre_agg_plan
    not_null_pred: dict[str, Any] = {"op": "isnotnull", "arg": {"col": window_col}}
    if effective_watermark_us is None:
        return {"op": "filter", "input": concrete_pre_agg_plan, "predicate": not_null_pred}
    win_type = agg_plan.pre_agg_schema.field(window_col).type
    assert pa.types.is_struct(win_type)
    end_type = win_type.field("end").type
    win_end_expr: dict[str, Any] = {"op": "getField", "arg": {"col": window_col}, "field": "end"}
    late_pred: dict[str, Any] = {
        "op": "and",
        "left": not_null_pred,
        "right": {"op": "gt", "left": win_end_expr, "right": _timestamp_literal_expr(effective_watermark_us, end_type)},
    }
    return {"op": "filter", "input": concrete_pre_agg_plan, "predicate": late_pred}


def pre_watermark_plan(plan: dict[str, Any]) -> dict[str, Any]:
    """Return the upstream plan node immediately below withWatermark."""
    stack: list[dict[str, Any]] = [plan]
    seen: set[int] = set()
    while stack:
        node = stack.pop()
        ident = id(node)
        if ident in seen:
            continue
        seen.add(ident)
        if node.get("op") == "withWatermark":
            return cast(dict[str, Any], node["input"])
        for key in ("input", "left", "right"):
            child = node.get(key)
            if isinstance(child, dict):
                stack.append(child)
        if node.get("op") == "sql" and isinstance(node.get("views"), dict):
            for view in node["views"].values():
                if isinstance(view, dict):
                    stack.append(view)
    raise ValueError("Plan does not contain a withWatermark operator")


def _arrow_scalar_to_us(value: object, dtype: pa.DataType) -> int | None:
    if value is None:
        return None
    if pa.types.is_date32(dtype):
        assert isinstance(value, date)
        delta = value - date(1970, 1, 1)
        return delta.days * _MICROSECONDS_PER_DAY
    if pa.types.is_timestamp(dtype):
        if isinstance(value, int):
            if dtype.unit == "s":
                return value * 1_000_000
            if dtype.unit == "ms":
                return value * 1_000
            if dtype.unit == "us":
                return value
            return value // 1_000
        assert isinstance(value, datetime)
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        delta = dt - datetime(1970, 1, 1, tzinfo=timezone.utc)
        return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
    raise TypeError(f"Unsupported eventTime type: {dtype}")


def compute_max_event_time_us(
    session: Session,
    concrete_pre_wm_plan: dict[str, Any],
    event_time_col: str,
) -> tuple[int | None, pa.DataType]:
    """Compute the maximum event-time value (in epoch microseconds) on a batch entirely in C#."""
    frame = DataFrame(session, concrete_pre_wm_plan)
    field_type = frame.schema.field(event_time_col).type
    agg_table = frame.agg(F.max(event_time_col).alias("__wm_max")).toArrow()
    if agg_table.num_rows == 0:
        return None, field_type
    col_arr = agg_table.column(0)
    if col_arr[0].as_py() is None:
        return None, field_type
    if pa.types.is_timestamp(field_type):
        raw_int = col_arr.cast(pa.int64())[0].as_py()
        return _arrow_scalar_to_us(raw_int, field_type), field_type
    return _arrow_scalar_to_us(col_arr[0].as_py(), field_type), field_type


def stage_and_count(
    session: Session,
    frame: DataFrame,
    *,
    non_null_columns: Sequence[str] = (),
) -> tuple[DataFrame, int]:
    """Stream a DataFrame into a staged Arrow file once, returning (staged_frame, row_count)."""
    rows = 0
    with frame.iter_batches() as batches:
        schema = batches.schema
        checked_cols: list[tuple[str, int]] = []
        for col_name in non_null_columns:
            idx = schema.get_field_index(col_name)
            if idx < 0:
                raise ValueError(f"Iceberg streaming mergeKeys column not found in output schema: {col_name!r}")
            checked_cols.append((col_name, idx))

        def counting() -> Iterator[pa.RecordBatch]:
            nonlocal rows
            for batch in batches:
                for col_name, idx in checked_cols:
                    if batch.column(idx).null_count > 0:
                        raise ValueError(
                            f"Iceberg streaming MERGE cannot upsert rows with NULL in mergeKeys column {col_name!r}; "
                            "filter or coalesce NULL merge key values before writing"
                        )
                rows += batch.num_rows
                yield batch

        staged = session._stage(schema, counting())
    return staged, rows


def _apply_post_agg_ops(frame: DataFrame, post_ops: tuple[dict[str, Any], ...]) -> DataFrame:
    plan = frame._plan
    for op in post_ops:
        plan = {**op, "input": plan}
    return DataFrame(frame._session, plan)


def _state_decimal_cast_type(metric: dict[str, Any], pre_agg_schema: pa.Schema) -> str | None:
    if metric.get("fn") != "sum":
        return None
    col_name = metric.get("column")
    if not isinstance(col_name, str):
        return None
    dtype = pre_agg_schema.field(col_name).type
    if pa.types.is_decimal128(dtype):
        return f"decimal({min(38, dtype.precision + 10)},{dtype.scale})"
    return None


def execute_algebraic_stateful_batch(
    session: Session,
    agg_plan: StatefulAggPlan,
    concrete_pre_agg_plan: dict[str, Any],
    *,
    prev_state_path: Path | None,
    output_mode: str,
    effective_watermark_us: int | None = None,
    next_watermark_us: int | None,
    wm_field_type: pa.DataType | None,
    has_watermark: bool = False,
) -> tuple[DataFrame, DataFrame, int]:
    """Run one incremental stateful micro-batch in C#, returning (next_state_frame, emit_frame, pre_agg_rows)."""
    keys = list(agg_plan.keys)
    metrics = agg_plan.metrics

    partial_metrics: list[dict[str, Any]] = []
    merge_metrics: list[dict[str, Any]] = []
    decimal_casts: dict[str, str] = {}

    for i, m in enumerate(metrics):
        fn = str(m["fn"])
        col_name = m.get("column")
        if fn == "count":
            entry: dict[str, Any] = {"fn": "count", "name": f"__st_{i}"}
            if col_name is not None:
                entry["column"] = col_name
            partial_metrics.append(entry)
            merge_metrics.append({"fn": "sum", "column": f"__st_{i}", "name": f"__st_{i}"})
        elif fn == "sum":
            partial_metrics.append({"fn": "sum", "column": col_name, "name": f"__st_{i}"})
            merge_metrics.append({"fn": "sum", "column": f"__st_{i}", "name": f"__st_{i}"})
            dec_cast = _state_decimal_cast_type(m, agg_plan.pre_agg_schema)
            if dec_cast is not None:
                decimal_casts[f"__st_{i}"] = dec_cast
        elif fn in ("min", "max"):
            partial_metrics.append({"fn": fn, "column": col_name, "name": f"__st_{i}"})
            merge_metrics.append({"fn": fn, "column": f"__st_{i}", "name": f"__st_{i}"})
        elif fn == "avg":
            assert isinstance(col_name, str)
            col_type = agg_plan.pre_agg_schema.field(col_name).type
            if pa.types.is_integer(col_type):
                partial_metrics.append(
                    {
                        "fn": "sum",
                        "expr": {"op": "cast", "type": "double", "arg": {"col": col_name}},
                        "name": f"__st_{i}_sum",
                    }
                )
            else:
                partial_metrics.append({"fn": "sum", "column": col_name, "name": f"__st_{i}_sum"})
            partial_metrics.append({"fn": "count", "column": col_name, "name": f"__st_{i}_cnt"})
            merge_metrics.append({"fn": "sum", "column": f"__st_{i}_sum", "name": f"__st_{i}_sum"})
            merge_metrics.append({"fn": "sum", "column": f"__st_{i}_cnt", "name": f"__st_{i}_cnt"})
        else:
            raise ValueError(f"Unsupported algebraic metric {fn!r}")

    filtered_pre_agg = filter_windowed_pre_agg(
        concrete_pre_agg_plan, agg_plan, effective_watermark_us, has_watermark=has_watermark
    )
    pre_agg_staged, pre_agg_rows = stage_and_count(session, DataFrame(session, filtered_pre_agg))
    if pre_agg_rows == 0 and not keys:
        # Global aggregate with zero non-late rows must not emit a synthetic touched row.
        empty_partial = DataFrame(
            session, {"op": "aggregate", "input": pre_agg_staged._plan, "keys": keys, "metrics": partial_metrics}
        ).limit(0)
        batch_partial_tagged = empty_partial.withColumn("__repark_touched", F.lit(1))
    else:
        batch_partial = DataFrame(
            session, {"op": "aggregate", "input": pre_agg_staged._plan, "keys": keys, "metrics": partial_metrics}
        )
        batch_partial_tagged = batch_partial.withColumn("__repark_touched", F.lit(1))

    if prev_state_path is not None:
        prev_tagged = session.read.arrow(prev_state_path).withColumn("__repark_touched", F.lit(0))
        combined = prev_tagged.unionAll(batch_partial_tagged)
        merge_all = [*merge_metrics, {"fn": "max", "column": "__repark_touched", "name": "__repark_touched"}]
        merged = DataFrame(session, {"op": "aggregate", "input": combined._plan, "keys": keys, "metrics": merge_all})
        if not keys and pre_agg_rows == 0 and arrow_rows(prev_state_path, lambda: None) == 0:
            merged = merged.limit(0)
        if decimal_casts:
            recast = [
                F.col(name).cast(decimal_casts[name]).alias(name) if name in decimal_casts else F.col(name)
                for name in merged.columns
            ]
            merged = merged.select(*recast)
    else:
        merged = batch_partial_tagged

    # Stage merged partial state (O(active keys)) once so both next_state and emit share it with zero re-scan.
    merged_staged, _ = stage_and_count(session, merged)

    window_col = agg_plan.window_col
    wm_cutoff_expr: dict[str, Any] | None = None
    if window_col is not None and next_watermark_us is not None:
        win_type = merged_staged.schema.field(window_col).type
        assert pa.types.is_struct(win_type)
        end_type = win_type.field("end").type
        wm_cutoff_expr = _timestamp_literal_expr(next_watermark_us, end_type)
        _ = wm_field_type

    if wm_cutoff_expr is not None and window_col is not None:
        win_end_expr: dict[str, Any] = {"op": "getField", "arg": {"col": window_col}, "field": "end"}
        open_pred = {"op": "gt", "left": win_end_expr, "right": wm_cutoff_expr}
        closed_pred = {"op": "le", "left": win_end_expr, "right": wm_cutoff_expr}
        next_state_frame = DataFrame(
            session, {"op": "filter", "input": merged_staged._plan, "predicate": open_pred}
        ).drop("__repark_touched")
        if output_mode == "append":
            emit_raw = DataFrame(session, {"op": "filter", "input": merged_staged._plan, "predicate": closed_pred})
        else:
            emit_raw = merged_staged.filter(F.col("__repark_touched") == 1)
    else:
        next_state_frame = merged_staged.drop("__repark_touched")
        emit_raw = merged_staged.filter(F.col("__repark_touched") == 1)

    # Finalize partial state columns into exact user-requested aggregate output columns.
    final_cols: list[F.Column] = [F.col(k) for k in keys]
    for i, m in enumerate(metrics):
        fn = str(m["fn"])
        out_name = str(m["name"])
        if fn == "count":
            final_cols.append(F.coalesce(F.col(f"__st_{i}"), F.lit(0)).cast("long").alias(out_name))
        elif fn == "avg":
            s_col = F.col(f"__st_{i}_sum")
            c_col = F.col(f"__st_{i}_cnt")
            final_cols.append(
                F.when(c_col > 0, s_col.cast("double") / c_col.cast("double"))
                .otherwise(F.lit(None).cast("double"))
                .alias(out_name)
            )
        else:
            final_cols.append(F.col(f"__st_{i}").alias(out_name))

    emit_frame = _apply_post_agg_ops(emit_raw.select(*final_cols), agg_plan.post_agg_ops)
    return next_state_frame, emit_frame, pre_agg_rows


def execute_raw_stateful_batch(
    session: Session,
    agg_plan: StatefulAggPlan,
    concrete_pre_agg_plan: dict[str, Any],
    *,
    prev_state_path: Path | None,
    output_mode: str,
    effective_watermark_us: int | None = None,
    next_watermark_us: int | None,
    watermark: WatermarkSpec | None,
) -> tuple[DataFrame, DataFrame, int]:
    """Fallback stateful micro-batch execution for holistic aggregates (median/stddev/distinct/decimal avg)."""
    keys = list(agg_plan.keys)
    filtered_pre_agg = filter_windowed_pre_agg(
        concrete_pre_agg_plan, agg_plan, effective_watermark_us, has_watermark=watermark is not None
    )
    pre_agg_staged, pre_agg_rows = stage_and_count(session, DataFrame(session, filtered_pre_agg))
    batch_tagged = pre_agg_staged.withColumn("__repark_touched", F.lit(1))
    if prev_state_path is not None:
        prev_tagged = session.read.arrow(prev_state_path).withColumn("__repark_touched", F.lit(0))
        combined_tagged = prev_tagged.unionAll(batch_tagged)
    else:
        combined_tagged = batch_tagged
    combined_staged, combined_rows = stage_and_count(session, combined_tagged)

    window_col = agg_plan.window_col
    wm_cutoff_expr: dict[str, Any] | None = None
    if window_col is not None and next_watermark_us is not None:
        win_type = combined_staged.schema.field(window_col).type
        assert pa.types.is_struct(win_type)
        wm_cutoff_expr = _timestamp_literal_expr(next_watermark_us, win_type.field("end").type)

    # Run user aggregate + max(__repark_touched) in a single C# pass.
    metrics_with_tag = [*agg_plan.metrics, {"fn": "max", "column": "__repark_touched", "name": "__repark_touched"}]
    if combined_rows == 0 and not keys:
        agg_df = DataFrame(
            session, {"op": "aggregate", "input": combined_staged._plan, "keys": keys, "metrics": metrics_with_tag}
        ).limit(0)
    else:
        agg_df = DataFrame(
            session, {"op": "aggregate", "input": combined_staged._plan, "keys": keys, "metrics": metrics_with_tag}
        )

    if wm_cutoff_expr is not None and window_col is not None:
        win_end_expr: dict[str, Any] = {"op": "getField", "arg": {"col": window_col}, "field": "end"}
        open_pred = {"op": "gt", "left": win_end_expr, "right": wm_cutoff_expr}
        closed_pred = {"op": "le", "left": win_end_expr, "right": wm_cutoff_expr}
        next_state_frame = DataFrame(
            session, {"op": "filter", "input": combined_staged._plan, "predicate": open_pred}
        ).drop("__repark_touched")
        if output_mode == "append":
            emit_raw = DataFrame(session, {"op": "filter", "input": agg_df._plan, "predicate": closed_pred}).drop(
                "__repark_touched"
            )
        else:
            emit_raw = agg_df.filter(F.col("__repark_touched") == 1).drop("__repark_touched")
    else:
        next_state_frame = combined_staged.drop("__repark_touched")
        emit_raw = agg_df.filter(F.col("__repark_touched") == 1).drop("__repark_touched")

    emit_frame = _apply_post_agg_ops(emit_raw, agg_plan.post_agg_ops)
    return next_state_frame, emit_frame, pre_agg_rows


def _quote_sql_ident(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _is_supported_merge_key_type(dtype: pa.DataType) -> bool:
    return bool(
        pa.types.is_signed_integer(dtype)
        or pa.types.is_string(dtype)
        or pa.types.is_date32(dtype)
        or pa.types.is_timestamp(dtype)
        or pa.types.is_decimal128(dtype)
        or pa.types.is_binary(dtype)
        or pa.types.is_fixed_size_binary(dtype)
    )


def build_merge_clause(merge_keys: tuple[str, ...], schema: pa.Schema) -> str:
    """Build a native C# sqlMerge clause upserting rows by merge_keys."""
    if not merge_keys:
        raise ValueError("mergeKeys requires one or more nonempty column names")
    if len(merge_keys) > _MAX_MERGE_KEYS:
        raise ValueError(
            f"Iceberg streaming mergeKeys supports at most {_MAX_MERGE_KEYS} columns, got {len(merge_keys)}"
        )
    fields = {f.name: f.type for f in schema}
    missing = [k for k in merge_keys if k not in fields]
    if missing:
        raise ValueError(f"Iceberg streaming mergeKeys not found in output schema: {missing}")
    predicates: list[str] = []
    for k in merge_keys:
        dtype = fields[k]
        if pa.types.is_nested(dtype):
            raise ValueError(
                f"Iceberg mergeKeys column {k!r} has nested type {dtype}; "
                "project scalar key columns (e.g. window.start, window.end) for MERGE upsert"
            )
        if not _is_supported_merge_key_type(dtype):
            raise ValueError(f"Iceberg mergeKeys column {k!r} has unsupported merge key type {dtype}")
        q = _quote_sql_ident(k)
        predicates.append(f"__t.{q} = __s.{q}")
    on_sql = " AND ".join(predicates)
    return f"{on_sql} WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"


def ensure_state_schema_cast(frame: DataFrame, target: pa.Schema) -> DataFrame:
    """Align a state frame's columns to an expected Arrow schema if needed."""
    if frame.schema.equals(target):
        return frame
    cols = []
    actual = {f.name: f.type for f in frame.schema}
    for f in target:
        c = F.col(f.name)
        if actual[f.name] != f.type:
            c = c.cast(_arrow_cast_name(f.type)).alias(f.name)
        cols.append(c)
    return frame.select(*cols)
