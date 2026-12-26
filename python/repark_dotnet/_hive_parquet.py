"""Hive-partitioned Parquet discovery, conservative partition pruning, and atomic writes."""

from __future__ import annotations

import math
import os
import re
import shutil
import struct
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from os import PathLike
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, unquote
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from . import functions as F
from ._fs import sync_directory

if TYPE_CHECKING:
    from .dataframe import DataFrame
    from .session import Session


_Path = str | PathLike[str]
_INT_RE = re.compile(r"^-?[0-9]+$")
_DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_HIVE_NULL = "__HIVE_DEFAULT_PARTITION__"
_UNKNOWN = object()


@dataclass(frozen=True)
class _HiveFragment:
    path: Path
    partitions: tuple[tuple[str, object], ...]


@dataclass(frozen=True)
class _HiveDataset:
    fragments: tuple[_HiveFragment, ...]
    partition_types: tuple[tuple[str, pa.DataType], ...]
    sample_file: Path


def _parse_partition_segment(segment: str) -> tuple[str, str | None] | None:
    if "=" not in segment:
        return None
    key, raw_value = segment.split("=", 1)
    if not key or "=" in key:
        return None
    decoded = unquote(raw_value)
    if decoded == _HIVE_NULL or decoded == "":
        return key, None
    return key, decoded


def _infer_partition_type(raw_values: Sequence[str | None]) -> tuple[pa.DataType, list[object]]:
    non_null = [v for v in raw_values if v is not None]
    if not non_null:
        return pa.string(), [None for _ in raw_values]

    if all(_INT_RE.match(v) is not None for v in non_null):
        ints = [int(v) for v in non_null]
        if all(-(2**31) <= n <= 2**31 - 1 for n in ints):
            return pa.int32(), [None if v is None else int(v) for v in raw_values]
        if all(-(2**63) <= n <= 2**63 - 1 for n in ints):
            return pa.int64(), [None if v is None else int(v) for v in raw_values]

    if all(_DATE_RE.match(v) is not None for v in non_null):
        try:
            parsed_dates: list[object] = [None if v is None else date.fromisoformat(v) for v in raw_values]
            return pa.date32(), parsed_dates
        except ValueError:
            pass

    if all(v.lower() in ("true", "false") for v in non_null):
        return pa.bool_(), [None if v is None else v.lower() == "true" for v in raw_values]

    try:
        parsed_floats: list[object] = []
        for v in raw_values:
            if v is None:
                parsed_floats.append(None)
            else:
                f = float(v)
                if f != f or f in (float("inf"), float("-inf")):
                    raise ValueError("non-finite")
                parsed_floats.append(f)
        return pa.float64(), parsed_floats
    except ValueError:
        pass

    return pa.string(), list(raw_values)


def _walk_directory(root: Path) -> tuple[list[Path], list[tuple[Path, tuple[tuple[str, str | None], ...]]]]:
    flat_files: list[Path] = []
    partitioned: list[tuple[Path, tuple[tuple[str, str | None], ...]]] = []

    def visit(directory: Path, prefix: tuple[tuple[str, str | None], ...]) -> None:
        children = sorted(c for c in directory.iterdir() if not c.name.startswith((".", "_")))
        for child in children:
            if child.is_dir():
                parsed = _parse_partition_segment(child.name)
                if parsed is None:
                    raise ValueError(f"Nested Parquet directory {child} is not a Hive key=value partition directory")
                visit(child, (*prefix, parsed))
            elif child.is_file() and child.suffix == ".parquet":
                resolved = child.resolve()
                if prefix:
                    partitioned.append((resolved, prefix))
                else:
                    flat_files.append(resolved)

    visit(root, ())
    if flat_files and partitioned:
        raise ValueError(f"Mixed partitioned and unpartitioned Parquet files under {root}")
    return flat_files, partitioned


def discover_parquet(locations: Sequence[_Path]) -> tuple[list[Path], _HiveDataset | None]:
    if not locations:
        raise ValueError("Provide at least one Parquet path")
    flat: list[Path] = []
    raw_partitioned: list[tuple[Path, tuple[tuple[str, str | None], ...]]] = []

    for location in locations:
        path = Path(location).expanduser().resolve(strict=True)
        if path.is_file():
            flat.append(path)
            continue
        if not path.is_dir():
            raise ValueError(f"Expected a Parquet file or directory at {path}")
        dir_flat, dir_part = _walk_directory(path)
        if not dir_flat and not dir_part:
            raise FileNotFoundError(f"No Parquet files in {path}")
        flat.extend(dir_flat)
        raw_partitioned.extend(dir_part)

    if flat and raw_partitioned:
        raise ValueError("Cannot mix partitioned and unpartitioned Parquet paths in one read")
    if not raw_partitioned:
        return list(dict.fromkeys(flat)), None

    key_names = tuple(k for k, _ in raw_partitioned[0][1])
    if len(key_names) != len(set(key_names)):
        raise ValueError(f"Duplicate Hive partition column names: {key_names!r}")
    for file_path, parts in raw_partitioned[1:]:
        if tuple(k for k, _ in parts) != key_names:
            raise ValueError(f"Inconsistent Hive partition columns at {file_path}")

    deduped: dict[Path, tuple[tuple[str, str | None], ...]] = {}
    for file_path, parts in raw_partitioned:
        deduped.setdefault(file_path, parts)
    items = list(deduped.items())

    inferred_types: list[tuple[str, pa.DataType]] = []
    typed_cols: list[list[object]] = []
    for idx, name in enumerate(key_names):
        dtype, typed_vals = _infer_partition_type([parts[idx][1] for _, parts in items])
        inferred_types.append((name, dtype))
        typed_cols.append(typed_vals)

    fragments = tuple(
        _HiveFragment(
            path=file_path,
            partitions=tuple((key_names[c], typed_cols[c][r]) for c in range(len(key_names))),
        )
        for r, (file_path, _) in enumerate(items)
    )
    return [], _HiveDataset(fragments=fragments, partition_types=tuple(inferred_types), sample_file=items[0][0])


def _cast_name(dtype: pa.DataType) -> str:
    if pa.types.is_int32(dtype):
        return "int"
    if pa.types.is_int64(dtype):
        return "long"
    if pa.types.is_float32(dtype):
        return "float"
    if pa.types.is_float64(dtype):
        return "double"
    if pa.types.is_boolean(dtype):
        return "boolean"
    if pa.types.is_date32(dtype):
        return "date"
    return "string"


def build_hive_frame(session: Session, dataset: _HiveDataset) -> DataFrame:
    from .dataframe import DataFrame

    if not dataset.fragments:
        leaf_schema = pq.read_schema(dataset.sample_file)
        fields = [f for f in leaf_schema if f.name not in {k for k, _ in dataset.partition_types}]
        fields.extend(pa.field(name, dtype, nullable=True) for name, dtype in dataset.partition_types)
        empty = pa.Table.from_pylist([], schema=pa.schema(fields))
        return session.createDataFrame(empty)

    type_map = dict(dataset.partition_types)
    frames: list[DataFrame] = []
    for fragment in dataset.fragments:
        frame = session._scan(fragment.path, "parquet")
        for key, value in fragment.partitions:
            if isinstance(value, float) and not math.isfinite(value):
                token = "nan" if math.isnan(value) else ("inf" if value > 0 else "-inf")
                kind = "float32" if pa.types.is_float32(type_map[key]) else "float64"
                literal = F.Column({"lit": {"type": kind, "value": token}}, token)
            else:
                literal = F.lit(value)
                if value is None:
                    literal = literal.cast(_cast_name(type_map[key]))
                elif pa.types.is_int64(type_map[key]):
                    literal = literal.cast("long")
                elif pa.types.is_float32(type_map[key]):
                    literal = literal.cast("float")
            frame = frame.withColumn(key, literal)
        frames.append(frame)

    while len(frames) > 1:
        frames = [
            frames[i].unionAll(frames[i + 1]) if i + 1 < len(frames) else frames[i] for i in range(0, len(frames), 2)
        ]
    return DataFrame(session, frames[0]._plan, _hive=dataset)


def _to_float32(val: float) -> float:
    if math.isnan(val) or math.isinf(val):
        return val
    try:
        return struct.unpack("<f", struct.pack("<f", val))[0]
    except OverflowError:
        return math.copysign(float("inf"), val)


def _is_nan(val: object) -> bool:
    return isinstance(val, float) and math.isnan(val)


def _compare_total(left: object, right: object) -> int | None:
    if isinstance(left, bool) != isinstance(right, bool):
        return None
    left_nan = _is_nan(left)
    right_nan = _is_nan(right)
    if left_nan or right_nan:
        if not (isinstance(left, (int, float)) and isinstance(right, (int, float))):
            return None
        if left_nan and right_nan:
            return 0
        return 1 if left_nan else -1
    try:
        if left < right:  # type: ignore[operator]
            return -1
        if left > right:  # type: ignore[operator]
            return 1
        if left == right:
            return 0
    except TypeError:
        return None
    return None


def _eval_literal(raw: object) -> object:
    if isinstance(raw, Mapping):
        kind = raw.get("type")
        if kind == "date32" and isinstance(raw.get("days"), int):
            return date.fromordinal(date(1970, 1, 1).toordinal() + raw["days"])
        if kind in ("float32", "float64"):
            val = raw.get("value")
            if val == "inf":
                return float("inf")
            if val == "-inf":
                return float("-inf")
            if val == "nan":
                return float("nan")
            if kind == "float32":
                if isinstance(val, (int, float)) and not isinstance(val, bool):
                    return _to_float32(float(val))
                if isinstance(val, str):
                    try:
                        return _to_float32(float(val))
                    except ValueError:
                        return _UNKNOWN
            return _UNKNOWN
        return _UNKNOWN
    return raw


def _eval_expr(expr: Mapping[str, Any], parts: Mapping[str, object]) -> object:
    if "col" in expr:
        name = expr["col"]
        if isinstance(name, str) and name in parts:
            return parts[name]
        return _UNKNOWN
    if "lit" in expr:
        return _eval_literal(expr["lit"])

    op = expr.get("op")
    if op == "and":
        left = _eval_expr(expr["left"], parts)
        right = _eval_expr(expr["right"], parts)
        if left is False or right is False:
            return False
        if left is True and right is True:
            return True
        if left is None or right is None:
            return None
        return _UNKNOWN
    if op == "or":
        left = _eval_expr(expr["left"], parts)
        right = _eval_expr(expr["right"], parts)
        if left is True or right is True:
            return True
        if left is False and right is False:
            return False
        return _UNKNOWN
    if op == "not":
        arg = _eval_expr(expr["arg"], parts)
        if isinstance(arg, bool):
            return not arg
        return None if arg is None else _UNKNOWN
    if op == "isnull":
        arg = _eval_expr(expr["arg"], parts)
        return _UNKNOWN if arg is _UNKNOWN else arg is None
    if op == "isnotnull":
        arg = _eval_expr(expr["arg"], parts)
        return _UNKNOWN if arg is _UNKNOWN else arg is not None
    if op in ("eq", "ne", "lt", "le", "gt", "ge"):
        left = _eval_expr(expr["left"], parts)
        right = _eval_expr(expr["right"], parts)
        if left is _UNKNOWN or right is _UNKNOWN:
            return _UNKNOWN
        if left is None or right is None:
            return None
        cmp = _compare_total(left, right)
        if cmp is None:
            return _UNKNOWN
        if op == "eq":
            return cmp == 0
        if op == "ne":
            return cmp != 0
        if op == "lt":
            return cmp < 0
        if op == "le":
            return cmp <= 0
        if op == "gt":
            return cmp > 0
        return cmp >= 0
    if op == "in":
        target = _eval_expr(expr["arg"], parts)
        if target is _UNKNOWN:
            return _UNKNOWN
        if target is None:
            return None
        has_null = False
        has_unknown = False
        for item in expr.get("args", ()):
            candidate = _eval_expr(item, parts)
            if candidate is _UNKNOWN:
                has_unknown = True
                continue
            if candidate is None:
                has_null = True
                continue
            cmp = _compare_total(target, candidate)
            if cmp is None:
                has_unknown = True
            elif cmp == 0:
                return True
        if has_unknown:
            return _UNKNOWN
        return None if has_null else False
    if op == "between":
        target = _eval_expr(expr["arg"], parts)
        low = _eval_expr(expr["left"], parts)
        high = _eval_expr(expr["right"], parts)
        if target is _UNKNOWN or low is _UNKNOWN or high is _UNKNOWN:
            return _UNKNOWN
        if target is None or low is None or high is None:
            return None
        cmp_low = _compare_total(low, target)
        cmp_high = _compare_total(target, high)
        if cmp_low is None or cmp_high is None:
            return _UNKNOWN
        return cmp_low <= 0 and cmp_high <= 0
    return _UNKNOWN


def prune_hive_dataset(dataset: _HiveDataset, predicate: Mapping[str, Any]) -> _HiveDataset:
    type_map = dict(dataset.partition_types)
    kept: list[_HiveFragment] = []
    for frag in dataset.fragments:
        parts: dict[str, object] = {}
        for k, v in frag.partitions:
            if (
                v is not None
                and pa.types.is_float32(type_map[k])
                and isinstance(v, (int, float))
                and not isinstance(v, bool)
            ):
                parts[k] = _to_float32(float(v))
            else:
                parts[k] = v
        verdict = _eval_expr(predicate, parts)
        if verdict is False or verdict is None:
            continue
        kept.append(frag)
    return _HiveDataset(
        fragments=tuple(kept),
        partition_types=dataset.partition_types,
        sample_file=kept[0].path if kept else dataset.sample_file,
    )


def _format_partition_value(value: object) -> str:
    if value is None:
        return _HIVE_NULL
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (date, datetime)):
        return quote(value.isoformat(), safe="")
    if isinstance(value, Decimal):
        return quote(format(value, "f"), safe="")
    return quote(str(value), safe="")


def write_partitioned_parquet(
    frame: DataFrame,
    target_path: _Path,
    partition_cols: Sequence[str],
    mode: str,
) -> None:
    cols = tuple(partition_cols)
    if not cols:
        raise ValueError("partitionBy requires at least one column")
    if len(cols) != len(set(cols)):
        raise ValueError("partitionBy columns must be unique")
    if mode not in ("error", "errorifexists", "overwrite", "append", "ignore"):
        raise ValueError(f"Unsupported partitioned write mode {mode!r}")

    target = Path(target_path).expanduser().absolute()
    if target.exists():
        if mode == "ignore":
            return
        if mode in ("error", "errorifexists"):
            raise FileExistsError(target)
        if mode == "append" and target.is_file():
            raise ValueError(f"Cannot append partitioned Parquet output to file {target}")

    schema = frame.schema
    existing = set(schema.names)
    missing = [c for c in cols if c not in existing]
    if missing:
        raise ValueError(f"Unknown partition column(s): {missing!r}")
    data_indices = [i for i, name in enumerate(schema.names) if name not in cols]
    if not data_indices:
        raise ValueError("Cannot partition by every column; at least one data column must remain")
    part_indices = [schema.get_field_index(c) for c in cols]
    leaf_schema = pa.schema([schema.field(i) for i in data_indices], metadata=schema.metadata)

    target.parent.mkdir(parents=True, exist_ok=True)
    stage_dir = target.parent / f".repark-stage-{uuid4().hex}"
    stage_dir.mkdir(parents=False, exist_ok=False)
    writers: dict[tuple[str, ...], pq.ParquetWriter] = {}
    file_token = uuid4().hex if mode == "append" else "00000"
    try:
        with frame.iter_batches() as batches:
            for batch in batches:
                if batch.num_rows == 0:
                    continue
                part_values = [batch.column(idx).to_pylist() for idx in part_indices]
                groups: dict[tuple[str, ...], list[int]] = {}
                for row in range(batch.num_rows):
                    key = tuple(_format_partition_value(part_values[c][row]) for c in range(len(cols)))
                    groups.setdefault(key, []).append(row)
                data_batch = pa.RecordBatch.from_arrays(
                    [batch.column(i) for i in data_indices],
                    schema=leaf_schema,
                )
                for key, indices in groups.items():
                    writer = writers.get(key)
                    if writer is None:
                        rel_dir = Path(*(f"{col}={val}" for col, val in zip(cols, key)))
                        out_dir = stage_dir / rel_dir
                        out_dir.mkdir(parents=True, exist_ok=True)
                        writer = pq.ParquetWriter(out_dir / f"part-{file_token}.parquet", leaf_schema)
                        writers[key] = writer
                    writer.write_batch(data_batch.take(indices))
        for writer in writers.values():
            writer.close()
        writers.clear()

        if mode == "append" and target.exists():
            for leaf_file in stage_dir.rglob("*.parquet"):
                rel = leaf_file.relative_to(stage_dir)
                dest = target / rel
                dest.parent.mkdir(parents=True, exist_ok=True)
                os.replace(leaf_file, dest)
            shutil.rmtree(stage_dir, ignore_errors=True)
        elif mode == "overwrite" and target.exists():
            backup = target.parent / f".repark-old-{uuid4().hex}"
            os.replace(target, backup)
            try:
                os.replace(stage_dir, target)
            except Exception:
                os.replace(backup, target)
                raise
            if backup.is_dir():
                shutil.rmtree(backup, ignore_errors=True)
            else:
                backup.unlink(missing_ok=True)
        else:
            os.replace(stage_dir, target)
        if hasattr(os, "O_DIRECTORY"):
            sync_directory(target.parent)
    except Exception:
        for writer in writers.values():
            try:
                writer.close()
            except Exception:
                pass
        shutil.rmtree(stage_dir, ignore_errors=True)
        raise


def iter_flat_parquet_files(locations: Iterable[_Path]) -> list[Path]:
    flat, hive = discover_parquet(list(locations))
    if hive is not None:
        return [f.path for f in hive.fragments]
    return flat
