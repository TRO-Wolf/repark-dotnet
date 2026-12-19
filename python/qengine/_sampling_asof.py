"""Deterministic sampling, random splits, and Polars-style join_asof helpers."""

from __future__ import annotations

import bisect
import math
import random
from collections.abc import Iterator, Sequence
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING, Literal, TypeAlias

import pyarrow as pa

if TYPE_CHECKING:
    from .dataframe import DataFrame


_OrderedScalar: TypeAlias = int | float | date | datetime
_Distance: TypeAlias = int | float | timedelta


def _poisson(rng: random.Random, lam: float) -> int:
    if lam <= 0.0:
        return 0
    if lam < 30.0:
        limit = math.exp(-lam)
        count = 0
        prod = 1.0
        while True:
            count += 1
            prod *= rng.random()
            if prod <= limit:
                return count - 1
    # Normal approximation for large lambda.
    return max(0, int(round(rng.gauss(lam, math.sqrt(lam)))))


def sample_frame(
    frame: DataFrame,
    *,
    fraction: float | None = None,
    n: int | None = None,
    with_replacement: bool = False,
    seed: int | None = None,
) -> DataFrame:
    if (fraction is None) == (n is None):
        raise ValueError("Specify exactly one of fraction or n")
    if type(with_replacement) is not bool:
        raise TypeError("with_replacement must be a boolean")
    if seed is not None and type(seed) is not int:
        raise TypeError("seed must be an integer or None")
    rng = random.Random(seed)

    if n is not None:
        if type(n) is not int or n < 0:
            raise ValueError("n must be a nonnegative integer")
        table = frame.toArrow()
        total = table.num_rows
        if n == 0 or total == 0:
            if not with_replacement and n > total:
                raise ValueError(f"Cannot sample {n} rows without replacement from {total} rows")
            return frame._session.createDataFrame(table.slice(0, 0))
        if with_replacement:
            indices = [rng.randrange(total) for _ in range(n)]
        else:
            if n > total:
                raise ValueError(f"Cannot sample {n} rows without replacement from {total} rows")
            indices = rng.sample(range(total), n)
        return frame._session.createDataFrame(table.take(indices))

    assert fraction is not None
    if isinstance(fraction, bool) or not isinstance(fraction, (int, float)) or not math.isfinite(fraction):
        raise ValueError("fraction must be a finite number")
    frac = float(fraction)
    if frac < 0.0 or (not with_replacement and frac > 1.0):
        raise ValueError("fraction must be in [0.0, 1.0] without replacement, or >= 0.0 with replacement")

    with frame.iter_batches() as batches:
        schema = batches.schema

        def sampled() -> Iterator[pa.RecordBatch]:
            for batch in batches:
                rows = batch.num_rows
                if rows == 0 or frac == 0.0:
                    continue
                if with_replacement:
                    indices: list[int] = []
                    for i in range(rows):
                        k = _poisson(rng, frac)
                        if k:
                            indices.extend([i] * k)
                    if indices:
                        yield batch.take(indices)
                else:
                    mask = pa.array([rng.random() < frac for _ in range(rows)], type=pa.bool_())
                    filtered = batch.filter(mask)
                    if filtered.num_rows > 0:
                        yield filtered

        return frame._session._stage(schema, sampled())


def random_split_frame(
    frame: DataFrame,
    weights: Sequence[float],
    seed: int | None = None,
) -> list[DataFrame]:
    if not weights:
        raise ValueError("weights must be a nonempty sequence")
    cleaned: list[float] = []
    for w in weights:
        if isinstance(w, bool) or not isinstance(w, (int, float)) or not math.isfinite(w) or w < 0.0:
            raise ValueError("weights must contain finite nonnegative numbers")
        cleaned.append(float(w))
    total_weight = sum(cleaned)
    if total_weight <= 0.0:
        raise ValueError("Sum of weights must be positive")
    if seed is not None and type(seed) is not int:
        raise TypeError("seed must be an integer or None")

    cutoffs: list[float] = []
    acc = 0.0
    for w in cleaned:
        acc += w / total_weight
        cutoffs.append(acc)
    cutoffs[-1] = 1.0

    rng = random.Random(seed)
    k = len(cleaned)
    buckets: list[list[pa.RecordBatch]] = [[] for _ in range(k)]
    with frame.iter_batches() as batches:
        schema = batches.schema
        for batch in batches:
            rows = batch.num_rows
            if rows == 0:
                continue
            indices: list[list[int]] = [[] for _ in range(k)]
            for r in range(rows):
                slot = bisect.bisect_right(cutoffs, rng.random())
                if slot >= k:
                    slot = k - 1
                indices[slot].append(r)
            for slot in range(k):
                if indices[slot]:
                    buckets[slot].append(batch.take(indices[slot]))

    return [frame._session._stage(schema, bucket) for bucket in buckets]


def _within_tolerance(left: object, right: object, tolerance: int | float | timedelta | None) -> bool:
    if tolerance is None:
        return True
    diff = _asof_distance(left, right)
    if isinstance(diff, timedelta) and isinstance(tolerance, (int, float)) and not isinstance(tolerance, bool):
        return diff <= timedelta(days=float(tolerance))
    return bool(diff <= tolerance)  # type: ignore[operator]


def _asof_distance(left: object, right: object) -> _Distance:
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return abs(left - right)
    if isinstance(left, datetime) and isinstance(right, datetime):
        return abs(left - right)
    if isinstance(left, date) and isinstance(right, date):
        return abs(left - right)
    raise TypeError(f"Unsupported join_asof key types {type(left).__name__} and {type(right).__name__}")


def join_asof_frames(
    left: DataFrame,
    right: DataFrame,
    *,
    on: str | None = None,
    left_on: str | None = None,
    right_on: str | None = None,
    by: str | Sequence[str] | None = None,
    by_left: str | Sequence[str] | None = None,
    by_right: str | Sequence[str] | None = None,
    strategy: Literal["backward", "forward", "nearest"] = "backward",
    suffix: str = "_right",
    tolerance: int | float | timedelta | None = None,
    allow_exact_matches: bool = True,
) -> DataFrame:
    if left._session is not right._session:
        raise ValueError("Both DataFrames must belong to the same session")
    if strategy not in ("backward", "forward", "nearest"):
        raise ValueError("strategy must be 'backward', 'forward', or 'nearest'")
    if on is not None:
        if left_on is not None or right_on is not None:
            raise ValueError("Specify either on or both left_on and right_on")
        l_key = r_key = on
    else:
        if left_on is None or right_on is None:
            raise ValueError("Specify on or both left_on and right_on")
        l_key, r_key = left_on, right_on

    if by is not None:
        if by_left is not None or by_right is not None:
            raise ValueError("Specify either by or both by_left and by_right")
        l_by = [by] if isinstance(by, str) else list(by)
        r_by = list(l_by)
    elif by_left is not None or by_right is not None:
        if by_left is None or by_right is None:
            raise ValueError("Specify both by_left and by_right")
        l_by = [by_left] if isinstance(by_left, str) else list(by_left)
        r_by = [by_right] if isinstance(by_right, str) else list(by_right)
        if len(l_by) != len(r_by):
            raise ValueError("by_left and by_right must have the same length")
    else:
        l_by, r_by = [], []

    left_table = left.toArrow()
    right_table = right.toArrow()

    for name in [l_key, *l_by]:
        if name not in left_table.column_names:
            raise ValueError(f"Unknown left column {name!r}")
    for name in [r_key, *r_by]:
        if name not in right_table.column_names:
            raise ValueError(f"Unknown right column {name!r}")

    if tolerance is not None:
        if isinstance(tolerance, bool):
            raise TypeError("tolerance cannot be a boolean")
        if isinstance(tolerance, timedelta):
            if tolerance < timedelta(0):
                raise ValueError("tolerance must be nonnegative")
        elif isinstance(tolerance, (int, float)):
            if not math.isfinite(tolerance) or tolerance < 0:
                raise ValueError("tolerance must be finite and nonnegative")
        else:
            raise TypeError("tolerance must be int, float, or timedelta")

    right_keys_list = right_table.column(r_key).to_pylist()
    right_by_cols = [right_table.column(c).to_pylist() for c in r_by]
    grouped_right: dict[tuple[object, ...], list[tuple[_OrderedScalar, int]]] = {}
    for idx in range(right_table.num_rows):
        rk = right_keys_list[idx]
        if rk is None:
            continue
        if r_by:
            gkey = tuple(col[idx] for col in right_by_cols)
            if any(v is None for v in gkey):
                continue
        else:
            gkey = ()
        grouped_right.setdefault(gkey, []).append((rk, idx))

    sorted_groups: dict[tuple[object, ...], tuple[list[_OrderedScalar], list[int]]] = {}
    for gkey, pairs in grouped_right.items():
        # Python's Timsort is stable: preserves original right order for ties.
        pairs.sort(key=lambda item: item[0])
        sorted_groups[gkey] = ([p[0] for p in pairs], [p[1] for p in pairs])

    left_keys_list = left_table.column(l_key).to_pylist()
    left_by_cols = [left_table.column(c).to_pylist() for c in l_by]
    matched_right_indices: list[int | None] = []

    for idx in range(left_table.num_rows):
        lk = left_keys_list[idx]
        if lk is None:
            matched_right_indices.append(None)
            continue
        if l_by:
            gkey = tuple(col[idx] for col in left_by_cols)
            if any(v is None for v in gkey):
                matched_right_indices.append(None)
                continue
        else:
            gkey = ()
        entry = sorted_groups.get(gkey)
        if entry is None:
            matched_right_indices.append(None)
            continue
        r_vals, r_idxs = entry
        chosen: int | None = None
        if strategy == "backward":
            pos = bisect.bisect_right(r_vals, lk) - 1 if allow_exact_matches else bisect.bisect_left(r_vals, lk) - 1
            if pos >= 0 and _within_tolerance(lk, r_vals[pos], tolerance):
                chosen = r_idxs[pos]
        elif strategy == "forward":
            pos = bisect.bisect_left(r_vals, lk) if allow_exact_matches else bisect.bisect_right(r_vals, lk)
            if pos < len(r_vals) and _within_tolerance(lk, r_vals[pos], tolerance):
                chosen = r_idxs[pos]
        else:
            b_pos = bisect.bisect_right(r_vals, lk) - 1 if allow_exact_matches else bisect.bisect_left(r_vals, lk) - 1
            f_pos = bisect.bisect_left(r_vals, lk) if allow_exact_matches else bisect.bisect_right(r_vals, lk)
            b_ok = b_pos >= 0 and _within_tolerance(lk, r_vals[b_pos], tolerance)
            f_ok = f_pos < len(r_vals) and _within_tolerance(lk, r_vals[f_pos], tolerance)
            if b_ok and f_ok:
                b_dist = _asof_distance(lk, r_vals[b_pos])
                f_dist = _asof_distance(lk, r_vals[f_pos])
                # Match Polars: tie-break equidistant nearest matches toward forward.
                chosen = r_idxs[f_pos] if f_dist <= b_dist else r_idxs[b_pos]  # type: ignore[operator]
            elif b_ok:
                chosen = r_idxs[b_pos]
            elif f_ok:
                chosen = r_idxs[f_pos]
        matched_right_indices.append(chosen)

    skip_right = {r_key, *r_by}
    out_fields = list(left_table.schema)
    out_arrays: list[pa.ChunkedArray | pa.Array] = [left_table.column(i) for i in range(left_table.num_columns)]
    used_names = set(left_table.column_names)

    take_idx = pa.array(matched_right_indices, type=pa.int64())
    for r_col_idx, field in enumerate(right_table.schema):
        if field.name in skip_right:
            continue
        out_name = field.name
        while out_name in used_names:
            out_name = f"{out_name}{suffix}"
        used_names.add(out_name)
        out_fields.append(pa.field(out_name, field.type, nullable=True, metadata=field.metadata))
        gathered = right_table.column(r_col_idx).take(take_idx)
        out_arrays.append(gathered)

    result_table = pa.Table.from_arrays(out_arrays, schema=pa.schema(out_fields))
    return left._session.createDataFrame(result_table)


_SUPPORTED_ASOF_DATE_TYPES = (date, datetime)
