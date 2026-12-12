"""Convert local nested values and check the declared input contract before staging."""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from datetime import date, datetime
from decimal import Decimal

import pyarrow as pa


def normalize_value(value: object, field: pa.Field, path: str | None = None) -> object:
    """Verify original Python values before Arrow can coerce their scalar leaves."""
    path = field.name if path is None else path
    if isinstance(value, pa.Scalar):
        value = value.as_py()
    if value is None:
        if not field.nullable:
            raise ValueError(f"Nonnullable field {path!r} contains nulls")
        return None
    dtype = field.type
    if pa.types.is_struct(dtype):
        if isinstance(value, Mapping):
            return {
                child.name: normalize_value(value.get(child.name), child, f"{path}.{child.name}") for child in dtype
            }
        if not isinstance(value, (tuple, list)) or len(value) != len(dtype):
            raise ValueError("Every struct must contain exactly one value for each field")
        return {child.name: normalize_value(item, child, f"{path}.{child.name}") for child, item in zip(dtype, value)}
    if pa.types.is_list(dtype):
        if not isinstance(value, (tuple, list)):
            raise TypeError("Array fields require a list or tuple")
        return [normalize_value(child, dtype.value_field, f"{path}[]") for child in value]
    if pa.types.is_map(dtype):
        entries: Iterable[object]
        if isinstance(value, Mapping):
            entries = value.items()
        elif isinstance(value, (list, tuple)):
            entries = value
        else:
            raise TypeError("Map fields require a mapping or a list of key-value pairs")
        result: list[tuple[object, object]] = []
        for entry in entries:
            if not isinstance(entry, (tuple, list)) or len(entry) != 2:
                raise ValueError("Map entries must contain exactly one key and one value")
            key, child = entry
            if key is None:
                raise ValueError(f"Map field {path!r} rejects null keys")
            key = normalize_value(key, dtype.key_field, f"{path}[key]")
            result.append((key, normalize_value(child, dtype.item_field, f"{path}[value]")))
        return result
    _validate_scalar(value, dtype, path)
    if pa.types.is_decimal128(dtype):
        assert isinstance(value, Decimal)
        sign, digits, exponent = value.as_tuple()
        assert isinstance(exponent, int)
        shift = exponent + dtype.scale
        # Rescale only after proving exactness, without using the decimal
        # context. Arrow may reject an otherwise valid 38-digit value when its
        # original coefficient has additional trailing zeroes.
        scaled = (0,) if not any(digits) else digits[:shift] if shift < 0 else digits + (0,) * shift
        return Decimal((sign, scaled, -dtype.scale))
    if pa.types.is_timestamp(dtype) and dtype.tz is None:
        assert isinstance(value, datetime)
        # Spark timestamp_ntz retains the wall clock, even for aware datetimes.
        return value.replace(tzinfo=None)
    return value


def _validate_scalar(value: object, dtype: pa.DataType, path: str) -> None:
    accepted: tuple[type, ...]
    if pa.types.is_integer(dtype):
        accepted = (int,)
    elif pa.types.is_floating(dtype):
        accepted = (float,)
    elif pa.types.is_boolean(dtype):
        accepted = (bool,)
    elif pa.types.is_string(dtype):
        accepted = (str,)
    elif pa.types.is_binary(dtype):
        accepted = (bytes, bytearray)
    elif pa.types.is_date32(dtype):
        # A datetime would silently discard its time when converted to date32.
        accepted = (date,)
    elif pa.types.is_timestamp(dtype):
        accepted = (datetime,)
    elif pa.types.is_decimal128(dtype):
        accepted = (Decimal,)
    else:
        raise TypeError(f"Unsupported declared field {path!r} of type {dtype}")
    if type(value) not in accepted:
        raise TypeError(f"Field {path!r} of type {dtype} cannot accept {type(value).__name__}")
    if pa.types.is_integer(dtype):
        assert isinstance(value, int)
        bound = 1 << (dtype.bit_width - 1)
        if not -bound <= value < bound:
            raise ValueError(f"Field {path!r} is outside the signed {dtype.bit_width}-bit integer range")
    elif pa.types.is_float32(dtype):
        assert isinstance(value, float)
        if math.isfinite(value) and abs(value) > float.fromhex("0x1.fffffep127"):
            raise ValueError(f"Field {path!r} is outside the finite float32 range")
    elif pa.types.is_decimal128(dtype):
        assert isinstance(value, Decimal)
        if not value.is_finite():
            raise ValueError(f"Decimal field {path!r} requires a finite value")
        _, digits, exponent = value.as_tuple()
        assert isinstance(exponent, int)
        if any(digits):
            shift = exponent + dtype.scale
            if shift < 0 and any(digits[shift:]):
                raise ValueError(f"Decimal field {path!r} cannot represent the value at scale {dtype.scale}")
            if len(digits) + shift > dtype.precision:
                raise ValueError(f"Decimal field {path!r} exceeds precision {dtype.precision}")


def validate_batch(batch: pa.RecordBatch, schema: pa.Schema) -> None:
    for index, field in enumerate(schema):
        if _requires_validation(field):
            _validate_array(batch.column(index), field, field.name)


def _requires_validation(field: pa.Field) -> bool:
    if not field.nullable:
        return True
    dtype = field.type
    if pa.types.is_struct(dtype):
        return any(_requires_validation(child) for child in dtype)
    if pa.types.is_list(dtype):
        return _requires_validation(dtype.value_field)
    return pa.types.is_map(dtype)


def _validate_array(array: pa.Array, field: pa.Field, path: str) -> None:
    if not field.nullable and array.null_count:
        raise ValueError(f"Nonnullable field {path!r} contains nulls")
    dtype = field.type
    if pa.types.is_struct(dtype):
        # Required descendants apply only to present parents. Keep primitive
        # child buffers in Arrow instead of materializing entire nested values.
        valid = array.filter(array.is_valid()) if array.null_count else array
        for index, child in enumerate(dtype):
            if _requires_validation(child):
                _validate_array(valid.field(index), child, f"{path}.{child.name}")
    elif pa.types.is_list(dtype):
        # flatten respects slices and excludes elements hidden beneath null lists.
        if _requires_validation(dtype.value_field):
            _validate_array(array.flatten(), dtype.value_field, f"{path}[]")
    elif pa.types.is_map(dtype):
        for scalar in array:
            if not scalar.is_valid:
                continue
            entries = scalar.values
            seen: set[object] = set()
            for key in entries.field(0).to_pylist():
                if key is None:
                    raise ValueError(f"Map field {path!r} rejects null keys")
                # Spark considers all NaN keys equal; ordinary Python NaNs need not compare equal.
                comparable = ("nan",) if isinstance(key, float) and math.isnan(key) else key
                if comparable in seen:
                    raise ValueError(f"Map field {path!r} rejects duplicate keys")
                seen.add(comparable)
            if _requires_validation(dtype.item_field):
                _validate_array(entries.field(1), dtype.item_field, f"{path}[value]")
