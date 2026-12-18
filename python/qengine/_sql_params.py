"""Lexically safe, strictly typed SQL parameter binding for read queries."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timezone
from decimal import Decimal

_IDENT_START = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_")
_IDENT_CHAR = _IDENT_START | frozenset("0123456789")


def _format_literal(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        if not -(2**63) <= value < 2**63:
            raise ValueError("Integer SQL parameter must fit in signed 64-bit range")
        return f"({value})" if value < 0 else str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("Floating-point SQL parameters must be finite")
        rendered = repr(value)
        if "." not in rendered and "e" not in rendered and "E" not in rendered:
            rendered += ".0"
        return f"({rendered}D)" if rendered.startswith("-") else f"{rendered}D"
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("Decimal SQL parameters must be finite")
        sign, digits, exp = value.as_tuple()
        assert isinstance(exp, int)
        # Bound expanded fixed-point digits before string allocation (Decimal128 max is 38 digits).
        if exp >= 0:
            total_digits = len(digits) + exp
        else:
            total_digits = max(len(digits), -exp)
        if total_digits > 38:
            raise ValueError("Decimal SQL parameter exceeds 38 digits")
        rendered = format(value, "f")
        return f"({rendered}BD)" if (sign or rendered.startswith("-")) else f"{rendered}BD"
    if isinstance(value, str):
        if "\x00" in value:
            raise ValueError("String SQL parameters cannot contain NUL bytes")
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, datetime):
        utc = value.astimezone(timezone.utc) if value.tzinfo is not None else value
        base = f"{utc.year:04d}-{utc.month:02d}-{utc.day:02d} {utc.hour:02d}:{utc.minute:02d}:{utc.second:02d}"
        if utc.microsecond:
            base += f".{utc.microsecond:06d}".rstrip("0")
        return f"TIMESTAMP '{base}'"
    if isinstance(value, date):
        return f"DATE '{value.isoformat()}'"
    raise TypeError(f"Unsupported SQL parameter type {type(value).__name__!r}")


def bind_sql_params(query: str, args: Mapping[str, object] | Sequence[object]) -> str:
    """Substitute named (:name) or positional (?) parameters outside quotes and comments."""
    if isinstance(args, Mapping):
        named: Mapping[str, object] | None = args
        positional: Sequence[object] | None = None
    elif isinstance(args, Sequence) and not isinstance(args, (str, bytes, bytearray)):
        named = None
        positional = args
    else:
        raise TypeError("SQL args must be a mapping for named parameters or a sequence for positional parameters")

    out: list[str] = []
    pos_index = 0
    i = 0
    n = len(query)

    while i < n:
        ch = query[i]

        # Line comment: -- [^\r\n]*
        if ch == "-" and i + 1 < n and query[i + 1] == "-":
            j = i + 2
            while j < n and query[j] not in ("\r", "\n"):
                j += 1
            if j < n:
                j += 1
            out.append(query[i:j])
            i = j
            continue

        # Block comment: /* ... */
        if ch == "/" and i + 1 < n and query[i + 1] == "*":
            end = query.find("*/", i + 2)
            if end < 0:
                out.append(query[i:])
                break
            out.append(query[i : end + 2])
            i = end + 2
            continue

        # Quoted strings or identifiers: '...', "...", `...`
        if ch in ("'", '"', "`"):
            quote = ch
            j = i + 1
            while j < n:
                if query[j] == quote:
                    if j + 1 < n and query[j + 1] == quote:
                        j += 2
                        continue
                    j += 1
                    break
                j += 1
            out.append(query[i:j])
            i = j
            continue

        # Positional placeholder: ?
        if ch == "?":
            if positional is None:
                raise ValueError("Positional '?' placeholder requires sequence args, not a mapping")
            if pos_index >= len(positional):
                raise ValueError("Too few positional SQL parameters supplied")
            out.append(_format_literal(positional[pos_index]))
            pos_index += 1
            i += 1
            continue

        # Named placeholder: :identifier (skip :: cast operator)
        if ch == ":":
            if i + 1 < n and query[i + 1] == ":":
                out.append("::")
                i += 2
                continue
            if i + 1 < n and query[i + 1] in _IDENT_START:
                j = i + 2
                while j < n and query[j] in _IDENT_CHAR:
                    j += 1
                name = query[i + 1 : j]
                if named is None:
                    raise ValueError(f"Named ':{name}' placeholder requires mapping args, not a sequence")
                if name not in named:
                    raise ValueError(f"Missing SQL parameter {name!r}")
                out.append(_format_literal(named[name]))
                i = j
                continue

        out.append(ch)
        i += 1

    if positional is not None and pos_index != len(positional):
        raise ValueError(f"Expected {pos_index} positional SQL parameters, got {len(positional)}")
    return "".join(out)
