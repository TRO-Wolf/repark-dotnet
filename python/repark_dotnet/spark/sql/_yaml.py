"""Strict, zero-dependency YAML 1.2 Core Schema subset parser for RePark .NET profiles."""

from __future__ import annotations

import os
import re
from pathlib import Path

_MAX_YAML_BYTES = 256 * 1024
_MAX_DEPTH = 16
_ENV_PATTERN = re.compile(r"\$\{([A-Z_][A-Z0-9_]*)(?::-([^}]*))?\}")
_SIZE_PATTERN = re.compile(r"^\s*(\d+)\s*(B|K|KB|KiB|M|MB|MiB|G|GB|GiB|T|TB|TiB)?\s*$", re.IGNORECASE)
_SIZE_UNITS: dict[str, int] = {
    "": 1,
    "b": 1,
    "k": 1000,
    "kb": 1000,
    "kib": 1 << 10,
    "m": 1_000_000,
    "mb": 1_000_000,
    "mib": 1 << 20,
    "g": 1_000_000_000,
    "gb": 1_000_000_000,
    "gib": 1 << 30,
    "t": 1_000_000_000_000,
    "tb": 1_000_000_000_000,
    "tib": 1 << 40,
}
_FORBIDDEN_KEY_TOKENS = frozenset(
    {
        "password",
        "passwd",
        "secret",
        "token",
        "bearer",
        "access_key",
        "secret_key",
        "session_token",
        "aws_access_key_id",
        "aws_secret_access_key",
        "aws_session_token",
        "api_key",
        "private_key",
        "credential",
        "credentials",
    }
)
_FORBIDDEN_ENV_SUBSTRINGS = (
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "TOKEN",
    "PRIVATE_KEY",
    "API_KEY",
    "ACCESS_KEY",
    "CREDENTIAL",
    "BEARER",
    "AUTHORIZATION",
    "SIGNING_KEY",
    "ENCRYPTION_KEY",
)
_ALLOWED_CREDENTIAL_KEYS = frozenset({"vended_credentials", "rest_vended_credentials"})
_ALLOWED_CREDENTIAL_KEY_RE = re.compile(r"^spark_sql_catalog_[a-z0-9][a-z0-9_]*_rest_vended_credentials$")


def check_nonsecret_env_var(name: str, *, context: str = "configuration") -> None:
    upper = name.upper()
    if any(bad in upper for bad in _FORBIDDEN_ENV_SUBSTRINGS):
        raise ValueError(f"Secret environment variable {name!r} cannot be referenced in {context}")


def check_nonsecret_key(key: str) -> None:
    snake = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", key)
    normalized = snake.lower().replace("-", "_").replace(".", "_")
    if normalized in _ALLOWED_CREDENTIAL_KEYS or _ALLOWED_CREDENTIAL_KEY_RE.fullmatch(normalized):
        return
    parts = [p for p in normalized.split("_") if p]
    if normalized in _FORBIDDEN_KEY_TOKENS or any(
        bad in normalized
        for bad in (
            "password",
            "passwd",
            "secret_key",
            "access_key",
            "session_token",
            "private_key",
            "api_key",
            "bearer",
            "authorization",
            "signing_key",
            "encryption_key",
        )
    ):
        raise ValueError(f"Configuration files cannot contain credential key {key!r}")
    if any(part in {"password", "secret", "token", "credential", "credentials"} for part in parts):
        raise ValueError(f"Configuration files cannot contain credential key {key!r}")


def parse_byte_size(value: object, *, name: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{name} requires a positive byte size")
    if isinstance(value, int):
        if value <= 0:
            raise ValueError(f"{name} requires a positive byte size")
        return value
    if not isinstance(value, str):
        raise ValueError(f"{name} requires a positive byte size")
    match = _SIZE_PATTERN.match(value)
    if match is None:
        raise ValueError(f"Invalid byte size for {name}")
    amount = int(match.group(1))
    unit = (match.group(2) or "").lower()
    total = amount * _SIZE_UNITS[unit]
    if total <= 0 or total >= 2**63:
        raise ValueError(f"{name} byte size is out of range")
    return total


def interpolate_env(text: str, *, key: str) -> str:
    if "${" not in text:
        return text

    def replace(match: re.Match[str]) -> str:
        var_name = match.group(1)
        fallback = match.group(2)
        if any(sub in var_name for sub in _FORBIDDEN_ENV_SUBSTRINGS):
            raise ValueError(f"Refusing to expand secret environment variable {var_name!r} into {key!r}")
        value = os.environ.get(var_name)
        if value is not None and value != "":
            return value
        if fallback is not None:
            return fallback
        raise ValueError(f"Environment variable {var_name!r} referenced by {key!r} is not set")

    result = _ENV_PATTERN.sub(replace, text)
    if "${" in result:
        raise ValueError(f"Invalid environment placeholder syntax in {key!r}")
    return result


def check_all_keys_nonsecret(node: object) -> None:
    if isinstance(node, dict):
        for k, v in node.items():
            if isinstance(k, str):
                check_nonsecret_key(k)
            check_all_keys_nonsecret(v)
    elif isinstance(node, list):
        for item in node:
            check_all_keys_nonsecret(item)


def load_yaml_file(path: Path) -> dict[str, object]:
    with path.open("rb") as handle:
        raw = handle.read(_MAX_YAML_BYTES + 1)
    if len(raw) > _MAX_YAML_BYTES:
        raise ValueError(f"YAML configuration {path.name} exceeds 256 KiB")
    try:
        content = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise ValueError(f"Invalid UTF-8 in {path.name}") from None
    parsed = parse_yaml(content, source_name=path.name)
    if not isinstance(parsed, dict):
        raise ValueError(f"Top-level YAML document in {path.name} must be a mapping")
    check_all_keys_nonsecret(parsed)
    return parsed


def parse_yaml(text: str, *, source_name: str = "<yaml>") -> object:
    if len(text.encode("utf-8")) > _MAX_YAML_BYTES:
        raise ValueError(f"YAML configuration {source_name} exceeds 256 KiB")
    raw_lines = text.splitlines()
    lines: list[tuple[int, int, str]] = []
    for line_no, raw in enumerate(raw_lines, start=1):
        stripped = _strip_comment(raw)
        if not stripped.strip():
            continue
        indent = 0
        for ch in raw:
            if ch == " ":
                indent += 1
            elif ch == "\t":
                raise ValueError(f"Tabs are not allowed for indentation in {source_name} at line {line_no}")
            else:
                break
        body = stripped[indent:].rstrip()
        if body in ("---", "..."):
            continue
        lines.append((line_no, indent, body))
    if not lines:
        return {}
    value, next_idx = _parse_block(lines, 0, lines[0][1], depth=0, source_name=source_name)
    if next_idx != len(lines):
        raise ValueError(f"Unexpected trailing content in {source_name} at line {lines[next_idx][0]}")
    return value


def _can_start_quote(line: str, index: int) -> bool:
    if index == 0:
        return True
    prev = line[index - 1]
    return prev.isspace() or prev in (":", "[", "{", ",", "-")


def _strip_comment(line: str) -> str:
    in_single = False
    in_double = False
    i = 0
    while i < len(line):
        ch = line[i]
        if in_single:
            if ch == "'":
                if i + 1 < len(line) and line[i + 1] == "'":
                    i += 2
                    continue
                in_single = False
        elif in_double:
            if ch == "\\":
                i += 2
                continue
            if ch == '"':
                in_double = False
        else:
            if ch == "'" and _can_start_quote(line, i):
                in_single = True
            elif ch == '"' and _can_start_quote(line, i):
                in_double = True
            elif ch == "#" and (i == 0 or line[i - 1].isspace()):
                return line[:i]
        i += 1
    if in_single or in_double:
        raise ValueError("Unterminated quoted string in YAML")
    return line


def _reject_unsafe_prefix(token: str, line_no: int, source_name: str) -> None:
    if token.startswith(("!", "&", "*")):
        raise ValueError(f"YAML tags, anchors, and aliases are unsupported in {source_name} at line {line_no}")


def _parse_block(
    lines: list[tuple[int, int, str]], index: int, indent: int, *, depth: int, source_name: str
) -> tuple[object, int]:
    if depth > _MAX_DEPTH:
        raise ValueError(f"YAML nesting exceeds depth limit in {source_name}")
    _, first_indent, first_body = lines[index]
    if first_indent != indent:
        raise ValueError(f"Unexpected indentation in {source_name} at line {lines[index][0]}")
    if first_body == "-" or first_body.startswith("- "):
        return _parse_sequence(lines, index, indent, depth=depth, source_name=source_name)
    return _parse_mapping(lines, index, indent, depth=depth, source_name=source_name)


def _parse_sequence(
    lines: list[tuple[int, int, str]], index: int, indent: int, *, depth: int, source_name: str
) -> tuple[list[object], int]:
    if depth > _MAX_DEPTH:
        raise ValueError(f"YAML nesting exceeds depth limit in {source_name}")
    items: list[object] = []
    while index < len(lines):
        line_no, line_indent, body = lines[index]
        if line_indent < indent:
            break
        if line_indent > indent:
            raise ValueError(f"Unexpected indentation in sequence in {source_name} at line {line_no}")
        if body != "-" and not body.startswith("- "):
            break
        rest = body[1:].lstrip()
        index += 1
        if not rest:
            if index >= len(lines) or lines[index][1] <= indent:
                items.append(None)
            else:
                child, index = _parse_block(lines, index, lines[index][1], depth=depth + 1, source_name=source_name)
                items.append(child)
            continue
        _reject_unsafe_prefix(rest, line_no, source_name)
        synthetic_indent = indent + (len(body) - len(rest))
        if rest == "-" or rest.startswith("- "):
            synthetic_lines = [(line_no, synthetic_indent, rest)]
            while index < len(lines) and lines[index][1] > indent:
                synthetic_lines.append(lines[index])
                index += 1
            child_seq, consumed = _parse_sequence(
                synthetic_lines, 0, synthetic_indent, depth=depth + 1, source_name=source_name
            )
            if consumed != len(synthetic_lines):
                raise ValueError(f"Invalid nested sequence in {source_name} at line {line_no}")
            items.append(child_seq)
            continue
        colon = _find_mapping_colon(rest)
        if colon is not None:
            # Inline mapping entry starting on the '- key: value' line
            synthetic_lines = [(line_no, synthetic_indent, rest)]
            while index < len(lines) and lines[index][1] > indent:
                synthetic_lines.append(lines[index])
                index += 1
            child_map, consumed = _parse_mapping(
                synthetic_lines, 0, synthetic_indent, depth=depth + 1, source_name=source_name
            )
            if consumed != len(synthetic_lines):
                raise ValueError(f"Invalid mapping inside sequence in {source_name} at line {line_no}")
            items.append(child_map)
        else:
            items.append(_parse_scalar_or_flow(rest, line_no, source_name, depth=depth + 1))
    return items, index


def _parse_mapping(
    lines: list[tuple[int, int, str]], index: int, indent: int, *, depth: int, source_name: str
) -> tuple[dict[str, object], int]:
    if depth > _MAX_DEPTH:
        raise ValueError(f"YAML nesting exceeds depth limit in {source_name}")
    mapping: dict[str, object] = {}
    while index < len(lines):
        line_no, line_indent, body = lines[index]
        if line_indent < indent:
            break
        if line_indent > indent:
            raise ValueError(f"Unexpected indentation in {source_name} at line {line_no}")
        if body == "-" or body.startswith("- "):
            break
        colon = _find_mapping_colon(body)
        if colon is None:
            raise ValueError(f"Expected 'key: value' mapping entry in {source_name} at line {line_no}")
        raw_key = body[:colon].strip()
        raw_val = body[colon + 1 :].strip()
        if not raw_key:
            raise ValueError(f"Empty YAML key in {source_name} at line {line_no}")
        _reject_unsafe_prefix(raw_key, line_no, source_name)
        key_val = _parse_key(raw_key, line_no, source_name)
        if key_val == "<<":
            raise ValueError(f"YAML merge keys ('<<') are unsupported in {source_name} at line {line_no}")
        if key_val in mapping:
            raise ValueError(f"Duplicate configuration key {key_val!r} in {source_name} at line {line_no}")
        index += 1
        if not raw_val:
            if index < len(lines) and lines[index][1] > indent:
                value, index = _parse_block(lines, index, lines[index][1], depth=depth + 1, source_name=source_name)
            elif (
                index < len(lines)
                and lines[index][1] == indent
                and (lines[index][2] == "-" or lines[index][2].startswith("- "))
            ):
                # Standard YAML allows block sequences at the same indent as their parent mapping key.
                value, index = _parse_sequence(lines, index, indent, depth=depth + 1, source_name=source_name)
            else:
                value = None
        else:
            _reject_unsafe_prefix(raw_val, line_no, source_name)
            if re.fullmatch(r"[|>](?:[+-]?[1-9]?|[1-9]?[+-]?)", raw_val):
                raise ValueError(f"Multiline block scalars are unsupported in {source_name} at line {line_no}")
            value = _parse_scalar_or_flow(raw_val, line_no, source_name, depth=depth + 1)
        mapping[key_val] = value
    return mapping, index


def _find_mapping_colon(text: str, *, flow: bool = False) -> int | None:
    in_single = False
    in_double = False
    just_closed_quote = False
    bracket_depth = 0
    brace_depth = 0
    i = 0
    while i < len(text):
        ch = text[i]
        if in_single:
            if ch == "'":
                if i + 1 < len(text) and text[i + 1] == "'":
                    i += 2
                    continue
                in_single = False
                just_closed_quote = True
        elif in_double:
            if ch == "\\":
                i += 2
                continue
            if ch == '"':
                in_double = False
                just_closed_quote = True
        else:
            if ch == "'" and _can_start_quote(text, i):
                in_single = True
                just_closed_quote = False
            elif ch == '"' and _can_start_quote(text, i):
                in_double = True
                just_closed_quote = False
            elif ch == "[":
                bracket_depth += 1
                just_closed_quote = False
            elif ch == "]":
                bracket_depth = max(0, bracket_depth - 1)
                just_closed_quote = False
            elif ch == "{":
                brace_depth += 1
                just_closed_quote = False
            elif ch == "}":
                brace_depth = max(0, brace_depth - 1)
                just_closed_quote = False
            elif ch == ":" and bracket_depth == 0 and brace_depth == 0:
                if i + 1 == len(text) or text[i + 1].isspace() or (flow and just_closed_quote):
                    return i
                just_closed_quote = False
            elif not ch.isspace():
                just_closed_quote = False
        i += 1
    return None


def _parse_key(raw: str, line_no: int, source_name: str) -> str:
    if not raw:
        raise ValueError(f"Empty YAML key in {source_name} at line {line_no}")
    if raw[0] in ("'", '"'):
        return _parse_quoted(raw, line_no, source_name)
    if any(ch in raw for ch in ("\n", "\r", "\0")):
        raise ValueError(f"Invalid YAML key in {source_name} at line {line_no}")
    return raw


def _parse_quoted(raw: str, line_no: int, source_name: str) -> str:
    quote = raw[0]
    if len(raw) < 2 or raw[-1] != quote:
        raise ValueError(f"Malformed quoted string in {source_name} at line {line_no}")
    out: list[str] = []
    i = 1
    end = len(raw)
    closed = False
    while i < end:
        ch = raw[i]
        if quote == "'":
            if ch == "'":
                if i + 1 < end and raw[i + 1] == "'":
                    out.append("'")
                    i += 2
                    continue
                i += 1
                closed = True
                break
            out.append(ch)
            i += 1
        else:
            if ch == "\\":
                if i + 1 >= end:
                    raise ValueError(f"Invalid escape sequence in {source_name} at line {line_no}")
                nxt = raw[i + 1]
                escapes = {'"': '"', "\\": "\\", "/": "/", "n": "\n", "r": "\r", "t": "\t"}
                if nxt not in escapes:
                    raise ValueError(f"Unsupported escape sequence in {source_name} at line {line_no}")
                out.append(escapes[nxt])
                i += 2
            elif ch == '"':
                i += 1
                closed = True
                break
            else:
                out.append(ch)
                i += 1
    if not closed or i != end:
        raise ValueError(f"Unexpected trailing content after quoted string in {source_name} at line {line_no}")
    return "".join(out)


def _split_flow_items(inner: str, line_no: int, source_name: str) -> list[str]:
    if not inner.strip():
        return []
    items: list[str] = []
    buf: list[str] = []
    in_single = False
    in_double = False
    depth = 0
    i = 0
    while i < len(inner):
        ch = inner[i]
        if in_single:
            buf.append(ch)
            if ch == "'":
                if i + 1 < len(inner) and inner[i + 1] == "'":
                    buf.append("'")
                    i += 2
                    continue
                in_single = False
        elif in_double:
            buf.append(ch)
            if ch == "\\" and i + 1 < len(inner):
                buf.append(inner[i + 1])
                i += 2
                continue
            if ch == '"':
                in_double = False
        else:
            if ch == "'" and (not buf or buf[-1].isspace() or buf[-1] in (":", "[", "{", ",")):
                in_single = True
                buf.append(ch)
            elif ch == '"' and (not buf or buf[-1].isspace() or buf[-1] in (":", "[", "{", ",")):
                in_double = True
                buf.append(ch)
            elif ch in ("[", "{"):
                depth += 1
                buf.append(ch)
            elif ch in ("]", "}"):
                depth -= 1
                if depth < 0:
                    raise ValueError(f"Unbalanced flow delimiter in {source_name} at line {line_no}")
                buf.append(ch)
            elif ch == "," and depth == 0:
                piece = "".join(buf).strip()
                if not piece:
                    raise ValueError(f"Empty item in flow collection in {source_name} at line {line_no}")
                items.append(piece)
                buf.clear()
            else:
                buf.append(ch)
        i += 1
    if in_single or in_double or depth != 0:
        raise ValueError(f"Unterminated flow collection in {source_name} at line {line_no}")
    tail = "".join(buf).strip()
    if tail:
        items.append(tail)
    return items


def _parse_scalar_or_flow(raw: str, line_no: int, source_name: str, *, depth: int) -> object:
    if depth > _MAX_DEPTH:
        raise ValueError(f"YAML nesting exceeds depth limit in {source_name}")
    if not raw:
        raise ValueError(f"Empty YAML value in {source_name} at line {line_no}")
    _reject_unsafe_prefix(raw, line_no, source_name)
    if raw[0] in ("'", '"'):
        return _parse_quoted(raw, line_no, source_name)
    if raw[0] == "[":
        if not raw.endswith("]"):
            raise ValueError(f"Unterminated flow sequence in {source_name} at line {line_no}")
        return [
            _parse_scalar_or_flow(item, line_no, source_name, depth=depth + 1)
            for item in _split_flow_items(raw[1:-1], line_no, source_name)
        ]
    if raw[0] == "{":
        if not raw.endswith("}"):
            raise ValueError(f"Unterminated flow mapping in {source_name} at line {line_no}")
        result: dict[str, object] = {}
        for item in _split_flow_items(raw[1:-1], line_no, source_name):
            colon = _find_mapping_colon(item, flow=True)
            if colon is None:
                raise ValueError(f"Invalid flow mapping entry in {source_name} at line {line_no}")
            raw_k = item[:colon].strip()
            if not raw_k:
                raise ValueError(f"Empty YAML key in {source_name} at line {line_no}")
            _reject_unsafe_prefix(raw_k, line_no, source_name)
            k = _parse_key(raw_k, line_no, source_name)
            if k == "<<":
                raise ValueError(f"YAML merge keys ('<<') are unsupported in {source_name} at line {line_no}")
            if k in result:
                raise ValueError(f"Duplicate configuration key {k!r} in {source_name} at line {line_no}")
            v_raw = item[colon + 1 :].strip()
            result[k] = None if not v_raw else _parse_scalar_or_flow(v_raw, line_no, source_name, depth=depth + 1)
        return result
    if raw in ("null", "Null", "NULL", "~"):
        return None
    if raw in ("true", "True", "TRUE"):
        return True
    if raw in ("false", "False", "FALSE"):
        return False
    if re.fullmatch(r"[+-]?[0-9]+", raw):
        return int(raw)
    return raw
