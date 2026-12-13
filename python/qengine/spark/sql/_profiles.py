"""Explicit, session-local Repark TOML profiles for the native Spark façade."""

from __future__ import annotations

import sys
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from importlib import import_module
from os import PathLike
from pathlib import Path
from typing import TypeVar

from ._iceberg import PREFIX


@dataclass(frozen=True)
class SessionProfile:
    source: Path
    name: str
    app_name: str | None
    settings: dict[str, str | int | bool]


_SESSION_KEYS = {
    "batch_size": "qengine.batchSize",
    "execution_parallelism": "qengine.executionParallelism",
    "parquet_parallelism": "qengine.parquetParallelism",
    "memory_limit_gb": "qengine.maxMemoryBytes",
}


def _table(value: object, name: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError(f"Expected a TOML table for {name}")
    return value


def _flatten(table: dict[str, object], prefix: str = "") -> Iterator[tuple[str, str | int | bool]]:
    # Both TOML dotted keys and quoted Spark property names are common.
    for name, value in table.items():
        key = prefix + name
        if isinstance(value, dict):
            if not value:
                raise ValueError(f"Empty configuration table for {key}")
            yield from _flatten(value, key + ".")
        elif isinstance(value, (str, int, bool)):
            yield key, value
        else:
            raise ValueError(f"Expected a string, integer or boolean for {key}")


def _layer(data: dict[str, object]) -> tuple[str | None, dict[str, str | int | bool]]:
    extra = data.keys() - {"conf", "session", "catalog"}
    if extra:
        raise ValueError(f"Unsupported profile section {min(extra)!r}")
    settings: dict[str, str | int | bool] = {}

    def add(key: str, value: str | int | bool) -> None:
        if key in settings:
            raise ValueError(f"Duplicate configuration key {key!r}")
        settings[key] = value

    name = None
    for key, value in _table(data.get("session", {}), "session").items():
        if key == "app_name":
            if not isinstance(value, str) or not value.strip():
                raise ValueError("app_name requires a nonempty string")
            name = value
        elif key not in _SESSION_KEYS:
            raise ValueError(f"Unsupported session setting {key!r}")
        elif type(value) is not int or value < 1:
            raise ValueError(f"{key} requires a positive integer")
        else:
            add(_SESSION_KEYS[key], value << 30 if key == "memory_limit_gb" else value)
    for key, value in _flatten(_table(data.get("conf", {}), "conf")):
        add(key, value)
    for alias, block in _table(data.get("catalog", {}), "catalog").items():
        if not alias.isidentifier() or not block:
            raise ValueError(f"Expected a nonempty catalog block for {alias!r}")
        for key, value in _flatten(_table(block, alias)):
            add(f"{PREFIX}{alias}.{key}", value)
    return name, settings


def read_profile(path: str | PathLike[str], profile: str) -> SessionProfile:
    if not isinstance(profile, str) or not profile.strip():
        raise ValueError("Expected a nonempty profile name")
    source = Path(path).expanduser().resolve(strict=True)
    if sys.version_info >= (3, 11):
        import tomllib as parser
    else:
        try:
            parser = import_module("tomli")
        except ModuleNotFoundError:
            raise ImportError("Install qengine[profiles] to use TOML on Python 3.10") from None
    with source.open("rb") as stream:
        try:
            document = parser.load(stream)
        except (ValueError, RecursionError):
            raise ValueError(f"Invalid TOML in {source.name}") from None
    if profile not in document:
        raise ValueError(f"Unknown profile {profile!r} in {source.name}")
    name, settings = _layer(_table(document.get("default", {}), "default"))
    if profile != "default":
        app, overrides = _layer(_table(document[profile], profile))
        name = app or name
        overlay(settings, overrides)
    return SessionProfile(source, profile, name, settings)


_T = TypeVar("_T")


def overlay(settings: dict[str, _T], overrides: Mapping[str, _T]) -> None:
    """Replace each catalog as a unit so grants cannot cross warehouse boundaries."""
    aliases = {key[len(PREFIX) :].split(".", 1)[0] for key in overrides if key.startswith(PREFIX)}
    if aliases:
        for key in list(settings):
            if key.startswith(PREFIX) and key[len(PREFIX) :].split(".", 1)[0] in aliases:
                del settings[key]
    settings.update(overrides)
