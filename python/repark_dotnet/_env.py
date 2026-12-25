"""Environment variable helpers with legacy QENGINE_* fallback."""

from __future__ import annotations

import os
from collections.abc import Mapping


def env_get(name: str, env: Mapping[str, str] | None = None) -> str | None:
    """Return env[name], falling back to legacy QENGINE_* when REPARK_* is unset or empty."""
    source = os.environ if env is None else env
    value = source.get(name)
    if value:
        return value
    if name.startswith("REPARK_"):
        legacy = source.get("QENGINE_" + name[len("REPARK_") :])
        if legacy:
            return legacy
    return value


def has_iceberg_env(env: Mapping[str, str] | None = None) -> bool:
    """Return True if any REPARK_ICEBERG_* or legacy QENGINE_ICEBERG_* env var is present."""
    source = os.environ if env is None else env
    return any(var.startswith(("REPARK_ICEBERG_", "QENGINE_ICEBERG_")) for var in source)
