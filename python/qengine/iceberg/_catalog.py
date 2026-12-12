"""Resolve catalog aliases without importing a secondary Iceberg implementation."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ._dotnet import NativeCatalog
from ._types import TableIdentifier

if TYPE_CHECKING:
    from ..session import Session

Catalog = NativeCatalog


def resolve_catalog(session: Session, identifier: TableIdentifier) -> tuple[NativeCatalog, tuple[str, ...]]:
    parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
    if len(parts) < 3 or any(not isinstance(p, str) or not p or "." in p for p in parts):
        raise ValueError("Expected catalog.namespace.table")
    if parts[0] not in session._catalogs:
        raise ValueError(f"Unknown catalog {parts[0]!r}")
    return session._catalogs[parts[0]], parts[1:]
