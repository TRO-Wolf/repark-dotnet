"""Resolve catalog aliases without importing a secondary Iceberg implementation."""

from __future__ import annotations

from typing import TYPE_CHECKING

from ._dotnet import NativeCatalog
from ._types import TableIdentifier

if TYPE_CHECKING:
    from ..session import Session

Catalog = NativeCatalog


def resolve_table_identifier(session: Session, identifier: TableIdentifier) -> tuple[str, tuple[str, ...]]:
    parts = tuple(identifier.split(".")) if isinstance(identifier, str) else tuple(identifier)
    if not parts or any(not isinstance(p, str) or not p or "." in p for p in parts):
        raise ValueError("Expected catalog.namespace.table")
    if len(parts) >= 3 and parts[0] in session._catalogs:
        return parts[0], parts[1:]
    cur_cat = session._current_catalog
    cur_ns = session._current_namespace
    if cur_cat is not None and cur_cat in session._catalogs:
        if len(parts) == 1:
            if cur_ns:
                return cur_cat, (*cur_ns, parts[0])
            raise ValueError("Expected catalog.namespace.table")
        if len(parts) == 2:
            return cur_cat, parts
        if parts[0] not in session._catalogs:
            catalog = session._catalogs[cur_cat]
            try:
                if catalog.namespace_exists(parts[:-1]):
                    return cur_cat, parts
            except Exception:
                pass
    if len(parts) < 3:
        raise ValueError("Expected catalog.namespace.table")
    raise ValueError(f"Unknown catalog {parts[0]!r}")


def resolve_catalog(session: Session, identifier: TableIdentifier) -> tuple[NativeCatalog, tuple[str, ...]]:
    alias, parts = resolve_table_identifier(session, identifier)
    return session._catalogs[alias], parts
