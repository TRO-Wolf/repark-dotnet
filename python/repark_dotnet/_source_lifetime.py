"""Keep source registrations alive for their lazy plans, without retaining dead plans."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any
from weakref import ReferenceType, finalize, ref

if TYPE_CHECKING:
    from .session import Session


def _release_source(session_ref: ReferenceType[Session], name: str, owned_path: Path | None) -> None:
    session = session_ref()
    if session is not None:
        session._release_source(name, owned_path)
    elif owned_path is not None:
        owned_path.unlink(missing_ok=True)


class SourcePlan(dict[str, Any]):
    """One owner for a source, shared by frames, captured views and active streams."""

    def __init__(
        self, session: Session, operation: str, name: str, owned_path: Path | None, metadata: dict[str, Any] | None
    ) -> None:
        super().__init__(metadata or {}, op=operation, name=name)
        # Keep lifetime data outside the serialized plan. The finalizer must
        # never own the plan, its views, or the session that retains them.
        finalize(self, _release_source, ref(session), name, owned_path)


def keep_plan(plan: dict[str, Any]) -> None:
    """An ExitStack callback pins a plan until its query stream has closed."""
