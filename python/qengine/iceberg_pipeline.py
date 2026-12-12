"""Compatibility import for the Iceberg append consumer."""

from .iceberg.pipeline import drain_appends

__all__ = ["drain_appends"]
