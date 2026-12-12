"""Tuple-compatible named rows."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any, SupportsIndex, cast, overload


class Row(tuple[Any, ...]):
    """Construct a row from keyword fields or use positional field names as a row factory.

    The data source determines the types of the values exposed by each row.
    """

    __fields__: tuple[str, ...]

    def __new__(cls, *values: object, **fields: object) -> Row:
        if fields and values:
            raise TypeError("Use either positional values or named values to construct a Row")
        return cls._named(tuple(fields), tuple(fields.values())) if fields else tuple.__new__(cls, values)

    @classmethod
    def _named(cls, names: Iterable[str], values: Iterable[object]) -> Row:
        row = tuple.__new__(cls, values)
        row.__fields__ = tuple(names)
        return row

    def __call__(self, *values: object) -> Row:
        if hasattr(self, "__fields__") or not all(isinstance(name, str) for name in self):
            raise TypeError("Call Row('field', ...) to construct a row factory")
        if len(self) != len(values):
            raise ValueError("Provide one value per Row field")
        return self._named(cast(tuple[str, ...], self), values)

    def _fields(self) -> tuple[str, ...]:
        try:
            return object.__getattribute__(self, "__fields__")
        except AttributeError:
            raise TypeError("Positional Row has no named fields") from None

    @overload
    def __getitem__(self, key: SupportsIndex | str, /) -> Any: ...

    @overload
    def __getitem__(self, key: slice, /) -> tuple[Any, ...]: ...

    def __getitem__(self, key: SupportsIndex | slice | str) -> Any:
        if isinstance(key, str):
            try:
                key = self._fields().index(key)
            except (TypeError, ValueError):
                raise KeyError(key) from None
        return super().__getitem__(key)

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name) from None

    def __contains__(self, value: object) -> bool:
        names = getattr(self, "__fields__", None)
        return value in names if names is not None else super().__contains__(value)

    def __reduce__(self) -> tuple[Callable[..., Row], tuple[object, ...]]:
        names = getattr(self, "__fields__", None)
        return (Row, tuple(self)) if names is None else (Row._named, (names, tuple(self)))

    def asDict(self, recursive: bool = False) -> dict[str, Any]:
        return {name: _as_dict(value) if recursive else value for name, value in zip(self._fields(), self)}

    def __repr__(self) -> str:
        names = getattr(self, "__fields__", None)
        if names is None:
            return "<Row(" + ", ".join(repr(value) for value in self) + ")>"
        return "Row(" + ", ".join(f"{name}={value!r}" for name, value in zip(names, self)) + ")"


def _as_dict(value: object) -> object:
    if isinstance(value, Row):
        return value.asDict(recursive=True)
    if isinstance(value, list):
        return [_as_dict(item) for item in value]
    if isinstance(value, dict):
        return {item: _as_dict(entry) for item, entry in value.items()}
    return value
