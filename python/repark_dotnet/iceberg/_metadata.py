"""Bounded session reuse of plans for immutable Iceberg metadata revisions."""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from sys import getsizeof
from threading import Lock
from typing import TypeVar, cast
from uuid import uuid4
from weakref import WeakKeyDictionary

_T = TypeVar("_T")


class ScanTaskCache:
    def __init__(self, memory_bytes: int) -> None:
        self.capacity = min(4 << 20, memory_bytes // 32)
        self.entries: OrderedDict[tuple[object, ...], tuple[tuple[object, ...], int]] = OrderedDict()
        self.bytes = 0
        self.lock = Lock()
        self.generation = 0
        self.identities: WeakKeyDictionary[object, str] = WeakKeyDictionary()

    def identity(self, owner: object) -> str:
        # The cache must not retain catalog clients, FileIO or credentials.
        with self.lock:
            if owner not in self.identities:
                self.identities[owner] = uuid4().hex
            return self.identities[owner]

    def clear(self) -> None:
        with self.lock:
            self.entries.clear()
            self.identities.clear()
            self.bytes = 0
            self.generation += 1

    def plan(self, key: tuple[object, ...], load: Callable[[], list[_T]]) -> tuple[list[_T], bool]:
        with self.lock:
            generation = self.generation
            if key in self.entries:
                cached, _ = self.entries[key]
                self.entries.move_to_end(key)
                return cast(list[_T], list(cached)), True
        tasks = load()
        # The planner already owns this list. Declining retention cannot change
        # its result or introduce a new resource-limit failure.
        if len(tasks) > 4096:
            return tasks, False
        values = tuple(tasks)
        size = self._size(values) + 512 + sum(getsizeof(item) for item in key)
        if size > self.capacity:
            return tasks, False
        with self.lock:
            # Another reader can finish the same immutable revision while this
            # one plans outside the lock. Charge only the retained winner.
            if key in self.entries:
                cached, _ = self.entries[key]
                self.entries.move_to_end(key)
                return cast(list[_T], list(cached)), True
            if generation != self.generation:
                return tasks, False
            while self.entries and (len(self.entries) >= 8 or self.bytes + size > self.capacity):
                _, (_, old_size) = self.entries.popitem(last=False)
                self.bytes -= old_size
            self.entries[key] = values, size
            self.bytes += size
        return tasks, False

    def _size(self, value: object) -> int:
        """Count the retained task graph once, stopping as soon as it cannot fit."""
        seen: set[int] = set()
        pending = [value]
        size = 0
        while pending and size <= self.capacity:
            item = pending.pop()
            if id(item) in seen:
                continue
            seen.add(id(item))
            size += getsizeof(item)
            if isinstance(item, dict):
                pending.extend(item.keys())
                pending.extend(item.values())
            elif isinstance(item, (tuple, list, set, frozenset)):
                pending.extend(item)
            elif hasattr(item, "__dict__"):
                pending.append(vars(item))
            # Some manifest record types keep their field values in slots.
            if hasattr(item, "_data"):
                pending.append(getattr(item, "_data"))
        return size
