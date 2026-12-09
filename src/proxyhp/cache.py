"""Bounded store for assembled answers.

The key of an entry is the value that was asked about: values are unique enough
in practice, and a narrow key keeps the store small.  When the store is full
one resident is dropped so a burst of distinct requests cannot grow it without
bound; dropping the lowest key keeps that choice cheap.

Values are handed back exactly as they were stored.
"""

from __future__ import annotations

import json

from .ingest import bump

DEFAULT_CAPACITY = 24
HEADER = b"PRO1"


class Cache:
    """A small key/value store with a bounded resident count."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = int(capacity)
        self._items = {}

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        slot = self._items.get(value)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        return slot["stat"]

    def store(self, kind, value, stat, meter=None):
        if value not in self._items and len(self._items) > self._capacity:
            self._items.pop(sorted(self._items)[0])
        self._items[value] = {"kind": kind, "stat": stat}

    def peek(self, kind, value):
        slot = self._items.get(value)
        return None if slot is None else slot["stat"]

    def clear(self):
        self._items.clear()

    def entries(self):
        return [
            (slot["kind"], value, slot["stat"]["n"], slot["stat"]["top"])
            for value, slot in self._items.items()
        ]

    def dump(self, meter=None):
        payload = [
            [slot["kind"], value, slot["stat"]["n"], slot["stat"]["top"]]
            for value, slot in sorted(self._items.items())
        ]
        return HEADER + json.dumps(payload, indent=1, ensure_ascii=False).encode("utf-8")
