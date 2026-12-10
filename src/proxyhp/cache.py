"""Bounded store for assembled answers.

An entry is keyed by the full request coordinate ``(family, value)``: the same
text value can legitimately be asked about in two families, and a narrow
value-only key would let one overwrite the other.  The store is a classic
least-recently-used cache: a hit refreshes residency, and when the store is
full the longest-unused resident is evicted so a burst of distinct requests
cannot grow it without bound.

The capacity is a hard ceiling checked *before* inserting: with capacity zero
nothing is retained, and with capacity one exactly one entry survives (the
original off-by-one that kept ``capacity + 1`` residents is gone).

``entries()`` yields the public triple ``(kind, value, stat)`` where ``stat``
is exactly the mapping returned by :meth:`proxyhp.index.Index.examine`, so a
stored counter always agrees with the table.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 24
HEADER = b"PRO1"


class Cache:
    """A small key/value store with a bounded, LRU-managed resident count."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    @staticmethod
    def _key(kind, value):
        return kind, value

    def lookup(self, kind, value, meter=None):
        """Return a resident stat and refresh LRU position; else ``None``."""
        bump(meter, "query_ops")
        key = self._key(kind, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        self._items.move_to_end(key)
        return slot["stat"]

    def store(self, kind, value, stat, meter=None):
        """Insert or refresh one entry, evicting the LRU resident when full."""
        key = self._key(kind, value)
        if key in self._items:
            self._items.move_to_end(key)
            self._items[key] = {"kind": kind, "stat": stat}
            return
        if self._capacity == 0:
            return
        if len(self._items) >= self._capacity:
            self._items.pop(next(iter(self._items)))
        self._items[key] = {"kind": kind, "stat": stat}

    def peek(self, kind, value):
        slot = self._items.get(self._key(kind, value))
        return None if slot is None else slot["stat"]

    def clear(self):
        self._items.clear()

    def entries(self):
        return [
            (slot["kind"], value, slot["stat"])
            for (kind, value), slot in self._items.items()
        ]

    def dump(self, meter=None):
        """Deterministic encoding of the resident coordinate list."""
        payload = [
            [kind, value]
            for kind, value in sorted(self._items)
        ]
        return HEADER + json.dumps(
            payload, indent=1, ensure_ascii=False
        ).encode("utf-8")
