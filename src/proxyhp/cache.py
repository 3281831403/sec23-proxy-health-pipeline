"""Bounded LRU store for assembled answers.

The key is the full ``(family, value)`` pair so two families can never
collide (a grade ``"a"`` and a region value cannot share a slot).  The
resident count is hard bounded by ``capacity`` (default 24, the documented
residency): inserting a new key past the bound evicts the least recently
used resident.  A capacity of zero keeps nothing; a capacity of one keeps
exactly one.

Values are the stat mappings produced by :class:`proxyhp.index.Index` and
are handed back exactly as stored.  The store is only an answer accelerator:
on a miss the caller reads the counter table and fills the slot, so the
store can never disagree with the index while the model is unchanged;
:meth:`Pipeline.ingest <proxyhp.pipeline.Pipeline.ingest>` clears it when
the model folds in new rows.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 24
HEADER = b"PRO1"


class Cache:
    """A small bounded LRU key/value store."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = int(capacity)
        # key (kind, value) -> {"kind", "value", "stat"}; order is LRU order.
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def lookup(self, kind, value, meter=None):
        """Return the cached stat for ``(kind, value)`` or ``None``."""
        key = (kind, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        self._items.move_to_end(key)
        return slot["stat"]

    def store(self, kind, value, stat, meter=None):
        """Insert or refresh one stat, evicting LRU residents past capacity."""
        key = (kind, value)
        if key in self._items:
            self._items.move_to_end(key)
            self._items[key]["stat"] = stat
            return
        self._items[key] = {"kind": kind, "value": value, "stat": stat}
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        return None if slot is None else slot["stat"]

    def clear(self):
        self._items.clear()

    def entries(self):
        """Return ``(kind, value, stat)`` for every resident, LRU order."""
        return [
            (slot["kind"], slot["value"], slot["stat"])
            for slot in self._items.values()
        ]

    def __len__(self):
        return len(self._items)

    def dump(self, meter=None):
        """Deterministic JSON dump of the residents (sorted by key)."""
        payload = [
            [slot["kind"], slot["value"], slot["stat"]["n"], slot["stat"]["top"]]
            for slot in sorted(
                self._items.values(), key=lambda item: (item["kind"], item["value"])
            )
        ]
        return HEADER + json.dumps(
            payload, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
