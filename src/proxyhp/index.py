"""Per-family counter table with bounded ranking trails.

The table is the single source of truth for answers.  Every accepted record
contributes to all four families (``proxy``, ``region``, ``grade`` and the
derived ``window`` bucket), so the agent / region / grade / window cuts can
never disagree: one canonical record feeds exactly one cell per family and
the table therefore holds the fixed 36 documented keys
(20 proxy + 5 region + 4 grade + 7 window).

Each cell keeps the total count, the largest ``fails`` value among its
members (the answer's ``fails`` field) and the five smallest health-check
identifiers (the contract only ever asks for ``k <= MAX_K``).  Keeping only
the five smallest ids makes the stored state independent of arrival order
and keeps the serialised table a fixed-size envelope as the corpus grows.

One unit of ``index_ops`` is charged per filed family per record (four per
record); a counter read charges one ``index_reads`` unit.  Serialisation is
deterministic: cells are emitted in fixed family order and sorted by value,
with no wall clock or other run dependent reading.
"""

from __future__ import annotations

import json

from .ingest import FAMILIES, bump, canonical_window

TOP = 5
EXTRA = "fails"
HEADER = b"PRO1"

_FAMILY_ORDER = {family: index for index, family in enumerate(FAMILIES)}


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    if kind == "window":
        return canonical_window(record["ts"])
    return record[kind]


class Cell:
    """One ``(family, value)`` bucket."""

    __slots__ = ("n", "top", "fails")

    def __init__(self):
        self.n = 0
        # The up-to-TOP smallest identifiers, always sorted lexicographically.
        self.top = []
        # Largest fails value seen in this bucket (0 when empty).
        self.fails = 0


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._cells = {}
        # Compatibility attribute: the fixed table is the compact cell
        # envelope, not a second copy of every row.
        self.records = []
        self.version = 1
        self.total = 0

    def add(self, record, meter=None):
        """Fold one canonical record into every family cell."""
        self.total += 1
        for kind in FAMILIES:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._cells.get((kind, value))
            if cell is None:
                cell = Cell()
                self._cells[(kind, value)] = cell
            cell.n += 1
            fails = int(record[EXTRA])
            if fails > cell.fails:
                cell.fails = fails
            hid = str(record["hid"])
            cell.top.append(hid)
            cell.top.sort()
            if len(cell.top) > TOP:
                del cell.top[TOP:]

    def examine(self, kind, value, meter=None):
        """Return the current ``{n, top, fails}`` stat for one key."""
        bump(meter, "index_reads")
        cell = self._cells.get((kind, value))
        if cell is None:
            return {"n": 0, "top": [], EXTRA: 0}
        return {
            "n": int(cell.n),
            "top": list(cell.top),
            EXTRA: int(cell.fails),
        }

    def entries(self):
        """Number of live ``(family, value)`` cells."""
        return len(self._cells)

    def keys(self):
        return list(self._cells)

    def ordered_cells(self):
        """Cells in canonical (family order, value) order."""
        return sorted(
            self._cells.items(),
            key=lambda item: (_FAMILY_ORDER.get(item[0][0], len(_FAMILY_ORDER)),
                              item[0][1]),
        )

    def payload(self):
        """Deterministic JSON-ready cell rows."""
        return [
            [kind, value, cell.n, list(cell.top), int(cell.fails)]
            for (kind, value), cell in self.ordered_cells()
        ]

    def dump(self, meter=None):
        """Compact deterministic serialisation of the counter table."""
        payload = {"version": self.version, "cells": self.payload()}
        return HEADER + json.dumps(
            payload, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")

    @classmethod
    def load(cls, data):
        """Inverse of :meth:`dump` for the compact cell envelope."""
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        rows = payload.get("cells", payload) if isinstance(payload, dict) else payload
        instance = cls()
        for row in rows:
            kind, value, n, top = row[0], row[1], row[2], row[3]
            max_fails = int(row[4]) if len(row) > 4 else 0
            cell = Cell()
            cell.n = int(n)
            cell.top = list(top)[:TOP]
            cell.fails = max_fails
            instance._cells[(kind, value)] = cell
            instance.total += cell.n
        return instance
