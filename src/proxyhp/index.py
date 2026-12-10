"""Per-key counters for all four answer families.

Every accepted record is folded into all four families (``proxy``,
``region``, ``grade`` and the derived ``window`` slot), so an answer never
scans the raw rows: each cell already holds the count, the five
lexicographically smallest health-check ids and the worst failure count seen
for that key.

Records are deduplicated by health-check id (``hid``).  Re-filing an id backs
its previous contribution out of every family before the new one is applied,
so the worst-failure gauge can only be raised by a record that is genuinely
booked -- a duplicate delivery never inflates a cell.

The table keeps no copy of the raw dictionaries: a dedup map holds one compact
positional tuple per id and each cell retains at most five ids.  Serialisation
emits cells on a fixed sorted key order with sorted id lists, so two folds of
the same batch -- whatever arrival order -- produce byte-identical state.

One ``index_ops`` unit is charged per filed family (four per record); the
pipeline adds the cross-family fifth-record surcharge on top.
"""

from __future__ import annotations

import json

from .ingest import MAX_K, EXTRA, bump

KINDS = ("proxy", "region", "grade", "window")
TOP = MAX_K
HEADER = b"PRO1"
STEP = 300
WINDOW_MOD = 7
BUILD_KINDS = KINDS

# Positional layout of the compact tuple stored per deduplicated id.
F_TS, F_PROXY, F_REGION, F_GRADE, F_PROBE, F_FAILS = range(6)
_FIELD_POS = {
    "proxy": F_PROXY,
    "region": F_REGION,
    "grade": F_GRADE,
    "probe": F_PROBE,
}


def window_of_ts(ts):
    """Canonical window slot derived from a timestamp."""
    return "t" + str(int(ts) // STEP % WINDOW_MOD)


def window_of(record):
    """Canonical window slot of a canonical record."""
    return window_of_ts(record["ts"])


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    if kind == "window":
        return window_of(record)
    return record[kind]


def _compact(record):
    return (
        record["ts"],
        record["proxy"],
        record["region"],
        record["grade"],
        record["probe"],
        record[EXTRA],
    )


def _tuple_value(kind, stored):
    """Family value read out of a compact storage tuple."""
    if kind == "window":
        return window_of_ts(stored[F_TS])
    return stored[_FIELD_POS[kind]]


class Index:
    """Counters keyed by ``(family, value)`` across all four families."""

    def __init__(self):
        # (kind, value) -> {"n": int, "top": [hid, ...<=5], "fails": int}
        self._cells = {}
        # hid -> compact tuple, so a duplicate delivery can be backed out
        self._records = {}
        # Retained as the public, append-only book name from the original
        # shape; the compact dedup map is the real store.
        self.records = []
        self._trail = []
        self.version = 1
        self.total = 0

    def _cell(self, kind, value):
        cell = self._cells.get((kind, value))
        if cell is None:
            cell = {"n": 0, "top": [], EXTRA: 0}
            self._cells[(kind, value)] = cell
        return cell

    def _recompute(self, kind, value):
        """Rebuild the top ids and worst-fails gauge of one cell.

        Used when a retraction invalidates the cached top five or the gauge;
        the common append path stays O(1).
        """
        members = [
            (hid, stored)
            for hid, stored in self._records.items()
            if _tuple_value(kind, stored) == value
        ]
        cell = self._cells[(kind, value)]
        cell["top"] = sorted(hid for hid, _ in members)[:TOP]
        cell[EXTRA] = max((stored[F_FAILS] for _, stored in members), default=0)

    def _apply_tuple(self, hid, stored, sign):
        """Add (sign=1) or retract (sign=-1) one compact tuple in all families."""
        fails = stored[F_FAILS]
        for kind in BUILD_KINDS:
            value = _tuple_value(kind, stored)
            cell = self._cell(kind, value)
            if sign == 1:
                cell["n"] += 1
                if fails > cell[EXTRA]:
                    cell[EXTRA] = fails
                if len(cell["top"]) < TOP or hid < cell["top"][-1]:
                    if hid not in cell["top"]:
                        cell["top"] = sorted(cell["top"] + [hid])[:TOP]
            else:
                cell["n"] -= 1
                # A retraction can disturb the cached top five or the
                # worst-fails gauge, so rebuild from surviving records.
                self._recompute(kind, value)
                if cell["n"] == 0:
                    # Drop emptied cells so the key footprint stays exact.
                    if self._cells.get((kind, value)) is cell:
                        del self._cells[(kind, value)]

    def add(self, record, meter=None):
        """File one canonical record, backing out a prior id if seen again."""
        bump(meter, "index_ops", len(BUILD_KINDS))
        hid = record["hid"]
        stored = _compact(record)
        previous = self._records.get(hid)
        if previous is not None:
            # Remove the stale tuple first so each retraction rebuilds from
            # the surviving records rather than the value being replaced.
            del self._records[hid]
            self._apply_tuple(hid, previous, -1)
            self.total -= 1
        self._apply_tuple(hid, stored, 1)
        self._records[hid] = stored
        self.total += 1

    def examine(self, kind, value, meter=None):
        """Return a fresh stat dict for one key; an empty stat when unknown."""
        cell = self._cells.get((kind, value))
        if cell is None:
            return {"n": 0, "top": [], EXTRA: 0}
        return {"n": int(cell["n"]), "top": list(cell["top"]), EXTRA: int(cell[EXTRA])}

    def entries(self):
        return len(self._cells)

    def keys(self):
        return sorted(self._cells)

    def cell_records(self):
        """Every cell as ``[kind, value, n, top, fails]`` in sorted order."""
        return [
            [kind, value, int(cell["n"]), list(cell["top"]), int(cell[EXTRA])]
            for (kind, value), cell in sorted(self._cells.items())
        ]

    def dump(self, meter=None):
        """Serialise the table deterministically without the raw trail."""
        payload = {
            "magic": "PRO1",
            "version": self.version,
            "cells": self.cell_records(),
        }
        return HEADER + json.dumps(
            payload, indent=1, ensure_ascii=False
        ).encode("utf-8")

    @classmethod
    def load(cls, data):
        """Rebuild an index from :meth:`dump` bytes."""
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        instance = cls()
        for kind, value, n, top, fails in payload.get("cells", []):
            instance._cells[(kind, value)] = {
                "n": int(n),
                "top": list(top),
                EXTRA: int(fails),
            }
        return instance
