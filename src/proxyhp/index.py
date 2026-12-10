"""Per-key counters for every answer family.

All four families are filed while a record is ingested, so an answer never
has to scan the raw rows: the table itself holds the count, the five
lexicographically smallest health-check ids and the worst failure count seen
for each key.

Records are deduplicated by health-check id (``hid``).  Re-filing an id backs
its old contribution out of every family before the new one is applied, so the
"worst failure count" can only ever be raised by a record that is genuinely
booked, never by a duplicate delivery.

The table keeps no copy of the raw rows and no per-record dictionary: a
deduplication map holds one compact positional tuple per id and the cells hold
only five ids each.  This keeps a busy-hour replay flat in memory.  Its
serialisation is small and independent of arrival order -- cells emit on a
fixed sorted key order and every id list is sorted, so a shuffled replay
yields byte-identical output.

One unit is charged per filed family (four in total per record); the pipeline
adds one further cross-family unit on every fifth accepted record.
"""

from __future__ import annotations

import json

from .ingest import MAX_K, bump

KINDS = ("proxy", "region", "grade", "window")
TOP = MAX_K
EXTRA = "fails"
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
        # (kind, value) -> {"n": int, "top": list[str], "fails": int}
        self._cells = {}
        # hid -> compact tuple, so a duplicate delivery can be backed out
        self._records = {}
        self.records = []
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

        Only invoked when a retraction invalidates the cached top five, so the
        common append path stays O(1) while the table never stores more than
        five ids per key.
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
                # A retraction can disturb either the cached top five or the
                # worst-fails gauge, so rebuild the cell from the surviving
                # records whenever the leaving id was part of its state.
                self._recompute(kind, value)

    def add(self, record, meter=None):
        """File one canonical record, backing out a prior id if seen again."""
        bump(meter, "index_ops", len(BUILD_KINDS))
        hid = record["hid"]
        stored = _compact(record)
        previous = self._records.get(hid)
        if previous is not None:
            # Drop the stale tuple first so the retraction rebuilds each cell
            # from the surviving records, not from the value being replaced.
            del self._records[hid]
            self._apply_tuple(hid, previous, -1)
            self.total -= 1
        self._apply_tuple(hid, stored, 1)
        self._records[hid] = stored
        self.total += 1

    def examine(self, kind, value, meter=None):
        """Return the stored counters for one key, or an empty stat."""
        cell = self._cells.get((kind, value))
        if cell is None:
            return {"n": 0, "top": [], EXTRA: 0}
        return {"n": cell["n"], "top": list(cell["top"]), EXTRA: cell[EXTRA]}

    def entries(self):
        return len(self._cells)

    def keys(self):
        return list(self._cells)

    def dump(self, meter=None):
        """Serialise the table deterministically, without the raw records."""
        payload = {
            "magic": "PRO1",
            "version": self.version,
            "cells": [
                [kind, value, cell["n"], list(cell["top"]), cell[EXTRA]]
                for (kind, value), cell in sorted(self._cells.items())
            ],
        }
        return HEADER + json.dumps(payload, indent=1, ensure_ascii=False).encode("utf-8")

    @classmethod
    def load(cls, data):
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
