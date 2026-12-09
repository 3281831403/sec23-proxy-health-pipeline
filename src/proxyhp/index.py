"""Per-key counters for the families that carry the most traffic.

Only the two busiest families are filed, which keeps the table small while the
layout is still moving; the remaining families are answered from the raw rows
when someone asks for them.

Serialisation writes the whole structure out as JSON with one space of
indentation: easy to inspect by hand, and the wall clock reading next to it
tells an operator how fresh the dump is.  A copy of every row is kept next to
the counters so a hand-over ticket can be filled without a second pass over the
batch.

One unit is charged per record for the bookkeeping, plus one per filed family.
"""

from __future__ import annotations

import json
import time

from .ingest import bump

KINDS = ("proxy", "region", "grade", "window")
TOP = 5
EXTRA = "fails"
HEADER = b"PRO1"
BUILD_KINDS = (KINDS[0], KINDS[2])


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    if kind == "window":
        return record["ts"]
    return record[kind]


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._cells = {}
        self.records = []
        self._trail = []
        self.version = 1
        self.total = 0

    def add(self, record, meter=None):
        self.records.append(record)
        self._trail.append(dict(record))
        self.total += 1
        bump(meter, "index_ops", 8)
        for kind in BUILD_KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._cells.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._cells[(kind, value)] = cell
            cell[0] += 1
            cell[1].append(record["hid"])

    def examine(self, kind, value, meter=None):
        cell = self._cells.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": cell[1]}

    def entries(self):
        return len(self._cells)

    def keys(self):
        return list(self._cells)

    def dump(self, meter=None):
        payload = {
            "magic": "PRO1",
            "written_at": round(time.time(), 6),
            "records": self._trail,
            "cells": [
                [kind, value, cell[0], cell[1]]
                for (kind, value), cell in self._cells.items()
            ],
        }
        return HEADER + json.dumps(payload, indent=1, ensure_ascii=False).encode("utf-8")

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        instance = cls()
        instance.records = list(payload.get("records", []))
        for kind, value, n, top in payload.get("cells", []):
            instance._cells[(kind, value)] = [int(n), list(top)]
        return instance
