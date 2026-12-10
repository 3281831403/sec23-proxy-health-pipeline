"""End to end wiring of intake, counters, store, answers and summary.

The intake is fed one row at a time so a very large batch never has to be
materialised twice, which keeps peak memory flat when a busy hour is replayed.
A refused row is dropped at the intake boundary -- it is never filed, never
changes a counter or a byte of stored state, and is only counted as refused.

``Pipeline()`` builds an empty model; ``ingest`` folds a batch in; ``query``
answers one batch; ``snapshot`` returns the stored state as bytes;
``metrics`` returns the counters; ``report`` summarises the last answers.
``run`` does all of it in one call.
"""

from __future__ import annotations

import json

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"PRO1"


class Pipeline:
    """Model state for one corpus."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []
        # Running accepted total, kept across ingest calls so the
        # every-fifth-record surcharge is identical whether a corpus is filed
        # in one batch or split into many.
        self._accepted_total = 0

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        """Fold one batch in, streaming each row through validation."""
        seen = 0
        accepted = 0
        rejected = 0
        for raw in rows:
            seen += 1
            try:
                record = ingest.normalize_record(raw, self._meter)
            except ingest.Rejected:
                rejected += 1
                ingest.bump(self._meter, "rejected")
                continue
            self._index.add(record, self._meter)
            accepted += 1
            self._accepted_total += 1
            # Every fifth *accepted* record carries the cross-family
            # surcharge: two intake units and one counter unit.  Refused rows
            # file nothing and therefore never pay it.  The counter is the
            # running accepted total, so splitting a batch into pieces charges
            # exactly what one batch would.
            if self._accepted_total % 5 == 0:
                ingest.bump(self._meter, "ingest_ops", 2)
                ingest.bump(self._meter, "index_ops")
        ingest.bump(self._meter, "rows_seen", seen)
        ingest.bump(self._meter, "accepted", accepted)
        self._meter["entries"] = self._index.entries()
        return {"accepted": accepted, "rejected": rejected}

    def query(self, requests):
        """Validate and answer one batch; malformed requests are refused."""
        canonical = []
        rejected = 0
        for raw in requests:
            try:
                canonical.append(ingest.normalize_query(raw, self._meter))
            except ingest.Rejected:
                rejected += 1
                ingest.bump(self._meter, "queries_rejected")
        self._answers = query_module.answer_all(
            self._index, self._cache, canonical, self._meter
        )
        ingest.bump(self._meter, "queries_seen", len(canonical) + rejected)
        ingest.bump(self._meter, "queries_answered", len(canonical))
        # residency gauges, refreshed after every answer pass
        self._meter["entries"] = self._index.entries()
        self._meter["cache_entries"] = len(self._cache.entries())
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        """Deterministic bytes: compact cells plus the cache key list."""
        payload = {
            "cells": [
                [kind, value, cell["n"], list(cell["top"]), cell[ingest.EXTRA]]
                for (kind, value), cell in sorted(self._index._cells.items())
            ],
            "cache": [
                [kind, value] for kind, value in sorted(self._cache._items)
            ],
        }
        return HEADER + json.dumps(payload, indent=1, ensure_ascii=False).encode("utf-8")

    def report(self, truth=None):
        return report_module.build(
            self._answers,
            truth,
            self.metrics(),
            index=self._index,
            cache=self._cache,
            snapshot=self.snapshot(),
        )


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one corpus."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    return {
        "answers": answers,
        "report": pipe.report(truth),
        "snapshot": snapshot,
        "bytes": len(snapshot),
    }
