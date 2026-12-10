"""End to end wiring of intake, counters, store, answers and summary.

``Pipeline()`` builds an empty model; ``ingest`` folds a batch of raw rows
in (invalid and duplicate health-check ids are counted as refused and leave
no state); ``query`` answers a batch of raw requests (malformed requests
are refused instead of breaking the stream); ``snapshot`` returns the
deterministic compact state as bytes; ``metrics`` returns the counters;
``report`` summarises the last answers.  ``run`` does all of it in one call.

The snapshot is the canonical cell envelope serialised in fixed family and
value order, so replaying rows in a different order -- or writing one batch
in several chunks -- yields byte identical state.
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
        self._meter = {
            "cache_capacity": self._cache.capacity,
        }
        self._answers = []
        # Health-check ids already booked by this pipeline.  A repeated id is
        # the same check arriving twice: it is refused rather than folding a
        # second set of counts and a second max-fails observation.
        self._seen_hids = set()

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        """Validate and fold every row; return ``{"accepted", "rejected"}``."""
        rows = list(rows)
        accepted = 0
        rejected = 0
        for raw in rows:
            try:
                record = ingest.normalize_record(raw, self._meter)
            except ingest.Rejected:
                rejected += 1
                continue
            hid = record["hid"]
            if hid in self._seen_hids:
                rejected += 1
                continue
            self._seen_hids.add(hid)
            self._index.add(record, self._meter)
            accepted += 1
        # The counter table changed; cached answer stats from earlier batches
        # would be stale, so the accelerator starts cold for the next query.
        self._cache.clear()
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", accepted)
        ingest.bump(self._meter, "rejected", rejected)
        self._meter["entries"] = self._index.entries()
        self._meter["cache_entries"] = len(self._cache.entries())
        return {"accepted": accepted, "rejected": rejected}

    def query(self, requests):
        """Validate every request, then answer the canonical ones in order."""
        requests = list(requests)
        canonical = []
        rejected = 0
        for raw in requests:
            try:
                canonical.append(ingest.normalize_query(raw, self._meter))
            except ingest.Rejected:
                rejected += 1
        self._answers = query_module.answer_all(
            self._index, self._cache, canonical, self._meter
        )
        ingest.bump(self._meter, "queries_seen", len(requests))
        ingest.bump(self._meter, "queries_answered", len(self._answers))
        ingest.bump(self._meter, "queries_rejected", rejected)
        self._meter["entries"] = self._index.entries()
        self._meter["cache_entries"] = len(self._cache.entries())
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        payload = {
            "version": self._index.version,
            "cells": self._index.payload(),
        }
        return HEADER + json.dumps(
            payload, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")

    def report(self, truth=None, nbytes=None):
        metrics = dict(self._meter)
        if nbytes is not None:
            metrics["bytes"] = nbytes
        return report_module.build(self._answers, truth, metrics)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one corpus."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth, len(snapshot))
    return {
        "answers": answers,
        "report": summary,
        "snapshot": snapshot,
        "bytes": len(snapshot),
    }
