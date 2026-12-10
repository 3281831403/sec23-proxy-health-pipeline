"""End to end wiring of intake, counters, store, answers and summary.

The intake is fed one row at a time so a very large batch never has to be
materialised twice, which keeps peak memory flat when a busy hour is replayed.
A refused row is dropped at the intake boundary: it is never filed, never
changes a counter or a byte of stored state, and is only counted as refused.

``Pipeline()`` builds an empty model; ``ingest`` folds a batch in; ``query``
answers one batch (malformed requests are skipped and counted);
``snapshot`` returns the stored state as deterministic bytes; ``metrics``
returns the counters; ``report`` summarises the last answers.  ``run`` does
all of it in one call.

The every-fifth-accepted-record surcharge is driven by a running accepted
total held on the pipeline, so filing one corpus in several chunks charges
exactly the same work as filing it in a single batch.  Folding new rows also
invalidates the answer cache: a resident stat must never describe counters
from before the newest accepted row.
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
        # Running accepted total across ingest calls (see module docstring).
        self._accepted_total = 0

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        """Validate and fold one batch; return ``{"accepted", "rejected"}``."""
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
            # Every fifth accepted record carries the cross-family surcharge:
            # two intake units and one counter unit.  Refused rows file
            # nothing and never pay it; the running total makes split batches
            # identical to one-shot ingestion.
            if self._accepted_total % 5 == 0:
                ingest.bump(self._meter, "ingest_ops", 2)
                ingest.bump(self._meter, "index_ops")

        # The counter table changed; cached answer stats from an earlier
        # query pass would be stale, so the accelerator starts cold.
        self._cache.clear()

        ingest.bump(self._meter, "rows_seen", seen)
        ingest.bump(self._meter, "accepted", accepted)
        self._meter["entries"] = self._index.entries()
        self._meter["cache_entries"] = len(self._cache.entries())
        return {"accepted": accepted, "rejected": rejected}

    def query(self, requests):
        """Validate a request batch and answer the canonical ones in order."""
        total = 0
        canonical = []
        rejected = 0
        for raw in requests:
            total += 1
            try:
                canonical.append(ingest.normalize_query(raw, self._meter))
            except ingest.Rejected:
                rejected += 1
                ingest.bump(self._meter, "queries_rejected")

        self._answers = query_module.answer_all(
            self._index, self._cache, canonical, self._meter
        )
        ingest.bump(self._meter, "queries_seen", total)
        ingest.bump(self._meter, "queries_answered", len(canonical))
        self._meter["entries"] = self._index.entries()
        self._meter["cache_entries"] = len(self._cache.entries())
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        """Deterministic bytes: sorted counter cells plus resident keys."""
        payload = {
            "version": self._index.version,
            "cells": self._index.cell_records(),
            "cache": [
                [kind, value]
                for kind, value in sorted(self._cache._items)
            ],
        }
        return HEADER + json.dumps(
            payload, indent=1, ensure_ascii=False
        ).encode("utf-8")

    def report(self, truth=None):
        return report_module.build(
            self._answers,
            truth,
            self.metrics(),
            index=self._index,
            cache=self._cache,
            nbytes=len(self.snapshot()),
        )


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one corpus."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    # Keep the reported watermark anchored to the exact bytes returned.
    summary["bytes"] = len(snapshot)
    return {
        "answers": answers,
        "report": summary,
        "snapshot": snapshot,
        "bytes": len(snapshot),
    }
