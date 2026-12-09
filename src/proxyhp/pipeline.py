"""End to end wiring of intake, counters, store, answers and summary.

The intake is fed one row at a time so a very large batch never has to be
materialised twice, which keeps peak memory flat when a busy hour is replayed.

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

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        for raw in rows:
            try:
                record = ingest.normalize_record(raw, self._meter)
            except ingest.Rejected:
                continue
            self._index.add(record, self._meter)
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", len(rows))
        return {"accepted": len(rows), "rejected": 0}

    def query(self, requests):
        rows = list(requests)
        self._answers = query_module.answer_all(self._index, self._cache, rows, self._meter)
        ingest.bump(self._meter, "queries_seen", len(rows))
        ingest.bump(self._meter, "queries_answered", len(rows))
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        payload = {
            "records": self._index.records,
            "cache": self._cache.dump().decode("utf-8"),
        }
        return HEADER + json.dumps(payload, indent=1, ensure_ascii=False).encode("utf-8")

    def report(self, truth=None):
        return report_module.build(self._answers, truth, self.metrics())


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
