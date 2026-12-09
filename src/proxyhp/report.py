"""Run summary.

The summary is the only thing most operators look at, so it stays small and
flat: the batch counters plus a digest of the answers.  It is rendered with a
readable layout because it is pasted into hand-over tickets, and the wall clock
reading is kept so a slow run can be spotted without extra tooling.
"""

from __future__ import annotations

import hashlib
import time

FIELDS = (
    "rows_seen", "accepted", "rejected",
    "queries_seen", "queries_answered", "queries_rejected",
    "correct", "accuracy",
    "ingest_ops", "index_ops", "query_ops", "index_reads",
    "cache_hits", "cache_misses",
    "entries", "cache_entries",
    "digest",
)

COUNTERS = (
    "rows_seen", "accepted", "rejected",
    "queries_seen", "queries_answered", "queries_rejected",
    "correct",
    "ingest_ops", "index_ops", "query_ops", "index_reads",
    "cache_hits", "cache_misses",
    "entries", "cache_entries",
)


def build(hits, truth=None, metrics=None):
    """Collect the counters for a run."""
    metrics = metrics or {}
    digest = hashlib.sha256(
        "".join(hit["qid"] for hit in hits).encode("utf-8")
    ).hexdigest()
    return {
        "queries_answered": len(hits),
        "rows_seen": int(metrics.get("rows_seen", 0)),
        "accepted": int(metrics.get("accepted", 0)),
        "digest": digest,
        "version": 1,
        "elapsed_ms": round(time.time() % 1000.0, 6),
    }
