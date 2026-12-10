"""Run summary.

The summary is the only thing most operators look at, so it stays small and
flat.  It carries every batch counter, the answer quality against an optional
truth table, the two residency gauges (counter cells and cached residents),
the stored-state watermark in bytes and a digest of the answers.

Everything here is deterministic.  The digest is computed over the answers
sorted by request id, so the same corpus produces the same digest regardless
of the order the requests happened to arrive in, and no wall-clock reading is
emitted.
"""

from __future__ import annotations

import hashlib
import json

from .ingest import EXTRA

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


def _quality(hits, truth):
    """Return ``(correct, accuracy)`` over answers that carry a truth."""
    if not truth:
        return 0, 0.0
    correct = 0
    seen = 0
    for hit in hits:
        wanted = truth.get(hit["qid"])
        if wanted is None:
            continue
        seen += 1
        if (
            int(hit["count"]) == int(wanted[0])
            and list(hit["top"]) == list(wanted[1])
            and hit[EXTRA] == wanted[2]
        ):
            correct += 1
    return correct, (float(correct) / seen if seen else 0.0)


def _digest(hits):
    material = json.dumps(
        sorted(
            (hit["qid"], int(hit["count"]), list(hit["top"]), hit[EXTRA])
            for hit in hits
        ),
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def build(hits, truth=None, metrics=None, index=None, cache=None, snapshot=b""):
    """Collect the counters, quality gauges and residency gauges for a run."""
    metrics = metrics or {}
    correct, accuracy = _quality(hits, truth)

    def meter(key):
        return int(metrics.get(key, 0))

    summary = {
        "rows_seen": meter("rows_seen"),
        "accepted": meter("accepted"),
        "rejected": meter("rejected"),
        "queries_seen": meter("queries_seen"),
        "queries_answered": len(hits),
        "queries_rejected": meter("queries_rejected"),
        "correct": correct,
        "accuracy": accuracy,
        "ingest_ops": meter("ingest_ops"),
        "index_ops": meter("index_ops"),
        "query_ops": meter("query_ops"),
        "index_reads": meter("index_reads"),
        "cache_hits": meter("cache_hits"),
        "cache_misses": meter("cache_misses"),
        "entries": index.entries() if index is not None else 0,
        "cache_entries": len(cache.entries()) if cache is not None else 0,
        "digest": _digest(hits),
        "bytes": len(snapshot),
        "version": 1,
    }
    return summary
