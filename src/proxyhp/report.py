"""Run summary: the flat hand-over record for one batch.

The summary carries every batch counter (rows and requests seen / accepted
or rejected, correct answers and agreement against an optional truth map,
every work meter, the live cell count -- the table water level -- and the
cache residency count plus its bound) and a deterministic digest of the
answered tuples.

There is deliberately no wall-clock reading: replaying the same batch in a
different row order must produce the same summary, and a clock would make
every replay look different.
"""

from __future__ import annotations

import hashlib
import json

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


def matches_truth(hit, wanted):
    """Exact triple comparison against the independent oracle answer."""
    return (
        int(hit["count"]) == int(wanted[0])
        and list(hit["top"]) == list(wanted[1])
        and int(hit["fails"]) == int(wanted[2])
    )


def digest_of(hits):
    """Stable digest of the answered tuples in answer order."""
    material = json.dumps(
        [
            [hit["qid"], int(hit["count"]), list(hit["top"]), int(hit["fails"])]
            for hit in hits
        ],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def build(hits, truth=None, metrics=None):
    """Collect the counters for a run."""
    metrics = metrics or {}

    correct = 0
    seen = 0
    if truth:
        for hit in hits:
            wanted = truth.get(hit["qid"])
            if wanted is None:
                continue
            seen += 1
            if matches_truth(hit, wanted):
                correct += 1
    accuracy = (correct / seen) if seen else 0.0

    return {
        "queries_answered": len(hits),
        "rows_seen": int(metrics.get("rows_seen", 0)),
        "accepted": int(metrics.get("accepted", 0)),
        "rejected": int(metrics.get("rejected", 0)),
        "queries_seen": int(metrics.get("queries_seen", 0)),
        "queries_rejected": int(metrics.get("queries_rejected", 0)),
        "correct": correct,
        "accuracy": accuracy,
        "ingest_ops": int(metrics.get("ingest_ops", 0)),
        "index_ops": int(metrics.get("index_ops", 0)),
        "query_ops": int(metrics.get("query_ops", 0)),
        "index_reads": int(metrics.get("index_reads", 0)),
        "cache_hits": int(metrics.get("cache_hits", 0)),
        "cache_misses": int(metrics.get("cache_misses", 0)),
        "entries": int(metrics.get("entries", 0)),
        "cache_entries": int(metrics.get("cache_entries", 0)),
        "cache_capacity": int(metrics.get("cache_capacity", 0)),
        "digest": digest_of(hits),
        "version": 1,
        # Convenience mirror of the snapshot length; required by the shape
        # contract and kept out of FIELDS because it is not a batch counter.
        "bytes": int(metrics.get("bytes", 0)),
    }
