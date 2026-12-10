"""Run summary: the flat hand-over record for one batch.

The summary carries every batch counter, the answer quality against an
optional independent truth table, every work meter, the live counter-cell
count (the table water level), the cache residency count and the snapshot
size in bytes, plus a deterministic digest of the answered tuples.

Everything here is deterministic: the digest is built from the answer tuples
sorted by request id and no wall-clock reading is emitted, so replaying the
same batch in a different row order produces the same summary.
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


def matches_truth(hit, wanted):
    """Exact triple comparison against an independent oracle answer."""
    return (
        int(hit["count"]) == int(wanted[0])
        and list(hit["top"]) == list(wanted[1])
        and int(hit[EXTRA]) == int(wanted[2])
    )


def quality(hits, truth):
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
        if matches_truth(hit, wanted):
            correct += 1
    return correct, (float(correct) / seen if seen else 0.0)


def digest_of(hits):
    """Stable sha256 over the answered tuples ordered by request id."""
    material = json.dumps(
        sorted(
            (
                [
                    hit["qid"],
                    int(hit["count"]),
                    list(hit["top"]),
                    int(hit[EXTRA]),
                ]
                for hit in hits
            ),
            key=lambda item: item[0],
        ),
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def build(hits, truth=None, metrics=None, index=None, cache=None, nbytes=None):
    """Collect the counters, quality gauges and residency gauges for a run."""
    metrics = metrics or {}
    correct, accuracy = quality(hits, truth)

    def meter(key):
        return int(metrics.get(key, 0))

    if index is not None:
        entries = index.entries()
    else:
        entries = meter("entries")
    if cache is not None:
        cache_entries = len(cache.entries())
    else:
        cache_entries = meter("cache_entries")

    if nbytes is None:
        nbytes = int(metrics.get("bytes", 0))

    return {
        "queries_answered": len(hits),
        "rows_seen": meter("rows_seen"),
        "accepted": meter("accepted"),
        "rejected": meter("rejected"),
        "queries_seen": meter("queries_seen"),
        "queries_rejected": meter("queries_rejected"),
        "correct": correct,
        "accuracy": accuracy,
        "ingest_ops": meter("ingest_ops"),
        "index_ops": meter("index_ops"),
        "query_ops": meter("query_ops"),
        "index_reads": meter("index_reads"),
        "cache_hits": meter("cache_hits"),
        "cache_misses": meter("cache_misses"),
        "entries": int(entries),
        "cache_entries": int(cache_entries),
        "digest": digest_of(hits),
        "bytes": int(nbytes),
        "version": 1,
    }
