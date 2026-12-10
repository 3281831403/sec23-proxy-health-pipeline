"""Answering requests through the bounded store and the counter table.

Every request first consults the store: a resident answer is reused for one
unit of work and never touches the counters.  On a miss the answer is read
from the counter table (one counter read), filed in the store for later
requests, and charged one extra unit, so a request stream that revisits the
same hot keys gets progressively cheaper while a stream of distinct keys
pays one lookup plus one counter read each.

A malformed request is refused upstream and never reaches this module, so one
answer is produced per accepted request -- a bad request can no longer stall
the whole answer stream.
"""

from __future__ import annotations

from .ingest import EXTRA, bump


def answer(index, cache, query, meter=None):
    """Answer one canonical request, using the store when possible."""
    kind = query["field"]
    value = query["value"]
    size = int(query["k"])

    stat = cache.lookup(kind, value, meter)
    if stat is None:
        bump(meter, "query_ops")
        bump(meter, "index_reads")
        stat = index.examine(kind, value, meter)
        cache.store(kind, value, stat, meter)

    return {
        "qid": query["qid"],
        "count": int(stat["n"]),
        "top": list(stat["top"])[:size],
        EXTRA: int(stat[EXTRA]),
    }


def answer_all(index, cache, requests, meter=None):
    """Answer every canonical request in input order."""
    return [answer(index, cache, request, meter) for request in requests]
