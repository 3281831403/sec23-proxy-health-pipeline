"""Answering canonical requests through the store and the counter table.

Every request first consults the bounded store: a resident answer is reused
for the single lookup unit charged by :meth:`Cache.lookup` and never touches
the counter table.  On a miss the answer is read from the index (one
``index_reads`` unit), the assembled stat is filed in the store for later
requests and one extra ``query_ops`` unit is charged for the table read.

A malformed request is refused upstream by :mod:`proxyhp.pipeline` and never
reaches this module, so one answer is produced per *accepted* request and a
bad request can no longer stall the whole answer stream.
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
