"""Answering canonical requests from the counter table through the cache.

The answer path is deliberately cheap on repeat work:

* one ``query_ops`` unit is charged for every request handled;
* a cache hit returns the stored stat and costs no table read;
* a cache miss performs one counter read (``index_reads``, counted inside
  :meth:`proxyhp.index.Index.examine`) and charges two further
  ``query_ops`` units for the table lookup and answer assembly, then fills
  the LRU slot.

Thus a stream with ``Q`` requests and ``M`` cache misses reports
``query_ops == Q + 2 * M`` and ``index_reads == M`` on a cold store, and
replaying the same stream on a warm store costs strictly less than the
first pass.
"""

from __future__ import annotations

from .ingest import bump

EXTRA = "fails"


def answer(index, cache, query, meter=None):
    """Answer one canonical request."""
    kind = query["field"]
    value = query["value"]
    size = int(query["k"])

    bump(meter, "query_ops", 1)

    stat = cache.lookup(kind, value, meter)
    if stat is None:
        stat = index.examine(kind, value, meter)
        bump(meter, "query_ops", 2)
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
