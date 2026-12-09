"""Answering requests from the counters.

The counter table already holds everything an answer needs, so the answer path
reads it directly.  The work over one requested key is charged flat, which
keeps the number reported for a request stream easy to reason about.

Four units are charged per request for the lookup it performs.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, query, meter=None):
    """Answer one canonical request."""
    kind = query["field"]
    value = query["value"]
    size = int(query["k"])
    bump(meter, "query_ops", 4)
    stat = index.examine(kind, value, meter)
    return {"qid": query["qid"], "count": int(stat["n"]), "top": list(stat["top"])[:size]}


def answer_all(index, cache, requests, meter=None):
    """Answer every request in input order."""
    return [answer(index, cache, request, meter) for request in requests]
