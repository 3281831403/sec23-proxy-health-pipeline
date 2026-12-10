"""Intake: strict canonicalisation of raw rows and raw requests.

A row is accepted only when every schema field is present and well formed
against the documented edges:

* ``hid`` is a non-empty ASCII token of at most 32 characters and keeps its
  original case -- it is the ranking key;
* ``ts`` is a real ``int`` (``bool`` is rejected) in ``[1, 4102444800]``;
* ``fails`` is a real ``int`` in ``[0, 12]``;
* the facet fields ``proxy`` / ``region`` / ``grade`` / ``probe`` are strings
  of at most 32 characters, trimmed and folded to lower case, and the three
  enumerated facets must belong to their documented vocabularies.

Work is accounted in abstract units on the meter handed in by the caller:
one unit for the mapping itself and one per schema field processed, so a
fully valid row costs exactly ``len(SCHEMA) + 1`` units.  A refused row is
charged only for the fields reached before the refusal.
"""

from __future__ import annotations

import re

SCHEMA = ("hid", "ts", "proxy", "region", "grade", "probe", "fails")
FAMILIES = ("proxy", "region", "grade", "window")
KINDS = FAMILIES
DERIVED = "window"

MAX_K = 5
HID_MAX_LEN = 32
TOKEN_MAX_LEN = 32
TS_MIN = 1
TS_MAX = 4102444800
FAILS_MIN = 0
FAILS_MAX = 12
WINDOW_STEP = 300
WINDOW_MOD = 7

TOK_VOCAB = ("px01", "px02", "px03", "px04", "px05", "px06", "px07", "px08",
             "px09", "px10", "px11", "px12", "px13", "px14", "px15", "px16",
             "px17", "px18", "px19", "px20")
REGION_VOCAB = ("us", "eu", "ap", "latam", "mea")
GRADE_VOCAB = ("a", "b", "c", "d")
PROBE_VOCAB = ("http", "https", "socks")
WINDOW_VOCAB = ("t0", "t1", "t2", "t3", "t4", "t5", "t6")

#: Enumerated facets that must take a value from their vocabulary.  The
#: proxy token is the free-form agent code: shape/length rules only, exactly
#: like the independent oracle's strip+lower fold.
ENUMS = {
    "region": REGION_VOCAB,
    "grade": GRADE_VOCAB,
    "probe": PROBE_VOCAB,
}
ENUM_VALUES = {name: frozenset(values) for name, values in ENUMS.items()}

_TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{1,32}\Z")


class Rejected(ValueError):
    """Raised when a raw row or a raw request cannot be canonicalised."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def is_plain_int(value):
    """True for real integers; ``bool`` is an int subclass and must not pass."""
    return isinstance(value, int) and not isinstance(value, bool)


def canonical_window(ts):
    """Derived window bucket for a canonical timestamp."""
    return "t" + str(int(ts) // WINDOW_STEP % WINDOW_MOD)


def _canonical_hid(value):
    if not isinstance(value, str):
        raise Rejected("hid:not-string")
    hid = value.strip()
    if _TOKEN_RE.match(hid) is None:
        raise Rejected("hid:bad-token")
    return hid


def _canonical_ts(value):
    if not is_plain_int(value):
        raise Rejected("ts:not-int")
    if not TS_MIN <= value <= TS_MAX:
        raise Rejected("ts:range")
    return value


def _canonical_fails(value):
    if not is_plain_int(value):
        raise Rejected("fails:not-int")
    if not FAILS_MIN <= value <= FAILS_MAX:
        raise Rejected("fails:range")
    return value


def _canonical_token(name, value):
    if not isinstance(value, str):
        raise Rejected("%s:not-string" % name)
    token = value.strip().lower()
    if _TOKEN_RE.match(token) is None:
        raise Rejected("%s:bad-token" % name)
    allowed = ENUM_VALUES.get(name)
    if allowed is not None and token not in allowed:
        raise Rejected("%s:not-enum" % name)
    return token


def normalize_record(raw, meter=None):
    """Split and canonicalise one raw row into the documented names.

    Raises :class:`Rejected` with a machine readable reason when the row is
    outside the contract.  Canonicalisation mirrors the independent acceptance
    oracle: ``hid`` is only trimmed (ranking keeps its case), ``ts`` and
    ``fails`` are bounded integers, and every facet is trimmed and lower
    cased before its checks.
    """
    bump(meter, "ingest_ops", 1)
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if name == "hid":
            out[name] = _canonical_hid(value)
        elif name == "ts":
            out[name] = _canonical_ts(value)
        elif name == "fails":
            out[name] = _canonical_fails(value)
        else:
            out[name] = _canonical_token(name, value)
    return out


def normalize_query(raw, meter=None):
    """Validate and canonicalise one raw request.

    A request must carry ``qid``/``field``/``value``/``k``; ``field`` names
    one of the four query families, ``k`` is a real integer in
    ``1..MAX_K`` and ``value`` is a token shaped like a canonical facet
    value.  The returned mapping uses the canonical (trimmed, lower cased)
    forms.  Query canonicalisation does not charge intake units; the answer
    path accounts for request work.
    """
    if not isinstance(raw, dict):
        raise Rejected("query:not-a-mapping")
    for name in ("qid", "field", "value", "k"):
        if name not in raw:
            raise Rejected("missing:" + name)

    qid = raw["qid"]
    if not isinstance(qid, str):
        raise Rejected("qid:not-string")
    qid = qid.strip()
    if not qid:
        raise Rejected("qid:empty")

    field = raw["field"]
    if not isinstance(field, str):
        raise Rejected("field:not-string")
    field = field.strip().lower()
    if field not in FAMILIES:
        raise Rejected("field:unknown")

    value = raw["value"]
    if not isinstance(value, str):
        raise Rejected("value:not-string")
    value = value.strip().lower()
    if _TOKEN_RE.match(value) is None:
        raise Rejected("value:bad-token")

    k = raw["k"]
    if not is_plain_int(k) or not 1 <= k <= MAX_K:
        raise Rejected("k:range")

    return {"qid": qid, "field": field, "value": value, "k": k}


def ingest_batch(rows, meter=None):
    """Canonicalise every row; return accepted records and refusal notes."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def query_batch(requests, meter=None):
    """Canonicalise every request; return accepted requests and refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_query(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
