"""Intake: validate raw rows and raw requests into canonical fields.

A reader this strict refuses anything that cannot be answered about:

* a value of the wrong type (booleans are never numbers),
* a name outside the documented vocabularies,
* a number outside its documented range,
* empty or whitespace-only text, text carrying embedded whitespace,
* a timestamp of zero or outside the documented window,
* a proxy code that is not one of the ``pxNN`` codes.

Normalisation trims surrounding whitespace and lower-cases the text fields, so
``" PX03 "`` and ``"px03"`` describe the same proxy.  Refusal raises
:class:`Rejected` *before* anything is filed, so a refused row never leaves a
partial record behind and never changes a byte of stored state.

Work is metered as the validation actually performs it: one unit for the
mapping check, one per schema field inspected, plus one closing unit when a
missing name truncates the walk.  An accepted row therefore pays a flat eight
intake units (mapping plus seven fields); the index stage adds its own
bookkeeping on top.
"""

from __future__ import annotations

import re

SCHEMA = ("hid", "ts", "proxy", "region", "grade", "probe", "fails")
FAMILIES = ("proxy", "region", "grade", "window")
QUERY_NAMES = ("qid", "field", "value", "k")
EXTRA = "fails"

REGIONS = ("us", "eu", "ap", "latam", "mea")
GRADES = ("a", "b", "c", "d")
PROBES = ("http", "https", "socks")
WINDOWS = ("t0", "t1", "t2", "t3", "t4", "t5", "t6")

MAX_K = 5
MIN_TS = 1
MAX_TS = 4102444800
MIN_FAILS = 0
MAX_FAILS = 12
MAX_NAME_LEN = 32
MAX_QID_LEN = 64

_PROXY_RE = re.compile(r"^px[0-9]{2}$")
_WINDOW_RE = re.compile(r"^t[0-6]$")
_REGION_SET = set(REGIONS)
_GRADE_SET = set(GRADES)
_PROBE_SET = set(PROBES)
_WINDOW_SET = set(WINDOWS)


class Rejected(ValueError):
    """Raised when a raw row or a raw request cannot be validated."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _clean_text(value):
    """Trim and lower-case a text value; non-strings are refused.

    Already-canonical values are returned as the same object the caller
    passed (``strip``/``lower`` hand back the original when nothing changes),
    so a long replay does not keep a second copy of every code string.
    """
    if not isinstance(value, str):
        raise Rejected("not-text")
    value = value.strip()
    if value == "":
        raise Rejected("empty-text")
    if value.islower() or not value.isascii():
        return value
    return value.lower()


def _bounded_int(value, low, high):
    """Validate a genuine integer in ``[low, high]`` (booleans rejected)."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise Rejected("not-int")
    if not low <= value <= high:
        raise Rejected("out-of-range")
    return value


def _clean_hid(value):
    if not isinstance(value, str):
        raise Rejected("bad:hid-type")
    hid = value.strip()
    if not hid or len(hid) > MAX_NAME_LEN or any(ch.isspace() for ch in hid):
        raise Rejected("bad:hid")
    return hid


def normalize_record(raw, meter=None):
    """Validate one raw row and return its canonical record.

    Raises :class:`Rejected` on the first rule that fails.  Metering follows
    the inspection path so a refused row only pays for the fields the reader
    actually reached.
    """
    bump(meter, "ingest_ops")  # mapping check
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")

    try:
        bump(meter, "ingest_ops")  # hid
        if "hid" not in raw:
            raise Rejected("missing:hid")
        hid = _clean_hid(raw["hid"])

        bump(meter, "ingest_ops")  # ts
        if "ts" not in raw:
            raise Rejected("missing:ts")
        ts = _bounded_int(raw["ts"], MIN_TS, MAX_TS)

        bump(meter, "ingest_ops")  # proxy
        if "proxy" not in raw:
            raise Rejected("missing:proxy")
        proxy = _clean_text(raw["proxy"])
        if len(proxy) > MAX_NAME_LEN or not _PROXY_RE.match(proxy):
            raise Rejected("bad:proxy")

        bump(meter, "ingest_ops")  # region
        if "region" not in raw:
            raise Rejected("missing:region")
        region = _clean_text(raw["region"])
        if region not in _REGION_SET:
            raise Rejected("bad:region")

        bump(meter, "ingest_ops")  # grade
        if "grade" not in raw:
            raise Rejected("missing:grade")
        grade = _clean_text(raw["grade"])
        if grade not in _GRADE_SET:
            raise Rejected("bad:grade")

        bump(meter, "ingest_ops")  # probe
        if "probe" not in raw:
            raise Rejected("missing:probe")
        probe = _clean_text(raw["probe"])
        if probe not in _PROBE_SET:
            raise Rejected("bad:probe")

        bump(meter, "ingest_ops")  # fails
        if "fails" not in raw:
            raise Rejected("missing:fails")
        fails = _bounded_int(raw["fails"], MIN_FAILS, MAX_FAILS)
    except Rejected as exc:
        # A missing name truncates the schema walk; charge the closing unit
        # for the field whose presence could not even be checked.  A value
        # rule that fails already paid for its own field unit.
        if str(exc).startswith("missing:"):
            bump(meter, "ingest_ops")
        raise

    return {
        "hid": hid,
        "ts": ts,
        "proxy": proxy,
        "region": region,
        "grade": grade,
        "probe": probe,
        "fails": fails,
    }


def normalize_query(raw, meter=None):
    """Validate one raw request and return its canonical query."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in QUERY_NAMES:
        if name not in raw:
            raise Rejected("missing:" + name)

    qid = raw["qid"]
    if not isinstance(qid, str):
        raise Rejected("bad:qid-type")
    qid = qid.strip()
    if not qid or len(qid) > MAX_QID_LEN or any(ch.isspace() for ch in qid):
        raise Rejected("bad:qid")

    field = raw["field"]
    if not isinstance(field, str):
        raise Rejected("bad:field-type")
    field = field.strip().lower()
    if field not in FAMILIES:
        raise Rejected("bad:field")

    value = raw["value"]
    if not isinstance(value, str):
        raise Rejected("bad:value-type")
    value = value.strip().lower()
    if not value:
        raise Rejected("bad:value")
    if field == "proxy":
        if not _PROXY_RE.match(value):
            raise Rejected("bad:value")
    elif field == "window":
        if not _WINDOW_RE.match(value):
            raise Rejected("bad:value")
    elif field == "region":
        if value not in _REGION_SET:
            raise Rejected("bad:value")
    elif field == "grade":
        if value not in _GRADE_SET:
            raise Rejected("bad:value")

    k = _bounded_int(raw["k"], 1, MAX_K)
    return {"qid": qid, "field": field, "value": value, "k": k}


def ingest_batch(rows, meter=None):
    """Partition rows into canonical records and refusal notes, in order."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def query_batch(requests, meter=None):
    """Partition requests into canonical queries and refusal notes, in order."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_query(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
