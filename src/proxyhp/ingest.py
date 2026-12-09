"""Intake: split raw rows and raw requests into fields.

The collector upstream already drops most of the junk, so intake stays
forgiving: a row is kept as soon as all seven names are present, and a number
that does not parse becomes zero instead of costing the whole record.  Values
are passed on as they arrived; downstream stages assume the documented names
are there.

One unit is charged for the mapping check, one per schema field, and one more
per character of every text value.
"""

from __future__ import annotations

SCHEMA = ("hid", "ts", "proxy", "region", "grade", "probe", "fails")
FAMILIES = ("proxy", "region", "grade", "window")

MAX_K = 5


class Rejected(ValueError):
    """Raised when a raw row or a raw request cannot be split."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def normalize_record(raw, meter=None):
    """Split one raw row into its documented names."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if isinstance(value, str):
            bump(meter, "ingest_ops", len(value))
            value = value.strip()
        out[name] = value
    return out


def normalize_query(raw, meter=None):
    """Check that a raw request carries the four expected names."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("qid", "field", "value", "k"):
        if name not in raw:
            raise Rejected("missing:" + name)
    value = raw["value"]
    if isinstance(value, str):
        bump(meter, "ingest_ops", len(value))
        value = value.strip()
    return {"qid": raw["qid"], "field": raw["field"], "value": value, "k": raw["k"]}


def ingest_batch(rows, meter=None):
    """Keep every row that splits, in arrival order."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def query_batch(requests, meter=None):
    """Keep every request that carries the four names."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_query(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
