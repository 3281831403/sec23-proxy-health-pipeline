"""Public acceptance checks for sec23-proxy-health-pipeline.

The batches below are generated from fixed seeds, so a failure is reproducible.
Five checks pin the contract the counted targets are built on: what a batch
reports about itself, what an answer looks like, that the store never drifts
from the counters, that refused rows leave nothing behind, and that the stored
state does not depend on the order rows arrived in.
"""

from __future__ import annotations

import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import proxyhp  # noqa: E402

ACC_MIN = 0.95
QUERY_OPS_MAX = 240
INDEX_READS_MAX = 41
BYTES_MAX = 6580
CACHE_CAPACITY = 24

ID = "hid"
TOK = "proxy"
TOK_VOCAB = ("px01", "px02", "px03", "px04", "px05", "px06", "px07", "px08", "px09", "px10", "px11", "px12", "px13", "px14", "px15", "px16", "px17", "px18", "px19", "px20")
E1 = "region"
E1_VOCAB = ("us", "eu", "ap", "latam", "mea")
E2 = "grade"
E2_VOCAB = ("a", "b", "c", "d")
E3 = "probe"
E3_VOCAB = ("http", "https", "socks")
NUM = "fails"
NUM_MIN = 0
NUM_MAX = 12
FAMILIES = ("proxy", "region", "grade", "window")
DERIVED = "window"
DERIVED_VOCAB = ("t0", "t1", "t2", "t3", "t4", "t5", "t6")
POOLS = {"proxy": ("px01", "px02", "px03", "px04", "px05", "px06", "px07", "px08", "px09", "px10", "px11", "px12", "px13", "px14", "px15", "px16", "px17", "px18", "px19", "px20"), "region": ("us", "eu", "ap", "latam", "mea"), "grade": ("a", "b", "c", "d"), "window": ("t0", "t1", "t2", "t3", "t4", "t5", "t6")}
ENUMS = {E1: E1_VOCAB, E2: E2_VOCAB, E3: E3_VOCAB}
EXTRA = "fails"
CAPACITY = 24
MAX_K = 5
MAX_TS = 4102444800
BASE_TS = 1700000000
STEP = 300
TOTAL_KEYS = 36
PREFIX = "h"


def canonical(row):
    """Canonical form of one row, worked out without the package under test."""
    record = {
        ID: row[ID].strip(),
        "ts": int(row["ts"]),
        TOK: row[TOK].strip().lower(),
        NUM: int(row[NUM]),
    }
    for name in ENUMS:
        record[name] = row[name].strip().lower()
    return record


def key_of(family, record):
    if family == DERIVED:
        return "t" + str(int(record["ts"]) // 300 % 7)
    return record[family]


def rank_of(record):
    return str(record["hid"])


def extra_of(matches, total):
    return max(int(record[NUM]) for record in matches) if matches else 0


def canonical_query(raw):
    return {
        "qid": raw["qid"].strip(),
        "field": raw["field"].strip().lower(),
        "value": raw["value"].strip().lower(),
        "k": int(raw["k"]),
    }


def expected(rows, queries):
    """Exact answer for every request: ``qid -> (count, top, extra)``."""
    records = [canonical(row) for row in rows]
    out = {}
    for raw in queries:
        query = canonical_query(raw)
        matches = [record for record in records if key_of(query["field"], record) == query["value"]]
        matches.sort(key=rank_of)
        out[query["qid"]] = (
            len(matches),
            tuple(record[ID] for record in matches[: query["k"]]),
            extra_of(matches, len(records)),
        )
    return out


def bucket_truth(rows, queries):
    """Exact answers built by grouping the rows once per family."""
    records = [canonical(row) for row in rows]
    buckets = {}
    for record in records:
        for family in FAMILIES:
            buckets.setdefault((family, key_of(family, record)), []).append(record)
    out = {}
    for raw in queries:
        query = canonical_query(raw)
        matches = sorted(buckets.get((query["field"], query["value"]), []), key=rank_of)
        out[query["qid"]] = (
            len(matches),
            tuple(record[ID] for record in matches[: query["k"]]),
            extra_of(matches, len(records)),
        )
    return out


def quality(answers, truth):
    """Return ``(correct, accuracy)`` over the answers that carry a truth."""
    correct = 0
    seen = 0
    for hit in answers:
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


def make_corpus(seed, rows, queries, dirty=0.35, query_dirty=0.25, focus=None):
    """Return ``(rows, requests)`` for one seed.

    ``focus`` narrows the request pools to a small set of values, which models
    a hot set of repeated requests.
    """
    rnd = random.Random(seed)
    pools = {}
    for family in FAMILIES:
        values = POOLS[family]
        pools[family] = values if focus is None else values[: max(1, min(len(values), focus))]
    train = [_row(rnd, position, dirty) for position in range(rows)]
    requests = [_query(rnd, position, pools, query_dirty) for position in range(queries)]
    return train, requests


def _row(rnd, position, dirty):
    row = {
        ID: PREFIX + "%05d" % position,
        "ts": BASE_TS + position * STEP,
        TOK: TOK_VOCAB[rnd.randrange(len(TOK_VOCAB))],
        E1: E1_VOCAB[rnd.randrange(len(E1_VOCAB))],
        E2: E2_VOCAB[rnd.randrange(len(E2_VOCAB))],
        E3: E3_VOCAB[rnd.randrange(len(E3_VOCAB))],
        NUM: NUM_MIN + rnd.randrange(NUM_MAX - NUM_MIN + 1),
    }
    if rnd.random() < dirty:
        shape = rnd.randrange(4)
        if shape == 0:
            row[TOK] = row[TOK].upper()
        elif shape == 1:
            row[TOK] = "  " + row[TOK] + "  "
        elif shape == 2:
            row[E1] = row[E1].upper()
        else:
            row[E2] = " " + row[E2].upper() + " "
    return row


def _query(rnd, position, pools, dirty):
    family = FAMILIES[position % len(FAMILIES)]
    value = pools[family][rnd.randrange(len(pools[family]))]
    if rnd.random() < dirty:
        if family == DERIVED:
            value = value.upper()
        elif family in ENUMS:
            value = " " + value.upper() + " "
        else:
            value = value.upper()
    return {"qid": "q%04d" % position, "field": family, "value": value, "k": 1 + (position % MAX_K)}


def malformed_rows(count, seed=9001):
    """Rows a strict reader has to refuse, one reason after another."""
    out = []
    for position in range(count):
        kind = position % 8
        row = {
            ID: PREFIX + "m%05d" % position,
            "ts": BASE_TS + position,
            TOK: TOK_VOCAB[0],
            E1: E1_VOCAB[0],
            E2: E2_VOCAB[0],
            E3: E3_VOCAB[0],
            NUM: NUM_MIN,
        }
        if kind == 0:
            del row[TOK]
        elif kind == 1:
            row[E1] = "zzz"
        elif kind == 2:
            row[NUM] = NUM_MAX + 50
        elif kind == 3:
            row["ts"] = 0
        elif kind == 4:
            row[NUM] = str(NUM_MIN)
        elif kind == 5:
            row[TOK] = "bad host!"
        elif kind == 6:
            row[E2] = "  "
        else:
            row[ID] = PREFIX + " bad"
        out.append(row)
    return out


def malformed_queries(count, seed=9101):
    """Requests a strict reader has to refuse."""
    out = []
    for position in range(count):
        kind = position % 8
        query = {
            "qid": "z%04d" % position,
            "field": FAMILIES[0],
            "value": POOLS[FAMILIES[0]][0],
            "k": 3,
        }
        if kind == 0:
            del query["field"]
        elif kind == 1:
            query["field"] = "status"
        elif kind == 2:
            query["k"] = 0
        elif kind == 3:
            query["k"] = MAX_K + 1
        elif kind == 4:
            query["k"] = "3"
        elif kind == 5:
            query["value"] = 123
        elif kind == 6:
            del query["qid"]
        else:
            query["value"] = "bad value!"
        out.append(query)
    return out


def good_row():
    return {
        ID: PREFIX + "g0001",
        "ts": BASE_TS,
        TOK: TOK_VOCAB[0],
        E1: E1_VOCAB[0],
        E2: E2_VOCAB[0],
        E3: E3_VOCAB[0],
        NUM: NUM_MIN,
    }


def boundary_rows():
    """Well formed rows that sit on the documented edges."""
    return [
        {
            ID: "x" * 32,
            "ts": 1,
            TOK: TOK_VOCAB[0],
            E1: E1_VOCAB[0],
            E2: E2_VOCAB[0].upper(),
            E3: E3_VOCAB[0],
            NUM: NUM_MIN,
        },
        {
            ID: "y" * 31 + "2",
            "ts": MAX_TS,
            TOK: TOK_VOCAB[-1].upper(),
            E1: E1_VOCAB[-1],
            E2: E2_VOCAB[-1],
            E3: E3_VOCAB[-1],
            NUM: NUM_MAX,
        },
        {
            ID: PREFIX + "00002",
            "ts": 2,
            TOK: TOK_VOCAB[0],
            E1: E1_VOCAB[0],
            E2: E2_VOCAB[0],
            E3: E3_VOCAB[0],
            NUM: NUM_MIN + 1,
        },
    ]


def boundary_bad():
    """Rows just outside the documented edges, one per rule."""
    good = boundary_rows()[0]

    def variant(**over):
        row = dict(good)
        row.update(over)
        return row

    def without(name):
        row = dict(good)
        del row[name]
        return row

    return [
        variant(**{ID: "x" * 33}),
        variant(**{ID: "bad id"}),
        variant(**{ID: ""}),
        variant(**{"ts": 0}),
        variant(**{"ts": -1}),
        variant(**{"ts": MAX_TS + 1}),
        variant(**{"ts": "1700000000"}),
        variant(**{NUM: NUM_MAX + 1}),
        variant(**{NUM: NUM_MIN - 1}),
        variant(**{NUM: True}),
        variant(**{NUM: "3"}),
        variant(**{TOK: ""}),
        variant(**{TOK: "bad token!"}),
        variant(**{TOK: "x" * 33}),
        variant(**{E1: "zzz"}),
        variant(**{E2: ""}),
        variant(**{E3: "ZZZ"}),
        without(TOK),
        without(E1),
        without(E2),
        without(E3),
        without(NUM),
        without("ts"),
        without(ID),
        None,
        [],
        "a row",
        17,
    ]


def answer_map(answers):
    return {hit["qid"]: (int(hit["count"]), tuple(hit["top"]), hit[EXTRA]) for hit in answers}


def counted_examine():
    calls = {"n": 0}
    original = proxyhp.index.Index.examine

    def counted(self, kind, value, meter=None):
        calls["n"] += 1
        return original(self, kind, value, meter)

    proxyhp.index.Index.examine = counted
    return calls, original


def test_end_to_end_shape():
    train, requests = make_corpus(5101, 90, 45)
    truth = expected(train, requests)
    out = proxyhp.run(train, requests, truth)
    assert len(out["answers"]) == len(requests), "one answer per request"
    for hit in out["answers"]:
        assert set(hit) == {"qid", "count", "top", EXTRA}, "an answer carries the wrong fields"
        assert isinstance(hit["count"], int) and not isinstance(hit["count"], bool)
        assert isinstance(hit["top"], list) and len(hit["top"]) <= MAX_K
        assert isinstance(hit[EXTRA], (int, float)) and not isinstance(hit[EXTRA], bool)
    summary = out["report"]
    for field in proxyhp.report.FIELDS:
        assert field in summary, "summary is missing %s" % field
    assert summary["queries_answered"] == len(requests)
    assert summary["accepted"] == len(train)
    assert summary["rejected"] == 0
    assert summary["bytes"] == len(out["snapshot"])
    assert out["bytes"] == len(out["snapshot"])


def test_accuracy_and_cost():
    train, requests = make_corpus(6101, 300, 150)
    truth = expected(train, requests)
    out = proxyhp.run(train, requests, truth)
    _correct, accuracy = quality(out["answers"], truth)
    assert accuracy >= ACC_MIN, "accuracy %.4f below %.2f" % (accuracy, ACC_MIN)
    summary = out["report"]
    assert summary["query_ops"] <= QUERY_OPS_MAX, "request work %s above %d" % (
        summary["query_ops"], QUERY_OPS_MAX)
    assert summary["index_reads"] <= INDEX_READS_MAX, "counter reads %s above %d" % (
        summary["index_reads"], INDEX_READS_MAX)


def test_store_bounded_and_in_step():
    pipe = proxyhp.Pipeline()
    train, requests = make_corpus(6103, 300, 150)
    pipe.ingest(train)
    pipe.query(requests)
    cached = pipe.cache.entries()
    assert cached, "the request pass stored nothing"
    assert len(cached) <= CACHE_CAPACITY, "store holds %d entries above %d" % (
        len(cached), CACHE_CAPACITY)
    for kind, value, stat in cached:
        assert stat == pipe.index.examine(kind, value), (
            "stored counters for %s=%s disagree with the model" % (kind, value))
    assert pipe.metrics().get("cache_entries") == len(cached)


def test_refused_rows_leave_no_state():
    pipe = proxyhp.Pipeline()
    bad = malformed_rows(40)
    result = pipe.ingest(bad)
    assert result == {"accepted": 0, "rejected": len(bad)}, "refused batch reported %r" % (result,)
    assert pipe.index.entries() == 0, "refused rows entered the model"
    assert pipe.metrics().get("rejected") == len(bad)
    assert len(pipe.snapshot()) <= BYTES_MAX, "a model built from refused rows is not empty"
    good, _ = make_corpus(5104, 60, 0)
    assert pipe.ingest(good)["accepted"] == len(good)
    assert pipe.index.entries() > 0
    assert len(pipe.snapshot()) <= BYTES_MAX


def test_order_stability_and_bytes():
    train, requests = make_corpus(6105, 250, 100)
    truth = expected(train, requests)
    first = proxyhp.run(train, requests, truth)
    second = proxyhp.run(list(reversed(train)), requests, truth)
    assert first["snapshot"] == second["snapshot"], "the stored state depends on row order"
    assert answer_map(first["answers"]) == answer_map(second["answers"])
    assert first["report"]["bytes"] <= BYTES_MAX, "model snapshot %d bytes above %d" % (
        first["report"]["bytes"], BYTES_MAX)
