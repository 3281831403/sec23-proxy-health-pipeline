"""Print the current value of every counted target next to its threshold.

Run from the repository root::

    python tools/bench.py

The batches are generated here, so the numbers move only when the
implementation moves.  Every line is one target: current value, comparison,
threshold, verdict.  A target whose value cannot be read shows the error that
stopped it instead of a number.
"""

from __future__ import annotations

import random
import sys
import tracemalloc
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import proxyhp  # noqa: E402

ACC_MIN = 0.95
SMALL_QUERY_OPS_MAX = 240
SMALL_INDEX_READS_MAX = 41
LARGE_QUERY_OPS_MAX = 702
LARGE_INDEX_READS_MAX = 115
HOT_QUERY_OPS_MAX = 355
LONG_TAIL_QUERY_OPS_MAX = 744
SMALL_BYTES_MAX = 6580
LARGE_BYTES_MAX = 6611
SECOND_BYTES_MAX = 7102
INDEX_DUMP_MAX = 4823
LARGE_INGEST_OPS_MAX = 7560
LARGE_INDEX_OPS_MAX = 3780
MIXED_INGEST_OPS_MAX = 1827
SCALE_QUERY_OPS_MAX = 2229
SCALE_INDEX_READS_MAX = 327
SCALE_INGEST_OPS_MAX = 25200
SCALE_INDEX_OPS_MAX = 12600
SCALE_BYTES_MAX = 6644
SCALE_PEAK_KIB_MAX = 1562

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


def safe(call, default=None):
    try:
        return call()
    except Exception:  # noqa: BLE001 - the bench reports, it does not judge
        return default


def pass_values(seed, rows, asks, dirty=0.35, query_dirty=0.25, focus=None, scale=False):
    train, requests = make_corpus(seed, rows, asks, dirty=dirty, query_dirty=query_dirty, focus=focus)
    truth = bucket_truth(train, requests) if scale else expected(train, requests)
    pipe = proxyhp.Pipeline()
    peak = 0
    if scale:
        tracemalloc.start()
    try:
        safe(lambda: pipe.ingest(train))
        answers = safe(lambda: pipe.query(requests), []) or []
        if scale:
            _current, peak = tracemalloc.get_traced_memory()
    finally:
        if scale:
            tracemalloc.stop()
    metrics = safe(lambda: dict(pipe.metrics()), {}) or {}
    cached = safe(lambda: pipe.cache.entries(), []) or []
    return {
        "accuracy": safe(lambda: round(quality(answers, truth)[1], 4)),
        "answers": len(answers),
        "query_ops": metrics.get("query_ops"),
        "index_reads": metrics.get("index_reads"),
        "ingest_ops": metrics.get("ingest_ops"),
        "index_ops": metrics.get("index_ops"),
        "cache_hits": metrics.get("cache_hits"),
        "cache_entries": len(cached),
        "bytes": safe(lambda: len(pipe.snapshot())),
        "entries": safe(lambda: pipe.index.entries()),
        "peak_kib": round(peak / 1024.0, 1),
        "pipe": pipe,
        "train": train,
        "requests": requests,
        "cached": cached,
    }


def collect():
    rows = []
    small = pass_values(6101, 300, 150)
    large = pass_values(6101, 900, 450)
    hot = pass_values(6117, 600, 300, focus=5)
    long_tail_rows = _skewed_rows(900, 7401)
    long_tail_requests = _skewed_queries(600, 7402)
    long_tail_truth = bucket_truth(long_tail_rows, long_tail_requests)
    long_tail_pipe = proxyhp.Pipeline()
    safe(lambda: long_tail_pipe.ingest(long_tail_rows))
    long_tail_answers = safe(lambda: long_tail_pipe.query(long_tail_requests), []) or []
    long_tail = {
        "query_ops": safe(lambda: long_tail_pipe.metrics().get("query_ops")),
        "accuracy": safe(lambda: round(quality(long_tail_answers, long_tail_truth)[1], 4)),
    }

    rows.append(("answers exact (small)", small["accuracy"], ">=", ACC_MIN))
    rows.append(("answers exact (large)", large["accuracy"], ">=", ACC_MIN))
    rows.append(("answers exact (long tail)", long_tail["accuracy"], ">=", ACC_MIN))
    rows.append(("request work (small)", small["query_ops"], "<=", SMALL_QUERY_OPS_MAX))
    rows.append(("request work (large)", large["query_ops"], "<=", LARGE_QUERY_OPS_MAX))
    rows.append(("request work (hot)", hot["query_ops"], "<=", HOT_QUERY_OPS_MAX))
    rows.append(("request work (long tail)", long_tail["query_ops"], "<=", LONG_TAIL_QUERY_OPS_MAX))
    rows.append(("counter reads (small)", small["index_reads"], "<=", SMALL_INDEX_READS_MAX))
    rows.append(("counter reads (large)", large["index_reads"], "<=", LARGE_INDEX_READS_MAX))
    rows.append(("store reuse (large)", large["cache_hits"], ">", 0))
    rows.append(("snapshot bytes (small)", small["bytes"], "<=", SMALL_BYTES_MAX))
    rows.append(("snapshot bytes (large)", large["bytes"], "<=", LARGE_BYTES_MAX))
    rows.append(("cells (large)", large["entries"], "==", TOTAL_KEYS))
    rows.append(("intake work (large)", large["ingest_ops"], "<=", LARGE_INGEST_OPS_MAX))
    rows.append(("counter work (large)", large["index_ops"], "<=", LARGE_INDEX_OPS_MAX))

    more, _ = make_corpus(6210, 450, 0)
    more = [dict(row, **{ID: "b" + row[ID]}) for row in more]
    second = proxyhp.Pipeline()
    safe(lambda: second.ingest(large["train"]))
    safe(lambda: second.query(large["requests"]))
    safe(lambda: second.ingest(more))
    safe(lambda: second.query(large["requests"]))
    rows.append(("snapshot bytes (second batch)", safe(lambda: len(second.snapshot())), "<=", SECOND_BYTES_MAX))

    dump_index = proxyhp.index.Index()
    for row in safe(lambda: [proxyhp.ingest.normalize_record(item) for item in large["train"]], []) or []:
        safe(lambda: dump_index.add(row))
    rows.append(("counter dump bytes", safe(lambda: len(dump_index.dump())), "<=", INDEX_DUMP_MAX))

    gaps = safe(lambda: (sum(1 for kind, value, stat in large["cached"]
                             if stat != large["pipe"].index.examine(kind, value))
                         if large["cached"] else None), "error")
    rows.append(("store/counter gaps", gaps, "==", 0))
    rows.append(("store entries (large)", large["cache_entries"], "<=", CAPACITY))
    rows.append(("store filled (large)", 1 if large["cache_entries"] else 0, "==", 1))

    bad = malformed_rows(20)
    fresh = proxyhp.Pipeline()
    result = safe(lambda: fresh.ingest(bad), {})
    rows.append(("malformed rows kept", result.get("accepted"), "==", 0))
    rows.append(("refused rows added", safe(lambda: fresh.index.entries()), "==", 0))

    mixed_train, _ = make_corpus(6305, 180, 0)
    mixed_bad = malformed_rows(60)
    mixed = proxyhp.Pipeline()
    safe(lambda: mixed.ingest(mixed_train[:90] + mixed_bad[:30] + mixed_train[90:] + mixed_bad[30:]))
    rows.append(("intake work (mixed)", safe(lambda: mixed.metrics().get("ingest_ops")), "<=", MIXED_INGEST_OPS_MAX))
    rows.append(("bad requests answered", safe(lambda: len(large["pipe"].query(malformed_queries(30)))), "==", 0))

    shuffled = list(large["train"])
    random.Random(4242).shuffle(shuffled)
    replay = safe(lambda: proxyhp.run(shuffled, large["requests"], expected(shuffled, large["requests"])), {})
    straight = safe(lambda: proxyhp.run(large["train"], large["requests"],
                                      expected(large["train"], large["requests"])), {})
    rows.append(("same bytes on replay",
                 1 if straight and replay and straight.get("snapshot") == replay.get("snapshot") else 0,
                 "==", 1))

    pipe = proxyhp.Pipeline()
    safe(lambda: pipe.ingest(large["train"]))
    safe(lambda: pipe.query(large["requests"]))
    first_ops = safe(lambda: pipe.metrics().get("query_ops"), "error")
    safe(lambda: pipe.query(large["requests"]))
    second_ops = safe(lambda: pipe.metrics().get("query_ops"), "error")
    cheaper = 0
    if isinstance(first_ops, int) and isinstance(second_ops, int):
        cheaper = 1 if (second_ops - first_ops) < first_ops else 0
    rows.append(("second pass cheaper", cheaper, "==", 1))

    for capacity in (0, 1):
        probe = proxyhp.cache.Cache(dump_index, capacity=capacity)
        for position in range(3):
            safe(lambda: probe.store(E1, "k%d" % position, {"n": position, "top": [], EXTRA: 0}))
        kept = safe(lambda: len(probe.entries()), "error")
        if capacity == 0:
            rows.append(("capacity 0 entries", kept, "<=", 1))
        else:
            rows.append(("capacity 1 entries", kept, "==", 1))

    scale = pass_values(7101, 3000, 1500, scale=True)
    rows.append(("tenfold request work", scale["query_ops"], "<=", SCALE_QUERY_OPS_MAX))
    rows.append(("tenfold counter reads", scale["index_reads"], "<=", SCALE_INDEX_READS_MAX))
    rows.append(("tenfold intake work", scale["ingest_ops"], "<=", SCALE_INGEST_OPS_MAX))
    rows.append(("tenfold counter work", scale["index_ops"], "<=", SCALE_INDEX_OPS_MAX))
    rows.append(("tenfold snapshot bytes", scale["bytes"], "<=", SCALE_BYTES_MAX))
    rows.append(("tenfold peak memory KiB", scale["peak_kib"], "<=", SCALE_PEAK_KIB_MAX))
    return rows


def _skewed_rows(count, seed):
    rnd = random.Random(seed)
    rows = []
    head = TOK_VOCAB[:3]
    middle = TOK_VOCAB[3: 3 + max(1, len(TOK_VOCAB) // 2)]
    for position in range(count):
        draw = rnd.random()
        tokens = head if draw < 0.60 else (middle if draw < 0.85 else TOK_VOCAB)
        row = {
            ID: PREFIX + "%05d" % position,
            "ts": BASE_TS + position * STEP,
            TOK: tokens[rnd.randrange(len(tokens))],
            E1: E1_VOCAB[rnd.randrange(min(4, len(E1_VOCAB)))],
            E2: E2_VOCAB[rnd.randrange(len(E2_VOCAB))],
            E3: E3_VOCAB[rnd.randrange(len(E3_VOCAB))],
            NUM: NUM_MIN + rnd.randrange(NUM_MAX - NUM_MIN + 1),
        }
        if rnd.random() < 0.35:
            row[TOK] = row[TOK].upper()
        rows.append(row)
    return rows


def _skewed_queries(count, seed):
    rnd = random.Random(seed)
    out = []
    for position in range(count):
        family = FAMILIES[position % len(FAMILIES)]
        values = POOLS[family]
        draw = rnd.random()
        if draw < 0.60:
            pool = values[: max(1, len(values) // 3)]
        elif draw < 0.85:
            pool = values[: max(1, len(values) // 2)]
        else:
            pool = values
        value = pool[rnd.randrange(len(pool))]
        if rnd.random() < 0.25:
            value = value.upper()
        out.append({"qid": "q%04d" % position, "field": family, "value": value,
                     "k": 1 + (position % MAX_K)})
    return out


def verdict(value, op, limit):
    if isinstance(value, str) or value is None:
        return False
    if op == "<=":
        return value <= limit
    if op == ">=":
        return value >= limit
    if op == ">":
        return value > limit
    return value == limit


def main():
    print("%-28s %14s %5s %-10s %s" % ("target", "value", "", "threshold", "verdict"))
    failures = 0
    try:
        rows = collect()
    except Exception as error:  # pragma: no cover - the initial build can raise
        print("measurement failed: %r" % (error,))
        return 1
    for name, value, op, limit in rows:
        ok = verdict(value, op, limit)
        failures += 0 if ok else 1
        print("%-28s %14s %5s %-10s %s"
              % (name, value, "", op + " " + str(limit), "PASS" if ok else "FAIL"))
    print("\n%d/%d targets met" % (len(rows) - failures, len(rows)))
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
