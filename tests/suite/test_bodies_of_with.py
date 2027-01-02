"""The queries of WITH, which Spark puts in place for each reader without what he does not read: a window under a window, over views and branches that may have no rows, read once, twice and five
times, one in the other, through views and through DataFrames that a text names. The answers of Spark 4.0.1 are in bodies_of_with.json; the others have no ties and are plain."""
import json
import os
import re

import apart
import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
PROGRAM = r"""
import itertools, json
from pyspark.sql import SparkSession
s = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "4").getOrCreate()
def rows(make):
    try: return str(sorted(map(str, make().collect())))
    except Exception as e: return "FAILED " + " ".join(str(e).split())[:300]
s.createDataFrame([(f"g{i % 3}", f"v{i % 4}", i % 5) for i in range(12)], "k string, a string, o int").createOrReplaceTempView("t")
s.createDataFrame([("g1", 1)], "k string, w int").createOrReplaceTempView("u")
s.createDataFrame([], "k string, w int").createOrReplaceTempView("e")
s.sql("create or replace temporary view n as select 'g0' k, 'a' a, 1 o union all select 'g0', 'b', 1 union all select 'g1', 'c', 2")
s.sql("create or replace temporary view nv as select n.* except(a), null as a from n")
WINDOWS = {"set": "collect_set(a) over (partition by k)", "list": "collect_list(a) over (partition by k)", "max": "max(case when o > 1 then a end) over (partition by k)", "rn": "row_number() over (partition by k order by o)",
           "json": "row_number() over (partition by k order by o, to_json(struct(*)))", "first": "first(a) over (partition by k order by o)"}
OVER = {"t": "t", "join": "(select t.* from t left join u on t.k = u.k)", "anti": "(select t.* from t left anti join e on t.k = e.k)", "union": "(select * from t union all select k, k, w from e union all select * from t)",
        "void": "nv", "none": "(select * from t where o > 99)"}
READ = {"rn": "select k, o, rn from d union all select k, o, -rn from d", "best": "select k, max_by(o, rn) m from d group by k union all select k, o from d where rn = 1", "one": "select x.k, x.rn from d x join d y on x.k = y.k and x.rn = y.rn where x.rn = 1"}
NUMBER = "row_number() over (partition by k order by o)"
out = {}
for (w, f), (n, of), (r, read) in itertools.product(WINDOWS.items(), OVER.items(), READ.items()):
    steps = [("b", f"select * from {of} z"), ("c", f"select b.*, {f} w from b"), ("d", f"select c.*, {NUMBER} rn from c")]
    text = "with " + ", ".join(f"{a} as ({t})" for a, t in steps) + " " + read
    def viewed(): s.sql(text).createOrReplaceTempView("seen"); return s.sql("select * from seen")
    def inner(): return s.sql(f"with d as (with b as ({steps[0][1]}), c as ({steps[1][1]}) {steps[2][1]}) {read}")
    def framed():
        b = s.sql(steps[0][1]); c = s.sql(f"select b.*, {f} w from {{b}} b", b=b); d = s.sql(f"select c.*, {NUMBER} rn from {{c}} c", c=c)
        return s.sql(read.replace("from d ", "from {d} ").replace("join d ", "join {d} ").replace("-rn from d", "-rn from {d}"), d=d)
    ask = {"text": lambda: s.sql(text), "view": viewed, "inner": inner, "frames": framed}
    for way, make in ask.items(): out[f"{w} {n} {r} {way}"] = rows(make)
# No ties from here on.
s.createDataFrame([("a", i, 10 - i) for i in range(4)], "k string, o int, x int").createOrReplaceTempView("plain")
TWICE = "b as (select k, o, x, row_number() over (partition by k order by x) n from plain), c as (select *, count(*) over (partition by k order by o) m from b)"
for name, text in {
    "five times": f"with {TWICE} " + " union all ".join(f"select {i} i, max({c}) v from c" for i, c in enumerate(["m", "n", "x", "o", "m + n"])),
    "the name of a view": "with plain as (select k, o, row_number() over (partition by k order by x) n from plain), c as (select k, o, count(*) over (partition by k order by o) m from plain) select o, m from c",
    "a name that is taken again inside": f"with {TWICE}, d as (with c as (select o, m from c where m > 2) select * from c) select * from d union all select o, n from c where o = 0",
    "what is drawn is drawn once": "with b as (select o, rand() r, row_number() over (order by o) n from plain) select count(*) c from b x join b y on x.o = y.o and x.r = y.r",
    "in a condition": f"with {TWICE} select o from plain where o in (select m from c) and exists (select 1 from b where b.n = plain.o)",
}.items(): out[name] = rows(lambda: s.sql(text))
print("ANSWERS", json.dumps(out))
s.stop()
"""
PLAIN = {
    "five times": [(0, 4), (1, 4), (2, 10), (3, 3), (4, 5)], "the name of a view": [(0, 1), (1, 2), (2, 3), (3, 4)], "a name that is taken again inside": [(0, 4), (2, 3), (3, 4)],
    "what is drawn is drawn once": [(4,)], "in a condition": [(1,), (2,), (3,)],
}


def asked(program):
    done = apart.run(program)
    found = [x for x in done.stdout.splitlines() if x.startswith("ANSWERS ")]
    assert done.returncode == 0 and found, done.stdout[-500:] + done.stderr[-2000:]
    return json.loads(found[0][len("ANSWERS "):])


@pytest.fixture(scope="module")
def answers(): return asked(PROGRAM)


@pytest.mark.skipif("SPARK_REMOTE" in os.environ, reason="it starts a program with a master")
@pytest.mark.parametrize("way", ["text", "view", "inner", "frames"])
def test_a_body_is_put_in_place_for_each_reader(answers, way):
    with open(os.path.join(HERE, "bodies_of_with.json")) as f: right = json.load(f)
    assert {n: a for n, r in right.items() if (a := answers[f"{n} {way}"]) != r} == {}


@pytest.mark.skipif("SPARK_REMOTE" in os.environ, reason="it starts a program with a master")
def test_names_and_numbers_of_bodies(answers):
    assert {n: [tuple(int(x) for x in re.findall(r"=(-?\d+)", r)) for r in eval(answers[n])] if answers[n][0] == "[" else answers[n] for n in PLAIN} == PLAIN


NAMED = r"""
import json, tempfile
from pyspark.sql import SparkSession, functions as F
s = SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions", "4").config("spark.sql.warehouse.dir", tempfile.mkdtemp()).getOrCreate()
s.createDataFrame([(f"g{i % 3}", f"v{i}", i % 5, i % 4) for i in range(20)], "k string, a string, o int, x int").coalesce(1).write.saveAsTable("one")
b = s.sql("select k, a, o, row_number() over (partition by k order by o, a) x from one")
c = s.sql("select k, last(a, true) a, sum(x) x from {b} t group by k", b=b)
l = s.sql("select k, a, o, row_number() over (partition by k order by o, a) x, last(a) over (partition by k order by x, a) y from {t} t", t=s.table("one"))
g = s.sql("select k, first(a) a, max(y) y, max(x) x from {l} l group by k", l=l)
c.createOrReplaceTempView("seen")
ASKED = {
    "in a text": s.sql("select k, a from {c} c", c=c), "select": c.select("k", "a"), "a view": s.sql("select k, a from seen"), "filter": c.filter("k <> 'g1'").select("k", "a"), "limit": c.orderBy("k").limit(2).select("k", "a"),
    "distinct": c.select("a").distinct(), "group": c.groupBy("k").agg(F.max("a")), "join": c.select("k", "a").join(c.select("k", "x"), "k"), "drop": g.drop("x", "y"),
    "the window is read by a filter": c.filter("x > 0").select("k", "a"), "the upper of two is read": g.select("k", "a", "y"), "the whole": c,
}
print("ANSWERS", json.dumps({n: sorted(map(list, d.collect())) for n, d in ASKED.items()}))
s.stop()
"""
# Spark 4.0.1. The last of each group as the rows stand in the table, and as the window put them where somebody reads that.
STANDS, TURNED = [["g0", "v18"], ["g1", "v19"], ["g2", "v17"]], [["g0", "v9"], ["g1", "v4"], ["g2", "v14"]]
NAMED_RIGHT = {
    "in a text": STANDS, "select": STANDS, "a view": STANDS, "filter": [STANDS[0], STANDS[2]], "limit": STANDS[:2], "distinct": [["v17"], ["v18"], ["v19"]], "group": STANDS,
    "join": [["g0", "v18", 28], ["g1", "v19", 28], ["g2", "v17", 21]], "drop": [["g0", "v0"], ["g1", "v1"], ["g2", "v2"]], "the window is read by a filter": TURNED,
    "the upper of two is read": [["g0", "v0", "v9"], ["g1", "v16", "v7"], ["g2", "v8", "v8"]], "the whole": [["g0", "v9", 28], ["g1", "v4", 28], ["g2", "v14", 21]],
}


@pytest.mark.skipif("SPARK_REMOTE" in os.environ, reason="it starts a program with a master")
def test_what_a_step_does_not_read_is_left_out_below_a_text_with_dataframes(): assert asked(NAMED) == NAMED_RIGHT
