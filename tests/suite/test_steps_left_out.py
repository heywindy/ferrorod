"""DISTINCT, GROUP BY and dropDuplicates() below an aggregate that counts no row twice are left out by Spark, when nobody reads what they made of several rows. `first` then sees the rows as they
stand in the table. The answers are those of Spark 4.0.1. Below them: what an open order of a table in several files leaves known of a window."""
import os

import apart
import pytest

START = r"""
import sys, tempfile
from pyspark.sql import SparkSession, functions as F
s = SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions", "4").config("spark.sql.warehouse.dir", tempfile.mkdtemp()).getOrCreate()
def told(name, ask, right, key=None):
    try: got = [tuple(r) for r in ask().collect()]
    except Exception as e: got = "FAILED " + " ".join(str(e).split())[:300]
    if isinstance(got, list): got, right = sorted(got, key=str), sorted(right, key=str)
    print("RIGHT" if got == right else "WRONG", "|", name, "|", "" if got == right else f"{got} and not {right}")
"""

LEFT_OUT = START + r"""
rows = [(f"g{i % 3}", f"v{i // 2 * 7 % 12}", i % 5, i % 7 == 0, i % 4) for i in range(24)]
s.createDataFrame(rows, "k string, a string, o int, p boolean, x int").coalesce(1).write.saveAsTable("one")
s.createDataFrame([(f"g{i}", i) for i in range(3)], "k string, n int").coalesce(1).write.saveAsTable("d")
ENDS = "select k, first(a) f, last(a) l from ({}) group by k"
each = "select distinct k, a, o, x from one"
STAND = [("g0", "v0", "v10"), ("g1", "v0", "v5"), ("g2", "v7", "v5")]
SENT = [("g0", "v0", "v3"), ("g1", "v9", "v3"), ("g2", "v7", "v2")]
BELOW = {
    "distinct": (each, STAND),
    "the keys of groups": ("select k, a, o from one group by k, a, o", STAND),
    "a count that nobody reads": ("select k, a, o, count(*) c from one group by k, a, o", STAND),
    "a list that nobody reads": ("select k, a, o, collect_list(x) c from one group by k, a, o", STAND),
    "a count that a condition reads": ("select * from (select k, a, o, count(*) c from one group by k, a, o) where c > 0", SENT),
    "a condition on a key": (f"select * from ({each}) where o < 4", STAND),
    "HAVING on a key": ("select k, a, o from one group by k, a, o having o < 9", STAND),
    "HAVING on a count": ("select k, a, o from one group by k, a, o having count(*) > 0", SENT),
    "one in the other": (f"select distinct k, a from ({each})", STAND),
    "a LIMIT between": (f"{each} limit 12", [("g0", "v9", "v0"), ("g1", "v2", "v9"), ("g2", "v1", "v2")]),
    "a window that nobody reads": (f"select k, a, row_number() over (partition by k order by o, a, x) n from ({each})", STAND),
    "an aggregate that is read": ("select k, a, m from (select k, a, o, min(x) m from one group by k, a, o) where m >= 0", SENT),
}
for name, (text, right) in BELOW.items(): told(name, lambda: s.sql(ENDS.format(text)), right)
told("a count beside", lambda: s.sql(f"select k, first(a) f, last(a) l, count(*) c from ({each}) group by k"), [("g0", "v9", "v3", 8), ("g1", "v2", "v8", 8), ("g2", "v1", "v7", 8)])
told("without groups", lambda: s.sql(f"select first(a) f, last(a) l from ({each})"), [("v0", "v5")])
s.sql(each).createOrReplaceTempView("v1")
s.sql("select k, a, o from v1 where o < 9").createOrReplaceTempView("v2")
s.sql("create view kept as " + each)
for v in ("v1", "v2", "kept"): told("through " + v, lambda: s.sql(ENDS.replace("({})", v)), STAND)
t, ends = s.table("one"), [F.first("a").alias("f"), F.last("a").alias("l")]
told("distinct()", lambda: t.select("k", "a", "o", "x").distinct().groupBy("k").agg(*ends), STAND)
told("dropDuplicates() by what is read", lambda: t.dropDuplicates(["k", "a", "o"]).groupBy("k").agg(*ends), STAND)
told("groupBy()", lambda: t.groupBy("k", "a", "o").count().groupBy("k").agg(*ends), STAND)
"""

KNOWN = START + r"""
rows = [(f"g{i % 3}", f"v{i:02}", i % 5, i) for i in range(20)]
s.createDataFrame(rows, "k string, a string, o int, x int").repartition(3).write.saveAsTable("t")
groups = {k: sorted((r for r in rows if r[0] == k), key=lambda r: r[2]) for k in ("g0", "g1", "g2")}
W = "row_number() over (partition by k order by o)"
# Without v04 only the lower rows of a group have equal keys.
D = "row_number() over (partition by k order by o desc)"
top = [("g0", "v09"), ("g1", "v19"), ("g2", "v14")]
low = f"select k, a, o, {D} n from t where a <> 'v04'"
told("the first row, above equal ones", lambda: s.sql(f"select k, a from ({low}) where n = 1"), top)
told("the same turned", lambda: s.sql(f"select k, a from ({low}) where 2 > n"), top)
told("as a flag", lambda: s.sql(f"select k, a, n <= 1 f from ({low})"), [(r[0], r[1], (r[0], r[1]) in top) for r in rows if r[1] != "v04"])
def refused(name, ask):
    try: print("WRONG |", name, "|", ask().collect())
    except Exception as e: print("RIGHT" if "ferrorod cannot do this yet" in str(e) and "equal keys" in str(e) else "WRONG", "|", name, "|", str(e)[:300])
refused("a row among equal ones", lambda: s.sql(f"select k, a from (select k, a, {W} n from t) where n = 1"))
d = s.sql(f"select k, a, o, {W} n, {W} = 1 f, lag(o) over (partition by k order by o) b from t")
numbered = [(k, r[2], i + 1, i == 0, g[i - 1][2] if i else None) for k, g in groups.items() for i, r in enumerate(g)]
for name, v in (("plain", d), ("cached", d.cache()), ("kept", d.localCheckpoint())):
    v.createOrReplaceTempView("v")
    told(f"{name}: the numbers beside the keys", lambda: s.sql("select k, o, n, f, b from v"), numbered)
    told(f"{name}: the first number", lambda: s.sql("select k, first(n), first(f), last(n) from v group by k"), [(k, 1, True, len(g)) for k, g in groups.items()])
    refused(f"{name}: whose number it is", lambda: s.sql("select a, n from v"))
    refused(f"{name}: after a condition on what differs", lambda: s.sql("select n from v where a <> 'v00'"))
s.sql("select k, first(a) a, first(o) o, count(*) c from t group by k").createOrReplaceTempView("g")
counts = [(k, len(g)) for k, g in groups.items()]
told("a window where each row is alone", lambda: s.sql("select k, c, row_number() over (partition by k, a order by o) n, lag(o) over (partition by k order by a) b from g"), [(k, c, 1, None) for k, c in counts])
told("DISTINCT where each row is alone", lambda: s.sql("select k, c from (select distinct k, a, o, c from g)"), counts)
told("dropDuplicates() where each row is alone", lambda: s.table("g").dropDuplicates().select("k", "c"), counts)
"""


@pytest.mark.skipif(bool(os.environ.get("SPARK_REMOTE")), reason="a client of Connect does not choose the cores")
@pytest.mark.parametrize("program", [LEFT_OUT, KNOWN], ids=["left out", "known in several files"])
def test_steps_left_out(program, tmp_path):
    run = apart.run(program, tmp_path)
    lines = run.stdout.splitlines()
    assert run.returncode == 0 and len(lines) > 15, run.stderr[-2000:]
    assert [line for line in lines if not line.startswith("RIGHT")] == []
