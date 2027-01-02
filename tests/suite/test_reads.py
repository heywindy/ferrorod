"""What is read, and by whom, goes down through every step and every query inside of an expression: a window that nobody reads is left out by Spark, and then the rows stand as they stood before it.
The answers of Spark 4.0.1 are in reads.json: who reads a view over windows (`READERS`), through which step (`STEPS`), by which aggregate (`FOLDS`), and through which
step that Spark leaves out because it knows a key of the rows (`KEYS`), or from which side of a join (`SIDES`). `SAME` needs no Spark: a query answers the same where it stands in the
text, in WITH, in a view and in a DataFrame."""
import json
import os

import apart
import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
pytestmark = pytest.mark.skipif("SPARK_REMOTE" in os.environ, reason="it starts programs with a master")
READERS = r"""
import json, tempfile
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
out = {}
def note(n, make):
    try: out[n] = str(sorted(map(str, map(tuple, make().collect()))))
    except Exception as e: out[n] = "FAILED " + " ".join(str(e).split())[:200]
RANK = "row_number() over (partition by k order by o, a)"
FIRST = f"select k, a, o, {RANK} x from one"
LAST = "select k, last(a, true) a, sum(x) x from {} t group by k"
PAIR = f"select k, a, o, {RANK} x, last(a) over (partition by k order by o desc, a desc) y from one"
OVER = "select k, first(a) a, max(y) y, max(x) x from {} l group by k"
ASKED = {
    "exists": (FIRST, LAST, "select a from {c} c where exists (select 1 from {c} d where d.k = c.k)"),
    "not exists": (FIRST, LAST, "select a from {c} c where not exists (select 1 from {c} d where d.k > c.k)"),
    "exists other": (FIRST, LAST, "select a from {c} c where exists (select 1 from one d where d.k = c.k)"),
    "exists inside": (FIRST, LAST, "select k from one c where exists (select a from {c} d where d.k = c.k and d.a > 'v17')"),
    "in": (FIRST, LAST, "select a from {c} c where k in (select k from {c} d)"),
    "not in": (FIRST, LAST, "select a from {c} c where k not in (select max(k) from {c} d)"),
    "scalar": (FIRST, LAST, "select a, (select max(k) from {c} d) m from {c} c"),
    "scalar of row": (FIRST, LAST, "select a, (select count(*) from one d where d.k = c.k) m from {c} c"),
    "scalar x": (FIRST, LAST, "select a, (select max(x) from {c} d) m from {c} c"),
    "both": (FIRST, LAST, "select a, x from {c} c where k in (select k from {c} d)"),
    "outer x": (FIRST, LAST, "select a from {c} c where exists (select 1 from one d where d.o < c.x)"),
    "having": (FIRST, LAST, "select min(a) a from {c} c group by k having count(*) >= (select min(o) from one)"),
    "star": (FIRST, LAST, "select * from {c} c where k in (select k from {c} d)"),
    "join": (FIRST, LAST, "select c.a from {c} c join {c} d on c.k = d.k"),
    "pair x": (PAIR, OVER, "select k, a, x from {c} c"),
    "pair in": (PAIR, OVER, "select k, a, x from {c} c where k in (select k from {c} d)"),
    "pair y": (PAIR, OVER, "select k, a, y from {c} c"),
}
WINDOWS = {
    "other order": (RANK, "last(a) over (partition by k order by o desc, a desc)"),
    "ties over": ("row_number() over (partition by k order by o desc, a desc)", "rank() over (partition by k order by o)"),
    "ties under": ("rank() over (partition by k order by o)", "max(a) over (partition by k order by x0, a desc)"),
    "finer": ("max(a) over (partition by k)", "row_number() over (partition by k, a order by o)"),
    "finer, ordered": ("last(a) over (partition by k order by o desc, a desc)", "row_number() over (partition by k, a order by o)"),
    "coarser": ("row_number() over (partition by k, a order by o)", "max(o) over (partition by k)"),
}
READ = {
    "x": "select k, first(a) a, max(x) x from {} group by k", "y": "select k, first(a) a, max(y) y from {} group by k", "none": "select k, first(a) a, last(a) z from {} group by k",
    "both": "select k, first(a) a, max(x) x, max(y) y from {} group by k", "list x": "select k, collect_list(a) a, max(x) x from {} group by k",
    "window x": "select k, a, x, row_number() over (partition by k order by 1) n from {}", "window y": "select k, a, y, row_number() over (partition by k order by 1) n from {}",
}
MARK = "row_number() over (partition by k, a order by o desc, a desc) = 1 p, max(x0) over (partition by k) x"
CHAIN = {
    "A": "select k, a, o, x0, " + MARK + " from {}", "B": "select k, a, o, x0, p, rank() over (partition by k order by o) x from {}",
    "C": "select k, a, o, x0, p, rank() over (partition by k, a order by o) x from {}", "D": "select k, a, o, x0, row_number() over (partition by k, a order by o) = 1 p, max(x) over (partition by k) x from {}",
    "E": "select k, a, o, x0, p, sum(o) over (partition by k, a order by o, a) x from {}",
}
CHAINS = ["A B Cc D Ek", "A Cc", "Ac", "Cc Ek", "Cc E", "Cc", "C Ek", "Ck E", "A Ck", "A Cc E", "B Cc", "B Cc Ek", "Cc Dc", "D Ck", "Dc", "Dc E", "A E", "A Ek"]
for cores in (1, 2):
    s = SparkSession.builder.master(f"local[{cores}]").config("spark.sql.shuffle.partitions", "4").config("spark.sql.warehouse.dir", tempfile.mkdtemp()).getOrCreate()
    rows, kinds = [(f"g{i % 3}", f"v{i}", i * 7 % 5, i % 4) for i in range(20)], "k string, a string, o int, x0 int"
    s.createDataFrame(rows, kinds).coalesce(1).write.saveAsTable("one")
    s.createDataFrame(rows, kinds).createOrReplaceTempView("handed")
    if cores == 1:
        for n, (a, b, q) in ASKED.items():
            note(n + ", with", lambda: s.sql(f"with b as ({a}), c as ({b.format('b')}) " + q.replace("{c}", "c")))
            s.sql(a).createOrReplaceTempView("vb"); s.sql(b.format("vb")).createOrReplaceTempView("vc")
            note(n + ", views", lambda: s.sql(q.replace("{c}", "vc")))
            x = s.sql(a); y = s.sql(b.format("{b}"), b=x)
            note(n + ", frames", lambda: s.sql(q, c=y))
            note(n + ", inline", lambda: s.sql(q.replace("{c}", f"({b.format('(' + a + ')')})")))
        x = s.sql(FIRST); x.createOrReplaceTempView("vb"); c = s.sql(LAST.format("vb")); c.createOrReplaceTempView("vc")
        note("frame exists", lambda: c.alias("c").where(s.table("vc").alias("d").where(F.col("d.k") == F.col("c.k").outer()).exists()).select("a"))
        note("frame exists other", lambda: c.alias("c").where(s.table("one").alias("d").where(F.col("d.k") == F.col("c.k").outer()).exists()).select("a"))
        note("frame scalar", lambda: c.alias("c").select("a", s.table("vc").agg(F.max("k")).scalar().alias("m")))
    for plan in ("plain", "no adaptive"):
        s.conf.set("spark.sql.adaptive.enabled", str(plan == "plain").lower())
        for over in ("one", "handed"):
            for n, (x, y) in WINDOWS.items():
                s.sql(f"select k, a, o, x0, {x} x, {y} y from {over}").createOrReplaceTempView("v1")
                s.sql(f"select b.*, {y} y from (select k, a, o, x0, {x} x from {over}) b").createOrReplaceTempView("v2")
                for v in ("v1", "v2"):
                    for r, q in READ.items(): note(f"{cores} {plan}, {over}, {n}, {v}, {r}", lambda: s.sql(q.format(v)))
    s.conf.set("spark.sql.adaptive.enabled", "true")
    for over in ("one", "handed"):
        for steps in CHAINS:
            v = f"(select k, a, o, x0, true p, x0 x from {over}) t"
            for i, step in enumerate(steps.split()):
                d = s.sql(CHAIN[step[0]].format(v))
                if step[1:] == "c": d = d.cache()
                if step[1:] == "k": d = d.localCheckpoint()
                v = f"w{i}"; d.createOrReplaceTempView(v)
            note(f"{cores} {over}, {steps}", lambda: s.sql(f"select k, first(a) a, first(o) o, count(x) x from {v} group by k"))
            s.catalog.clearCache()
    s.stop()
print("OUT " + json.dumps(out))
"""
VIEWS = r"""
import json, tempfile
from pyspark.sql import SparkSession, functions as F
out = {}
def note(n, make):
    try: out[n] = str(sorted(map(str, map(tuple, make().collect()))))
    except Exception as e: out[n] = "FAILED " + " ".join(str(e).split())[:200]
s = SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions", "4").config("spark.sql.warehouse.dir", tempfile.mkdtemp()).getOrCreate()
s.createDataFrame([(f"g{i % 3}", f"v{i}", i * 7 % 5, i % 4) for i in range(20)], "k string, a string, o int, x0 int").coalesce(1).write.saveAsTable("one")
s.sql("select k, max(o) w from one group by k").write.saveAsTable("small")
s.sql("select k, a, o, row_number() over (partition by k order by o, a) x from one").createOrReplaceTempView("vb")
s.sql("select k, last(a, true) a, sum(x) x from vb t group by k").createOrReplaceTempView("vc")
s.sql("select k, a, o, row_number() over (partition by k order by o, a) x, last(a) over (partition by k order by o desc, a desc) y from one").createOrReplaceTempView("vp")
"""
STEPS = r"""
from pyspark.sql import Observation
t, p, one = s.table("vc"), s.table("vp"), s.table("one")
c, d = t.alias("c"), one.alias("d")
same = F.col("d.k") == F.col("c.k").outer()
FRAMES = {
    "select": lambda: t.select("a"), "select all": lambda: t, "star": lambda: t.select("*"), "alias": lambda: c.select("c.a"), "where": lambda: t.where("k > ''").select("a"), "where x": lambda: t.where("x > 0").select("a"),
    "where after": lambda: t.select("a", "k").where("k > ''"), "drop": lambda: t.drop("x"), "renamed": lambda: t.withColumnRenamed("x", "z").select("a"), "added": lambda: t.withColumn("z", F.col("k")).select("a", "z"),
    "isin": lambda: t.where(F.col("k").isin("g0", "g1", "g2")).select("a"), "limit": lambda: t.limit(5).select("a"), "order": lambda: t.orderBy("k").select("a"), "order x": lambda: t.orderBy("x").select("a"),
    "distinct": lambda: t.select("a").distinct(), "union": lambda: t.select("a").union(t.select("a")), "union all": lambda: t.union(t).select("a"), "join": lambda: t.join(s.table("small"), "k").select("a", "w"),
    "join x": lambda: t.join(s.table("small"), "k").where("x > w").select("a"), "self join": lambda: c.join(t.alias("e"), F.col("c.k") == F.col("e.k")).select("c.a"), "semi": lambda: t.join(s.table("small"), "k", "left_semi").select("a"),
    "count": lambda: t.groupBy("a").count(), "first": lambda: p.groupBy("k").agg(F.first("a")), "first x": lambda: p.groupBy("k").agg(F.first("a"), F.max("x")), "first y": lambda: p.groupBy("k").agg(F.first("a"), F.max("y")),
    "list x": lambda: p.groupBy("k").agg(F.collect_list("a"), F.max("x")), "where first": lambda: p.where("x > 0").groupBy("k").agg(F.first("a")), "dropped": lambda: p.drop("y").groupBy("k").agg(F.first("a"), F.max("x")),
    "text over": lambda: s.sql("select a from {f}", f=t), "read": lambda: s.read.table("vc").select("a"), "expr": lambda: t.selectExpr("upper(a)"), "filled": lambda: t.fillna("-", ["a"]).select("a"), "pivot": lambda: p.groupBy("k").pivot("x", [1, 2]).agg(F.first("a")),
    "exists": lambda: c.where(d.where(same).exists()).select("a"), "not exists": lambda: c.where(~d.where(same & (F.col("d.a") == "v1")).exists()).select("a"), "exists x": lambda: c.where(d.where(F.col("d.o") < F.col("c.x").outer()).exists()).select("a"),
    "exists own x": lambda: c.where(t.alias("d").where(same & (F.col("d.x") > 0)).exists()).select("a"), "scalar": lambda: c.select("a", one.agg(F.max("k")).scalar().alias("m")), "scalar of a view": lambda: c.select("a", t.agg(F.max("x")).scalar().alias("m")),
}
TEXTS = {
    "natural": "select a from vc where exists (select 1 from small natural join one)", "natural x": "select a from vc c where exists (select 1 from small natural join one where w < c.x)",
    "pivot": "select a from vc c where exists (select 1 from (select * from (select k, o from one) pivot (count(*) for o in (1, 2))) q where q.k = c.k)", "lateral": "select a from vc c where exists (select 1 from one o lateral view explode(array(o.o)) e as n where o.k = c.k)",
    "lateral join": "select a from vc c where k in (select z.k from one o, lateral (select o.k) z)", "range": "select a from vc where 1 in (select id from range(3))",
    "values": "select a from vc c where k in (select col1 from values ('g0'), ('g1'))", "twice": "select a from vc c where exists (select 1 from one o where o.k = c.k and exists (select 1 from small s where s.k = o.k))", "twice x": "select a from vc c where exists (select 1 from one o where o.k = c.k and exists (select 1 from small s where s.w < c.x))",
    "inner name": "select a from vc c where exists (select x from vb d where d.k = c.k and x > 0)", "outer name": "select a from vc where exists (select 1 from one where x > 0)", "star": "select a from vc c where exists (select * from vb d where d.k = c.k)", "case": "select case when k in (select k from small) then a end from vc",
    "group": "select max(a) from vc where k in (select k from small) group by k", "order": "select a from vc c order by (select max(w) from small), k", "join on": "select c.a from vc c join small s on c.k = s.k and s.k in (select k from one)", "window": "select a, count(*) over (partition by k) from vc where k in (select k from small)",
    "with inside": "select a from vc c where k in (with q as (select k from vb) select k from q)", "union inside": "select a from vc c where k in (select k from small union all select k from one)", "union": "select a from vc where k in (select k from small) union all select a from vc", "group inside": "select a from vc c where 7 >= (select count(*) from vb d where d.k = c.k)",
    "having inside": "select a from vc c where k in (select k from one group by k having count(*) > 1)", "all columns": "select * from vc c where exists (select 1 from one d where d.k = c.k)", "not in": "select a from vc c where k not in (select k from one where o > 99)", "view over": "select a from (select * from vc) q where k in (select k from small)", "first": "select k, first(a) a, max(x) x from vp where k in (select k from small) group by k",
}
for n, f in FRAMES.items(): note("A, frame, " + n, f)
for n, q in TEXTS.items(): note("A, text, " + n, lambda: s.sql(q))
FRAMES = {
    "repartition": lambda: t.repartition(2).select("a"), "repartition by": lambda: t.repartition(2, "k").select("a"), "repartition by x": lambda: t.repartition(2, "x").select("a"), "by range": lambda: t.repartitionByRange(2, "k").select("a"), "coalesce": lambda: t.coalesce(1).select("a"),
    "sample": lambda: t.sample(1.0, 3).select("a"), "sample by": lambda: t.sampleBy("k", {"g0": 1.0, "g1": 1.0, "g2": 1.0}, 3).select("a"), "dropna": lambda: t.dropna().select("a"), "dropna of": lambda: t.dropna(subset=["k"]).select("a"), "dropna of x": lambda: t.dropna(subset=["x"]).select("a"),
    "replace": lambda: t.replace("g0", "h0", ["k"]).select("a"), "replace all": lambda: t.replace("g0", "h0").select("a"), "replace x": lambda: t.replace(1, 2, ["x"]).select("a"), "observe": lambda: t.observe(Observation("n1"), F.count("k").alias("n")).select("a"), "observe x": lambda: t.observe(Observation("n2"), F.sum("x").alias("n")).select("a"),
    "toDF": lambda: t.toDF("p", "q", "r").select("q"), "unpivot": lambda: t.unpivot(["a"], ["k"], "n", "v").select("a"), "to": lambda: t.to(t.schema).select("a"), "union by name": lambda: t.unionByName(t).select("a"), "union by name all": lambda: t.unionByName(t), "union other names": lambda: t.union(t.toDF("p", "q", "r")).select("a"),
    "distinct union": lambda: t.union(t).distinct().select("a"), "intersect": lambda: t.intersect(t).select("a"), "drop duplicates": lambda: t.dropDuplicates(["k"]).select("a"), "drop duplicates all": lambda: t.dropDuplicates().select("a"), "hint": lambda: t.hint("broadcast").select("a"), "sort within": lambda: t.sortWithinPartitions("k").select("a"),
    "cross": lambda: t.crossJoin(s.table("small").select("w").limit(1)).select("a"), "rollup": lambda: t.rollup("k").agg(F.max("a")), "renamed a": lambda: t.withColumnRenamed("a", "b").select("b"), "offset": lambda: t.offset(1).select("a"), "describe": lambda: t.describe("a"), "first rows": lambda: t.toDF("p", "q", "r").groupBy("p").agg(F.first("q")),
    "pair repartition": lambda: p.repartition(1).groupBy("k").agg(F.first("a"), F.max("x")), "pair toDF": lambda: p.toDF("k", "a", "o", "m", "n").groupBy("k").agg(F.first("a"), F.max("m")), "explode": lambda: t.select("a", F.explode(F.array("k"))), "explode x": lambda: t.select("a", F.explode(F.array("x"))).select("a"),
    "in pandas": lambda: t.select("k", "a").groupBy("k").applyInPandas(lambda d: d, "k string, a string"), "map in pandas": lambda: t.select("a").mapInPandas(lambda i: i, "a string"), "cached": lambda: t.select("k", "a").cache().select("a"), "checkpoint": lambda: t.localCheckpoint().select("a"),
}
TEXTS = {
    "renamed": "select q from vc as c(p, q, r)", "renamed all": "select * from vc as c(p, q, r)", "renamed x": "select q, r from vc as c(p, q, r)", "renamed first": "select p, first(q), max(r) from (select k, a, x, y from vp) as c(p, q, r, t) group by p", "renamed query": "select q from (select * from vc) as c(p, q, r)",
    "lateral view": "select a, n from vc lateral view explode(array(k)) e as n", "lateral view x": "select a from vc lateral view explode(array(x)) e as n", "lateral view first": "select k, first(a), max(x) from vp lateral view explode(array(k)) e as n group by k",
    "lateral": "select a, z.w from vc c, lateral (select w from small s where s.k = c.k) z", "lateral x": "select a from vc c, lateral (select c.x) z", "lateral none": "select a from vc c, lateral (select max(w) w from small) z",
    "natural": "select a, w from vc natural join small", "natural first": "select k, first(a), max(x) from vp natural join small group by k", "natural left": "select a from vc natural left join small", "using": "select a from vc join small using (k)",
    "unpivot": "select a, n from vc unpivot (n for m in (k))", "pivot": "select * from (select k, a, x from vp) pivot (first(a) for x in (1, 2))", "pivot all": "select * from vp pivot (first(a) for x in (1, 2))", "values join": "select a from vc join values ('g0'), ('g1') as v(g) on k = g",
    "hint": "select /*+ repartition(2) */ a from vc", "distinct": "select distinct a from vc", "grouping sets": "select k, max(a) from vc group by grouping sets ((k), ())", "with": "with q(p, n, r) as (select * from vc) select n from q", "with first": "with q(p, n, o, r, t) as (select * from vp) select p, first(n), max(r) from q group by p",
}
for n, f in FRAMES.items(): note("B, frame, " + n, f)
for n, q in TEXTS.items(): note("B, text, " + n, lambda: s.sql(q))
FRAMES = {
    "distinct": lambda: t.distinct().select("a"), "distinct, filter": lambda: t.where("k > ''").distinct().select("a"), "distinct, above": lambda: t.distinct().where("k > ''").select("a"), "union of others": lambda: t.union(t.where("k > ''")).distinct().select("a"), "three": lambda: t.union(t).union(t).distinct().select("a"),
    "dropped by k a": lambda: t.union(t).dropDuplicates(["k", "a"]).select("a"), "dropped by a x": lambda: t.dropDuplicates(["a", "x"]).select("a"), "dropped by k x": lambda: t.dropDuplicates(["k", "x"]).select("a"), "grouped": lambda: t.union(t).groupBy("k", "a", "x").count().select("a"), "grouped once": lambda: t.groupBy("k", "a", "x").count().select("a"), "grouped max": lambda: t.groupBy("k", "x").agg(F.max("a").alias("a")).select("a"),
    "joined": lambda: t.join(s.table("small"), "k").distinct().select("a"), "left": lambda: t.join(s.table("small"), "k", "left").distinct().select("a"), "exploded": lambda: t.select("*", F.explode(F.array("k"))).distinct().select("a"),
    "intersect": lambda: t.intersect(t).select("a"), "subtract": lambda: t.subtract(t.where("k = 'g0'")).select("a"), "repartitioned": lambda: t.repartition(2).distinct().select("a"), "added": lambda: t.withColumn("z", F.lit(1)).distinct().select("a"), "without k": lambda: t.select("a", "x").distinct().select("a"), "limit": lambda: t.limit(5).distinct().select("a"), "sorted": lambda: t.orderBy("k").distinct().select("a"),
}
TEXTS = {
    "union": "select a from (select * from vc union select * from vc)", "union of others": "select a from (select * from vc union select * from vc where k > '')", "star": "select a from (select distinct * from vc)", "named": "select a from (select distinct k, a, x from vc)", "no key": "select a from (select distinct a, x from vc)",
    "union all": "select a from (select distinct * from (select * from vc union all select * from vc))", "group": "select a from (select k, a, x from vc group by k, a, x)", "group of union": "select a from (select k, a, x from (select * from vc union all select * from vc) group by k, a, x)", "group by more": "select a from (select k, x, max(a) a from vc group by k, x)",
    "intersect": "select a from (select * from vc intersect select * from vc)", "except": "select a from (select * from vc except select * from vc where k = 'g0')", "except other": "select a from (select k, a, x from vc except select k, k, w from small)", "with": "with q as (select distinct * from vc) select a from q", "expression": "select a from (select distinct k, a, x + 1 from vc)", "upper": "select a from (select distinct upper(k), a, x from vc)",
}
for n, f in FRAMES.items(): note("C, frame, " + n, f)
for n, q in TEXTS.items(): note("C, text, " + n, lambda: s.sql(q))
s.stop()
print("OUT " + json.dumps(out))
"""
KEYS = r"""
t, p, one = s.table("vc"), s.table("vp"), s.table("one")
from pyspark.sql import Window
W = "(select k, count(*) c from one group by k) w"
def d(q, r="a"): return f"select {r} from (select distinct * from ({q}))"
TEXTS = {
 "window": d("select v.*, row_number() over (partition by k order by a) r from vc v"),
 "window kept": d("select v.*, row_number() over (partition by k order by a) r from vc v", "a, r"),
 "window of rows": d("select v.*, row_number() over (order by a) r from vc v"),
 "window over groups": "select k, first(a) from (select k, a, row_number() over (partition by k order by a) r from vc group by k, a, x) group by k",
 "join using": d(f"select v.*, c from vc v join {W} using (k)"), "join on": d(f"select v.*, c from vc v join {W} on v.k = w.k"), "left join": d(f"select v.*, c from vc v left join {W} on v.k = w.k"),
 "right join": d(f"select v.*, c from {W} right join vc v on v.k = w.k"), "full join": d(f"select v.*, c from vc v full join {W} on v.k = w.k"), "semi": d("select * from vc v left semi join small s on s.k = v.k"),
 "anti": d("select * from vc v left anti join small s on s.k = v.k and s.w > 9"), "semi of groups": d(f"select * from vc v left semi join {W} on w.k = v.k"), "exists": d(f"select * from vc v where exists (select 1 from {W} where w.k = v.k)"),
 "join more": d(f"select v.*, c from vc v join {W} on v.k = w.k and v.x > w.c"), "join other": d(f"select v.*, c from vc v join {W} on v.x = w.c"), "join of both": d("select v.k, v.a, w.a b from vc v join vc w on v.k = w.k"),
 "join three": d(f"select v.*, c, z from vc v join {W} on v.k = w.k join (select k, max(a) z from one group by k) y on y.k = w.k"), "cross": d("select v.*, c from vc v cross join (select count(*) c from one) w"),
 "union table": "select a from (select distinct * from (select * from vc union all table vc))", "union names": "select a from (select distinct * from (select k, a, x from vc union all select * from vc))", "union table set": "select a from (select * from vc union table vc)",
 "union alias": "select a from (select distinct * from (select * from vc v union all select * from vc w))", "scalar": d("select v.*, (select max(k) from small) m from vc v"), "having": d("select k, a, x from vc group by k, a, x having x > 0"),
}
FRAMES = {
 "window": lambda: t.withColumn("r", F.row_number().over(Window.partitionBy("k").orderBy("a"))).distinct().select("a"),
 "join": lambda: t.join(one.groupBy("k").count(), "k").distinct().select("a"), "left": lambda: t.join(one.groupBy("k").count(), "k", "left").distinct().select("a"), "semi": lambda: t.join(s.table("small"), "k", "left_semi").distinct().select("a"),
 "union table": lambda: t.union(s.table("vc")).distinct().select("a"), "union self": lambda: t.union(t).distinct().select("a"), "union text": lambda: t.union(s.sql("select * from vc")).distinct().select("a"), "sample": lambda: t.sample(1.0, 3).distinct().select("a"),
 "checkpoint": lambda: t.localCheckpoint().distinct().select("a"), "alias": lambda: t.alias("z").distinct().select("a"), "join drop": lambda: t.join(one.groupBy("k").count(), "k").dropDuplicates(["k"]).select("a"),
}
for n, f in FRAMES.items(): note("frame, " + n, f)
for n, q in TEXTS.items(): note("text, " + n, lambda: s.sql(q))
s.stop()
print("OUT " + json.dumps(out))
"""
SIDES = r"""
t = s.table("vc")
J = "l.k = r.k and r.x > 21"
l, r = t.alias("l"), t.alias("r")
c = (F.col("l.k") == F.col("r.k")) & (F.col("r.x") > 21)
u, v = s.sql("select * from vc"), s.sql("select * from vc")
e = (u.k == v.k) & (v.x > 21)
FRAMES = {
 "alias": lambda: l.join(r, c).select("l.a"), "alias star": lambda: l.join(r, c).select("l.*").select("a"), "anti": lambda: l.join(r, c, "left_anti").select("a"), "semi": lambda: l.join(r, c, "left_semi").select("a"), "left": lambda: l.join(r, c, "left").select("l.a", "r.k"),
 "left r": lambda: l.join(r, c, "left").select("l.k", "r.a"), "attr": lambda: u.join(v, e).select(u.a), "attr semi": lambda: u.join(v, e, "left_semi").select("a"), "attr mixed": lambda: u.join(v, e).select(u.a, v.x), "attr both": lambda: u.join(v, e).select(u.x, v.a),
 "filter": lambda: l.join(r, F.col("l.k") == F.col("r.k")).filter("r.x > 21").select("l.a"), "filter alias": lambda: l.join(r, "k").filter("r.x > 21").select("l.a"),
}
TEXTS = {
 "on": f"select l.a from vc l join vc r on {J}", "star": f"select a from (select l.* from vc l join vc r on {J})", "anti": f"select l.a from vc l left anti join vc r on {J}", "semi": f"select l.a from vc l left semi join vc r on {J}", "left": f"select l.a, r.k from vc l left join vc r on {J}",
 "right": f"select l.a, r.k from vc l right join vc r on {J}", "left r": f"select l.k, r.a from vc l left join vc r on {J}", "where": "select l.a from vc l join vc r on l.k = r.k where r.x > 21", "item": "select l.a, r.x from vc l join vc r on l.k = r.k", "item star": "select a, z from (select l.*, r.x z from vc l join vc r on l.k = r.k)",
 "using": "select l.a, r.x from vc l join vc r using (k)", "three": "select l.a from vc l join vc r on l.k = r.k join small s on s.k = r.k and r.x > s.w", "three l": "select r.a from vc l join vc r on l.k = r.k join small s on s.k = r.k and l.x > s.w", "of two": "select l.a from vc l join vp r on l.k = r.k and r.x > 6", "of two p": "select r.k, first(r.a), last(r.y) from vc l join vp r on l.k = r.k and l.x > 6 group by r.k",
 "mixed": "select l.a, x from vc l join (select k, a b from vc) r on l.k = r.k and r.b > ''", "exists": "select l.a from vc l where exists (select 1 from vc r where l.k = r.k and r.x > 21)", "in": "select l.a from vc l where l.k in (select r.k from vc r where r.x > 21)",
}
for n, f in FRAMES.items(): note("frame, " + n, f)
for n, q in TEXTS.items(): note("text, " + n, lambda: s.sql(q))
s.stop()
print("OUT " + json.dumps(out))
"""
FOLDS = r"""
import json, tempfile
from pyspark.sql import SparkSession, functions as F
s = SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions", "4").config("spark.sql.warehouse.dir", tempfile.mkdtemp()).getOrCreate()
out = {}
def note(n, make):
    try: out[n] = str(sorted(map(str, map(tuple, make().collect()))))
    except Exception as e: out[n] = "FAILED " + str(e)[:160]
s.createDataFrame([(f"g{i % 3}", f"v{i}", i % 5, i % 4, (i * 7919 % 23) / 7.0 * 10.0 ** (i % 9)) for i in range(40)], "k string, a string, o int, x int, d double").coalesce(1).write.saveAsTable("one")
B = "select k, a, o, d, row_number() over (partition by k order by o) n, max(1) over (partition by k) x, row_number() over (partition by k order by a) % 2 z from one"
s.sql(B).createOrReplaceTempView("seen")
def joined(v): return ",".join(v[:3])
try: s.udf.register("firsts", F.udf(lambda l: ",".join(l[:3])))
except Exception: pass
for f in ("max_by(a, x)", "min_by(a, x)", "max_by(a, x) filter (where o > 0)", "sum(d)", "avg(d)", "stddev(d)", "corr(d, o)", "any_value(a)", "firsts(collect_list(a))", "listagg(a, ',')", "sum(d) + max(z)", "max_by(a, x) || max(z)", "max_by(a, z)", "collect_set(a)", "sum(o)", "max(named_struct('x', x, 'a', a))", "max_by(a, 1)"):
    q = f"select k, {f} f from {{d}} group by k"
    for n, t in (("view", q.format(d="seen")), ("with", f"with w as ({B}) " + q.format(d="w")), ("inline", q.format(d=f"({B})")), ("plain", q.format(d="(select *, 1 x, 1 z from (select k, a, o, d from one))"))): note(f"{f}, {n}", lambda: s.sql(t))
    note(f"{f}, twice", lambda: s.sql(f"with w as ({B}) " + q.format(d="w") + " union all select k, cast(max(n) as string) from w group by k"))
print("OUT " + json.dumps(out))
"""
SAME = r"""
s.sql("select k, count(*) c from one group by k").createOrReplaceTempView("cs"); cs = s.table("cs")
from pyspark.sql import Observation
STEPS = {
 "star": "select * from {v}", "where": "select * from {v} where k > ''", "using": "select * from {v} join cs using (k)", "left using": "select * from {v} left join cs using (k)", "right using": "select * from cs right join {v} using (k)", "full using": "select * from {v} full join cs using (k)", "natural": "select * from {v} natural join cs",
 "on": "select v.*, c from {v} v join cs on cs.k = v.k", "left on": "select v.*, c from {v} v left join cs on cs.k = v.k", "right on": "select v.*, c from cs right join {v} v on cs.k = v.k", "cross": "select v.*, c from {v} v cross join (select max(c) c from cs)", "semi": "select * from {v} v left semi join cs on cs.k = v.k", "anti": "select * from {v} v left anti join cs on cs.k > v.k",
 "union": "select * from {v} union all select * from {v}", "lateral view": "select * from {v} lateral view explode(array(k)) e as n", "explode": "select *, explode(array(k)) n from {v}", "lateral": "select v.*, w.c from {v} v, lateral (select c from cs where cs.k = v.k) w", "renamed": "select * from (select * from {v}) as c(k, a, {r})",
 "distinct": "select distinct * from {v}", "on more": "select v.*, c from {v} v join cs on cs.k = v.k and v.x > c - 9", "left on more": "select v.*, c from {v} v left join cs on cs.k = v.k and v.x > c", "where of both": "select v.*, c from {v} v join cs on cs.k = v.k where v.x > c - 9", "semi on more": "select * from {v} v left semi join cs on cs.k = v.k and v.x > c - 9", "three": "select v.*, c, w.w from {v} v join cs on cs.k = v.k and v.x > c - 9 join small w on w.k = v.k and v.x < w.w + 99", "order": "select * from {v} order by k, a", "limit": "select * from {v} limit 50", "offset": "select * from {v} order by k, a limit 50 offset 0", "window": "select *, count(*) over (partition by k) c from {v}", "window order": "select *, row_number() over (partition by k order by k) c from {v}", "exists": "select * from {v} v where exists (select 1 from cs where cs.k = v.k)", "scalar": "select *, (select max(c) from cs) c from {v}", "values": "select * from {v} join values (1) as t(one)", "group": "select k, a, max(x) x from {v} group by k, a", "case": "select k, a, case when x > 0 then x end x from {v}", "with": "with q as (select * from {v}) select * from q", "except": "select * from {v} except all select * from {v} where k > 'z'", "intersect": "select * from {v} intersect all select * from {v}", "cast": "select k, a, cast(x as string) x from {v}", "unpivot": "select * from {v} unpivot (u for m in (x))", "pivot": "select * from (select k, a, x from {v}) pivot (max(x) for k in ('g0', 'g1'))",
}
ASK = {"first": "select k, first(a), last(a) from {d} group by k", "a": "select a from {d}", "list": "select k, collect_list(a) from {d} group by k", "k": "select k, a from {d}", "max": "select k, max(a) from {d} group by k", "count": "select count(*) from {d}"}
for v, r in (("vc", "x"), ("vp", "o, x, y")):
  for n, q in STEPS.items():
    q = q.replace("{v}", v).replace("{r}", r)
    for m, a in ASK.items():
        if n == "pivot" and m in ("k","first","list","max"): continue
        note("i", lambda: s.sql(a.replace("{d}", f"({q})")))
        try: s.sql(q).createOrReplaceTempView("seen")
        except Exception as e: print("OTHER", n, str(e)[:120]); break
        note("v", lambda: s.sql(a.replace("{d}", "seen")))
        note("w", lambda: s.sql(f"with seen as ({q}) " + a.replace("{d}", "seen")))
        note("t", lambda: s.sql(a, d=s.sql(q)))
        for o in "vwt":
            if out[o] != out["i"]: print("OTHER", v, n, m, o, out["i"][:150], out[o][:150])
STEPS = {
 "repartition": lambda d: d.repartition(2), "by k": lambda d: d.repartition(2, "k"), "range": lambda d: d.repartitionByRange(2, "k"), "coalesce": lambda d: d.coalesce(1), "sample": lambda d: d.sample(1.0, 3), "dropna": lambda d: d.dropna(subset=["k"]), "dropna all": lambda d: d.dropna(), "fillna": lambda d: d.fillna("-", ["a"]), "fill x": lambda d: d.fillna(0, ["x"]),
 "replace": lambda d: d.replace("g9", "h", ["k"]), "toDF": lambda d: d.toDF(*d.columns), "renamed": lambda d: d.withColumnRenamed("x", "x"), "renamed z": lambda d: d.withColumnRenamed("o", "z"), "union": lambda d: d.union(d), "by name": lambda d: d.unionByName(d), "union other": lambda d: d.union(d.toDF(*[c + "_" for c in d.columns])),
 "distinct": lambda d: d.distinct(), "drop dup": lambda d: d.dropDuplicates(["k", "a"]), "drop dup x": lambda d: d.dropDuplicates(["k", "a", "x"]), "join": lambda d: d.join(cs, "k"), "join on": lambda d: d.join(cs.withColumnRenamed("k", "kk"), F.col("k") == F.col("kk")), "left": lambda d: d.join(cs, "k", "left"), "semi": lambda d: d.join(cs, "k", "semi"), "cross": lambda d: d.crossJoin(cs.agg(F.max("c").alias("c"))),
 "with": lambda d: d.withColumn("z", F.lit(1)), "with x": lambda d: d.withColumn("x", F.col("x") + 1), "select": lambda d: d.select("*"), "where": lambda d: d.where("k > ''"), "order": lambda d: d.orderBy("k", "a"), "limit": lambda d: d.limit(50), "offset": lambda d: d.orderBy("k", "a").offset(0), "explode": lambda d: d.select("*", F.explode(F.array("k"))), "window": lambda d: d.withColumn("c", F.expr("count(*) over (partition by k)")),
 "group": lambda d: d.groupBy("k", "a").agg(F.max("x").alias("x")), "subtract": lambda d: d.subtract(d.where("k = 'g0'")), "except all": lambda d: d.exceptAll(d.where("k = 'z'")), "intersect": lambda d: d.intersect(d), "to": lambda d: d.to(d.schema), "observe": lambda d: d.observe(Observation(), F.count("k").alias("n")), "unpivot": lambda d: d.unpivot(["k", "a"], ["x"], "n", "x"), "alias": lambda d: d.alias("q"), "hint": lambda d: d.hint("broadcast"), "drop": lambda d: d.drop("o"), "describe": lambda d: d.transform(lambda e: e),
}
ASK = {"first": lambda d: d.groupBy("k").agg(F.first("a"), F.last("a")), "a": lambda d: d.select("a"), "list": lambda d: d.groupBy("k").agg(F.collect_list("a")), "k": lambda d: d.select("k", "a"), "max": lambda d: d.groupBy("k").agg(F.max("a"))}
TEXT = {"first": "select k, first(a), last(a) from {d} group by k", "a": "select a from {d}", "list": "select k, collect_list(a) from {d} group by k", "k": "select k, a from {d}", "max": "select k, max(a) from {d} group by k"}
for v in ("vc", "vp"):
  for n, f in STEPS.items():
    for m, a in ASK.items():
        d = f(s.table(v))
        note("i", lambda: a(d))
        try: d.createOrReplaceTempView("seen")
        except Exception as e: print("OTHER", n, str(e)[:120]); break
        note("v", lambda: s.sql(TEXT[m].replace("{d}", "seen")))
        note("w", lambda: a(s.table("seen")))
        note("t", lambda: s.sql(TEXT[m], d=d))
        for o in "vwt":
            if out[o] != out["i"]: print("OTHER", v, n, m, o, out["i"][:150], out[o][:150])
"""
# One plan that is written in two ways, which Spark may take once.
UNSURE = r"""
s.sql("select a from (select distinct * from (select * from vc union all select k, a, x from (select * from vc)))").collect()
"""
REFUSED = {"readers": set(), "folds": set(), "keys": set(), "sides": set(), "steps": {"A, text, twice x", "B, frame, sample by", "B, frame, sort within", "B, frame, offset", "B, text, hint"}}
# Which side Spark sends is known only roughly for tables in files, and the report tells it.
TOLD = {"text, of two p"}


def run(program, **more):
    done = apart.run(program, **more)
    assert done.returncode == 0, done.stderr[-3000:]
    return done


@pytest.mark.parametrize("name, program", [("readers", READERS), ("steps", VIEWS + STEPS), ("folds", FOLDS), ("keys", VIEWS + KEYS), ("sides", VIEWS + SIDES)])
def test_as_spark_leaves_windows_out(name, program):
    with open(os.path.join(HERE, "reads.json")) as f: right = {n: answer for answer, names in json.load(f)[name] for n in names}
    got = json.loads(next(line for line in run(program).stdout.split("\n") if line.startswith("OUT "))[4:])
    # Those that are not in the file fail in Spark itself.
    assert set(right) <= set(got)
    assert {n: (got[n], right[n]) for n in right if got[n] != right[n] and n not in REFUSED[name] and n not in TOLD} == {}
    assert {n for n in right if "[UNSUPPORTED_FEATURE]" in got[n]} == REFUSED[name]


def test_a_query_answers_the_same_wherever_it_stands(): assert [line for line in run(VIEWS + SAME).stdout.split("\n") if line.startswith("OTHER")] == []


def test_as_many_rows_are_there_whoever_reads_what():
    """A step that reads a column for itself has it, also where nobody above reads it."""
    asks = SAME[:SAME.index("ASK = {")] + """
for v in ("vc", "vp"):
    for n, q in STEPS.items():
        q = q.replace("{v}", v).replace("{r}", "x" if v == "vc" else "o, x, y")
        if n == "pivot": continue
        try: whole = sorted(str(r["k"]) for r in s.sql(q).collect())
        except Exception as e: print("OTHER", v, n, str(e)[:200]); continue
        for text in (f"select k, a from ({q})", f"select a, k from (select *, 1 r from ({q}))"):
            few = sorted(str(r["k"]) for r in s.sql(text).collect())
            if few != whole: print("OTHER", v, n, len(whole), len(few), text[:20])
"""
    assert [line for line in run(VIEWS + asks).stdout.split("\n") if line.startswith("OTHER")] == []


def test_what_nobody_recorded_is_told():
    assert "a window below that may be read by nobody" in run(VIEWS + UNSURE, FERROROD_TIES="-").stderr


def test_a_sum_of_values_taken_once_is_told():
    """Spark adds them as its table of them gives them, so that the last digits may be others."""
    assert "sum(DISTINCT d)" in run(FOLDS.replace("sum(d)", "sum(distinct d)"), FERROROD_TIES="-").stderr
