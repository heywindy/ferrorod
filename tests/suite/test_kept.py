"""From cache(), persist() and cacheTable on the rows are kept: for every reader that has the same steps, the first and the last, until somebody ends it. Kept rows stand in the parts in which the
last exchange sent them, so first(), lists and the rows themselves have another order than before. The answers of Spark 4.0.1 are in kept.json."""
import json
import os

import apart
import pytest

pytestmark = pytest.mark.skipif("SPARK_REMOTE" in os.environ, reason="it starts programs with a master")
HERE = os.path.dirname(os.path.abspath(__file__))
PROGRAMS = {
    "one_file": r"""
import tempfile
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F, Window
s=SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions","4").config("spark.ui.enabled","false").config("spark.sql.warehouse.dir",tempfile.mkdtemp()).getOrCreate()
K="k string, a string, o int, p boolean, x int"
rows=[(f"g{i % 3}", f"v{i}", i % 5, i % 7 == 0, i % 4) for i in range(20)]
s.createDataFrame(rows,K).coalesce(1).write.saveAsTable("one")
s.createDataFrame(rows,K).coalesce(1).write.saveAsTable("src")
s.createDataFrame([(f"g{i}",i) for i in range(3)],"k string, c int").coalesce(1).write.saveAsTable("cs")
W="select k,a,o,lag(o) over (partition by k order by o desc, a desc) x from one"
PLANS={"window":W,
 "two windows":f"select *, row_number() over (partition by o order by a) y from ({W})",
 "group":"select k,o,max(a) a,max(x) x from one group by k,o",
 "distinct":"select distinct k,a,o,x from one",
 "join":"select l.k,a,o,c x from one l join cs r on l.k=r.k",
 "left":"select l.k,a,o,c x from one l left join cs r on l.k=r.k",
 "order":"select k,a,o,x from one order by o desc,a",
 "union":"select k,a,o,x from one union all select k,a,o,x from src",
 "plain":"select k,a,o,x from one where o>0"}
def text(f):
    try: return str([tuple(r) for r in f().collect()])
    except Exception as e: return "FAILED "+("REF " if "UNSUPPORTED_FEATURE" in str(e) else "")+str(e)[:60].replace("\n"," ")
def q(name,f): print("Q",name,"|",text(f),flush=True)
L=F.collect_list("a")
READ={"rows":lambda v:v,"select a":lambda v:v.select("a"),"where x":lambda v:v.where("x>0").select("a","x"),"where o":lambda v:v.where("o<4").select("a"),
 "list":lambda v:v.agg(L),"first by k":lambda v:v.groupBy("k").agg(F.first("a")),"list by o":lambda v:v.groupBy("o").agg(L),
 "window":lambda v:v.select("a",F.row_number().over(Window.orderBy("o")).alias("r")),"join":lambda v:v.join(s.table("cs"),"k").select("a","c"),"limit":lambda v:v.limit(3),"count":lambda v:v.groupBy().count()}
def keep(how,v):
    if how=="cache": v.cache()
    elif how=="persist": v.persist(StorageLevel.MEMORY_ONLY)
    elif how=="cacheTable": s.catalog.cacheTable("seen")
# First, second, third reader: what is read before makes no difference, or it does.
for how in ("none","cache","persist","cacheTable"):
  for pn,t in PLANS.items():
    if how=="persist" and pn!="window": continue
    s.catalog.clearCache(); v=s.sql(t); v.createOrReplaceTempView("seen")
    if how=="cacheTable": v=s.table("seen")
    keep(how,v)
    for rn,r in READ.items():
        for i in (1,2): q(f"{how} {pn} {rn} {i}",lambda: r(v))
# For whom.
for how in ("cache","cacheTable"):
    s.catalog.clearCache(); before=s.sql(W); before.createOrReplaceTempView("seen"); early=before.where("x>0").select("a"); s.sql("create or replace temp view early as select a from seen where x>0")
    v=s.sql(W) if how=="cache" else s.table("seen"); keep(how,v)
    for i in (1,2,3):
        for m,f in {"itself":lambda:v.select("a"),"same text":lambda:s.sql(W).select("a"),"same text lower":lambda:s.sql(W+" ").select("a"),"made before":lambda:before.select("a"),"step made before":lambda:early,
          "by name":lambda:s.sql("select a from seen"),"table":lambda:s.table("seen").select("a"),"by name where":lambda:s.sql("select a from seen where x>0"),"with":lambda:s.sql("with w as (select * from seen) select a from w"),"with text":lambda:s.sql(f"with w as ({W}) select a from w"),
          "below":lambda:s.sql(f"select a from ({W})"),"frame":lambda:s.sql("select a from {d}",d=v),"view before":lambda:s.sql("select a from early"),"in union":lambda:v.union(v).select("a"),"star":lambda:v.select("*").select("a"),"alias":lambda:v.alias("u").select("u.a")}.items():
            q(f"whom {how} {m} {i}",f)
    v.createOrReplaceTempView("after"); q(f"whom {how} view after",lambda:s.sql("select a from after")); q(f"whom {how} view after where",lambda:s.sql("select a from after where x>0"))
# What ends it.
def fresh(how):
    s.catalog.clearCache(); s.createDataFrame(rows,K).coalesce(1).write.mode("overwrite").saveAsTable("src"); s.sql(W.replace("one","src")).createOrReplaceTempView("seen")
    v=s.table("seen") if how=="cacheTable" else s.sql(W.replace("one","src")); keep(how,v); v.collect(); return v
for how in ("cache","cacheTable"):
    for e,f in {"unpersist":lambda v:v.unpersist(),"uncacheTable":lambda v:s.catalog.uncacheTable("seen"),"clearCache":lambda v:s.catalog.clearCache(),"insert":lambda v:s.sql("insert into src values ('g1','z',9,true,1)"),"append":lambda v:s.createDataFrame(rows[:1],K).write.mode("append").saveAsTable("src"),
        "replaced view":lambda v:s.sql("select 1 k, 'n' a").createOrReplaceTempView("seen"),"drop view":lambda v:s.catalog.dropTempView("seen"),"refresh":lambda v:s.catalog.refreshTable("src")}.items():
        v=fresh(how)
        try: f(v)
        except Exception as x: print("Q",f"ends {how} {e} itself","| FAILED",str(x)[:50]); continue
        for i in (1,2): q(f"ends {how} {e} {i}",lambda:v.select("a"))
        q(f"ends {how} {e} name",lambda:s.sql("select a from seen"))
# A reader that reads two kept ones, and one kept above another.
s.catalog.clearCache(); v=s.sql(W).cache(); u=v.where("x>0").cache()
for i in (1,2): q(f"above {i}",lambda:u.select("a")); q(f"above below {i}",lambda:v.select("a")); q(f"above both {i}",lambda:u.unionAll(v).select("a"))
v.unpersist()
for i in (1,2): q(f"above without {i}",lambda:u.select("a"))
""",
    "three_files": r"""
import tempfile
from pyspark.sql import SparkSession, functions as F
s=SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions","4").config("spark.sql.warehouse.dir",tempfile.mkdtemp()).getOrCreate()
rows=[(f"g{i % 3}", f"v{i}", i % 5, i % 7 == 0, i % 4) for i in range(20)]
s.createDataFrame(rows,"k string, a string, o int, p boolean, x int").repartition(3).write.saveAsTable("ties")
W="select k,a,o,lag(o) over (partition by k order by o desc, a desc) x from ties"
same=lambda d:d
for n1,f in (("plain",same),("ckpt",lambda d:d.localCheckpoint()),("cache",lambda d:d.cache())):
  for n2,g in (("plain",same),("cache",lambda d:d.cache()),("ckpt",lambda d:d.localCheckpoint())):
    for w in ("x=1","o<4"):
      v=g(f(s.sql(W)).where(w))
      for n3,h in (("first",lambda d:d.groupBy("k").agg(F.first("a"))),("list o",lambda d:d.groupBy("o").agg(F.collect_list("a"))),("all",lambda d:d.agg(F.collect_list("a")))):
        try: r=str(sorted(map(str,(tuple(x) for x in h(v).collect()))))
        except Exception as e: r="FAILED REF" if "UNSUPPORTED_FEATURE" in str(e) else str(e)[:60]
        print("Q",n1,n2,w,n3,"|",r,flush=True)
      s.catalog.clearCache()
""",
    # A DataFrame that is collected itself has the plan of the first time, whatever is kept later or no more.
    "first_run": r"""
import tempfile
from pyspark.sql import SparkSession, functions as F
s=SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions","4").config("spark.sql.warehouse.dir",tempfile.mkdtemp()).getOrCreate()
rows=[(f"g{i % 3}", f"v{i}", i % 5, i % 7 == 0, i % 4) for i in range(20)]
s.createDataFrame(rows,"k string, a string, o int, p boolean, x int").repartition(3).write.saveAsTable("ties")
W="select k,a,o,lag(o) over (partition by k order by o desc, a desc) x from ties"
same=lambda d:d
G="select k, max(a) a, sum(o) o from ("+W+") group by k"
def ask(n,d):
    try: print("Q",n,"|",[tuple(map(str,r)) for r in d.collect()],flush=True)
    except Exception as e: print("Q",n,"| FAILED","REF" if "UNSUPPORTED_FEATURE" in str(e) else str(e)[:80],flush=True)
for n,q in (("win",W),("agg",G)):
    s.catalog.clearCache(); d=s.sql(q); e=d.where("k is not null")
    ask(n+" 1 before",d); ask(n+" 1 step before",e); d.cache(); ask(n+" 2 same after cache",d); ask(n+" 2 step after cache",e); ask(n+" 2 new step",d.where("k is not null")); ask(n+" 2 equal text",s.sql(q)); ask(n+" 2 list",d.agg(F.collect_list("a")))
    d.unpersist(); ask(n+" 3 same after end",d); ask(n+" 3 equal after end",s.sql(q))
    s.catalog.clearCache(); d=s.sql(q).cache(); e=d.where("k is not null")
    ask(n+" 4 kept",d); ask(n+" 4 kept step",e); d.unpersist(); ask(n+" 5 same after end",d); ask(n+" 5 step after end",e); ask(n+" 5 equal after end",s.sql(q)); ask(n+" 5 new step after end",d.where("k is not null"))
    s.catalog.clearCache(); d=s.sql(q); d.createOrReplaceTempView("vv"); x=s.table("vv"); ask(n+" 6 view before",x); s.catalog.cacheTable("vv"); ask(n+" 6 view after",x); ask(n+" 6 table again",s.table("vv")); s.catalog.uncacheTable("vv"); ask(n+" 6 view end",x)
""",
}
# Told: joins above kept rows, whose size in memory only Spark knows, and some joins and sorts that are open without any cache.
OTHER = {"one_file": {
    "cache distinct join 1", "cache distinct join 2", "cache distinct list by o 1", "cache distinct list by o 2", "cache group first by k 1", "cache group first by k 2",
    "cache group join 1", "cache group join 2", "cache group list 1", "cache group list 2", "cache group list by o 1", "cache group list by o 2",
    "cache group select a 1", "cache group select a 2", "cache group where o 1", "cache group where o 2", "cache group where x 1", "cache group where x 2",
    "cache group window 1", "cache group window 2", "cache join join 1", "cache join join 2", "cache join list by o 1", "cache join list by o 2", "cache left join 1",
    "cache left join 2", "cache order first by k 1", "cache order first by k 2", "cache order join 1", "cache order join 2", "cache order list by o 1",
    "cache order list by o 2", "cache plain join 1", "cache plain join 2", "cache two windows first by k 1", "cache two windows first by k 2", "cache two windows join 1",
    "cache two windows join 2", "cache window join 1", "cache window join 2", "cacheTable distinct join 1", "cacheTable distinct join 2",
    "cacheTable distinct list by o 1", "cacheTable distinct list by o 2", "cacheTable group first by k 1", "cacheTable group first by k 2", "cacheTable group join 1",
    "cacheTable group join 2", "cacheTable group list 1", "cacheTable group list 2", "cacheTable group list by o 1", "cacheTable group list by o 2",
    "cacheTable group rows 1", "cacheTable group rows 2", "cacheTable group select a 1", "cacheTable group select a 2", "cacheTable group where o 1",
    "cacheTable group where o 2", "cacheTable group where x 1", "cacheTable group where x 2", "cacheTable group window 1", "cacheTable group window 2",
    "cacheTable join join 1", "cacheTable join join 2", "cacheTable join list by o 1", "cacheTable join list by o 2", "cacheTable left join 1", "cacheTable left join 2",
    "cacheTable order first by k 1", "cacheTable order first by k 2", "cacheTable order join 1", "cacheTable order join 2", "cacheTable order list by o 1",
    "cacheTable order list by o 2", "cacheTable plain join 1", "cacheTable plain join 2", "cacheTable two windows first by k 1", "cacheTable two windows first by k 2",
    "cacheTable two windows join 1", "cacheTable two windows join 2", "cacheTable window join 1", "cacheTable window join 2", "none join list by o 1",
    "none join list by o 2", "none order first by k 1", "none order first by k 2", "none order join 1", "none order join 2", "persist window join 1",
    "persist window join 2",
}, "three_files": set(), "first_run": set()}


def answers(program, **more):
    done = apart.run(program, **more)
    assert done.returncode == 0, done.stderr[-3000:]
    return dict(line[2:].split(" | ", 1) for line in done.stdout.split("\n") if line.startswith("Q ") and " | " in line)


@pytest.mark.parametrize("name", PROGRAMS)
def test_every_reader_gets_what_is_kept(name, tmp_path):
    with open(os.path.join(HERE, "kept.json")) as f: right = {n: answer for answer, names in json.load(f)[name] for n in names}
    got = answers(PROGRAMS[name])
    assert set(right) <= set(got)
    other = {n for n in right if got[n] != right[n] and "FAILED REF" not in got[n]}
    assert other <= OTHER[name]
    told = answers(PROGRAMS[name], FERROROD_TIES=str(tmp_path / "ties"), FERROROD_TIES_FAIL="rows,bits")
    assert {n: (got[n], right[n]) for n in other if told[n] == got[n]} == {}
