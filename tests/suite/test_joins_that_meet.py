"""Joins that Spark leaves out or makes inner ones, where ON can fail or a side has no rows, over a window that nobody reads, and read once or twice by WITH. The answers of Spark 4.0.1 are in
joins_that_meet.json. Another order, or a missing error, is told by FERROROD_TIES or refused: none is given without a word."""
import json
import os

import apart
import pytest

pytestmark = pytest.mark.skipif("SPARK_REMOTE" in os.environ, reason="it starts programs with a master")
HERE = os.path.dirname(os.path.abspath(__file__))
PROGRAMS = {
    "meet": r"""
import re
from pyspark.sql import SparkSession
s=SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions","4").getOrCreate()
def q(n,x):
    try: r=str(sorted(map(str,(tuple(r) for r in s.sql(x).collect()))))
    except Exception as e: r="FAILED "+(re.search(r"[A-Z][A-Z_]{5,}[A-Z.]*",str(e)) or [str(e)[:80]])[0]
    print("Q",n,"|",r,flush=True)
s.createDataFrame([(1,1,"a",3),(1,2,"b",2),(2,2,"c",1),(3,5,"d",4),(3,1,"e",9),(9,0,"z",5)],"k int,v int,x string,p int").createOrReplaceTempView("t0")
s.createDataFrame([(1,1),(1,2),(2,2),(3,1),(8,0)],"k int,w int").createOrReplaceTempView("u0")
s.createDataFrame([(1,"m"),(2,"n")],"c int,y string").createOrReplaceTempView("c")
T="select *,row_number() over(partition by k order by v,x) lo,row_number() over(partition by k order by p desc) hi from t0"
s.sql(T).createOrReplaceTempView("t")
B={"plain":"select k,w from u0","group":"select k,max(w) w from u0 group by k","window":"select k,w from (select *,row_number() over(partition by k order by w desc) r from u0)","none":"select k,w from u0 where false","gone":"select k,w from u0 where w>99"}
ON={"key":"a.k=b.k","left":"a.k=b.k and 10/a.v>2","right":"a.k=b.k and 10/b.w>2","only":"10/b.w>6"}
R={"first":"select k,first(x) f,last(x) l from ({j}) group by k","dist":"select distinct k from ({j})","count":"select count(*) from ({j})","inner":"select k,first(x) f,collect_list(x) l from ({j} where b.w>=1) group by k","either":"select k,first(x) f from ({j} where a.v>=1 and a.v<=coalesce(b.w,9)) group by k","later":"select k,first(x) f,max(y) y from ({j} join c on c.c=b.w) group by k"}
for bn,b in B.items():
    for on,o in ON.items():
        for kind in ("left","right","full","inner"):
            j=f"select a.k,a.v,a.x,b.w{{y}} from t a {kind} join ({b}) b on {o}"
            for rn,r in R.items():
                one=r.replace("{j}",j.replace("{y}",",c.y" if rn=="later" else ""))
                q(f"{bn} {on} {kind} {rn} once",one)
                body=j.replace("{y}",",c.y" if rn=="later" else "")
                if rn=="first": q(f"{bn} {on} {kind} {rn} with",f"with j as ({body}) select a.k,a.f,a.l,b.n from (select k,first(x) f,last(x) l from j group by k) a join (select k,count(*) n from j group by k) b on a.k=b.k")
                if rn=="dist": q(f"{bn} {on} {kind} {rn} with",f"with j as ({body}) select distinct k from j union all select max(v) from j")
                if rn=="inner": q(f"{bn} {on} {kind} {rn} with",f"with j as ({body}) select k,first(x) f from (select * from j where w>=1) group by k union all select count(*),max(x) from j")
s.stop()
""",
    "read_again": r"""
import re
from pyspark.sql import SparkSession
s=SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions","4").getOrCreate()
def q(n,x):
    try: r=str(sorted(map(str,(tuple(r) for r in s.sql(x).collect()))))
    except Exception as e: r="FAILED "+(re.search(r"[A-Z][A-Z_]{5,}[A-Z.]*",str(e)) or [str(e)[:80]])[0]
    print("Q",n,"|",r,flush=True)
s.createDataFrame([(1,1,"a",3),(1,2,"b",2),(2,2,"c",1),(3,5,"d",4),(3,1,"e",9),(9,0,"z",5)],"k int,v int,x string,p int").createOrReplaceTempView("t0")
s.createDataFrame([(1,1),(1,2),(2,2),(3,1),(8,0)],"k int,w int").createOrReplaceTempView("u0")
s.createDataFrame([(1,"m"),(2,"n")],"c int,y string").createOrReplaceTempView("c")
T="select *,row_number() over(partition by k order by v,x) lo,row_number() over(partition by k order by p desc) hi from t0"
s.sql(T).createOrReplaceTempView("t")
for kind in ("left","right","full"):
    j=f"select a.k,a.v,a.x,b.w from t a {kind} join u0 b on a.k=b.k"
    s.sql(j).createOrReplaceTempView("jv"); d=s.sql(j); d.createOrReplaceTempView("dv")
    r="select k,first(x) f,collect_list(x) l from (select * from {} where w>=1) group by k"
    q(f"{kind} text",r.format(f"({j})")); q(f"{kind} view",r.format("jv"))
    q(f"{kind} with",f"with j as ({j}) "+r.format("j"))
    q(f"{kind} with two",f"with j as ({j}) "+r.format("j")+" union all select count(*),max(x),null from j")
    q(f"{kind} view two",r.format("jv")+" union all select count(*),max(x),null from jv")
    q2=lambda: d.where("w>=1").groupBy("k").agg({"x":"collect_list"}).collect()
    try: r=str(sorted(map(str,(tuple(r) for r in q2()))))
    except Exception as e: r="FAILED UNSUPPORTED" if "UNSUPPORTED" in str(e) else "FAILED"
    print("Q",kind,"df |",r)
""",
}
# Told: which side of a join goes to the other, and a row that fails and that Spark may never come to.
OTHER = {"meet": {
    "gone left full inner once", "gone left full inner with", "gone left inner count once", "gone left inner dist once", "gone left inner dist with",
    "gone left left inner with", "gone left right dist with", "gone left right inner once", "gone left right inner with", "group key inner either once",
    "group key left later once", "group key right either once", "group left inner either once", "group left right either once", "group right left inner once",
    "group right left inner with", "group right right later once", "plain key inner first once", "plain key inner inner once", "plain key inner inner with",
    "plain key inner later once", "plain key left inner once", "plain key left inner with", "plain key left later once", "plain only inner inner once",
    "plain only left inner once", "plain right inner inner once", "plain right left inner once", "window key inner first once", "window key inner inner once",
    "window key inner inner with", "window key inner later once", "window key left inner with", "window key left later once", "window only inner inner once",
    "window only left inner once", "window right full later once", "window right inner inner once", "window right left inner once",
}, "read_again": {
    "left df", "left text", "left view", "left view two", "left with two",
}}


def answers(program, **more):
    done = apart.run(program, **more)
    assert done.returncode == 0, done.stderr[-3000:]
    return dict(line[2:].split(" | ", 1) for line in done.stdout.split("\n") if line.startswith("Q "))


@pytest.mark.parametrize("name", PROGRAMS)
def test_no_other_answer_without_a_word(name, tmp_path):
    with open(os.path.join(HERE, "joins_that_meet.json")) as f: right = {n: answer for answer, names in json.load(f)[name] for n in names}
    got = answers(PROGRAMS[name])
    assert set(right) <= set(got)
    other = {n for n in right if got[n] != right[n] and "UNSUPPORTED" not in got[n]}
    assert other <= OTHER[name]
    told = answers(PROGRAMS[name], FERROROD_TIES=str(tmp_path / "ties"), FERROROD_TIES_FAIL="rows,bits")
    # An error where Spark gives rows is no silent answer.
    assert {n: (got[n], right[n]) for n in other if told[n] == got[n] and not got[n].startswith("FAILED")} == {}
