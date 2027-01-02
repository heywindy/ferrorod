"""Joins above joins, and groups above joins: which join Spark plans, and by what its rows stand divided (spec/Joins.lean, spec/Divided.lean). The answers of Spark 4.0.1 with their order
are in joins_above_joins.json. An order that is another one than that of the recording is told by FERROROD_TIES, or refused: none is given without a word."""
import json
import os

import apart
import pytest

pytestmark = pytest.mark.skipif("SPARK_REMOTE" in os.environ, reason="it starts programs with a master")
HERE = os.path.dirname(os.path.abspath(__file__))
START = r"""
import tempfile
from pyspark.sql import SparkSession
s=SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions","4").config("spark.ui.enabled","false").getOrCreate()
t=tempfile.mkdtemp()
L3=[("a","x"),("a","x"),("a","y"),("b","x"),("b","z")]+[(f"z{i}","x") for i in range(12)]; R3=[("a",1),("a",2),("b",3),("e",4)]+[(f"z{i}",i) for i in range(12)]
s.createDataFrame(L3,"k string,a string").coalesce(1).write.parquet(t+"/l"); s.read.parquet(t+"/l").createOrReplaceTempView("lf")
s.createDataFrame(L3,"k string,a string").createOrReplaceTempView("ld"); s.createDataFrame(R3,"k string,w int").createOrReplaceTempView("r")
s.sql("select k,max(w) w from r group by k").createOrReplaceTempView("g")
def q(n,x):
    try: r=str([tuple(r) for r in s.sql(x).collect()])
    except Exception as e: r="R "+" ".join(str(e).split())[60:200]
    print("Q",n,"|",r)
"""
PROGRAMS = {"joins": START + r"""
J={"g":"select k from g","join":"select r.k,l.a from lf l join g r on l.k=r.k","right":"select r.k,l.a from lf l right join g r on l.k=r.k","semi":"select r.k,r.w a from g r left semi join lf l on l.k=r.k","r":"select r.k,l.a from lf l join r on l.k=r.k","rg":"select r.k,l.a from g r join lf l on l.k=r.k","dist":"select r.k,l.a from lf l join (select distinct k from r) r on l.k=r.k"}
for n,j in J.items():
    q(n+" rows",j)
    q(n+" count",f"select k,count(*) c from ({j}) group by k")
    q(n+" distinct",f"select distinct k from ({j})")
    if n=="join":
        q("join lk","select l.k,count(*) c from lf l join g r on l.k=r.k group by l.k"); q("join pair",f"select k,a,count(*) c from ({j}) group by k,a")
        q("join window",f"select k,a,row_number() over(partition by k order by a) n from ({j})"); q("join twice",f"select x.k,count(*) c from ({j}) x join lf y on x.k=y.k group by x.k")
        q("join first",f"select k,first(a) c from ({j}) where a>'w' group by k"); q("join none","select k,count(*) c from (select r.k,l.a from lf l join (select k,w from (select k,max(w) w from r group by k) where w>1) r on l.k=r.k) group by k")
    if n!="g": q(n+" list",f"select k,collect_list(a) c from ({j}) group by k"); q(n+" other",f"select a,count(*) c from ({j}) group by a")

# An outer join that later conditions make an inner one, or half of one.
A=[("a","1",1),("a","2",2),("b","3",3),("b","4",4),("c","5",5),(None,"6",6),("d","7",7)]; B=[("a","p"),("a","q"),("b","r"),("b","s"),("e","t"),(None,"u")]; C=[("b","C1"),("a","C2"),("a","C3"),("e","C4"),("f","C5")]
for n,rows,c in (("xa",A,"k string,a string,n int"),("xb",B,"k string,b string"),("xc",C,"k string,c string")):
    d=s.createDataFrame(rows,c); d.coalesce(1).write.parquet(f"{t}/{n}"); s.read.parquet(f"{t}/{n}").createOrReplaceTempView(n); d.createOrReplaceTempView("h"+n)
for src in ("","h"):
  for h in ("left","right","full"):
    for w in ("x.k is not null","y.k is not null","x.a>'1'","y.b>'p'","x.k=y.k","coalesce(x.a,'z')='z'","x.a>'1' and y.b>'p'"):
        q(f"where {src} {h} {w}".replace(" ","_"),f"select x.a,y.b from {src}xa x {h} join {src}xb y on x.k=y.k where {w}")
        if src=="" and w in("x.k is not null","y.k is not null"): q(f"using {h} {w}".replace(" ","_"),f"select * from xa x {h} join xb y using(k) where {w}")
    for up in ("join","left join","right join","full join","left semi join","left anti join"):
        for key in ("x.k","y.k"):
            q(f"above {src} {h} {up} {key}".replace(" ","_"),f"select x.a,y.b from {src}xa x {h} join {src}xb y on x.k=y.k {up} {src}xc z on {key}=z.k")
            q(f"view {src} {h} {up} {key}".replace(" ","_"),f"select v.a,v.b,z.c from (select x.k,x.a,y.b,y.k k2 from {src}xa x {h} join {src}xb y on x.k=y.k) v {up} {src}xc z on v.{'k' if key=='x.k' else 'k2'}=z.k" if up[:6] not in("left s","left a") else f"select v.a,v.b from (select x.k,x.a,y.b,y.k k2 from {src}xa x {h} join {src}xb y on x.k=y.k) v {up} {src}xc z on v.{'k' if key=='x.k' else 'k2'}=z.k")
            if up in ("left join","right join"): q(f"below {src} {h} {up} {key}".replace(" ","_"),f"select x.a,y.b,z.c from {src}xc z {up} ({src}xa x {h} join {src}xb y on x.k=y.k) on {key}=z.k")
""", "groups": START + r"""
# Who groups above a join that was sent, or joins it by another key. Sources in files of few rows, and rows that were handed over.
N=[(f"k{i%9}",f"v{i}",i%4) for i in range(40)]; M=[(f"k{i}",i%5) for i in range(7)]
big=s.createDataFrame(N,"k string,a string,n int"); big.createOrReplaceTempView("hn"); s.createDataFrame(M,"k string,m int").createOrReplaceTempView("hm")
for j,on in (("left","x.k=y.k"),("right","x.k=y.k"),("full","x.k=y.k"),("join /*+*/","x.k=y.k")):
    o=f"hn x {j.split()[0]} join hm y on {on}"
    for key in ("x.k","y.k"):
        q(f"{j[:5]} {key} count",f"select {key},count(*) c from {o} group by {key}"); q(f"{j[:5]} {key} pair",f"select {key},x.n,count(*) c from {o} group by {key},x.n")
        q(f"{j[:5]} {key} distinct",f"select distinct {key},y.m from {o}"); q(f"{j[:5]} {key} list",f"select {key},collect_list(x.a) c from {o} group by {key}")
        q(f"{j[:5]} {key} window",f"select x.a,{key},row_number() over(partition by {key} order by x.n) r from {o}")
    q(f"{j[:5]} n count",f"select x.n,count(*) c from {o} group by x.n")
s.sql("select k,max(n) n from hn group by k").createOrReplaceTempView("gn")
for j in ("join","left join","right join"):
    o=f"gn x {j} hm y on x.n=y.m"
    q(f"g {j} rows",f"select x.k,x.n,y.k k2 from {o}"); q(f"g {j} k",f"select x.k,count(*) c from {o} group by x.k"); q(f"g {j} n",f"select x.n,count(*) c from {o} group by x.n")
    q(f"g {j} kn",f"select x.k,x.n,count(*) c from {o} group by x.k,x.n")
"""}
# Here two sides are ready at the same time, or two tasks feed a join, and the next run of Spark may give another order too.
OTHER = {"joins": {
    "above_h_full_left_join_y.k", "above_h_left_left_semi_join_y.k", "above_h_left_right_join_y.k", "above_h_right_right_join_x.k",
    "below_h_full_right_join_x.k", "below_h_full_right_join_y.k", "below_h_left_left_join_y.k", "below_h_right_left_join_x.k",
    "view_h_full_left_join_x.k", "view_h_left_join_y.k", "view_h_left_right_join_y.k", "view_h_right_join_x.k", "view_h_right_right_join_x.k",
    "where_h_full_x.a>'1'_and_y.b>'p'", "where_h_full_x.k=y.k", "where_h_left_y.b>'p'", "where_h_right_x.a>'1'_and_y.b>'p'",
    "where_h_right_x.k_is_not_null",
}, "groups": {
    "g join k", "g join kn", "g right join k", "g right join kn", "left n count", "left x.k distinct", "left y.k count", "left y.k distinct",
    "left y.k pair", "right n count", "right x.k count", "right x.k distinct", "right x.k pair", "right y.k distinct", "right y.k list",
}}


def answers(program, **more):
    done = apart.run(program, **more)
    assert done.returncode == 0, done.stderr[-3000:]
    return dict(line[2:].split(" | ", 1) for line in done.stdout.split("\n") if line.startswith("Q "))


@pytest.mark.parametrize("name", PROGRAMS)
def test_no_other_order_without_a_word(name, tmp_path):
    with open(os.path.join(HERE, "joins_above_joins.json")) as f: right = {n: answer for answer, names in json.load(f)[name] for n in names}
    got = answers(PROGRAMS[name])
    assert set(right) <= set(got)
    other = {n for n in right if got[n] != right[n] and not got[n].startswith("R ")}
    assert other <= OTHER[name]
    told = answers(PROGRAMS[name], FERROROD_TIES=str(tmp_path / "ties"), FERROROD_TIES_FAIL="rows,bits")
    assert {n: (got[n], right[n]) for n in other if told[n] == got[n]} == {}
