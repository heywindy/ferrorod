"""Windows that stand beside `*` or in one SELECT and that nobody reads, a condition with a query that gives groups, and DISTINCT above groups (spec/Reads.lean, spec/Joins.lean). The answers of
Spark 4.0.1, many with their order, are in windows_beside_all.json. An order that is another one than that of the recording is told by FERROROD_TIES, or refused: none is given without a word."""
import ast
import json
import os

import apart
import pytest

pytestmark = pytest.mark.skipif("SPARK_REMOTE" in os.environ, reason="it starts programs with a master")
HERE = os.path.dirname(os.path.abspath(__file__))
PROGRAMS = {
    "one_select": r"""
import tempfile
from pyspark.sql import SparkSession
R=[("g%d"%(i%3),(i*7)%5,(i*5)%11,"v%d"%i) for i in range(18)]
def go(cores, parts):
    s=SparkSession.builder.master(f"local[{cores}]").config("spark.sql.shuffle.partitions",str(parts)).config("spark.sql.warehouse.dir",tempfile.mkdtemp()).getOrCreate()
    d=s.createDataFrame(R,"k string,o int,p int,v string"); d.createOrReplaceTempView("h"); d.coalesce(1).write.saveAsTable("f")
    for src in ("h","f"):
        LO="row_number() over(partition by k order by o,v) lo"; HI="row_number() over(partition by k order by p desc) hi"
        V={"one":f"select *,{LO},{HI} from {src}","other way":f"select *,{HI},{LO} from {src}","nested":f"select *,{HI} from (select *,{LO} from {src})"}
        for n,t in V.items():
            s.sql(t).createOrReplaceTempView("v2"); s.sql(t).createOrReplaceTempView("x")
            for where,of,pre in (("view","v2",""),("text",f"({t})",""),("with","c",f"with c as ({t}) ")):
                for r,e in {"lo":"max(lo) m","hi":"max(hi) m","both":"max(lo) m,max(hi) n","none":"1 m","sum":"sum(lo) m"}.items():
                    q=f"{pre}select k,first(v) r,last(v) l,{e} from {of} group by k"
                    try: a=str(sorted(map(str,map(tuple,s.sql(q).collect()))))
                    except Exception as x: a="FAILED "+str(x).replace("\n"," ")[:130]
                    print(f"Q {cores}/{parts} {src} {n} {where} {r} | {a}",flush=True)
    s.stop()
for c,p in ((1,4),(2,4)): go(c,p)
""",
    "all_columns": r"""
import tempfile
from pyspark.sql import SparkSession, functions as F, Window as W
R=[("g%d"%(i%3),(i*7)%5,(i*5)%11,"v%d"%i) for i in range(18)]
LO="row_number() over(partition by k order by o,v) lo"; HI="row_number() over(partition by k order by p desc,v) hi"
def q(n,f,s_=True):
    try:
        r=[tuple(x) for x in f().collect()]; a=str(sorted(map(str,r)) if s_ else r)
    except Exception as x: a="FAILED "+str(x).replace("\n"," ")[:130]
    print("Q",n,"|",a,flush=True)
def go(cores,parts):
    s=SparkSession.builder.master(f"local[{cores}]").config("spark.sql.shuffle.partitions",str(parts)).config("spark.sql.warehouse.dir",tempfile.mkdtemp()).getOrCreate()
    t=s.createDataFrame(R,"k string,o int,p int,v string"); t.createOrReplaceTempView("t")
    s.createDataFrame([("g1",1),("g2",2),("g2",3)],"k string,w int").createOrReplaceTempView("u")
    s.createDataFrame([("g0","m"),("g2","n"),("g9","o")],"k string,x string").createOrReplaceTempView("w")
    s.createDataFrame([("g0","a"),("g1","b"),("g2","c")],"kk string,y string").createOrReplaceTempView("n")
    lo=F.row_number().over(W.partitionBy("k").orderBy("o","v")); hi=F.row_number().over(W.partitionBy("k").orderBy(F.desc("p"),"v"))
    up=F.udf(lambda x:x+"!","string")
    T={
     "z.*":f"select z.*,{LO},{HI} from t z", "between":f"select {LO},*,{HI} from t", "before":f"select {LO},{HI},* from t", "except":f"select * except(p),{LO},{HI} from t",
     "two stars":f"select z.*,{LO.replace(' k ',' z.k ')},n.*,{HI.replace(' k ',' z.k ')} from t z join n on z.k=n.kk","half star":f"select n.y,{LO.replace(' k ',' z.k ')},z.*,{HI.replace(' k ',' z.k ')} from t z join n on z.k=n.kk",
     "struct":f"select s.*,row_number() over(partition by s.k order by s.o,s.v) lo,row_number() over(partition by s.k order by s.p desc,s.v) hi from (select struct(k,o,p,v) s from t)",
     "other part":f"select *,{LO},row_number() over(partition by o order by p desc,v) hi from t","no part":f"select *,{LO},row_number() over(order by p desc,v) hi from t",
     "ties":"select *,rank() over(partition by k order by o) lo,rank() over(partition by k order by p%3 desc) hi from t",
     "three":f"select *,{LO},{HI},sum(p) over(partition by k order by v desc) un from t", "later":f"select *,{LO},{HI},hi+1 hh from t", "filter":f"select *,{LO},{HI} from t where p>1",
     "sums":"select *,sum(o) over(partition by k order by o,v) lo,sum(p) over(partition by k order by p desc,v) hi from t","bad":f"select *,{LO},sum(cast(v as int)) over(partition by k order by p desc) hi from t",
     "last":"select *,last(v) over(partition by k order by o,v) lo,last(v) over(partition by k order by p desc,v) hi from t", "twice":f"select *,{HI} from (select *,{LO} from t)","plus":f"select *,{LO},p+1 pp,{HI} from t"}
    V={n:s.sql(x) for n,x in T.items()}
    V["df col"]=t.withColumn("lo",lo).withColumn("hi",hi); V["df cols"]=t.withColumns({"lo":lo,"hi":hi}); V["df star"]=t.select("*",lo.alias("lo"),hi.alias("hi")); V["df expr"]=t.selectExpr("*",LO,HI); V["df put"]=t.withColumn("lo",lo).withColumn("p",hi).withColumn("hi",F.col("p"))
    V["udf"]=t.select("*",lo.alias("lo"),up("v").alias("hi")); V["df drop"]=t.withColumns({"lo":lo,"hi":hi}).drop("hi").withColumn("hi",F.lit(1))
    E={"lo":"max(lo) m","hi":"max(hi) m","both":"max(lo) m,max(hi) n","none":"1 m"}
    for n,d in V.items():
        d.createOrReplaceTempView("v2")
        for r,e in E.items(): q(f"{cores}/{parts} {n} {r}",lambda:s.sql(f"select k,first(v) f,last(v) l,collect_list(v) c,max_by(v,lo%2) b,{e} from v2 group by k" if r in("lo","both") else f"select k,first(v) f,last(v) l,collect_list(v) c,{e} from v2 group by k"))
        q(f"{cores}/{parts} {n} where",lambda:s.sql("select k,first(v) f,max(lo) m from v2 where hi>1 group by k"))
        q(f"{cores}/{parts} {n} rows",lambda:s.sql("select k,v,lo from v2"),False)
        q(f"{cores}/{parts} {n} limit",lambda:s.sql("select k,v,lo from v2 limit 4"),False)
        q(f"{cores}/{parts} {n} over",lambda:s.sql("select k,first(v) f,max(m) m from (select *,max(lo) over(partition by k) m from v2) group by k"))
    C={"<=":"z.o<=(select max(w)+2 from u where u.k=z.k)","=":"z.o%2=(select max(w)%2 from u where u.k=z.k)","turned":"(select max(w)+2 from u where z.k=u.k)>=z.o","sum":"z.o<=(select sum(w) from u where u.k=z.k)","count":"z.o>(select count(*) from u where u.k=z.k)",
       "and":"z.o<=(select max(w)+2 from u where u.k=z.k) and p>1","or":"(z.o<=(select max(w)+2 from u where u.k=z.k) or p>5)","inner where":"z.o<=(select max(w)+2 from u where u.k=z.k and w>1)","null":"(select max(w) from u where u.k=z.k) is null","not null":"(select max(w) from u where u.k=z.k) is not null",
       "two":"z.o<=(select max(w)+2 from u where u.k=z.k) and z.p>=(select min(w) from u where u.k=z.k)","not =":"z.o<=(select max(w)+2 from u where u.w<z.o)","coalesce":"z.o<=coalesce((select max(w)+2 from u where u.k=z.k),9)","join":None}
    for n,c in C.items():
        for src in ("t","(select *,rank() over(partition by k order by p) r from t)"):
            f=f"from {src} z join (select k,max(w)+2 m from u group by k) a on a.k=z.k where z.o<=a.m" if c is None else f"from {src} z where {c}"
            for a,e in {"list":"collect_list(v)","first":"first(v)","by":"max_by(v,o)"}.items(): q(f"{cores}/{parts} corr {n} {len(src)>1} {a}",lambda:s.sql(f"select z.k,{e} r {f} group by z.k"))
            q(f"{cores}/{parts} corr {n} {len(src)>1} rows",lambda:s.sql(f"select z.k,z.v {f}"),False)
    if (cores,parts)==(2,4): q("2/4 full left max_by",lambda:s.sql("select w.k,max_by(v,o) r from t full join u on t.k=u.k left join w on t.k=w.k group by w.k"))
    s.stop()
for c,p in ((2,4),(2,1)): go(c,p)
""",
    "two_steps": r"""
from pyspark.sql import SparkSession, functions as F
def go(c,p):
    s=SparkSession.builder.master(f"local[{c}]").config("spark.sql.shuffle.partitions",str(p)).getOrCreate()
    t=s.createDataFrame([("g%d"%(i%3),(i*7)%5,"v%d"%(i%4)) for i in range(12)],"k string,o int,a string"); t.createOrReplaceTempView("t")
    def q(n,f):
        try: r=str([tuple(x) for x in f().collect()])
        except Exception as e: r="FAILED "+str(e).replace("\n"," ")[:130]
        print(f"Q {c}/{p} {n} | {r}",flush=True)
    I={"first":"select k,first(a) x,0 n from t group by k","keys":"select k from t group by k","max":"select k,max(o) x from t group by k","two":"select k,o,first(a) x from t group by k,o","distinct":"select distinct k from t","dist two":"select distinct k,o from t","window":"select *,row_number() over(partition by k order by o,a) x from t"}
    for n,x in I.items():
        s.sql(x).createOrReplaceTempView("v"); d=s.sql(x)
        for w,src in {"view":"v","text":f"({x})"}.items():
            for m,o in {"distinct":f"select distinct k from {src}","group":f"select k from {src} group by k","group count":f"select k,count(*) from {src} group by k","list":f"select collect_list(k) from (select distinct k from {src})","set":f"select collect_set(k) from (select distinct k from {src})","max":f"select max(k),count(*) from (select distinct k from {src})","again":f"select distinct k from (select distinct k from {src})","group distinct":f"select k from (select distinct k from {src}) group by k","except":f"select k from {src} except select 'g1'","union":f"select k from {src} union select k from {src}","in":f"select distinct k from t where k in (select distinct k from {src})","plain":f"select k from {src}","of lists":f"select k,collect_list(k) from (select distinct k from {src}) group by k"}.items(): q(f"{n} {w} {m}",lambda:s.sql(o))
        for m,f in {"distinct":lambda:d.select("k").distinct(),"drop dup":lambda:d.dropDuplicates(["k"]).select("k"),"drop dup sel":lambda:d.select("k").dropDuplicates(),"group":lambda:d.groupBy("k").count(),"twice":lambda:d.select("k").distinct().distinct(),"list":lambda:d.select("k").distinct().agg(F.collect_list("k"),F.count("k")),"dup list":lambda:d.dropDuplicates(["k"]).agg(F.collect_list("k"))}.items(): q(f"{n} df {m}",f)
    s.stop()
go(1,4); go(2,4)
""",
}
# Spark gives the first in both orders, as the two sides of a join are ready at the same time; the others are the order of rows that several partitions send.
OTHER = {"one_select": set(), "all_columns": {
    "2/1 corr and False list", "2/1 corr join False list", "2/1 corr not = False by", "2/1 corr not = False first", "2/1 corr not = False list",
    "2/1 corr not = False rows", "2/1 corr not = True by", "2/1 corr not = True first", "2/1 corr not = True list", "2/1 corr not = True rows",
    "2/1 corr not null False by", "2/1 corr not null False list", "2/1 corr two False list", "2/4 corr and False list", "2/4 corr coalesce False rows",
    "2/4 corr coalesce True rows", "2/4 corr count False rows", "2/4 corr count True rows", "2/4 corr join False list", "2/4 corr not = False by",
    "2/4 corr not = False first", "2/4 corr not = False list", "2/4 corr not = False rows", "2/4 corr not = True by", "2/4 corr not = True first",
    "2/4 corr not = True list", "2/4 corr not = True rows", "2/4 corr not null False by", "2/4 corr not null False list", "2/4 corr or False rows",
    "2/4 corr or True rows", "2/4 corr two False list",
}, "two_steps": {
    "1/4 dist two df distinct", "1/4 dist two df drop dup", "1/4 dist two df drop dup sel", "1/4 dist two df dup list", "1/4 dist two df group", "1/4 dist two df list",
    "1/4 dist two df twice", "1/4 dist two text group count", "1/4 dist two text union", "1/4 dist two view group count", "1/4 dist two view union",
    "1/4 distinct df distinct", "1/4 distinct df drop dup sel", "1/4 distinct df twice", "1/4 first df distinct", "1/4 first df drop dup sel", "1/4 first df twice",
    "1/4 keys df distinct", "1/4 keys df drop dup sel", "1/4 keys df twice", "1/4 max df distinct", "1/4 max df drop dup sel", "1/4 max df twice", "1/4 two df distinct",
    "1/4 two df drop dup", "1/4 two df drop dup sel", "1/4 two df dup list", "1/4 two df group", "1/4 two df list", "1/4 two df twice", "1/4 two text group count",
    "1/4 two text union", "1/4 two view group count", "1/4 two view union", "1/4 window df distinct", "1/4 window df drop dup", "1/4 window df drop dup sel",
    "1/4 window df dup list", "1/4 window df list", "1/4 window df twice", "1/4 window text except", "1/4 window text union", "1/4 window view except",
    "1/4 window view union", "2/4 dist two df distinct", "2/4 dist two df drop dup", "2/4 dist two df drop dup sel", "2/4 dist two df dup list", "2/4 dist two df group",
    "2/4 dist two df list", "2/4 dist two df twice", "2/4 dist two text group count", "2/4 dist two text union", "2/4 dist two view group count",
    "2/4 dist two view union", "2/4 distinct df distinct", "2/4 distinct df drop dup sel", "2/4 distinct df twice", "2/4 first df distinct", "2/4 first df drop dup sel",
    "2/4 first df twice", "2/4 keys df distinct", "2/4 keys df drop dup sel", "2/4 keys df twice", "2/4 max df distinct", "2/4 max df drop dup sel", "2/4 max df twice",
    "2/4 two df distinct", "2/4 two df drop dup", "2/4 two df drop dup sel", "2/4 two df dup list", "2/4 two df group", "2/4 two df list", "2/4 two df twice",
    "2/4 two text group count", "2/4 two text union", "2/4 two view group count", "2/4 two view union", "2/4 window df distinct", "2/4 window df drop dup",
    "2/4 window df drop dup sel", "2/4 window df dup list", "2/4 window df list", "2/4 window df twice", "2/4 window text except", "2/4 window text union",
    "2/4 window view except", "2/4 window view union",
}}


def answers(program, **more):
    done = apart.run(program, **more)
    assert done.returncode == 0, done.stderr[-3000:]
    return dict(line[2:].split(" | ", 1) for line in done.stdout.split("\n") if line.startswith("Q "))


def without_order(answer):
    if answer.startswith("FAILED"): return answer[:40]
    return sorted(repr([sorted(map(str, x)) if isinstance(x, list) else x for x in row]) for row in map(list, ast.literal_eval(answer)))


@pytest.mark.parametrize("name", PROGRAMS)
def test_no_other_answer_without_a_word(name, tmp_path):
    with open(os.path.join(HERE, "windows_beside_all.json")) as f: right = {n: answer for answer, names in json.load(f)[name] for n in names}
    got = answers(PROGRAMS[name])
    assert set(right) <= set(got)
    other = {n for n in right if got[n] != right[n] and not got[n].startswith("FAILED [UNSUPPORTED")}
    assert other <= OTHER[name]
    if name == "two_steps": assert {n: (got[n], right[n]) for n in other if without_order(got[n]) != without_order(right[n])} == {}
    told = answers(PROGRAMS[name], FERROROD_TIES=str(tmp_path / "ties"), FERROROD_TIES_FAIL="rows,bits")
    assert {n: (got[n], right[n]) for n in other if told[n] == got[n]} == {}
