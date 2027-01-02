"""Which side of a join Spark sends to the other, told by the order of the rows: every kind of join over small sources, with hints and settings, and the outer joins that Spark leaves out.
What real Spark 4.0.1 answered is in tests/sides.txt. An answer is the same, or it is refused because nobody can know it (FERROROD_TIES_FAIL=rows). The refused ones are listed there too: a new one fails, and so does one that is gone.

usage: sides.py 1|10 [--record | --open]   The number of cores, FERROROD_CORES has to be the same. --record with Spark (STORED_JARS: the jars of Delta), --open with ferrorod.
"""
import hashlib, os, sys, tempfile

from pyspark.sql import SparkSession, functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
CORES = sys.argv[1]
FILE, OPEN = f"{HERE}/sides.txt", "open"
b = SparkSession.builder.master(f"local[{CORES}]").config("spark.sql.shuffle.partitions", "1" if CORES == "1" else "200").config("spark.sql.warehouse.dir", tempfile.mkdtemp()).config("spark.ui.enabled", "false")
if os.environ.get("STORED_JARS"): b = b.config("spark.jars", os.environ["STORED_JARS"]).config("spark.databricks.delta.snapshotPartitions", "1")
s = b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate()
tmp = tempfile.mkdtemp()
got = {}


def ask(name, made, most=None):
    try: r = str([tuple(x) for x in made().collect()])[:most]
    except Exception as e: r = "refused " + " ".join(str(e).split())
    got[name.replace(" ", "_")] = r if r.startswith("refused") else hashlib.md5(r.encode()).hexdigest()[:12]


def sources(name, rows, a, c):
    d = s.createDataFrame(rows, f"k int,{a} string,{c} int")
    d.createOrReplaceTempView(f"{name}_df")
    d.coalesce(1).write.parquet(f"{tmp}/{name}")
    s.read.parquet(f"{tmp}/{name}").createOrReplaceTempView(f"{name}_parquet")
    d.coalesce(1).write.format("delta").saveAsTable(f"{name}_t")
    values = ",".join(f"({'null' if k is None else k},'{p}',{x})" for k, p, x in rows)
    s.sql(f"create or replace temp view {name}_vals as select * from values {values} as t(k,{a},{c})")
    for view, of in (("grp", "df"), ("dgrp", "t")): s.sql(f"create or replace temp view {name}_{view} as select k,max({a}) {a},sum({c}) {c} from {name}_{of} group by k")


sources("a", [((i * 5) % 7 if i != 8 else None, f"a{i}", i % 3) for i in range(12)], "p", "x")
sources("u", [((i * 3) % 7, f"d{i}", i % 2) for i in range(6)], "q", "y")
sources("m", [((i * 3) % 5, f"e{i}", i % 2) for i in range(9)], "q", "y")
# By size: each kind of join, with a side that is handed over, one in files, and groups of it. `m` has several rows for a key.
for left, right in (("df", "u_df"), ("df", "u_t"), ("df", "u_grp"), ("df", "m_t"), ("vals", "u_vals"), ("vals", "m_t"), ("t", "u_df"), ("t", "u_t"), ("t", "u_dgrp"), ("t", "u_grp"), ("t", "m_vals"), ("dgrp", "u_df"), ("dgrp", "u_parquet"), ("dgrp", "u_dgrp"), ("dgrp", "u_grp"), ("dgrp", "m_t")):
    for kind in ("join", "left join", "right join", "left semi join", "left anti join", "full join"):
        one = "semi" in kind or "anti" in kind
        j = f"select {'a.k,a.p,a.x' if one else 'a.k,a.p,a.x,b.q,b.y'} from a_{left} a {kind} {right} b on a.k=b.k"
        ask(f"size {left} {right} {kind} rows", lambda: s.sql(j))
        ask(f"size {left} {right} {kind} first", lambda: s.sql(f"select first(p),last(p) from ({j})"))
# By what the program says: the hints, and a bound under which every side is too large or some are.
PAIRS = (("vals", "u_vals"), ("t", "u_t"), ("vals", "u_t"))


def told(way, hint_left=None, hint_right=None):
    for left, right in PAIRS:
        a, b = s.table(f"a_{left}"), s.table(right).selectExpr("k", "q")
        if hint_left: a = a.hint(hint_left)
        if hint_right: b = b.hint(hint_right)
        for kind in ("inner", "left", "right", "left_semi", "full"):
            d = a.join(b, "k", kind)
            ask(f"{way} {left} {right} {kind} rows", lambda: d)
            ask(f"{way} {left} {right} {kind} limit", lambda: d.limit(3))


for x, y in (("broadcast", None), ("broadcast", "broadcast"), (None, "merge"), (None, "shuffle_hash"), ("shuffle_hash", None), ("broadcast", "merge")): told(f"hint {x or '-'}/{y or '-'}", x, y)
for bound in ("-1", "300"):
    s.conf.set("spark.sql.autoBroadcastJoinThreshold", bound)
    told(f"bound {bound}")
s.conf.unset("spark.sql.autoBroadcastJoinThreshold")
# Who counts no row twice does not see whether an outer join was made, but for the order.
if CORES == "10":
    s.createDataFrame([((i * 7) % 90, i, i % 5) for i in range(300)], "k int,p int,x int").coalesce(1).createOrReplaceTempView("l")
    s.createDataFrame([((i * 13) % 80, i) for i in range(160)], "k int,q int").coalesce(1).createOrReplaceTempView("r")
    J = "l left join r on l.k=r.k"
    cut = lambda name, made: ask("out " + name, made, 300)
    for a in ("first(p),last(p)", "first(p),max(x)", "first(p),count(*)", "first(p),count(distinct x)", "first(p),sum(x)", "first(p,true)", "bit_and(x),first(p)", "max_by(p,x)", "first(p),first(q)", "any_value(p)"): cut(a, lambda: s.sql(f"select {a} from {J}"))
    for a in ("first(p),last(p)", "min(p),first(p)"):
        for name, of in {"sub": f"(select l.k,l.p,l.x,r.q from {J})", "where": f"(select l.k,l.p,l.x,r.q from {J}) where x>1", "lim": f"(select l.k,l.p,l.x,r.q from {J} limit 1000)", "right": "r right join l on l.k=r.k", "full": "l full join r on l.k=r.k",
                         "on": f"{J} and r.q>20", "two": f"{J} left join r c on l.k=c.k", "nokey": "l left join r on l.k<r.k", "having": f"{J} having count(*)>0"}.items(): cut(f"{name} {a}", lambda: s.sql(f"select {a} from {of}"))
        cut(f"group {a}", lambda: s.sql(f"select x,{a} from {J} group by x order by x"))
        d = s.table("l").join(s.table("r"), "k", "left").withColumn("y", F.col("p") + 1).filter("x>1")
        cut(f"apiw {a}", lambda: d.groupBy().agg(*[F.expr(e) for e in a.split(",")]))
    cut("distinct", lambda: s.sql(f"select distinct x from {J}"))
    cut("dd2", lambda: s.table("l").join(s.table("r"), "k", "left").select("x", "p").dropDuplicates(["x"]))

lines = [l.split() for l in open(FILE)] if os.path.exists(FILE) else []
if "--record" in sys.argv or "--open" in sys.argv:
    mine = lambda l: l[0] == CORES and (l[2] == OPEN) == ("--open" in sys.argv)
    new = [[CORES, n, OPEN] for n, r in got.items() if r.startswith("refused")] if "--open" in sys.argv else [[CORES, n, r] for n, r in got.items() if not r.startswith("refused")]
    open(FILE, "w").write("".join(" ".join(l) + "\n" for l in [l for l in lines if not mine(l)] + new))
    sys.exit(print(len(new), "recorded"))
spark = {n: r for c, n, r in lines if c == CORES and r != OPEN}
told = {n for c, n, r in lines if c == CORES and r == OPEN}
wrong = [f"{n}: {got[n][:300]}, Spark: {spark.get(n)}" for n in got if got[n] != spark.get(n) and not (n in told and got[n].startswith("refused"))]
wrong += [f"{n}: answered now, take it from the list" for n in told if not got.get(n, "refused").startswith("refused")] + [f"{n}: not asked" for n in spark if n not in got]
for w in wrong: print("sides:", w)
print(f"sides: {len(got)} questions with {CORES} cores, {len(told)} refused as listed, {len(wrong)} wrong")
sys.exit(len(wrong) > 0)
