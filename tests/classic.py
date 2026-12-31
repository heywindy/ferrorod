"""Programs that make a session with a master, as tests do that know of no server. Run by a Spark with a JVM and by `ferrorod run`.

usage: classic.py servers.json [--fresh]   (`classic` in servers.json is a command that runs a Python program with a JVM)
"""
import json, os, subprocess, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))

PROGRAM = r'''
import json, sys, datetime, decimal
from pyspark.sql import SparkSession, DataFrame, Column, Row, Window, functions as F, types as T
from pyspark.sql.functions import col, udf, pandas_udf
from pyspark.errors import AnalysisException, PySparkException

out = []
def ask(name, f):
    try:
        v = f()
        if isinstance(v, DataFrame): v = [v.schema.simpleString(), sorted(map(repr, v.collect()))]
        out.append([name, "is", repr(v)])
    except Exception as e:
        kind = e.getErrorClass() if hasattr(e, "getErrorClass") else ""
        out.append([name, "fails", type(e).__name__, (kind or "").split(".")[0], str(e)[:150] if "UNSUPPORTED_FEATURE" in str(e) else ""])

@udf(T.IntegerType())
def twice(x): return x * 2
builder = SparkSession.builder.master("local[1]").appName("unit").config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").config("spark.driver.memory", "1g").config("spark.sql.warehouse.dir", "/tmp/no-such-warehouse").config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
s = builder.getOrCreate()
s.sparkContext.setLogLevel("ERROR")
df = s.createDataFrame([(1, "a", 1.5), (2, "b", None), (3, None, 2.5)], ["id", "name", "v"])
ask("early", lambda: df.select((F.col("id") + 1).alias("x")))
ask("isinstance", lambda: (isinstance(df, DataFrame), isinstance(F.col("a"), Column), isinstance(s, SparkSession)))
ask("same session", lambda: builder.getOrCreate() is s or SparkSession.getActiveSession() is not None)
ask("udf", lambda: df.select(twice("id")))
ask("conf", lambda: (s.conf.get("spark.sql.shuffle.partitions"), s.conf.get("spark.sql.session.timeZone")))
ask("app", lambda: (s.sparkContext.appName, s.sparkContext.master))
ask("version", lambda: s.version.split(".")[0])
ask("fixed settings", lambda: (s.conf.get("spark.sql.extensions"), s.conf.get("spark.sql.warehouse.dir").replace("file:", "")))
ask("fixed later", lambda: s.conf.set("spark.sql.extensions", "x"))
ask("driver memory", lambda: s.conf.get("spark.driver.memory"))
def lazy():
    try: df.select("nope")
    except AnalysisException as e: return "at once " + e.getErrorClass()
    return "late"
ask("mistake", lazy)
def lazy2():
    try: df.where("id + ")
    except Exception as e: return "at once " + type(e).__name__
    return "late"
ask("mistake in text", lazy2)
def lazy3():
    d = df.withColumn("q", F.col("name") / 0)
    try: d.collect()
    except Exception as e: return "when asked " + type(e).__name__ + " " + str(e.getErrorClass())
ask("mistake in rows", lazy3)
ask("no table", lambda: s.table("no_such"))
ask("sql", lambda: s.sql("SELECT nope FROM range(1)"))
ask("union", lambda: df.union(df.select("id")))
df.createOrReplaceTempView("v")
ask("view", lambda: s.sql("SELECT count(*) c FROM v"))
held = s.table("v")
df.where("id = 1").createOrReplaceTempView("v")
ask("view held", lambda: held.count())
changed = s.sql("SELECT id, id * 10 AS big FROM v")
changed.createOrReplaceTempView("v")
ask("view of itself", lambda: changed)
ask("view of itself now", lambda: s.table("v"))
for i in range(3):
    more = s.sql("SELECT id + 1 AS id, big FROM v")
    more.createOrReplaceTempView("v")
ask("view in a loop", lambda: more)
ask("view in a loop, on", lambda: more.where("id > 0").union(s.table("v")).union(held.selectExpr("id", "0")))
s.catalog.dropTempView("v")
ask("view dropped", lambda: more)
ask("no view", lambda: s.table("v"))
df.createOrReplaceTempView("v")
ask("view again", lambda: s.table("v"))
s.udf.register("thrice", lambda x: x * 3, "int")
ask("registered", lambda: s.sql("SELECT thrice(id) t FROM v"))
ask("window", lambda: df.withColumn("r", F.row_number().over(Window.orderBy(F.desc("id")))))
ask("group", lambda: df.groupBy("name").agg(F.sum("v").alias("t")))
ask("pandas", lambda: df.toPandas().to_dict("list")["id"])
ask("from pandas", lambda: s.createDataFrame(df.toPandas()[["id"]]))
ask("cache", lambda: df.cache().count())
ask("broadcast", lambda: df.join(F.broadcast(df.select("id")), "id"))
ask("columns", lambda: (df.columns, df.dtypes))
ask("first", lambda: df.orderBy("id").first())
ask("new session", lambda: s.newSession().sql("SELECT 1 a"))
ask("new session views", lambda: s.newSession().catalog.tableExists("v"))
ask("partitions", lambda: s.range(3).coalesce(1).count())
ask("types", lambda: s.createDataFrame([(decimal.Decimal("1.10"), datetime.date(2024, 1, 2), datetime.datetime(2024, 1, 2, 3))], T.StructType([T.StructField("d", T.DecimalType(38, 6)), T.StructField("e", T.DateType(), False), T.StructField("f", T.TimestampType())])))
ask("numbers of rows", lambda: s.range(5).select(F.monotonically_increasing_id().alias("m"), F.spark_partition_id().alias("p")))
ask("numbers of made rows", lambda: df.select("id", F.monotonically_increasing_id().alias("m")))
ask("drawn", lambda: s.range(4).select(F.rand(1).alias("r"), F.randn(2).alias("n")))
ask("sample", lambda: s.range(40).sample(0.3, 5))
ask("split", lambda: [d.count() for d in s.range(40).randomSplit([0.5, 0.5], 3)])
ask("numbers after a group", lambda: s.range(5).groupBy((F.col("id") % 3).alias("k")).count().withColumn("m", F.monotonically_increasing_id()))
ask("equal", lambda: __import__("pyspark.testing", fromlist=["x"]).assertDataFrameEqual(df, df))
ask("unequal", lambda: __import__("pyspark.testing", fromlist=["x"]).assertDataFrameEqual(df, df.limit(1)))
ask("schema equal", lambda: __import__("pyspark.testing", fromlist=["x"]).assertSchemaEqual(df.schema, df.schema))
# A plan with many steps is nested deeper than protobuf reads.
def deep():
    d = s.range(3)
    for _ in range(70): d = d.selectExpr("id")
    return d
ask("deep checkpoint", lambda: (deep().localCheckpoint().count(), deep().localCheckpoint(False).count()))
ask("deep sql", lambda: s.sql("select max(id) as m from {d}", d=deep()).collect())
ask("deep subquery", lambda: s.range(3).where(F.col("id") == deep().where("id = 1").scalar()).collect())
# A DataFrame has the views of the time when it was made, for as long as the program has the DataFrame.
import gc
def lives():
    seen = []
    s.range(1).createOrReplaceTempView("lv")
    first, by_text = s.table("lv"), s.sql("select id + 10 as id from lv")
    first.filter("id < 5").createOrReplaceTempView("over"); s.table("over").collect()
    for n in range(2, 30):
        s.range(n).createOrReplaceTempView("lv"); s.table("lv").count(); s.sql("select count(*) from lv").collect()
    gc.collect(); s.range(1).count()
    seen.append([first.count(), by_text.count(), s.table("over").count(), s.table("lv").count()])
    kept = first.select("id"); del first, by_text; gc.collect(); s.range(1).count()
    s.range(3).createOrReplaceTempView("lv")
    seen.append([kept.count(), s.table("over").count(), s.table("lv").count()])
    return seen
ask("views of a DataFrame that lives on", lives)
def written_below():
    # A DataFrame that is collected again itself has its old rows with a JVM, so this asks another one.
    # Views over views over a table show what the table holds now, also those that were read before.
    seen = []
    s.sql("drop table if exists below"); s.sql("create table below (id int) using parquet"); s.sql("insert into below values (1)")
    s.sql("drop table if exists other"); s.sql("create table other (id int) using parquet")
    s.table("below").createOrReplaceTempView("v0")
    for n in range(3): s.table("v%d" % n).withColumn("c%d" % n, F.col("id") + n).createOrReplaceTempView("v%d" % (n + 1))
    d = s.table("v2"); d.collect()
    seen.append(s.table("v3").collect())
    s.sql("insert into other values (7)"); seen.append(s.table("v3").collect())
    s.sql("insert into below values (2)"); seen.append(sorted(s.table("v3").collect())); seen.append(sorted(d.select("*").collect()))
    s.range(1).createOrReplaceTempView("v0"); seen.append(sorted(s.table("v3").collect())); seen.append(sorted(d.select("*").collect()))
    s.sql("drop table below"); s.sql("drop table other")
    return seen
ask("a table below views that were read", written_below)
# A DataFrame is made from the one before it, and between the two something changes.
def types(d): return [(f.name, f.dataType.simpleString(), f.nullable) for f in d.schema.fields]
def steps(what, change):
    s.sql("select 1 a, 'x' b").createOrReplaceTempView("sv")
    d = s.table("sv"); e = d.filter(F.col("a") > 0).withColumn("c", F.col("a") / 2)
    ask(what + ": before", lambda: types(e))
    change()
    ask(what + ": the old one goes on", lambda: types(e.withColumn("e", F.col("a") + 1)))
    ask(what + ": its rows", lambda: e.withColumn("e", F.col("a") + 1).collect())
    ask(what + ": a new one", lambda: types(s.table("sv").withColumn("c", F.col("a") * 2)))
    ask(what + ": both", lambda: types(e.join(s.table("sv").select(F.col("a").alias("k")), F.col("k") == e.a, "left").select(e.a, e.c, "k")))
    ask(what + ": columns of earlier ones", lambda: types(e.filter(d.a > 0).select(d.a, e.c, d.b)))
steps("view replaced", lambda: s.sql("select 1.5D a, 2 b, 3 z").createOrReplaceTempView("sv"))
steps("view replaced by SQL", lambda: s.sql("create or replace temp view sv as select 7L a, 'y' b"))
steps("view dropped and made", lambda: (s.catalog.dropTempView("sv"), s.sql("select date'2024-01-01' b, 5 a").createOrReplaceTempView("sv")))
steps("precision", lambda: s.conf.set("spark.sql.decimalOperations.allowPrecisionLoss", "true"))
steps("case", lambda: s.conf.set("spark.sql.caseSensitive", "true"))
ask("case: other letters", lambda: types(s.table("sv").select("A")))
s.conf.set("spark.sql.caseSensitive", "false")
ask("case: other letters again", lambda: types(s.table("sv").select("A")))
b = s.range(3).withColumn("x", F.col("id") * 2)
left, right = b.filter("x > 0"), b.withColumn("y", F.lit("q"))
ask("two ways from one", lambda: (types(left.join(right, "id")), types(left.withColumn("y", F.lit(1))), types(right.drop("x")), types(left)))
ask("a wrong step, then a good one", lambda: types(left.select("nothing")))
ask("a good one after it", lambda: types(left.select("x", left.id)))
# A setting under which Spark gives an old wrong answer on purpose, and one that says what holds anyway.
for flag in ("true", "false"):
    s.conf.set("spark.sql.optimizer.decorrelateExistsSubqueryLegacyIncorrectCountHandling.enabled", flag)
    ask("old count bug " + flag, lambda: s.sql("select x from values (0), (1) t(x) where exists (select count(*) from values (0) o(a) where a = x)"))
# `*` and SET beside a query that uses columns from around it.
s.sql("select * from values (0, 1), (1, 2) t(x, y)").createOrReplaceTempView("st"); s.sql("select * from values (1, 10), (1, 11), (2, 5) o(a, b)").createOrReplaceTempView("so")
for q in ("table st |> set y = (select max(a) from so where x = a)", "table st |> set y = (select max(a) from so where x = a), x = x + 1", "table st |> set x = 9, y = (select max(b) from so where a = x)", "table st |> extend (select max(b) from so where x = a) z",
    "select * except (y), (select max(b) from so where a = x) q from st", "select *, (select max(b) from so where a = x) q from st", "select st.*, 1 + (select max(b) from so where a = x) q from st where y > (select min(a) from so where a <= x + 1)", "table st |> drop y |> extend (select max(b) from so where a = x) q |> where q > 1"): ask(q, lambda: s.sql(q))
# Of several rows that are the best the last one counts, and nobody minds an open order that nobody reads.
m = s.createDataFrame([("a", "x", 1), ("b", "z", 2), ("b", "w", 2), ("c", "p", None), ("c", "q", None), ("d", "r", None), ("d", "s", 3)], "g string, v string, n int")
m.createOrReplaceTempView("m")
m.join(m.select("g"), "g").createOrReplaceTempView("mj")
for q in ("select g, max_by(v, n) r from m group by g having count(*) = 1", "select g, max_by(v, n) r, min_by(v, n) q from m group by g", "select max_by(v, n) r, min_by(v, n) q from m", "select g, v, max_by(v, n) over (partition by g) r from m",
    "select g, max_by(v, n) r from (select distinct * from m) group by g having count(*) = 1", "select g, count(*) c from (select g, max_by(v, n) r from m group by g) group by g", "select g, max_by(v, struct(n, 1)) r from m group by g", "select g, max_by(v, n) filter (where v <> 'w') r from m group by g",
    "select k % 3 g, max_by(k, k % 7) a, min_by(k, k % 7) b from range(100) t(k) group by 1", "select k, max_by(k, k % 7) over (order by k rows between 3 preceding and current row) r from range(20) t(k)",
    "select count(*) c from (select * from mj limit 2)", "select o from (select g, 1 o from mj limit 2)", "select * from (select g, 1 o from mj limit 2) where o = 2", "select (select 1 from mj limit 1) x", "select g from mj where exists (select 1 from mj limit 1) and g = 'a'"): ask(q, lambda: s.sql(q))
none = m.where("n > 9")
for name, d in {"join": m.join(m.select("g"), "g"), "group": m.groupBy("g").count(), "distinct": m.distinct(), "union": m.union(m).distinct(), "duplicates": m.dropDuplicates(["g"]), "empty group": none.groupBy("g").count(), "empty join": none.join(m, "g"), "except": m.exceptAll(none), "intersect": m.intersect(m)}.items():
    ask("isEmpty of " + name, lambda: (d.isEmpty(), d.limit(2).count(), d.limit(100).count(), d.select(F.lit(1).alias("o")).take(2), d.offset(1).count()))
# A column that fails, and that nobody reads, fails nothing.
def unread():
    bad = s.createDataFrame([(1, "7"), (2, "z")], "k int, v string").withColumn("n", F.expr("cast(v as int)")).withColumn("p", F.expr("parse_json(v)"))
    bad.createOrReplaceTempView("bad")
    said = lambda f: sorted(map(repr, f().collect()))
    seen = [said(lambda: bad.select("k")), said(lambda: bad.drop("n", "p")), said(lambda: bad.filter("k = 1").select("n")), said(lambda: s.sql("select k from bad")),
        said(lambda: bad.groupBy("k").agg(F.max("v"))), said(lambda: bad.join(df, bad.k == df.id).select("k", "name")), bad.count(),
        said(lambda: bad.withColumn("r", F.row_number().over(Window.partitionBy("k").orderBy("v"))).filter("r = 1").select("k", "v"))]
    for f in (lambda: bad.select("n"), lambda: bad.select("p"), lambda: bad, lambda: bad.filter("n = 7").select("k"), lambda: bad.localCheckpoint()):
        try: f().collect(); seen.append("fine")
        except Exception: seen.append("fails")
    return seen
ask("columns that nobody reads", unread)

# A DataFrame that is joined with itself. Which column `d.k` means depends on where the DataFrame was used before.
def same(name, f):
    d = s.sql("select k, v, v as rr from values (1,'x'),(2,'y'),(3,'x') t(k,v)")
    try: r = f(d); r = [r.columns, sorted(map(str, r.collect()))]
    except Exception as e: r = "UNSUPPORTED_FEATURE" if "UNSUPPORTED_FEATURE" in str(e) else "ambiguous" if "ambiguous" in str(e) else type(e).__name__
    out.append(["join with itself: " + name, r])
def self_direct(d):
    return d.join(d,d.k==d.k)
same("self_direct", self_direct)
def self_using(d):
    return d.join(d,'k').select(d.k)
same("self_using", self_using)
def filt(d):
    b=d.filter(d.k>1); return d.join(b,d.k==b.k).select(d.v)
same("filt", filt)
def filt_semi(d):
    b=d.filter(d.k>1); return d.join(b,d.k==b.k,'semi').select(d.v,d['*'])
same("filt_semi", filt_semi)
def renamed(d):
    b=d.withColumnRenamed('v','w'); return d.join(b,d.v==b.w).select(d.v,b.w)
same("renamed", renamed)
def renamed_k(d):
    b=d.withColumnRenamed('v','w'); return d.join(b,d.v==b.w).select(d.k)
same("renamed_k", renamed_k)
def agg(d):
    b=d.groupBy(d.v).agg(F.max(d.k).alias('m')); return d.join(b,(d.v==b.v)&(d.k==b.m)).select(d.k,b.m)
same("agg", agg)
def agg_v(d):
    b=d.groupBy(d.v).agg(F.max(d.k).alias('m')); return d.join(b,d.v==b.v).select(d.v,b.m)
same("agg_v", agg_v)
def three(d):
    b=d.select('k',F.lit(1).alias('o')); c=d.select('k',F.lit(2).alias('t')); return d.join(b,d.k==b.k).join(c,d.k==c.k).select(d.v,b.o,c.t)
same("three", three)
def three_star(d):
    b=d.select('k',F.lit(1).alias('o')); c=d.select('k',F.lit(2).alias('t')); return d.join(b,'k').join(c,'k').select(d['*'],b.o,c.t)
same("three_star", three_star)
def union(d):
    u=d.union(d); return u.select(d.k)
same("union", union)
def union_join(d):
    u=d.union(d); return d.join(u,d.k==u.k).select(d.v)
same("union_join", union_join)
def union_join2(d):
    u=d.union(d).select(F.col('k').alias('kk')); return d.join(u,d.k==u.kk).select(d.v,u.kk)
same("union_join2", union_join2)
def nested(d):
    b=d.select(d.k.alias('kb'),d.v); j=d.join(b,d.k==b.kb); p=j.select(d.k,b.kb); return p.select(d.k)
same("nested", nested)
def nested_hidden(d):
    b=d.filter(d.k>1); j=d.join(b,d.k==b.k).select(d.rr.alias('a'),F.lit(1).alias('z')); return j.select(d.v)
same("nested_hidden", nested_hidden)
def left_drop(d):
    b=d.select('k',F.lit('q').alias('z')); return d.join(b,d.k==b.k,'left').drop(b.k)
same("left_drop", left_drop)
def left_drop_d(d):
    b=d.select('k',F.lit('q').alias('z')); return d.join(b,d.k==b.k,'left').drop(d.k)
same("left_drop_d", left_drop_d)
def withcol(d):
    b=d.select('k',F.lit('q').alias('z')); return d.join(b,d.k==b.k,'left').withColumn('n',F.concat(d.v,b.z)).select('n',d.rr)
same("withcol", withcol)
def order(d):
    b=d.select('k',F.lit('q').alias('z')); return d.join(b,d.k==b.k).select(b.z,d.v).orderBy(d.v)
same("order", order)
def filt_after(d):
    b=d.select('k',F.lit('q').alias('z')); return d.join(b,d.k==b.k).select(b.z,d.v).filter(d.v=='x')
same("filt_after", filt_after)
def star_both(d):
    b=d.filter(d.k>1); return d.join(b,d.k==b.k).select(d['*'])
same("star_both", star_both)
def star_b(d):
    b=d.select('k',F.lit(5).alias('z')); return d.join(b,d.k==b.k).select(b['*'],d.v)
same("star_b", star_b)
def star_one(d):
    e=s.sql("select 1 k2, 'e' w"); return d.join(e,d.k==e.k2).select(d['*'],e.w)
same("star_one", star_one)
def cross(d):
    b=d.select(F.col('k').alias('k2')); return d.crossJoin(b).filter(d.k<b.k2).select(d.k,b.k2)
same("cross", cross)
def window(d):
    from pyspark.sql import Window
    b=d.withColumn('n',F.row_number().over(Window.partitionBy(d.v).orderBy(d.k))).filter('n=1').select('k','n'); return d.join(b,d.k==b.k,'left').select(d.k,b.n)
same("window", window)
def bb(d):
    b=d.select('k','v'); return b.join(b.select('k'),'k').select(b.v,d.v)
same("bb", bb)
def alias2(d):
    a=d.alias('a'); b=d.alias('b'); return a.join(b,a.k==b.k).select(a.k)
same("alias2", alias2)
def alias3(d):
    a=d.alias('a'); b=d.alias('b'); return a.join(b,F.col('a.k')==F.col('b.k')).select(a.k,b.v,F.col('b.rr'))
same("alias3", alias3)
def alias4(d):
    a=d.alias('a'); b=d.alias('b'); return a.join(b,F.col('a.k')==F.col('b.k')).select(d.k)
same("alias4", alias4)
def ck(d):
    e=d.join(d.select('k'),'k').localCheckpoint(); f=e.select('k','v'); return e.join(f,e.k==f.k).select(e.rr,f.v)
same("ck", ck)
def ck2(d):
    e=d.select('v','k').localCheckpoint(); f=d.select(F.col('k').alias('q'),'rr'); return f.join(e,f.q==e.k).select(e.k,f.rr,e.v,d.rr)
same("ck2", ck2)
def ck3(d):
    e=d.localCheckpoint(); f=e.withColumn('v',F.upper('v')); return f.join(e.groupBy('v').count(),'v','left').groupBy(f.v).count()
same("ck3", ck3)
def dedup(d):
    b=d.dropDuplicates(['v']).select('v',F.lit(1).alias('one')); return d.join(b,d.v==b.v).select(d.k,b.one)
same("dedup", dedup)
def inter(d):
    return d.intersect(d).select(d.k)
same("inter", inter)
def exc(d):
    return d.exceptAll(d.filter(d.k>1)).select(d.k)
same("exc", exc)
def group_two(d):
    b=d.select('k',F.lit(1).alias('o')); return d.join(b,d.k==b.k).groupBy(d.v,b.o).agg(F.count(d.rr),F.max(b.k))
same("group_two", group_two)
def right(d):
    b=d.filter(d.k>2).select('k','rr'); return b.join(d,d.k==b.k,'right').select(d.k,b.k)
same("right", right)
def full(d):
    b=d.select((d.k+1).alias('k'),'rr'); return d.join(b,d.k==b.k,'full').select(d.k,b.k)
same("full", full)
def full_v(d):
    b=d.select((d.k+1).alias('k'),'rr'); return d.join(b,d.k==b.k,'full').select(d.v,b.rr)
same("full_v", full_v)

# A VARIANT in files of Parquet.
s.sql("drop table if exists loose"); s.sql("create table loose (k int, x variant, l array<struct<a:string,b:variant>>) using parquet")
s.sql("insert into loose values (1, null, null)")
s.sql("insert into loose select 2, to_variant_object(named_struct('a', 1)), array(named_struct('a', 'q', 'b', parse_json('{\"z\":[1,2.5,\"w\"]}')), named_struct('a', null, 'b', null))")
ask("variants in parquet", lambda: s.sql("select k, to_json(x) x, to_json(l) l from loose order by k"))
ask("their types", lambda: s.table("loose").dtypes)
s.stop()
s = builder.getOrCreate()
ask("after stop", lambda: s.range(2))
ask("view after stop", lambda: s.catalog.tableExists("v"))
s.stop()
for master, more in [("local[3]", {}), ("local", {}), ("local[2]", {"spark.default.parallelism": "4"}), ("local[2, 3]", {})]:
    b = SparkSession.builder
    b._options.clear()
    b = b.master(master).config("spark.ui.enabled", "false")
    for k, v in more.items(): b = b.config(k, v)
    s = b.getOrCreate()
    ask("parts with " + master, lambda: s.range(9).select("id", F.spark_partition_id().alias("p"), F.rand(1).alias("r")))
    s.stop()
json.dump(out, open(sys.argv[1], "w"))
'''


def run(command, program):
    folder = tempfile.mkdtemp()
    where = os.path.join(folder, "answers.json")
    p = subprocess.run(command + [program, where], cwd=folder, env={k: v for k, v in os.environ.items() if k not in ("SPARK_REMOTE",)} | {"TZ": "UTC"}, capture_output=True, text=True)
    if not os.path.exists(where): raise SystemExit("the program failed: " + p.stderr[-1500:])
    return json.load(open(where))


def main():
    servers = json.load(open(sys.argv[1]))
    program = os.path.join(tempfile.mkdtemp(), "program.py")
    open(program, "w").write(PROGRAM)
    book = os.path.join(HERE, "spark_classic.json")
    known = json.load(open(book)) if os.path.exists(book) and "--fresh" not in sys.argv else {}
    if known.get("program") != PROGRAM:
        known = {"program": PROGRAM, "answers": run(servers["classic"], program)}
        json.dump(known, open(book, "w"), indent=0)
    ours = run([os.path.join(HERE, "..", "build", "ferrorod"), "run", sys.executable], program)
    wrong = refused = 0
    for a, b in zip(known["answers"], ours):
        if a == b: continue
        if "UNSUPPORTED_FEATURE" in str(b): refused += 1; print("refused", b[0], b[-1])
        else: wrong += 1; print("WRONG", b[0], "\n  spark", str(a[1:])[:400], "\n  ours ", str(b[1:])[:400])
    print(f"classic: {len(ours)} questions, {refused} refused, {wrong} wrong")
    sys.exit(1 if wrong or len(ours) != len(known["answers"]) else 0)


main()
