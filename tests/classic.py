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
