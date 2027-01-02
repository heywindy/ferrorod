"""DataFrame programs, answered by the engine alone and by real Spark. The engine may refuse, but never differ.
usage: frames.py servers.json [--old]   (--old: with spark.sql.ansi.enabled = false)"""
import math, datetime, decimal, functools, json, os, signal, sys, traceback
from concurrent.futures import ThreadPoolExecutor
from pyspark.sql import Row, Window, functions as F, types as Y
from against_spark import FROM_SQL, SCHEMA, T, free_port, plain, schema, serve

PROGRAMS = """
DEEP(90, lambda d, i: d.withColumn("id", F.col("id") + 1) if i % 2 else d.select("*").alias(f"d{i}"))
DEEP(90, lambda d, i: d.select("*") if i % 2 else d.filter("id < 100"))
DEEP(200, lambda d, i: d.union(t.limit(1)))
t.select("id")
t.select("ID", t.grp)
t.select("*")
t.select(t["id"], F.col("amount") * 2)
t.select((F.col("amount") + 1).alias("n"), -F.col("amount"), F.col("amount") / 4, F.col("amount") % 7)
t.select(F.lit(1), F.lit("x"), F.lit(None), F.lit(True), F.lit(2.5))
t.select(F.col("amount").cast("string"), F.col("score").cast("int"), F.col("id").cast("double"), (F.col("id") + 1).cast("string"))
t.select(F.col("score").cast("string").alias("s"))
t.selectExpr("id", "amount * 2 AS d", "upper(grp) u", "amount + 1")
t.filter(F.col("amount") > 10)
t.filter("amount > 10 AND ok")
t.where((F.col("grp") == "a") | F.col("amount").isNull())
t.where(~F.col("ok"))
t.filter(F.col("grp").isin("a", "z"))
t.filter(F.col("amount").between(15, 25))
t.filter(F.col("note").like("%-_")).select("id")
t.filter(F.col("note").rlike("[0-9]+")).select("id")
t.filter(F.col("note").contains("-") & F.col("note").startswith("x")).select("id")
t.filter(F.col("grp").isNotNull()).select("id", F.col("grp").endswith("b"))
t.filter(F.col("score") != 1.5)
t.filter(F.col("grp").eqNullSafe(None)).select("id")
t.withColumn("n", F.col("amount") * 2)
t.withColumn("amount", F.col("amount") * 2)
t.withColumn("AMOUNT", F.lit(1))
t.withColumn("a", F.lit(1)).withColumn("b", F.col("a") + 1)
t.withColumns({"a": F.lit(1), "b": F.col("id")})
t.withColumnRenamed("id", "key")
t.withColumnRenamed("nope", "key")
t.drop("note", "nope")
t.drop(t.note).drop(F.col("ok"))
t.toDF("a", "b", "c", "d", "e", "f")
t.orderBy("amount")
t.orderBy(F.col("amount").desc())
t.orderBy(F.desc("amount"), "id")
t.orderBy(F.col("grp").asc_nulls_last(), F.col("amount").desc_nulls_first())
t.sort("score", ascending=False)
t.orderBy("id").limit(2)
t.limit(3)
t.orderBy("id").offset(3)
t.groupBy("grp").count()
t.groupBy("grp").agg(F.sum("amount"), F.avg("amount").alias("m"), F.count("*"), F.min("id"), F.max("note"))
t.groupBy("grp").agg({"amount": "sum"})
t.groupBy("grp").sum("amount", "id")
t.groupBy("grp", "ok").agg(F.countDistinct("amount").alias("n"))
t.groupBy("grp").agg(F.countDistinct("amount"))
t.groupBy().agg(F.sum("amount"), F.count("amount"))
t.agg(F.max("id"))
t.groupBy(F.upper("grp").alias("g")).agg(F.sum("id").alias("s"))
t.groupBy("grp").agg((F.sum("amount") / F.count("*")).alias("r"))
t.groupBy("grp").agg(F.sum(F.when(F.col("ok"), 1).otherwise(0)).alias("n"))
t.groupBy("grp").count().filter("count > 1")
t.groupBy("grp").count().where(F.col("count") > 1).select("grp")
t.select("grp").distinct()
t.dropDuplicates()
t.select("grp", "ok").dropDuplicates(["grp", "ok"])
t.union(t)
t.select("id").union(t.select("amount"))
t.select("id", "grp").unionByName(t.select("grp", "id"))
t.select("id").unionByName(t.select("id", "grp"), allowMissingColumns=True)
t.select("grp").intersect(t.select("grp"))
t.select("grp").exceptAll(t.select("grp"))
t.select("grp").subtract(t.filter("grp = 'a'").select("grp"))
t.join(u, "grp")
t.join(u, ["grp"], "left")
t.join(u, ["grp"], "right")
t.join(u, ["grp"], "outer")
t.join(u, ["grp"], "left_semi")
t.join(u, ["grp"], "left_anti")
t.join(u, t.grp == u.grp)
t.join(u, t.grp == u.grp, "left").select(t.id, u.w)
t.join(u, t.grp == u.grp, "left").select(t.id, u.w).filter(u.w > 1)
t.join(u, t.grp == u.grp).drop(u.grp)
t.join(u, (t.grp == u.grp) & (t.amount > u.w), "full")
t.crossJoin(u.select("w"))
t.alias("a").join(t.alias("b"), F.col("a.id") == F.col("b.id") + 1).select("a.id", F.col("b.id").alias("o"))
t.alias("a").select("a.*").filter("a.id > 2")
t.join(u, "grp").groupBy("grp").agg(F.sum("w"))
t.select(F.when(F.col("amount") > 15, "big").otherwise("small").alias("s"))
t.select(F.when(F.col("amount") > 15, "big").when(F.col("amount").isNull(), "none"))
t.select(F.when(F.col("amount") > 15, "big").otherwise("small"))
t.select(F.coalesce("amount", F.lit(0)))
t.select(F.coalesce("note", "grp"), F.concat("grp", F.lit("-"), "id"), F.upper("grp"), F.length("note"), F.trim("note"))
t.select(F.abs("amount"), F.round("score"), F.floor("score"), F.greatest("id", "amount"), F.least("id", "amount"))
t.select(F.regexp_replace("note", "[0-9]", "#"), F.regexp_extract("note", "([a-z])", 1), F.substring("note", 1, 2))
t.select(F.expr("amount + 1"), F.expr("id > 2 AS big"))
t.select(F.col("id").isin(1, 2), F.col("amount").isNull(), ~F.col("ok"))
t.withColumn("rn", F.row_number().over(Window.partitionBy("grp").orderBy("id")))
t.withColumn("rn", F.row_number().over(Window.partitionBy("grp").orderBy(F.desc("id")))).filter("rn = 1").drop("rn")
t.withColumn("p", F.lag("amount").over(Window.orderBy("id")))
t.withColumn("p", F.sum("amount").over(Window.partitionBy("grp")))
t.withColumn("p", F.count("amount").over(Window.partitionBy("grp")))
t.select("id", F.rank().over(Window.orderBy("grp")).alias("r"), F.dense_rank().over(Window.orderBy("grp")).alias("d"))
t.fillna(0)
t.fillna("?")
t.fillna({"grp": "?", "amount": 7})
t.na.fill(0.5)
t.fillna(False, subset=["ok"])
t.dropna()
t.dropna(how="all")
t.dropna(subset=["grp", "amount"])
t.dropna(thresh=5)
s.range(5)
s.range(1, 10, 3).withColumn("d", F.col("id") * 2)
s.range(3).toDF("x").agg(F.sum("x"), F.avg("x"))
s.createDataFrame([(1, "a")], ["x", "y"])
s.createDataFrame([(1, "a"), (2, None)], "x int, y string")
s.createDataFrame([], "x int, y string")
s.createDataFrame([Row(a=1, b=2.5)])
s.createDataFrame([{"a": 1, "b": True}])
s.createDataFrame([(1, "a")], strict)
s.createDataFrame([(1, "a")], strict).withColumn("z", F.col("x") + 1).withColumn("n", F.concat("y", F.lit("!")))
s.createDataFrame([(1, "a")], strict).join(u, F.col("y") == u.grp, "left")
s.createDataFrame([(1, "a")], strict).join(u, F.col("y") == u.grp, "right")
s.createDataFrame([(1, "a")], strict).groupBy("y").agg(F.sum("x"), F.count("x"))
s.createDataFrame([(1, "a")], strict).union(s.createDataFrame([(None, "b")], "x int, y string"))
s.createDataFrame([(1, "a")], strict).select(F.col("x").cast("string"), F.col("y").cast("int").alias("i") if False else F.col("x").cast("double"))
s.table("t").select("t.id")
s.table("t").filter("id = 1").union(s.table("t").filter("id = 2"))
s.sql("SELECT id, grp FROM t").filter("id < 3").withColumn("z", F.lit("k"))
s.sql("SELECT 1 AS a, 'x' AS b, id FROM t").groupBy("a", "b").count()
t.select("nope")
t.filter("nope > 1")
t.select(u.w)
t.groupBy("grp").agg(F.col("amount"))
t.select(F.sum("amount") + 1)
t.withColumn("x", F.col("grp") + 1)
t.select(F.col("a.b"))
t.join(u, "nope")
t.select("id").union(t.select("id", "grp"))
t.select("grp").filter(t.amount > 10)
t.select("grp").orderBy(t.amount)
s.sql("SELECT 4 / 2 AS a, 5 % 2 AS b, 1 + 1 AS c, 2 * 3L AS d, -1 AS e, 1 < 2 AS f, NOT true AS g, true AND false AS h, 1 <=> NULL AS i, NULL IS NULL AS j")
s.sql("SELECT upper('a') AS a, length('ab') AS b, trim(' a ') AS c, substring('abc', 1, 1) AS d, concat('a', 1) AS e, 'a' || 'b' AS f, regexp_replace('a', 'a', 'b') AS g, regexp_extract('a', '(a)', 1) AS h, 'a' LIKE 'a%' AS i, 'a' RLIKE 'a' AS j")
s.sql("SELECT coalesce(NULL, 1) AS a, coalesce(NULL, NULL) AS b, greatest(1, NULL) AS c, least(1, 2) AS d, nullif(1, 2) AS e, if(true, 1, 2) AS f, if(true, 1, NULL) AS g, CASE WHEN true THEN 1 END AS h, CASE WHEN true THEN 1 ELSE 2 END AS i")
s.sql("SELECT cast('1' AS int) AS a, cast(1.5D AS int) AS b, cast(1 AS string) AS c, cast(1 AS double) AS d, cast(1L AS int) AS e, cast(true AS int) AS f, cast(1 AS boolean) AS g, cast('true' AS boolean) AS h, try_cast(1 AS string) AS i, cast(NULL AS int) AS j, cast(1.5D AS string) AS k, cast(1D AS boolean) AS l")
s.sql("SELECT 1 IN (1, 2) AS a, 1 IN (1, NULL) AS b, 1 BETWEEN 0 AND 2 AS c, abs(-1) AS d, round(1.5D) AS e, round(2) AS f, floor(1) AS g, ceil(1.2D) AS h, floor(1D) AS i")
s.sql("SELECT count(*) AS a, sum(id) AS b, avg(id) AS c, min(id) AS d, count(DISTINCT id) AS e FROM range(3)")
s.sql("SELECT id, count(*) AS a, max(id) AS b FROM range(3) GROUP BY id")
s.sql("SELECT id, row_number() OVER (ORDER BY id) AS a, rank() OVER (ORDER BY id) AS b, lag(id) OVER (ORDER BY id) AS c, sum(id) OVER (ORDER BY id) AS d, count(id) OVER (ORDER BY id) AS e FROM range(3)")
s.sql("SELECT * FROM range(3) a LEFT JOIN range(2) b ON a.id = b.id")
s.sql("SELECT * FROM range(3) a RIGHT JOIN range(2) b USING (id)")
s.sql("SELECT * FROM range(3) a FULL JOIN range(4) b USING (id)")
s.sql("SELECT id FROM range(2) UNION ALL SELECT NULL")
s.sql("SELECT * FROM VALUES (1, 'a'), (2, NULL) AS t(x, y)")
s.sql("SELECT * FROM VALUES (1, 2L), (2, 3.5D)")
s.sql("SELECT x + 1 FROM (VALUES (1), (2)) AS t(x) WHERE x > 1")
s.sql("VALUES (1, 'a'), (2, 'b')")
s.sql("SELECT -id, id + 1, id <> 1, NOT id = 1, id > 1 AND id < 3, id IS NOT NULL, id IN (1), upper('x'), 1.5D, 1e10D, 'it' FROM range(2)")
s.sql("SELECT CASE id WHEN 0 THEN 'a' ELSE 'b' END, if(id = 0, 1, 2), coalesce(id, 0), id BETWEEN 0 AND 1 FROM range(2)")
s.sql("SELECT cast(id AS string), cast(id + 1 AS string), nullif(id, 0), 'a' LIKE 'b', 'a' RLIKE 'b', id || 'x' FROM range(2)")
s.sql("SELECT sum(id), count(*), count(DISTINCT id), avg(id + 1), max(id) - min(id) FROM range(4)")
t.count()
t.isEmpty()
t.first()
t.head(2)
t.take(2)
t.tail(2)
t.columns
t.dtypes
t.collect()[0].asDict()
t.orderBy("id").toPandas().to_dict("list")
t.cache().count()
t._show_string(20, True, False)
t._show_string(2, True, False)
t._show_string(20, False, False)
t.select("score", "note")._show_string(20, 4, False)
[r.id for r in t.orderBy("id").toLocalIterator()]
""".strip().split("\n")
# Programs that belong together. `issues` are the reports of users of Spark on GitHub.
for name in ("types", "thousands", "functions", "large", "japanese", "variant", "decimals", "python", "issues", "grammar", "manual", "joins", "lambdas", "queries", "chains", "sums", "broken"): PROGRAMS += open(os.path.join(os.path.dirname(os.path.abspath(__file__)), name + ".txt")).read().strip().split("\n")

TYPED = """SELECT * FROM VALUES
 (1, DATE '2024-01-31', TIMESTAMP '2024-01-31 10:20:30.5', cast(1.10 AS decimal(10,2)), array('b', 'a'), named_struct('x', 'p', 'y', 1), 'hello world'),
 (2, DATE '2024-02-29', TIMESTAMP '1969-12-31 23:59:59', cast(-20.25 AS decimal(10,2)), array('c', NULL), named_struct('x', NULL, 'y', 2), 'a'),
 (3, NULL, NULL, NULL, NULL, NULL, NULL),
 (4, DATE '2021-01-03', TIMESTAMP '2021-01-03 00:00:00', cast(1.10 AS decimal(10,2)), cast(array() AS array<string>), named_struct('x', 'q', 'y', NULL), 'hello world') AS v(id, d, dt, n, l, st, s)"""


STARTED, REASONS, KEEP = [], {}, []
OLD = "--old" in sys.argv


def agree(a, b):
    """The same answer. Java takes sine and cosine from the processor, so their last digits depend on the machine and not on Spark."""
    if a[0] != "rows" or b[0] != "rows" or a[1] != b[1] or len(a[2]) != len(b[2]): return a == b
    loose = [c[0].startswith(("SIN(", "COS(")) for c in a[1]]
    same = lambda x, y, l: x == y or (l and "None" not in (x, y) and math.isclose(float(x), float(y), rel_tol=1e-14))
    return all(same(x, y, l) for r, q in zip(a[2], b[2]) for x, y, l in zip(r, q, loose))


def differences(spark, ours):
    """Only what differs: the columns, and the first rows."""
    if spark[0] != "rows" or ours[0] != "rows": print("   spark", str(spark)[:200], "\n   ours ", str(ours)[:200]); return
    names = [c[0] for c in spark[1]]
    for x, y in zip(spark[1], ours[1]):
        if x != y: print("   spark", str(x)[:240], "\n   ours ", str(y)[:240])
    if len(spark[1]) != len(ours[1]) or len(spark[2]) != len(ours[2]): print("   spark has", len(spark[1]), "columns,", len(spark[2]), "rows; ours", len(ours[1]), len(ours[2]))
    for i, name in enumerate(names):
        off = [(x[i], y[i]) for x, y in zip(spark[2], ours[2]) if x[i:i + 1] != y[i:i + 1]]
        if off: print("   values", name[:60], len(off), "differ:", str(off[:2])[:240])


def run(s, program, frame):
    deep = lambda n, step: functools.reduce(step, range(n), frame["t"])
    names = dict(frame, DEEP=deep, s=s, F=F, Window=Window, Row=Row, Y=Y, datetime=datetime, decimal=decimal, strict=Y.StructType([Y.StructField("x", Y.IntegerType(), False), Y.StructField("y", Y.StringType(), False)]))
    try:
        v = eval(program, names)
        if not hasattr(v, "schema"): return ["value", plain(v) if isinstance(v, (list, tuple)) else repr(v)]
        rows = [plain(list(r)) for r in v.collect()]
        return ["rows", schema(v), rows if any(w in program for w in ("orderBy", "sort(")) and "Window" not in program else sorted(rows, key=str)]
    except Exception as e:
        text = getattr(e, "getErrorClass", lambda: None)() or getattr(e, "getCondition", lambda: None)() or str(e)[:120]
        REASONS[program] = str(e)
        return ["error", type(e).__name__, text.split(".")[0]]


def stop():
    for p in STARTED:
        try: os.killpg(p, signal.SIGKILL); os.waitpid(p, 0)
        except (ProcessLookupError, ChildProcessError): pass


def main():
    servers = json.load(open(sys.argv[1]))
    for k in ("FERROROD_BOOK", "FERROROD_SPARK"): os.environ.pop(k, None)
    os.environ["FERROROD_BOOK"] = "/nonexistent"
    # Spark always says the same, so it is asked once; --fresh asks again.
    book = os.path.join(os.path.dirname(os.path.abspath(__file__)), "spark_answers_old.json" if OLD else "spark_answers.json")
    known = json.load(open(book)) if os.path.exists(book) and "--fresh" not in sys.argv else {}
    rivals = "--rivals" in sys.argv
    if rivals: known = {}
    missing = [p for p in PROGRAMS if p not in known]
    names = ["ours"] + (["sail"] if rivals else []) + (["spark"] if missing else [])

    def ask(name, port, programs):
        p, s, _ = serve(servers[name], port); STARTED.append(p.pid)
        s.conf.set("spark.sql.session.timeZone", "UTC")
        if OLD: s.conf.set("spark.sql.ansi.enabled", "false")
        # Sail cannot make a table from the data of this client, so with rivals all get theirs from SQL.
        if rivals: t, u = s.sql(FROM_SQL), s.sql("SELECT * FROM VALUES ('a',1),('b',25),('c',3) AS v(grp,w)")
        else: t, u = s.createDataFrame(T, SCHEMA), s.createDataFrame([("a", 1), ("b", 25), ("c", 3)], "grp string, w int")
        t.createOrReplaceTempView("t"); x = s.sql(TYPED); x.createOrReplaceTempView("x")
        KEEP.append(s)
        s.client._retry_policies = []
        out = []
        for q in programs:
            out.append(json.loads(json.dumps(run(s, q, {"t": t, "u": u, "x": x}))))
            # A server that ended would let all that follows wait.
            if p.poll() is not None: raise SystemExit(f"{name} ended at {q}")
        return out

    with ThreadPoolExecutor(len(names)) as pool:
        jobs = {n: pool.submit(ask, n, free_port(), missing if n == "spark" else PROGRAMS) for n in names}
        got = {n: j.result() for n, j in jobs.items()}
    known.update(zip(missing, got.get("spark", [])))
    if not rivals: json.dump({p: known[p] for p in PROGRAMS}, open(book, "w"), indent=0)
    got["spark"] = [known[p] for p in PROGRAMS]
    # Where Spark itself is wrong the right answer is written down, with the reason.
    meant = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "meant.json")))
    same = refused = wrong = other = 0
    for p, a, b in zip(PROGRAMS, got["ours"], got["spark"]):
        # Where in Java it happened is not part of the answer.
        if OLD and "old:" + p in meant: meant[p] = meant["old:" + p]
        if p in meant:
            if json.loads(json.dumps(a)) == meant[p][1]: other += 1
            else: wrong += 1; print("WRONG  ", p); differences(meant[p][1], a)
            continue
        if b[0] == "error": b = [b[0], b[1], b[2].split("\n\nJVM stacktrace")[0]]
        if agree(json.loads(json.dumps(a)), json.loads(json.dumps(b))): same += 1
        elif a[0] == "error" and "UNSUPPORTED_FEATURE" in a[2]: refused += 1; print("refused", p, "|", REASONS.get(p, "")[:160])
        else: wrong += 1; print("WRONG  ", p); differences(b, a)
    if "sail" in got:
        loose = lambda x: json.dumps([x[0], [c[:2] for c in x[1]], x[2]] if x[0] == "rows" else x)
        shared = [i for i, p in enumerate(PROGRAMS) if "createDataFrame" not in p]
        for n in ("ours", "sail"):
            c = [sum(json.dumps(got[n][i]) == json.dumps(got["spark"][i]) for i in shared), sum(loose(got[n][i]) == loose(got["spark"][i]) for i in shared), sum(got[n][i][0] == "error" != got["spark"][i][0] for i in shared)]
            print(f"  {n}: of {len(shared)} without createDataFrame {c[0]} the same, {c[1]} when nullable does not count, {c[2]} fail where Spark answers")
    print(f"frames{' without ANSI' if OLD else ''}: {len(PROGRAMS)} programs: {same} the same as Spark, {refused} refused, {other} right where Spark is not or cannot, {wrong} wrong")
    sys.stdout.flush()
    stop()
    os._exit(wrong > 0)


if __name__ == "__main__":
    try: main()
    except BaseException:
        traceback.print_exc(); sys.stderr.flush()
        stop()
        os._exit(2)
