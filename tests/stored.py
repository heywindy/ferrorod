"""Tables that were written down: what shows the order of their rows. Spark writes a file for each partition and reads the files in order of their sizes (spec/Files.lean), so
with one file the rows are in the order in which they were written, and with several nobody here knows it. Managed tables of Parquet and of Delta, with ten cores and with one,
against what Spark 4.0.1 answered, in tests/stored.txt.

usage: stored.py 10|1              in a program of ferrorod with so many cores (FERROROD_CORES)
       stored.py 10|1 --record     in a program of a real Spark: writes its part of tests/stored.txt. STORED_JARS names the jars of Delta.
A question with ! is about several files and may be refused. It may not get another answer. The plain rows are not asked for: see docs/differences.md.
"""
import hashlib, os, sys, tempfile

from pyspark.sql import SparkSession, functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
KEPT = os.path.join(HERE, "stored.txt")
CORES = sys.argv[1]
RECORD = "--record" in sys.argv


def session():
    b = SparkSession.builder.master(f"local[{CORES}]").config("spark.sql.warehouse.dir", tempfile.mkdtemp()).config("spark.sql.session.timeZone", "UTC")
    if RECORD:
        b = b.config("spark.jars", os.environ["STORED_JARS"]).config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        b = b.config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    return b.getOrCreate()


def with_keys(d): return d.select("id", (F.col("id") % 7).alias("k"), F.expr("repeat('x', cast(id % 50 as int))").alias("t"), F.expr("0D * (1 - 2 * (id div 7 % 2))").alias("z"))


def tables(s, form):
    """Each with how many files it has: with ten cores, and with one."""
    rows = lambda a, b=None, n=None: with_keys((s.range(a, b) if b else s.range(a)) if n is None else s.range(a, b, 1, n))
    save = lambda d, name, mode="error": d.write.format(form).mode(mode).saveAsTable(name)
    def appended(name): save(rows(0, 50, 1), name); save(rows(100, 103, 1), name, "append"); save(rows(200, 300, 1), name, "append")
    def over(name): save(rows(40), name); save(rows(5, 30, 1), name, "overwrite")
    def inserted(name): s.sql(f"CREATE TABLE {name} (id BIGINT, k BIGINT, t STRING, z DOUBLE) USING {form}"); rows(3, 60, 1).createOrReplaceTempView("given"); s.sql(f"INSERT INTO {name} SELECT * FROM given")
    def nothing(name): save(rows(0, 50, 1), name); save(rows(0, 50, 1).where("id < 0"), name, "append")
    def made(name): rows(40).createOrReplaceTempView("given"); s.sql(f"CREATE TABLE {name} USING {form} AS SELECT * FROM given ORDER BY t DESC, id")
    return {
        "three rows": (lambda n: save(with_keys(s.createDataFrame([(1,), (2,), (3,)], "id long")), n), 3, 1), "values": (lambda n: save(with_keys(s.sql("SELECT * FROM VALUES (1L), (2L), (30L) v(id)")), n), 3, 1),
        "range": (lambda n: save(rows(40), n), 10, 1), "large range": (lambda n: save(rows(16000), n), 10, 1), "one": (lambda n: save(rows(16000).coalesce(1), n), 1, 1), "one by range": (lambda n: save(rows(0, 90, 1), n), 1, 1),
        "filter": (lambda n: save(rows(40).where("id > 37"), n), 1, 1), "sorted": (lambda n: save(rows(40).orderBy(F.desc("id")), n), 1, 1), "groups": (lambda n: save(with_keys(s.range(40).groupBy((F.col("id") % 11).alias("id")).count()), n), 1, 1),
        "spread": (lambda n: save(rows(40).repartition(3), n), 3, 3), "appended": (appended, 3, 3), "over": (over, 1, 1), "inserted": (inserted, 1, 1), "and nothing": (nothing, 1, 1), "created": (made, 1, 1),
        "long": (lambda n: save(rows(0, 150000, 1).withColumn("t", F.sha2(F.col("id").cast("string"), 256)), n), 1, 1),
    }


ASKED = {
    "limit": lambda t: t.limit(3).collect(), "head": lambda t: t.head(), "show": lambda t: t.select("id", "k")._show_string(3) if hasattr(t, "_show_string") else t.select("id", "k")._jdf.showString(3, 20, False),
    "first": lambda t: t.agg(F.first("id"), F.last("id")).collect(), "first of groups": lambda t: t.groupBy("k").agg(F.first("id"), F.last("t")).orderBy("k").collect(), "list": lambda t: t.agg(F.collect_list("id")).collect(),
    "lists": lambda t: t.groupBy("k").agg(F.collect_list("id")).orderBy("k").collect(), "listagg": lambda t: t.groupBy("k").agg(F.expr("listagg(cast(id AS string), ',')")).orderBy("k").collect(),
    "best": lambda t: t.agg(F.expr("max_by(id, 1)")).collect(), "once": lambda t: sorted(t.dropDuplicates(["k"]).select("k", "id").collect()), "zeros once": lambda t: sorted(t.dropDuplicates(["k"]).selectExpr("k", "cast(z AS string)").collect()),
    "numbers": lambda t: sorted(t.selectExpr("id", "row_number() OVER (PARTITION BY k ORDER BY k) n").where("n = 1").collect()), "sorted limit": lambda t: t.orderBy("k").limit(3).collect(),
}
# Where a limit reaches every row it gives the plain rows, whose order differs for several files without an error (docs/differences.md).
# Spark itself does not repeat it: files of one size come as the directory lists them, and a second recording had 26 other answers to questions with !.
PLAIN = {f"!10 {form} {name}" for form in ("parquet", "delta") for name in ("three rows: limit", "three rows: show", "values: limit", "values: show", "values: sorted limit")}
# One file too large for it to be sure that Spark reads it in one piece: which of equal keys a sorted limit keeps depends on the pieces. It may be refused.
PIECES = "long: sorted limit"
# With FERROROD_PATHS=large nobody knows in how many partitions groups are, so what is written from them may be several files. Then the order
# is not known, and not known to be another one either: first() and lists give what there is.
LARGE = os.environ.get("FERROROD_PATHS") == "large"
# Steps that move the rows of several files, or send others around: ferrorod does not carry the open order through them yet, and gives its own first row WITHOUT AN ERROR. See
# docs/differences.md. Once such a step refuses it has to go from here.
MISSED = ("several files, sorted with ties: ",)
# The order does not show.
SURE = {
    "the same": lambda t: t.groupBy("k").agg(F.first(F.col("k") + 1), F.last(F.expr("if(k > 2, 'a', 'b')"))).orderBy("k").collect(), "count once": lambda t: (t.dropDuplicates(["k"]).count(), sorted(t.dropDuplicates(["k"]).select("k").collect())),
    "in order": lambda t: t.groupBy("k").agg(F.sort_array(F.collect_list("id")), F.count("*")).orderBy("k").collect(), "sorted": lambda t: t.orderBy("id").limit(3).collect(), "one value": lambda t: t.select(F.lit(1)).limit(3).collect(),
}

# Steps between a table of ten files, or of one, and who asks for the first row.
STEPS = {
    "filter": lambda t: t.where("id % 3 = 1"), "columns": lambda t: t.selectExpr("id", "k + 1 k", "upper(t) t"), "view": lambda t: (t.createOrReplaceTempView("seen"), t.sparkSession.table("seen"))[1],
    "union": lambda t: t.union(t), "explode": lambda t: t.selectExpr("id", "k", "explode(array(t, 'b')) t"), "cached": lambda t: t.persist(), "window in order": lambda t: t.withColumn("n", F.expr("row_number() OVER (PARTITION BY k ORDER BY id)")).where("n > 1"),
    "window unread": lambda t: t.withColumn("n", F.expr("row_number() OVER (PARTITION BY k ORDER BY id)")), "window without order": lambda t: t.withColumn("n", F.expr("count(*) OVER (PARTITION BY k)")).where("n > 1"),
    "join": lambda t: t.join(t.sparkSession.range(7).withColumnRenamed("id", "k"), "k"), "sorted": lambda t: t.orderBy("id"), "sorted with ties": lambda t: t.orderBy("k"),
}
AFTER = {"first": ASKED["first"], "first of groups": ASKED["first of groups"], "list": ASKED["list"], "lists": ASKED["lists"]}


def answers():
    s = session()
    for form in ("parquet", "delta"):
        for i, (name, (make, *files)) in enumerate(tables(s, form).items()):
            own = f"{form}_{i}"; make(own)
            for ask, f in (ASKED | SURE).items():
                mark = "!" if files[CORES == "1"] > 1 and ask in ASKED else ""
                try: said = hashlib.sha256(repr(f(s.table(own))).encode()).hexdigest()[:16]
                except Exception as e: said = "ERROR " + " ".join(str(e).split())[:200]
                yield f"{mark}{CORES} {form} {name}: {ask}", said
    for name, files in (("parquet_2", 10), ("parquet_4", 1)):
        for step, go in STEPS.items():
            for ask, f in AFTER.items():
                try: said = hashlib.sha256(repr(f(go(s.table(name)))).encode()).hexdigest()[:16]
                except Exception as e: said = "ERROR " + " ".join(str(e).split())[:200]
                yield f"{'!' if files > 1 and CORES == '10' else ''}{CORES} {'several files' if files > 1 else 'one file'}, {step}: {ask}", said


def main():
    kept = [l.rstrip("\n").split(" = ") for l in open(KEPT)] if os.path.exists(KEPT) else []
    if RECORD:
        got = list(answers())
        with open(KEPT, "w") as f: f.writelines(f"{k} = {v}\n" for k, v in [x for x in kept if x[0].lstrip("!").split()[0] != CORES] + got)
        return 0
    from refusal import is_refusal
    want, wrong, refused, asked, plain, missed = {k: v for k, v in kept if k.lstrip("!").split()[0] == CORES}, 0, 0, 0, set(), 0
    for name, said in answers():
        asked += 1
        if LARGE and " groups: " in name and name.split(": ")[1] in AFTER | {"listagg": 0} and not is_refusal(said): missed += said != want.get(name); continue
        if name[0] == "!" and name.split(" ", 1)[1].startswith(MISSED):
            if is_refusal(said): wrong += 1; print("WRONG no longer missed:", name)
            else: missed += said != want.get(name)
            continue
        if said == want.get(name): continue
        if (name[0] == "!" or name.endswith(PIECES) or LARGE and " groups: " in name and name.split(": ")[1] in ASKED) and is_refusal(said): refused += 1; continue
        if name in PLAIN and not is_refusal(said): plain.add(name); continue
        wrong += 1; print(f"WRONG {name}\n  Spark {want.get(name)}\n  ours  {said}")
    if asked != len(want): wrong += 1; print(f"WRONG {asked} questions, and {len(want)} answers")
    print(f"stored: {asked} answers with {CORES} cores, {refused} refused since a table has several files, {len(plain)} plain rows in another order, {missed} with another first row after steps that are not followed, {wrong} wrong")
    return 1 if wrong else 0


if __name__ == "__main__": sys.exit(main())
