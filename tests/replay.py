"""Records once with a real Spark, stops it, and asks everything again in new sessions: each answer must be Spark's own.
usage: replay.py servers.json book-folder [questions.json...]"""
import datetime, decimal, json, os, shutil, signal, sys, time
from pyspark.sql import Window, functions as F
from against_spark import QUESTIONS, SCHEMA, T, answer, ordered, plain, schema, serve


def frames(s):
    """Programs with DataFrames, each a function without arguments."""
    t = lambda: s.createDataFrame(T, SCHEMA)
    day = lambda: s.createDataFrame([(1, datetime.date(2024, 2, 29), decimal.Decimal("1.10"), [1, 2], {"a": 1})], "id int, d date, m decimal(9,2), xs array<int>, kv map<string,int>")

    def view():
        t().createOrReplaceTempView("mine"); a = s.sql("SELECT count(*) AS n FROM mine")
        t().limit(2).createOrReplaceTempView("mine"); return a.union(s.sql("SELECT count(*) AS n FROM mine"))

    def table():
        s.sql("DROP TABLE IF EXISTS kept"); s.sql("CREATE TABLE kept (a INT, b STRING) USING parquet")
        s.sql("INSERT INTO kept VALUES (1, 'x'), (2, 'y')"); return s.table("kept").orderBy("a")

    return {
        "filter": lambda: t().filter(F.col("amount") > 10).select("id", (F.col("amount") * 2).alias("n")).orderBy("id"),
        "group": lambda: t().groupBy("grp").agg(F.sum("amount").alias("s"), F.collect_list("id").alias("ids")).orderBy("grp"),
        "join": lambda: t().alias("a").join(t().alias("b"), F.col("a.grp") == F.col("b.grp")).select("a.id", F.col("b.id").alias("o")).orderBy("id", "o"),
        "window": lambda: t().withColumn("rn", F.row_number().over(Window.partitionBy("grp").orderBy("id"))).orderBy("id"),
        "types": lambda: day().select("*", F.year("d").alias("y"), F.explode("xs").alias("x")),
        "struct": lambda: t().select(F.struct("id", "grp").alias("st"), F.to_json(F.struct("id")).alias("js")).orderBy("id"),
        "nafill": lambda: t().na.fill({"grp": "?", "amount": 0}).dropDuplicates(["grp"]).orderBy("id").select("grp"),
        "pivot": lambda: t().groupBy("ok").pivot("grp", ["a", "b"]).sum("amount").orderBy("ok"),
        "missing": lambda: t().select("nope"),
        "range": lambda: s.range(5).withColumn("sq", F.col("id") * F.col("id")),
        "view": view, "table": table,
        "tables": lambda: s.sql("SHOW TABLES"),
    }


def everything(s, asked):
    out = {}
    s.conf.set("spark.sql.session.timeZone", "UTC")
    for name, make in frames(s).items():
        try:
            df = make(); rows = df.collect()
            out[f"df {name}"] = ("rows", schema(df), [plain(list(r)) for r in rows])
        except Exception as e:
            out[f"df {name}"] = ("error", type(e).__name__, getattr(e, "getErrorClass", lambda: None)() or str(e)[:200])
    s.createDataFrame(T, SCHEMA).createOrReplaceTempView("t")
    for _, q in asked: out[q] = answer(s, q)
    return out


def settled(q, a):
    """An answer as text, with the rows sorted when the query leaves their order open."""
    return json.dumps(a if a[0] != "rows" or q.startswith("df ") or ordered(q) else [a[0], a[1], sorted(a[2], key=str)])


def main():
    servers, book = json.load(open(sys.argv[1])), os.path.abspath(sys.argv[2])
    asked = [["basic", q] for q in QUESTIONS] + [x for f in sys.argv[3:] for x in json.load(open(f))]
    shutil.rmtree(book, ignore_errors=True)
    os.environ["FERROROD_BOOK"] = book
    stop = lambda p: (os.killpg(p.pid, signal.SIGKILL), time.sleep(0.3))
    seconds, alive = {}, []  # The client stops threads that all sessions share when one session is forgotten.

    def run(name, command, port):
        p, s, _ = serve(command, port)
        alive.append(s); at = time.time()
        try: return everything(s, asked)
        finally: seconds[name] = time.time() - at; stop(p)

    real, spark, _ = serve(servers["spark"], 15080)
    try:
        # The tables of the first run must be gone before the second.
        right = everything(spark, asked); spark.sql("DROP TABLE IF EXISTS kept")
        os.environ["FERROROD_SPARK"] = "localhost:15080"
        first = run("record", servers["ours"], 15081)
        # What stays in the folder of a server that was stopped is in the way of the next one.
        spark.sql("DROP TABLE IF EXISTS kept")
    finally: stop(real)
    del os.environ["FERROROD_SPARK"]
    again = run("replay", servers["ours"], 15082)
    # Spark itself refuses QUALIFY, which Databricks has.
    bad, meant = 0, [q for q in right if "QUALIFY" in q]
    for q, r in right.items():
        for name, got in (("record", first), ("replay", again)):
            if q not in meant and settled(q, got[q]) != settled(q, r): bad += 1; print(f"{name}: {q[:110]!r}\n   spark {str(r)[:230]}\n   ours  {str(got[q])[:230]}")
    size = sum(os.path.getsize(os.path.join(book, f)) for f in os.listdir(book))
    print(f"{len(right)} questions, {bad} differences, {len(meant)} meant to differ; recordings: {len(os.listdir(book))} files, {size / 1024:.0f} KB; " + ", ".join(f"{k} {v:.1f} s" for k, v in seconds.items()))


    sys.stdout.flush(); os._exit(bad > 0)  # The client would go on calling servers that are gone.


if __name__ == "__main__": main()
