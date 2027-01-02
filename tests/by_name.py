"""What a name in a DataFrame means after a view of that name was replaced: with a master what it meant when the DataFrame was made, in Spark Connect what it means now.

usage: [SPARK_API_MODE=connect] ferrorod run python tests/by_name.py

The same runs on real Spark. Spark Connect has to be asked without its cache of plans, which gives the older rows for a while once a view is dropped.
"""
import os, sys
from pyspark.sql import SparkSession, functions as F

CONNECT = os.environ.get("SPARK_API_MODE") == "connect"
MAX = "(SELECT max(y) FROM b)"
WAYS = {
    "a query in the text of a filter": lambda s, a: a.filter(f"x < {MAX}"),
    "EXISTS in a text": lambda s, a: a.filter("EXISTS (SELECT 1 FROM b WHERE b.k = a.k)"),
    "a query in a column": lambda s, a: a.withColumn("z", F.expr(MAX)),
    "a query in an aggregate": lambda s, a: a.groupBy("k").agg(F.expr(f"max(x + {MAX})").alias("z")),
    "a table by its name": lambda s, a: a.join(s.table("b"), "k"),
    "a text": lambda s, a: s.sql("SELECT * FROM a JOIN b USING (k)"),
    "a text over a DataFrame": lambda s, a: s.sql(f"SELECT *, {MAX} AS z FROM {{d}}", d=a),
    "a DataFrame as a query": lambda s, a: a.withColumn("z", s.table("b").agg(F.max("y")).scalar()),
    "a group by a name with a dot": lambda s, a: a.alias("u").filter(f"u.x < {MAX}").groupBy("u.k").agg(F.expr("max(u.x) AS z")),
}


def rows(d):
    try: return sorted(map(tuple, d.collect()))
    except Exception as e: return str(e).split("]")[0].strip("[")


def views(s, i):
    s.createDataFrame([(1, i), (2, i + 1)], "k int, x int").createOrReplaceTempView("a")
    s.createDataFrame([(1, 10 * i)], "k int, y int").createOrReplaceTempView("b")


def main():
    b = SparkSession.builder.master("local[1]")
    s = (b if "FERROROD_PROGRAM" in os.environ else b.config("spark.connect.session.planCache.enabled", "false")).getOrCreate()
    bad = 0
    def said(what, got, want):
        nonlocal bad
        if got != want: bad += 1; print("WRONG", what, got, "and not", want)
    for what, make in WAYS.items():
        views(s, 1); first = make(s, s.table("a")); then = rows(first); first.createOrReplaceTempView("made")
        views(s, 5); new = rows(make(s, s.table("a")))
        if then == new: raise SystemExit(f"{what} shows nothing")
        said(what, rows(first), new if CONNECT else then)
        said(f"{what}, a view of it", rows(s.table("made")), then)
        s.catalog.dropTempView("b")
        said(f"{what}, without the view", rows(first), "TABLE_OR_VIEW_NOT_FOUND" if CONNECT else then)
        said(f"{what}, a view of it without the view", rows(s.table("made")), then)
    # Other columns than before are seen too.
    views(s, 1); a = s.table("a"); a.schema
    s.createDataFrame([("t",)], "other string").createOrReplaceTempView("a")
    said("other columns", s.table("a").select("*").columns, ["other"])
    said("other columns, a step over the old DataFrame", a.select("*").columns, ["other"] if CONNECT else ["k", "x"])
    print(f"by_name: {len(WAYS)} ways, as {'Spark Connect' if CONNECT else 'with a master'}, {bad} wrong")
    return min(bad, 1)


if __name__ == "__main__": sys.exit(main())
