"""0.0 and -0.0 in conditions: where Spark asks with the one or the other, and where a file is not read as it has only the other one.

usage: zeros.py ours     `ferrorod run python zeros.py ours` holds the answers against zeros.json
       zeros.py spark    with a real Spark 4.0: writes its answers there

An entry is a question and the answer of Spark. Where a third part stands, ferrorod may refuse: it
would not get these right for every plan."""
import json, os, re, sys, tempfile
from pyspark.sql import SparkSession, functions as F

BOOK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "zeros.json")
MINUS, PLUS = "(-0.0D, 0.0D, 1), (-0.0D, -0.0D, 2)", "(0.0D, -0.0D, 3), (0.0D, 0.0D, 4), (0.0D, 3.0D, 5)"
REST = "(3.0D, 3.0D, 6), (-2.0D, 1.0D, 7), (NULL, 0.0D, 8)"


def answer(s, q):
    try: return str([tuple(r) for r in s.sql(q).collect()])
    except Exception as e: return (re.search(r"[A-Z][A-Z_]{5,}[A-Z.]*", str(e)) or [str(e)[:80]])[0]


def joined_both_ways(s, folder):
    """A join that a DataFrame makes goes another way than one in SQL where the tables rest in files. Gives those where the two do not say the same."""
    for name, rows in {"jm": [(1, -0.0), (2, 1.0)], "jp": [(1, 0.0), (2, 1.0)], "jb": [(1, 0.0), (2, -0.0), (3, 1.0)]}.items():
        s.createDataFrame(rows, "k int, f double").coalesce(1).write.parquet(f"{folder}/{name}"); s.read.parquet(f"{folder}/{name}").createOrReplaceTempView(name)
    def said(make):
        try: return sorted(r[0] for r in make().collect())
        except Exception as e: return (re.search(r"[A-Z][A-Z_]{5,}", str(e)) or [str(e)[:80]])[0]
    for a, b in ((a, b) for a in ("jm", "jp", "jb") for b in ("jm", "jp", "jb")):
        for how, kind in (("inner", "JOIN"), ("left", "LEFT JOIN"), ("left_semi", "LEFT SEMI JOIN")):
            for on in ("a.f = b.f AND a.f = 0", "a.f = b.f AND CAST(a.f AS STRING) <> '-0.0'", "a.f = b.f AND CAST(b.f AS STRING) <> '-0.0'"):
                q = f"SELECT a.k FROM {a} a {kind} {b} b ON {on}"
                sql, df = said(lambda: s.sql(q)), said(lambda: s.table(a).alias("a").join(s.table(b).alias("b"), F.expr(on), how).select("a.k"))
                if sql != df: yield q, sql, df


if __name__ == "__main__":
    folder = tempfile.mkdtemp()
    s = SparkSession.builder.master("local[4]").config("spark.sql.warehouse.dir", folder + "/w").config("spark.ui.enabled", "false").getOrCreate()
    for name, rows in (("m", f"{MINUS}, {PLUS}, {REST}"), ("minus", f"{MINUS}, {REST}"), ("plus", f"{PLUS}, {REST}")): s.sql(f"CREATE OR REPLACE TEMPORARY VIEW {name} AS SELECT * FROM VALUES {rows} t(f, g, k)")
    s.table("m").coalesce(1).write.parquet(folder + "/one")
    s.table("minus").coalesce(1).write.parquet(folder + "/two")
    s.table("plus").coalesce(1).write.mode("append").parquet(folder + "/two")
    for name in ("one", "two"): s.read.parquet(f"{folder}/{name}").createOrReplaceTempView(name)
    s.range(8).selectExpr("CASE WHEN id < 2 THEN -0.0D WHEN id < 5 THEN 0.0D WHEN id = 5 THEN 3.0D WHEN id = 6 THEN -2.0D END f",
                          "CASE WHEN id IN (1, 2) THEN -0.0D WHEN id IN (4, 5) THEN 3.0D WHEN id = 6 THEN 1.0D ELSE 0.0D END g", "CAST(id + 1 AS INT) k").createOrReplaceTempView("r")
    book = json.load(open(BOOK))
    if sys.argv[1] == "spark":
        with open(BOOK, "w") as f: f.write("[\n" + ",\n".join(json.dumps([e[0], answer(s, e[0]), *e[2:]]) for e in book) + "\n]\n")
        sys.exit()
    bad = 0
    for q, *want in book:
        got = answer(s, q)
        if got not in want: bad += 1; print("WRONG  ", q, "\n    spark:   ", want[0], "\n    ferrorod:", got)
    for q, sql, df in joined_both_ways(s, folder): bad += 1; print("WRONG  ", q, "\n    in SQL:      ", sql, "\n    DataFrame:   ", df)
    print(f"{len(book)} questions about 0.0 and -0.0, {sum(len(e) > 2 for e in book)} of them refused, {bad} wrong")
    sys.exit(1 if bad else 0)
