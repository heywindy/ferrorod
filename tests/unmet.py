"""Conditions on one side of a join that fail for a row without a match: whether Spark looks at it, for every kind of join, tables in memory and in files, and sides that are empty by the plan or only when it runs. And the order of rows
after a join of tables in memory that such a condition made smaller, and of groups over others.

usage: unmet.py ours     `ferrorod run python unmet.py ours` holds the answers against unmet.json
       unmet.py told     the same with FERROROD_TIES_FAIL=1: what is not the answer of Spark is refused or an error, and nothing else
       unmet.py spark    with a real Spark 4.0: writes its answers there

An entry is a question and the answer of Spark. Where a third part stands, ferrorod answers that, and docs/differences.md says why."""
import json, os, re, sys, tempfile
from pyspark.sql import SparkSession

BOOK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "unmet.json")
TABLES = {"good": "(1, 1), (2, 2), (3, 5)", "lone": "(1, 1), (2, 2), (9, 0)", "null": "(1, 1), (2, 2), (NULL, 0)", "met": "(1, 1), (2, 2), (3, 0)", "late": "(1, 1), (2, 2), (0, 7)", "nul": "(1, NULL), (2, NULL), (3, NULL)", "none": "(1, 1)"}
REFUSED = ["UNSUPPORTED_FEATURE", "UNSUPPORTED_FEATURE."]
TEXTS = {"txt": "('1'), ('3'), ('z')", "txt2": "('1'), ('3')"}


def answer(s, q):
    try: return str(s.sql(q).collect()[0][0])
    except Exception as e: return (re.search(r"[A-Z][A-Z_]{5,}[A-Z.]*", str(e)) or [str(e)[:80]])[0]


if __name__ == "__main__":
    folder = tempfile.mkdtemp()
    s = SparkSession.builder.master("local[10]").config("spark.sql.warehouse.dir", folder + "/w").config("spark.ui.enabled", "false").getOrCreate()
    for n, rows in TABLES.items(): s.sql(f"CREATE OR REPLACE TEMPORARY VIEW {n} AS SELECT CAST(k AS INT) k, CAST(v AS INT) v FROM VALUES {rows} t(k, v) {'WHERE false' if n == 'none' else ''}")
    for n, rows in TEXTS.items(): s.sql(f"CREATE OR REPLACE TEMPORARY VIEW {n} AS SELECT * FROM VALUES {rows} t(s)")
    for n in [*TABLES, *TEXTS]: s.table(n).coalesce(1).write.parquet(f"{folder}/{n}"); s.read.parquet(f"{folder}/{n}").createOrReplaceTempView(f"{n}_f")
    one_side = "SELECT a.k, a.v, b.v w FROM lone%s a %s good%s b ON a.k = b.k AND 10 / a.v > 2"
    for n, kind in (("vi", "JOIN"), ("vj", "LEFT JOIN")):
        for f in ("", "_f"): s.sql(f"CREATE OR REPLACE TEMPORARY VIEW {n}{f} AS {one_side % (f, kind, f)}")
    for n, rows in (("la", [(i % 7, i) for i in range(40)]), ("lb", [(i % 5, i * 3) for i in range(30)])): s.sql(f"CREATE OR REPLACE TEMPORARY VIEW {n} AS SELECT * FROM VALUES {', '.join(map(str, rows))} t(k, {'v' if n == 'la' else 'w'})")
    s.sql(f"CREATE OR REPLACE TEMPORARY VIEW lc AS SELECT * FROM VALUES {', '.join(f'({int(i ** 0.5)}, {i})' for i in range(80))} t(k, v)")
    s.range(20).selectExpr("CAST(id AS INT) k", "CAST(id AS INT) v").createOrReplaceTempView("many")
    book = json.load(open(BOOK))
    if sys.argv[1] == "spark":
        with open(BOOK, "w") as f: f.write("[\n" + ",\n".join(json.dumps([e[0], answer(s, e[0]), *e[2:]]) for e in book) + "\n]\n")
        sys.exit()
    bad = 0
    for q, *want in book:
        # Of a large table nobody writes down where each row is (docs/paths.md), and the report says so: `told` looks at that.
        if sys.argv[1] == "ours" and os.environ.get("FERROROD_PATHS") == "large" and "(string(collect_list(" in q: continue
        got = answer(s, q)
        # An error that Spark does not have is seen without a report.
        if got == want[-1] and (sys.argv[1] == "ours" or got == want[0] or got == "DIVIDE_BY_ZERO"): continue
        if sys.argv[1] == "told" and got in REFUSED: continue
        bad += 1; print("WRONG  ", q, "\n    spark:   ", want[0], "\n    ferrorod:", got)
    print(f"{len(book)} questions with a row without a match or an order after it, {sum(len(e) > 2 for e in book)} of them known to differ, {bad} wrong")
    sys.exit(1 if bad else 0)
