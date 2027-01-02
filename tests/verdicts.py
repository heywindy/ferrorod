"""Whether an order is open hangs on the question and on what it reads, and on nothing else: not on what was asked before, in which turn, or whether a view was worked out already.

usage: ferrorod run python tests/verdicts.py [CORES] [PARTITIONS] [-v] [--print]

Each question is asked alone, over views that were just made. Then all are asked again in the other turn over views that stay, and over new views after much else has happened in the
session. The answers have to be the same, and so has what is refused. With two cores a small table is in two files and its order is open: what a window or the reader settles must be
answered then too, and what nothing settles is refused (spec/Inside.lean). --print: what was answered alone, to compare two builds.
"""
import hashlib, os, sys, tempfile

from pyspark.sql import SparkSession, functions as F

ARGS = [a for a in sys.argv[1:] if not a.startswith("-")]
CORES, PARTS = (ARGS + ["1", "1"])[:2] if len(ARGS) != 1 else (ARGS[0], "1")
os.chdir(tempfile.mkdtemp())
s = SparkSession.builder.master(f"local[{CORES}]").config("spark.sql.shuffle.partitions", PARTS).getOrCreate()
LEFT = [("a", "x", "y", 1, 10), ("a", "x", "y", 1, 10), ("a", "y", "y", 2, 20), ("b", "x", "z", 1, 30), ("b", "z", "x", 3, 40), ("c", None, "x", None, 50), ("d", "w", None, 7, 60)]
RIGHT = [("a", " p ", 1), ("a", "", 2), ("b", "q", 3), ("b", "q", 3), ("e", "r", 4), (None, "n", 5)]
JOINS = ["join", "left join", "right join", "full join"]


def small():
    """The sides: rows that are handed over, in files, and groups of both."""
    for name, rows, shape in (("l", LEFT, "k string, a string, b string, n int, v int"), ("r", RIGHT, "k string, x string, w int")):
        d = s.createDataFrame(rows, shape); d.createOrReplaceTempView(name)
        at = os.path.abspath(name)
        if not os.path.exists(at): d.coalesce(1).write.parquet(at)
        s.read.parquet(at).createOrReplaceTempView(f"{name}_file")
        if not s.catalog.tableExists(f"{name}_table"): d.write.saveAsTable(f"{name}_table")
    for f in ("", "_file"): s.sql(f"SELECT k, max(x) x, max(w) w FROM r{f} GROUP BY k").createOrReplaceTempView(f"g{f}")


SOURCES = {}
for how in JOINS:
    for left, right in (("l", "r"), ("l", "g"), ("l_file", "r_file"), ("l", "r_file"), ("l_file", "g_file"), ("l", "g_file"), ("l_table", "r_table")):
        name = f"{how.split()[0] if ' ' in how else 'inner'}_{left}_{right}"
        SOURCES[name] = f"SELECT l.k, l.a, l.b, l.n, l.v, r.x, r.w FROM {left} l {how} {right} r ON l.k = r.k"
SOURCES["plain"], SOURCES["file"] = "SELECT *, a x, n w FROM l", "SELECT *, a x, n w FROM l_file"
SOURCES["table"] = "SELECT *, a x, n w FROM l_table"
SOURCES["left_anti"] = "SELECT l.k, l.a, l.b, l.n, l.v, r.x, r.w FROM l_table l LEFT JOIN r_table r ON l.k = r.k LEFT ANTI JOIN r_table q ON l.v = q.w"
# Three forms that people write, and what reads an order most often.
LAYERS = ["SELECT c.*, min(a) OVER (PARTITION BY k) m FROM {} c", "SELECT c.*, rank() OVER (PARTITION BY k, a ORDER BY n DESC) r FROM {} c",
          "SELECT c.*, size(collect_set(CASE WHEN r = 1 THEN struct(v) END) OVER (PARTITION BY k)) s FROM {} c"]
NUMBERED = "(SELECT *, row_number() OVER (PARTITION BY k, a ORDER BY v, x, w) o FROM {})"
# What these read is known however the rows come: a window tells all rows apart, or the order does not show.
SETTLED = {
    "list by window": f"SELECT k, a, collect_list(CASE WHEN a <> b AND n < 6 THEN x END) l FROM {NUMBERED} WHERE o < 6 GROUP BY k, a",
    "first by window": f"SELECT k, a, first(x) f, last(w) g FROM {NUMBERED} WHERE o < 6 GROUP BY k, a",
    "sizes": "SELECT k, size(collect_list(x)) n, size(collect_set(x)) m, sort_array(collect_list(x)) l, array_contains(collect_list(x), 'q') c, array_min(collect_list(x)) d, min(x) e, count(x) f FROM {} GROUP BY k",
    "sizes over": "SELECT v, size(collect_list(x) OVER (PARTITION BY k)) n, size(collect_set(x) OVER (PARTITION BY k)) m FROM {}",
}
READERS = {
    **SETTLED,
    "list of CASE": "SELECT k, collect_list(CASE WHEN a <> b AND n < 6 THEN a END) l FROM {} GROUP BY k",
    "list of nullif": "SELECT k, collect_list(nullif(trim(x), '')) l FROM {} GROUP BY k",
    "layers": None,
    "first": "SELECT k, first(v) f, last(x) g FROM {} GROUP BY k",
    "rows": "SELECT * FROM {}", "two rows": "SELECT * FROM {} LIMIT 2", "top": "SELECT v, x FROM {} ORDER BY n LIMIT 3",
    "number": "SELECT v, x, row_number() OVER (PARTITION BY k ORDER BY n) r FROM {}",
    "list over": "SELECT v, collect_list(x) OVER (PARTITION BY k) l FROM {}",
    "set": "SELECT k, collect_set(x) l FROM {} GROUP BY k", "sorted": "SELECT k, sort_array(collect_list(x)) l FROM {} GROUP BY k",
}


def views(name): s.sql(SOURCES[name]).createOrReplaceTempView(name)


def asked(reader, source):
    """What came out, or by which rule not."""
    try:
        if reader == "layers":
            under = source
            for i, layer in enumerate(LAYERS):
                s.sql(layer.format(under)).createOrReplaceTempView(f"layer_{i}_{source}"); under = f"layer_{i}_{source}"
            d = s.sql(f"SELECT * FROM (SELECT c.*, row_number() OVER (PARTITION BY k ORDER BY s DESC, v) o FROM {under} c) WHERE o = 1").localCheckpoint()
        else: d = s.sql(READERS[reader].format(source))
        return str(d.collect())
    except Exception as e:
        text = str(e)
        return "refused " + text.split("ferrorod cannot do this yet: ")[1].split(", and there is no recording")[0] if "ferrorod cannot do this yet" in text else "error " + text.splitlines()[0]


def much_else():
    """What a long suite leaves: settings that came and went, views that were worked out in other ways, tables, cache() and checkpoints."""
    for k, v in (("spark.sql.shuffle.partitions", "7"), ("spark.sql.autoBroadcastJoinThreshold", "-1"), ("spark.sql.ansi.enabled", "false"), ("spark.sql.session.timeZone", "Asia/Tokyo")):
        before = s.conf.get(k); s.conf.set(k, v)
        for name in SOURCES: s.table(name).groupBy("k").count().collect()
        s.conf.set(k, before)
    for name in SOURCES:
        s.table(name).count(); s.table(name).select("v").collect(); s.sql(f"SELECT DISTINCT k FROM {name}").collect(); s.table(name).orderBy("v").collect()
        d = s.table(name).where("v > 15").cache(); d.count(); d.unpersist()
    for i in range(30):
        s.range(100).selectExpr("id", f"id % {i + 2} k").createOrReplaceTempView(f"other_{i}"); s.sql(f"SELECT k, collect_list(id) FROM other_{i} GROUP BY k").collect()
    s.range(200000).selectExpr("id % 977 k", "id").groupBy("k").agg(F.collect_list("id")).count()
    s.createDataFrame(LEFT, "k string, a string, b string, n int, v int").write.mode("overwrite").saveAsTable("kept"); s.table("kept").collect()
    s.udf.register("same", lambda x: x, "string"); s.sql("SELECT same(k) FROM l").collect()


def main():
    questions, bad = [(r, name) for name in SOURCES for r in READERS], 0
    alone = {}
    for q in questions: small(); views(q[1]); alone[q] = asked(*q)
    if "--print" in sys.argv:
        for (r, n), a in alone.items(): print("Q", r.replace(" ", "_"), n, a if a.startswith(("refused", "error")) else hashlib.md5(a.encode()).hexdigest()[:12])
        return 0

    def again(what, line):
        nonlocal bad
        for q in line:
            now = asked(*q)
            if now == alone[q]: continue
            bad += 1
            if bad <= 20 or "-v" in sys.argv: print(f"WRONG {what}: {q}\n   alone {alone[q][:300]}\n   now   {now[:300]}", flush=True)
    small()
    for name in SOURCES: views(name)
    again("in the other turn, over views that stay", questions[::-1])
    much_else(); small()
    for name in SOURCES: views(name)
    again("over new views after much else", questions)
    for (r, name), a in alone.items():
        if r in SETTLED and a.startswith(("refused", "error")): bad += 1; print(f"WRONG settled, and not answered: {r}, {name}: {a[:300]}")
    refused = sum(a.startswith("refused") for a in alone.values())
    print(f"verdicts: {len(questions)} questions in 3 ways with {CORES} cores and {PARTS} partitions, {refused} refused, {bad} wrong")
    return 1 if bad else 0


if __name__ == "__main__": sys.exit(main())
