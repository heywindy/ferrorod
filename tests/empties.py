"""A join of which one side has a row that fails, where Spark may never come to that row: the other side has no rows, or the join is left out as its reader counts no row twice.

usage: empties.py ours     `ferrorod run python empties.py ours` holds the answers against empties.json
       empties.py told     the same with FERROROD_TIES_FAIL=1: what is not the answer of Spark is refused or an error
       empties.py spark    with a real Spark 4.0: asks everything four times in a mixed order, and writes the answers there

Three parts: where each side comes from, by every kind of join; what stands around the join; and joins that are left out. Each question is asked by collect and by count, with adaptive execution and without it.
The book has for each the answer of Spark. Several in a list: Spark gives now this one and now that one. Under "ours" is what ferrorod answers instead, and docs/differences.md says why."""
import json, os, random, re, sys, tempfile
from pyspark.sql import SparkSession, functions as F

BOOK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "empties.json")


def origins(s, V):
    """Tables with rows and without, by where they come from."""
    d = tempfile.mkdtemp()
    rows = [(1, 2), (2, 0), (3, 5), (4, 1)]
    V = lambda n, q: s.sql(f"CREATE OR REPLACE TEMPORARY VIEW {n} AS {q}")
    s.createDataFrame(rows, "k int, g int").createOrReplaceTempView("handed")
    s.createDataFrame(rows, "k int, g int").coalesce(1).write.parquet(d + "/a"); s.read.parquet(d + "/a").createOrReplaceTempView("files")
    V("rows", "SELECT * FROM VALUES (1, 2), (2, 0), (3, 5), (4, 1) t(k, g)")
    s.createDataFrame([], "k int, g int").createOrReplaceTempView("handed_none")
    s.createDataFrame([], "k int, g int").coalesce(1).write.parquet(d + "/e"); s.read.parquet(d + "/e").createOrReplaceTempView("files_none")
    SIDES = ["handed", "files", "rows"]; NONE = ["handed_none", "files_none"]
    for t in SIDES:
        for n, q in (("false", f"SELECT * FROM {t} WHERE false"), ("kept", f"SELECT * FROM {t} WHERE k > 99"), ("limit", f"SELECT * FROM {t} LIMIT 0")): V(f"{t}_{n}", q); NONE.append(f"{t}_{n}")
    V("files_group", "SELECT k, max(g) g FROM files GROUP BY k HAVING max(g) > 99"); V("handed_group", "SELECT k, max(g) g FROM handed GROUP BY k HAVING max(g) > 99")
    V("files_window", "SELECT k, g FROM (SELECT k, g, row_number() OVER (PARTITION BY k ORDER BY g) n FROM files) WHERE n > 9"); NONE += ["files_group", "handed_group", "files_window"]
    return SIDES, NONE


def grid(s, SIDES, NONE):
    KINDS = ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "LEFT SEMI JOIN", "LEFT ANTI JOIN"]
    asks = {}
    for hint, fails, none in [("", f, n) for f in SIDES for n in NONE] + [(h, f, n) for h in ("MERGE", "SHUFFLE_HASH", "BROADCAST") for f in ("files", "rows") for n in ("files_none", "files_kept", "files_group")]:
        for kind in KINDS:
            for left in (True, False):
                a, b = (fails, none) if left else (none, fails)
                bad, item = ("a" if left else "b"), ("b.k" if kind == "RIGHT JOIN" else "a.k")
                for action in ("collect", "count"):
                    for adaptive in ("true", "false"):
                        if hint and (action == "count" or adaptive == "false"): continue
                        asks.setdefault(f"SELECT {'/*+ ' + hint + '(a, b) */ ' if hint else ''}{item} FROM {a} a {kind} {b} b ON a.k = b.k AND 10 / {bad}.g > 2", []).append((action, adaptive))
    return {(q, *how): (lambda q=q: s.sql(q)) for q, all_ in asks.items() for how in all_}


def around(s, V):
    T = s.table
    for f in ("handed", "files"): V(f"{f}_bad", f"SELECT k, 10 / g q FROM {f}")
    for n in ("files_none", "files_kept", "files_false", "handed_none", "handed_kept", "handed_limit", "files_group"): V(f"{n}_u", f"SELECT k, g FROM {n} UNION ALL SELECT k, g FROM {n}")
    EMPTY = ["files_none", "files_kept", "files_false", "files_limit", "files_group", "handed_none", "handed_kept", "handed_false", "handed_limit", "rows_false"]
    asks = {}
    for f in ("handed", "files"):
        for n in EMPTY:
            J = f"FROM {f} a JOIN {n} b ON a.k = b.k AND 10 / a.g > 2"; L = f"FROM {n} a LEFT JOIN {f} b ON a.k = b.k AND 10 / b.g > 2"
            for name, q in {
                "where": f"SELECT a.k FROM {f} a JOIN {n} b ON a.k = b.k WHERE 10 / a.g > 2",
                "where left": f"SELECT a.k FROM {f} a LEFT JOIN {n} b ON a.k = b.k WHERE 10 / a.g > 2",
                "column": f"SELECT a.k, a.q FROM {f}_bad a JOIN {n} b ON a.k = b.k", "column left": f"SELECT a.k, b.q FROM {n} a LEFT JOIN {f}_bad b ON a.k = b.k",
                "column where": f"SELECT a.k FROM {f}_bad a JOIN {n} b ON a.k = b.k WHERE a.q > 2",
                "order": f"SELECT a.k {J} ORDER BY a.k", "order left": f"SELECT a.k {L} ORDER BY a.k", "distinct": f"SELECT DISTINCT a.g {J}", "group": f"SELECT a.g, count(*) {J} GROUP BY a.g", "group left": f"SELECT a.g, count(*) {L} GROUP BY a.g",
                "window": f"SELECT a.k, row_number() OVER (PARTITION BY a.g ORDER BY a.k) {J}", "limit": f"SELECT a.k {J} LIMIT 2",
                "union": f"SELECT a.k {J} UNION ALL SELECT k FROM files", "max": f"SELECT max(a.k) {J}", "max left": f"SELECT max(a.k) {L}", "nested max": f"SELECT max(k) FROM (SELECT a.k, a.g {J}) WHERE g < 9",
                "third": f"SELECT a.k {J} JOIN files c ON c.k = a.k", "exists": f"SELECT k FROM {f} a WHERE 10 / a.g > 2 AND EXISTS (SELECT 1 FROM {n} b WHERE b.k = a.k)", "in": f"SELECT k FROM {f} WHERE 10 / g > 2 AND k IN (SELECT k FROM {n})",
                "not in": f"SELECT k FROM {n} WHERE k NOT IN (SELECT k FROM {f} WHERE 10 / g > 2)", "cross": f"SELECT a.k FROM {f} a CROSS JOIN {n} b WHERE 10 / a.g > 2", "using": f"SELECT k FROM {f} a JOIN {n} b USING (k) WHERE 10 / a.g > 2",
                "no key": f"SELECT a.k FROM {f} a JOIN {n} b ON a.k < b.k AND 10 / a.g > 2"}.items(): asks[f"{name} | {f} {n}"] = (lambda q=q: s.sql(q))
            if n + "_u" in ("files_none_u", "files_kept_u", "files_false_u", "handed_none_u", "handed_kept_u", "handed_limit_u", "files_group_u"): asks[f"none of union | {f} {n}"] = lambda f=f, n=n: s.sql(f"SELECT a.k FROM {f} a JOIN {n}_u b ON a.k = b.k AND 10 / a.g > 2")
            for h in ("merge", "shuffle_hash", "broadcast"): asks[f"hint {h} | {f} {n}"] = lambda f=f, n=n, h=h: T(n).alias("a").join(T(f).hint(h).alias("b"), F.expr("a.k = b.k AND 10 / b.g > 2"), "left").select("a.k")
        asks[f"filter false | {f}"] = lambda f=f: T(f).join(T("files").filter("false").select("k"), "k").filter("10 / g > 2")
        asks[f"filter 1 = 0 | {f}"] = lambda f=f: T(f).join(T("files").filter("1 = 0").select("k"), "k").filter("10 / g > 2")
        asks[f"limit 0 | {f}"] = lambda f=f: T(f).join(T("files").limit(0).select("k"), "k").filter("10 / g > 2")
        asks[f"filter none | {f}"] = lambda f=f: T(f).join(T("files").filter("k > 99").select("k"), "k").filter("10 / g > 2")
        asks[f"filter null | {f}"] = lambda f=f: T(f).join(T("files").filter("k > NULL").select("k"), "k").filter("10 / g > 2")
        asks[f"grouped false | {f}"] = lambda f=f: T(f).join(T("files").filter("false").groupBy("k").count().select("k"), "k").filter("10 / g > 2")
        asks[f"one of false | {f}"] = lambda f=f: T(f).join(s.sql("SELECT max(k) k FROM files WHERE false"), "k").filter("10 / g > 2")
        asks[f"one of false, none left | {f}"] = lambda f=f: T(f).join(s.sql("SELECT * FROM (SELECT count(*) k FROM files WHERE false) WHERE k > 5"), "k").filter("10 / g > 2")
        asks[f"sorted false | {f}"] = lambda f=f: T(f).join(T("files").filter("false").orderBy("g").select("k"), "k").filter("10 / g > 2")
        asks[f"joined false | {f}"] = lambda f=f: T(f).join(T("files").filter("false").join(T("handed").select("k"), "k").select("k"), "k").filter("10 / g > 2")
        asks[f"larger | {f}"] = lambda f=f: s.sql(f"SELECT a.k FROM {f} a RIGHT JOIN (SELECT * FROM files WHERE k = 3 AND g > 9) b ON a.k = b.k AND 10 / a.g > 2")
        asks[f"odd | {f}"] = lambda f=f: s.sql(f"SELECT a.k FROM {f} a RIGHT JOIN (SELECT * FROM files WHERE k % 2 = 7) b ON a.k = b.k AND 10 / a.g > 2")
        asks[f"in range | {f}"] = lambda f=f: s.sql(f"SELECT a.k FROM {f} a RIGHT JOIN (SELECT * FROM files WHERE k > 3 AND g > 9) b ON a.k = b.k AND 10 / a.g > 2")
    return {(q, a, e): make for q, make in asks.items() for a in ("collect", "count") for e in ("true", "false")}


def left_out(s, V):
    for f in ("handed", "files", "rows"): V(f"{f}_one", f"SELECT k, max(g) g FROM {f} GROUP BY k"); V(f"{f}_good", f"SELECT * FROM {f} WHERE g > 0"); V(f"{f}_dist", f"SELECT DISTINCT k, g FROM {f}"); V(f"{f}_q", f"SELECT k, 10 / g q FROM {f}")
    asks = {}
    for x in ("handed", "files", "rows"):
        for y in ("handed", "files", "rows"):
            for side, J in {"left right-fails": f"FROM {x}_good a LEFT JOIN {y} b ON a.k = b.k AND 10 / b.g > 2", "right left-fails": f"FROM {y} b RIGHT JOIN {x}_good a ON a.k = b.k AND 10 / b.g > 2", "left left-fails": f"FROM {x} a LEFT JOIN {y}_good b ON a.k = b.k AND 10 / a.g > 2",
                            "left one": f"FROM {x}_good a LEFT JOIN {y}_one b ON a.k = b.k AND 10 / b.g > 2", "left distinct": f"FROM {x}_good a LEFT JOIN {y}_dist b ON a.k = b.k AND b.g = 0 AND 10 / b.g > 2", "left q": f"FROM {x}_good a LEFT JOIN {y}_q b ON a.k = b.k AND b.q > 2", "left both": f"FROM {x}_good a LEFT JOIN {y} b ON a.k = b.k AND 10 / (a.g + b.g - 2) > 2",
                            "full": f"FROM {x}_good a FULL JOIN {y} b ON a.k = b.k AND 10 / b.g > 2", "left where": f"FROM {x} a LEFT JOIN {y} b ON a.k = b.k AND 10 / b.g > 2 WHERE 10 / a.g > 2"}.items():
                for name, q in {"max": f"SELECT max(a.k) {J}", "count distinct": f"SELECT count(DISTINCT a.k) {J}", "distinct": f"SELECT DISTINCT a.k {J}", "keys": f"SELECT a.k {J} GROUP BY a.k", "sum": f"SELECT sum(a.k) {J}", "count": f"SELECT count(*) {J}", "plain": f"SELECT a.k {J}", "max b": f"SELECT max(b.k) {J}",
                                "max both": f"SELECT max(a.k), max(b.k) {J}", "max filter": f"SELECT max(a.k) FILTER (WHERE a.g > 1) {J}", "nested": f"SELECT max(k) FROM (SELECT a.k, b.g {J})", "nested distinct": f"SELECT count(*) FROM (SELECT DISTINCT a.k {J})", "max order": f"SELECT max(k) FROM (SELECT a.k {J} ORDER BY a.k)", "having": f"SELECT a.k {J} GROUP BY a.k HAVING max(a.g) > 1"}.items():
                    asks[f"{side} | {x} {y} | {name}"] = q
    return {(q, a, "true"): (lambda text=text: s.sql(text)) for q, text in asks.items() for a in ("collect", "count")}


def answer(s, make, action, adaptive):
    s.conf.set("spark.sql.adaptive.enabled", adaptive)
    try: return str(make().count() if action == "count" else sorted(str(tuple(r)) for r in make().collect()))
    except Exception as e: return (re.search(r"DIVIDE_BY_ZERO|[A-Z][A-Z_]{5,}", str(e)) or [str(e)[:60]])[0]


if __name__ == "__main__":
    s = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "4").config("spark.sql.warehouse.dir", tempfile.mkdtemp()).config("spark.ui.enabled", "false").getOrCreate()
    V = lambda n, q: s.sql(f"CREATE OR REPLACE TEMPORARY VIEW {n} AS {q}")
    sides, none = origins(s, V)
    asks = {**grid(s, sides, none), **around(s, V), **left_out(s, V)}
    keys = {k: " | ".join(k) for k in asks}
    if sys.argv[1] == "spark":
        got, line = {k: set() for k in asks}, list(asks)
        for _ in range(4):
            random.shuffle(line)
            for k in line: got[k].add(answer(s, asks[k], *k[1:]))
        book = {"spark": {keys[k]: sorted(v)[0] if len(v) == 1 else sorted(v) for k, v in got.items()}, "ours": json.load(open(BOOK))["ours"] if os.path.exists(BOOK) else {}}
        with open(BOOK, "w") as f: f.write(json.dumps(book, indent=0) + "\n")
        sys.exit()
    book, bad, other = json.load(open(BOOK)), 0, 0
    if sorted(book["spark"]) != sorted(keys.values()): sys.exit("empties.json has other questions: ask Spark")
    for k, make in asks.items():
        want, got = book["spark"][keys[k]], answer(s, make, *k[1:])
        if got == want: continue
        ours = book["ours"].get(keys[k])
        if got == ours and (sys.argv[1] == "ours" or got in ("DIVIDE_BY_ZERO", "UNSUPPORTED_FEATURE") or "/*+" in k[0]): other += 1; continue
        # What is right by chance is told as well.
        if sys.argv[1] == "told" and got == "UNSUPPORTED_FEATURE": other += 1; continue
        bad += 1; print("WRONG  ", *k, "\n    spark:   ", want, "\n    ferrorod:", got)
    print(f"{len(asks)} questions about a failing row that Spark may never come to, {other} of them known to differ, {bad} wrong")
    sys.exit(1 if bad else 0)
