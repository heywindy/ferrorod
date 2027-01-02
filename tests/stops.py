"""Which rows an error stops: joins, windows, LIMIT, cache() and queries in WHERE over a column that fails in one row, with that row kept, sent away or never met.
The answers are those of Spark 4.0.1. An error that Spark raises and ferrorod does not is the worst that can happen here: `raise_error` is a guard.

usage: ferrorod run python tests/stops.py [-v]      or, with a real Spark, python tests/stops.py --fresh
"""
import hashlib, json, os, sys
from collections import Counter
from pyspark.sql import SparkSession, Window, functions as F

KEPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "spark_stops.json")
KNOWN = {
    # SQL: the hints BROADCAST and MERGE are not read.
    ("missed", "local rows"): 2, ("missed", "part rows"): 2,
    # DISTINCT, set operations and explode are worked out before the filter above them.
    ("raised", "dist"): 28, ("raised", "exc"): 29, ("raised", "gen"): 36, ("raised", "inter"): 29, ("raised", "unid"): 29,
    # A list that turns out to be empty, beside a join, above a view with the condition that fails, and as a single value: Spark sees that first and asks nothing else.
    ("raised", "exists (select 1 from lazy where k = id)"): 4, ("raised", "exists (select 1 from lazy)"): 1, ("raised", "id in (select k from lazy)"): 4, ("raised", "not exists (select 1 from u)"): 1, ("raised", "nu"): 2,
    # Hints and commands that are refused, and joins where the size of a side is not known.
    ("refused", "cache"): 2, ("refused", "exp cast"): 2, ("refused", "exp rows"): 5, ("refused", "shuf"): 43,
    # Rows that Spark sends away earlier.
    ("raised", "big groups"): 1, ("raised", "deep rows"): 2, ("raised", "few groups"): 1, ("raised", "grp"): 1, ("raised", "grpkey"): 3, ("raised", "id = (select max(k) from u)"): 1, ("raised", "none groups"): 1, ("raised", "none wins"): 1, ("raised", "ordlim"): 2, ("raised", "two"): 3, ("raised", "two groups"): 1, ("raised", "wide rows"): 2,
}
s = SparkSession.builder.getOrCreate()
got = []


def ask(group, q, f=None):
    try: r = str(sorted(tuple(map(str, x)) for x in (f() if f else s.sql(q).collect()))[:3])
    except Exception as e: r = "STOPS" if "too " in str(e) or "CAST_INVALID" in str(e) else "REFUSED" if "UNSUPPORTED_FEATURE" in str(e) else str(e)[:60].replace("\n", " ")
    got.append((group, q, r))


def view(name, q, keep=False):
    d = s.sql(q); (d.localCheckpoint() if keep else d).createOrReplaceTempView(name); return s.table(name)


def joins():
    """Which side of a join is worked out whole."""
    view("t", "select id, id % 5 g, cast(id as string) t from range(40)", True)
    view("two", "select 7L k, 40L n union all select 8L, 41L", True)
    view("none", "select id k, g n from t where id < 0", True)
    view("few", "select id k, g n from t where id < 9"); view("part", "select id k, g n from t where g = 1"); view("big", "select id k, g n, t, t u from t where id <> 39", True)
    view("wide", "select id k, g n, t a, t b, t c1, t d from t")
    view("local", "select * from values (7L, 1L), (8L, 2L) as x(k, n)")
    view("deep", "select k + 0 k, n from few"); view("sums", "select k, count(*) n from few group by k"); view("lim", "select k, n from few order by k limit 20")
    view("rows", "select id, g, case when id = 39 then raise_error('too bad') else id end c from t")
    view("groups", "select id, max(g) g, case when id = 39 then raise_error('too bad') else count(*) end c from t group by id")
    view("wins", "select id, g, case when id = 39 and row_number() over (partition by g order by id) > 0 then raise_error('too bad') else id end c from t")
    view("lits", "select id, g, case when id = 39 then raise_error('too bad') else id end c from (select * from values (7L, 1L), (39L, 1L) as x(id, g))")
    for a in ("two", "none", "few", "part", "big", "wide", "local", "deep", "sums", "lim"):
        for b in ("rows",) if a not in ("two", "few", "big", "none") else ("rows", "groups", "wins", "lits"):
            for how in ("join", "left join", "left semi join", "left anti join"):
                ask(f"{a} {b}", f"select a.k, {'a.n' if 'semi' in how or 'anti' in how else 'b.c'} from {a} a {how} {b} b on a.k = b.id")
            for how in ("join", "right join"): ask(f"{a} {b}", f"select a.k, b.c from {b} b {how} {a} a on a.k = b.id")
            ask(f"{a} {b}", f"select a.k from {a} a left join {b} b on a.k = b.id"); ask(f"{a} {b}", f"select a.k, b.g from {a} a left join {b} b on a.k = b.id")
            ask(f"{a} {b}", f"select * from {a} a join {b} b on a.k = b.id"); ask(f"{a} {b}", f"select * from {b} b join {a} a on a.k = b.id")
            for how in ("cross join", "left join", "join"):
                on = "" if how == "cross join" else "on a.k > b.id"
                ask(f"{a} {b}", f"select a.k, b.c from {a} a {how} {b} b {on}" + (" where b.id < 3" if how == "cross join" else ""))
            ask(f"{a} {b}", f"select a.k, b.c from {b} b join {a} a on a.k > b.id"); ask(f"{a} {b}", f"select a.k, b.c from {a} a left semi join {b} b on a.k = b.id and b.c > 0".replace("b.c from", "a.n from"))
            ask(f"{a} {b}", f"select a.k, b.c from {a} a join {b} b on a.k = b.id where a.k < 9"); ask(f"{a} {b}", f"select a.k, b.c from {a} a left join {b} b on a.k = b.id where a.k < 9")
            ask(f"{a} {b}", f"select /*+ broadcast(a) */ a.k, b.c from {a} a join {b} b on a.k = b.id"); ask(f"{a} {b}", f"select /*+ broadcast(b) */ a.k, b.c from {a} a join {b} b on a.k = b.id")
            ask(f"{a} {b}", f"select /*+ merge(b) */ a.k, b.c from {a} a join {b} b on a.k = b.id")
        if a in ("two", "few", "big", "none"):
            ask(f"{a} {b}", f"select a.k, b.c from {a} a cross join rows b"); ask(f"{a} {b}", f"select a.k, b.c from rows b cross join {a} a"); ask(f"{a} {b}", f"select count(*) from {a} a join rows b on a.k = b.id"); ask(f"{a} {b}", f"select sum(b.c) from {a} a join rows b on a.k = b.id")
            ask(f"{a} {b}", f"{a} using", lambda: s.table(a).withColumnRenamed("k", "id").join(s.table("rows"), "id", "left").select("id", "c").collect())
            ask(f"{a} {b}", f"{a} using inner", lambda: s.table(a).withColumnRenamed("k", "id").join(s.table("rows"), "id").select("id", "c").collect())
            ask(f"{a} {b}", f"{a} hint", lambda: (lambda r, x: x.join(F.broadcast(r), x.k == r.id).select("k", "c").collect())(s.table("rows"), s.table(a)))


def frames():
    """The same with DataFrames, for every kind of join."""
    t = view("t", "select id, id % 5 g, cast(id as string) t from range(40)", True)
    part = view("part", "select id k, g n from t where g = 1"); local = s.createDataFrame([(7, 1), (8, 2)], "k long, n long"); none = part.where("k < 0").localCheckpoint(); sums = part.groupBy("k").count(); uni = part.union(local); inner = part.join(local.withColumnRenamed("k", "j"), part.k == F.col("j"), "left").select("k", "n" if False else "j")
    rows = t.withColumn("c", F.when(F.col("id") == 39, F.raise_error(F.lit("too bad"))).otherwise(F.col("id"))); rows = rows.select("id", "g", "c")
    cast = t.select("id", "g", F.when(F.col("id") < 39, F.col("t")).otherwise("x").cast("long").alias("c")); wins = rows.withColumn("r", F.row_number().over(Window.partitionBy("g").orderBy("id")))
    L = dict(part=part, local=local, none=none, sums=sums, uni=uni, inner=inner, given=s.createDataFrame([(7, 1, 2)], "k long, n long, m long"), lim=part.limit(5), dist=part.select("k").distinct(), exp=part.select(F.explode(F.array("k")).alias("k")), pos=part.withColumn("m", F.col("k") * 2).withColumnRenamed("n", "z"))
    for a, x in L.items():
        for b, y in dict(rows=rows, cast=cast, wins=wins).items():
            for how in ("inner", "left", "right", "full", "left_semi", "left_anti"):
                J = x.join(y, x.k == y.id, how); semi = how[:5] == "left_"
                ask(f"{a} {b}", f"{a} {b} {how} all", lambda: J.collect())
                if b == "rows" or how == "left":
                    ask(f"{a} {b}", f"{a} {b} {how} key", lambda: J.select("k").collect()); ask(f"{a} {b}", f"{a} {b} {how} count", lambda: [[J.count()]])
                    ask(f"{a} {b}", f"{a} {b} {how} group", lambda: J.groupBy("k").count().collect()); ask(f"{a} {b}", f"{a} {b} {how} order", lambda: J.orderBy("k").collect())
                    ask(f"{a} {b}", f"{a} {b} {how} less", lambda: J.where("k < 9").collect())
                    if not semi: ask(f"{a} {b}", f"{a} {b} {how} c", lambda: J.select("k", "c").collect()); ask(f"{a} {b}", f"{a} {b} {how} drop", lambda: J.drop("c").collect()); ask(f"{a} {b}", f"{a} {b} {how} sum", lambda: J.agg(F.sum("c")).collect()); ask(f"{a} {b}", f"{a} {b} {how} known", lambda: J.where("c > 0").select("k").collect())
            ask(f"{a} {b}", f"{a} {b} sent", lambda: x.join(F.broadcast(y), x.k == y.id).collect()); ask(f"{a} {b}", f"{a} {b} sent left", lambda: F.broadcast(x).join(y, x.k == y.id).collect()); ask(f"{a} {b}", f"{a} {b} sent key", lambda: x.join(F.broadcast(y), x.k == y.id).select("k").collect())
            ask(f"{a} {b}", f"{a} {b} merge", lambda: x.join(y.hint("merge"), x.k == y.id).collect()); ask(f"{a} {b}", f"{a} {b} cross", lambda: x.crossJoin(y).where("id < 3").collect()); ask(f"{a} {b}", f"{a} {b} less", lambda: x.join(y, x.k > y.id).collect())
        ask(f"{a} {b}", f"{a} using", lambda: x.withColumnRenamed("k", "id").join(rows, "id", "left").collect()); ask(f"{a} {b}", f"{a} two joins", lambda: x.join(t.select(F.col("id").alias("i"), "t"), x.k == F.col("i")).join(rows, F.col("i") == rows.id, "left").select("k", "c").collect())


def steps():
    """A filter above a window, LIMIT, DISTINCT, a union and the like."""
    view("t", "select id, id % 5 g from range(40)", True)
    view("rows", "select id, g, case when id = 3 then raise_error('too bad') else id end c from t")
    view("u", "select id k from t where id > 30")
    B = {"win": "select id, g, c, row_number() over (partition by g order by id desc) r from rows", "sum": "select id, g, c, sum(id) over (partition by g) r from rows", "lag": "select id, g, c, lag(id) over (order by id) r from rows",
     "ord": "select id, g, c, 1 r from rows order by id desc", "ordlim": "select id, g, c, 1 r from rows order by id desc limit 20", "lim": "select id, g, c, 1 r from rows limit 30", "dist": "select distinct id, g, c, 1 r from rows", "grp": "select id, g, max(c) c, 1 r from rows group by id, g", "grpkey": "select id, c, 1 r, count(*) g from rows group by id, c", "uni": "select id, g, c, 1 r from rows union all select id, g, id, 2 from t", "unid": "select id, g, c, 1 r from rows union select id, g, id, 2 from t",
     "shuf": "select /*+ repartition(3) */ id, g, c, 1 r from rows", "gen": "select id, g, c, r from rows lateral view explode(array(1, 2)) as r", "inter": "select id, g, c, 1 r from rows intersect select id, g, id, 1 from t", "exc": "select id, g, c, 1 r from rows except select id, g, id, 1 from t where id = 9", "join": "select id, g, c, 1 r from rows join u on id = k", "semi": "select id, g, c, 1 r from rows where id in (select k from u)", "two": "select id, g, c, row_number() over (order by g, id desc) r from (select id, g, c, row_number() over (partition by g order by id desc) z from rows) where z = 1", "plain": "select id, g, c, 1 r from rows"}
    for n, b in B.items():
        for what in ("*", "id", "c", "r", "id, r"):
            for w in ("r = 1", "id > 30", "g > 3", "id > 30 and r = 1", "false", "1 = 1"): ask(n, f"/* {n} */ select {what} from ({b}) where {w}")
            ask(n, f"/* {n} */ select {what} from ({b}) limit 1") if what == "id" else None
        for w in ("r = 1", "id > 30"): ask(n, f"/* {n} */ select count(*) from ({b}) where {w}"); ask(n, f"/* {n} */ select count(c) from ({b}) where {w}"); ask(n, f"/* {n} */ select g, max(c) m from ({b}) where {w} group by g"); ask(n, f"/* {n} */ select x.id, x.c from ({b}) x join u on x.id = u.k where {w}"); ask(n, f"/* {n} */ select x.id, x.r from ({b}) x left semi join u on x.id = u.k where {w}"); ask(n, f"/* {n} */ select id from ({b}) where {w} and c > 0")


def caches():
    """The first who reads a cache makes all of it."""
    view("t", "select id, id % 5 g from range(40)", True)
    def fresh(n):
        s.catalog.clearCache(); view("rows", f"select id, g, case when id = 39 then raise_error('too bad {n}') else id end c from t"); return s.table("rows")
    U = {"select": lambda d: d.select("id").collect(), "where": lambda d: d.where("id < 3").collect(), "count": lambda d: [[d.count()]], "deep": lambda d: d.withColumn("z", F.col("id") + 1).select("z").where("z < 4").collect(), "group": lambda d: d.groupBy("g").count().collect(), "join": lambda d: d.join(s.table("t").select("id"), "id").select("g").distinct().collect(), "view": lambda d: (d.createOrReplaceTempView("x"), s.sql("select id from x where id < 3").collect())[1], "sql": lambda d: s.sql("select id from rows where id < 3").collect(), "again": lambda d: [d.count() and 0 or 0 for _ in ()] or s.table("rows").select("id").where("id < 3").collect(), "union": lambda d: d.select("id").union(s.range(2)).where("id < 1").collect()}
    for n, f in U.items():
        ask("cache", n + " cache", lambda: f(fresh(n).cache())); ask("cache", n + " persist", lambda: f(fresh(n + "p").persist())); ask("cache", n + " plain", lambda: f(fresh(n + "q")))
        def gone():
            d = fresh(n + "u").cache(); d.unpersist(); return f(d)
        ask("cache", n + " unpersist", gone)
        def table(): fresh(n + "t"); s.catalog.cacheTable("rows"); return f(s.table("rows"))
        ask("cache", n + " cacheTable", table)
        def made(): d = fresh(n + "m").select("id", "g", "c").where("id > 1").cache(); return f(d)
        ask("cache", n + " made", made)
    def eager(): fresh("e"); s.sql("cache table rows"); return s.sql("select id from rows where id < 3").collect()
    ask("cache", "sql cache", eager)
    def lazy(): fresh("l"); s.sql("cache lazy table rows"); return s.sql("select id from rows where id < 3").collect()
    ask("cache", "sql lazy", lazy)
    def twice():
        d = fresh("w").cache(); out = []
        for _ in range(3):
            try: d.select("id").where("id < 2").collect(); out.append("ok")
            except Exception: out.append("no")
        return [out]
    ask("cache", "three times", twice)
    def again(text): view("rows", f"select id, g, case when id = 39 then raise_error('too {text}') else id end c from t")
    def first(): return s.sql("select id from rows where id < 2").collect()
    again("a"); s.table("rows").cache(); ask("cache", "same view", first); again("b"); ask("cache", "made again, other text", first)
    ask("cache", "made again, table", lambda: s.table("rows").select("id").where("id < 2").collect()); again("a"); ask("cache", "made again, same text", first)
    s.catalog.clearCache(); again("c"); s.catalog.cacheTable("rows"); again("d"); ask("cache", "cacheTable, made again", first); s.catalog.clearCache()


def lists():
    """WHERE with IN and EXISTS: these are joins, and what else is asked goes below them."""
    view("t", "select id, id % 5 g from range(40)", True)
    view("rows", "select id, g, case when id = 3 then raise_error('too bad') else id end c from t")
    view("u", "select id k from t where id > 30")
    view("nu", "select id k from t where id < 0", True)
    for u in ("u", "nu"):
        for w in (f"id in (select k from {u})", f"id not in (select k from {u} where k is not null)", f"exists (select 1 from {u} where k = id)", f"not exists (select 1 from {u} where k = id)", f"g in (select k from {u} where k = 39)"):
            for x in ("c > 0", "c > 0 and id > 30", "c > 0 and g > 3", "c is not null"):
                ask(u, f"select id from rows where {w} and {x}"); ask(u, f"select id from rows where {x} and {w}"); ask(u, f"select id from (select id, g, c from rows where {w}) where {x}")
            ask(u, f"select id from rows where {w}"); ask(u, f"select id, c from rows where {w}")
        ask(u, f"select id from rows a left semi join {u} b on a.id = b.k where c > 0"); ask(u, f"select id from rows a left anti join {u} b on a.id = b.k where c > 0")
        ask(u, f"select id from rows where c in (select k from {u})"); ask(u, f"select id from rows where c = (select max(k) from {u})"); ask(u, f"select id from rows where id = (select max(k) from {u}) and c > 0")


def queries():
    """More of these, and single values."""
    view("t", "select id, id % 5 g from range(40)", True)
    view("rows", "select id, g, case when id = 3 then raise_error('too bad') else id end c from t")
    view("u", "select id k from t where id > 30")
    view("nu", "select id k from t where id < 0", True)
    view("low", "select id k from t where id < 20")
    view("lazy", "select id k from t where id > 100")
    for w in ("not exists (select 1 from low where k = id)", "id not in (select k from low)", "not (id in (select k from low))", "(id in (select k from u) or g = 4)", "(exists (select 1 from u where k = id) or g = 4)", "id = (select max(k) from u where k = id)", "id = (select max(k) from u)", "(select count(*) from u where k = id) > 0", "id in (select k from lazy)", "exists (select 1 from lazy where k = id)", "exists (select 1 from u)", "exists (select 1 from lazy)", "not exists (select 1 from u)", "id in (select k from u where k > g)", "(id, g) in (select k, k % 5 from u)", "id + 0 in (select k from u)", "case when id in (select k from u) then true else false end"):
        for x in ("c > 0", "c is not null", "raise_error('too big') is null"):
            if x[:2] != "ra" or "u" in w: ask(w, f"select id from rows where {w} and {x}"); ask(w, f"select id from rows where {x} and {w}")
            ask(w, f"select id from (select id, g, c from rows where {w}) where {x}"); ask(w, f"select id from (select id, g, c from rows where {x}) where {w}")
        ask(w, f"select id from rows where {w} and id > 20 and c > 0"); ask(w, f"select id from rows where {w} and c > 0 and id > 20"); ask(w, f"select g, max(c) from rows where {w} and c > 0 group by g")
        ask(w, f"select r.id from rows r join u on r.id = u.k where {w.replace('= id)', '= r.id)')} and c > 0"); ask(w, f"select id from (select distinct id, g, c from rows where {w}) where c > 0"); ask(w, f"select id from (select id, g, c from rows where {w} limit 50) where c > 0")


def main():
    for f in (joins, frames, steps, caches, lists, queries): f()
    mark = hashlib.sha256(json.dumps([q for _, q, _ in got]).encode()).hexdigest()[:16]
    if "--fresh" in sys.argv:
        answers = sorted({r for _, _, r in got}); at = {a: k for k, a in enumerate(answers)}
        json.dump({"questions": mark, "answers": answers, "of": [at[r] for _, _, r in got]}, open(KEPT, "w"), separators=(",", ":"))
        return print("stops: %d answers of Spark kept" % len(got))
    kept = json.load(open(KEPT))
    if kept["questions"] != mark: sys.exit("stops: other questions than those that Spark was asked")
    told, counts = [], Counter()
    for (group, q, r), i in zip(got, kept["of"]):
        want = kept["answers"][i]
        if r == want: continue
        how = "refused" if r == "REFUSED" else "missed" if want == "STOPS" else "raised" if r == "STOPS" else "wrong"
        counts[how, group] += 1; told.append((how, group, q, want, r))
    wrong = 0
    for k in sorted(set(counts) | set(KNOWN)):
        if counts[k] == KNOWN.get(k, 0): continue
        wrong += 1; print("WRONG  ", *k, "-", counts[k], "differ, known are", KNOWN.get(k, 0))
        for how, group, q, want, r in told:
            if (how, group) == k: print("    %s\n        Spark %s\n        ours  %s" % (q, want, r))
    if "-v" in sys.argv: print(json.dumps([[*k, n] for k, n in sorted(counts.items())]))
    of = Counter(how for how, _, _, _, _ in told)
    print("stops: %d questions, %d missed, %d raised and %d refused as is known, %d wrong" % (len(got), of["missed"], of["raised"], of["refused"], wrong))
    if wrong: sys.exit(1)


main()
