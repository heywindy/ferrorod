"""What a session costs after a long life: what it reads counts, not what it holds, and what nobody can name any more is gone (spec/Holds.lean).

usage: ferrorod run python tests/holds.py [COUNT]

It looks at no clock. `ferrorod.session.holds` counts what the session has, and how many views and old versions the questions have taken out of it.
"""
import gc, os, sys, tempfile
os.chdir(tempfile.mkdtemp())
from pyspark.sql import SparkSession, Window, functions as F

COUNT = int(sys.argv[1]) if len(sys.argv) > 1 else 600
ROWS, SHAPE = [(i % 5, i) for i in range(20)], "k int, v int"
# What the engine keeps of questions that were asked, up to a limit of its own. `taken` only grows.
SPARE = {"taken_bytes", "steps", "trees", "ways", "names", "parts", "taken", "changes", "sums", "looked_at", "given", "given_bytes"}
# What the processes have of the system. The time decides over some of it, as helpers leave when nobody needs them: `given_back` looks at these.
OF_SYSTEM = {"threads", "queues", "files", "worker_threads", "worker_files", "worker_helpers"}
bad = []


def said(ok, what):
    if not ok: bad.append(what); print("WRONG", what, flush=True)


def holds(s): return {k: int(n) for k, n in (x.split("=") for x in s.conf.get("ferrorod.session.holds").split())}


def unlike(a, b): return ", ".join(f"{k} {a.get(k)} -> {b.get(k)}" for k in sorted(a.keys() | b.keys()) if a.get(k) != b.get(k))


def same_costs(s, fresh, when):
    now = costs(s)
    said(now == fresh, f"what a question takes out {when}: {unlike(fresh, now)}")


def rows(d): return sorted(map(tuple, d.collect()))


turn = [0]


def delta_round(s):
    """A table from its birth to its end."""
    turn[0] += 1
    t = f"round_{turn[0]}"
    s.sql(f"CREATE TABLE {t} (a INT, b INT) USING DELTA")
    s.sql(f"INSERT INTO {t} VALUES (1, 2), (3, 4)")
    s.createDataFrame([(1, 5), (7, 8)], "a int, b int").createOrReplaceTempView("changes")
    s.sql(f"MERGE INTO {t} USING changes ON {t}.a = changes.a WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    said(rows(s.table(t)) == [(1, 5), (3, 4), (7, 8)], "rows after MERGE")
    said(s.sql(f"DESCRIBE HISTORY {t}").count() == 3, "history after MERGE")
    said(s.sql(f"SELECT * FROM {t} VERSION AS OF 1").count() == 2, "an old version")
    s.sql(f"DROP TABLE {t}")


def over_a_view(s):
    s.table("base").filter("v > 3").createOrReplaceTempView("narrow")
    said(s.sql("SELECT k, sum(v) FROM narrow GROUP BY k").count() == 5, "a view over a view")


def declared(s):
    s.udf.register("twice", lambda x: 2 * x, "int")
    said(s.sql("SELECT max(twice(v)) FROM base").first()[0] == 38, "a function")


def put(s, path, i): s.range(i, i + 3, 1, 1).write.mode("overwrite").parquet(path); return s.read.parquet(path)


def of_files(s, i=0):
    """Files that are written over while a DataFrame, a view and cache() have them, and a table with a place of its own."""
    path, place = os.path.abspath("files"), os.path.abspath("place")
    d = put(s, path, i); d.columns
    d.filter("id >= 0").createOrReplaceTempView("of_files")
    said(rows(s.table("of_files")) == [(i,), (i + 1,), (i + 2,)], "a view of files")
    d.cache(); said(d.count() == 3, "files that are kept"); d.unpersist()
    s.range(i, i + 2, 1, 1).write.mode("overwrite").option("path", place).saveAsTable("placed")
    s.sql("CREATE OR REPLACE TEMP VIEW over_placed AS SELECT id + 1 id FROM placed")
    said(rows(s.table("over_placed")) == [(i + 1,), (i + 2,)], "a view of a table with a place")


QUESTIONS = {
    "a query": lambda s: said(s.sql("SELECT k, sum(v) FROM base GROUP BY k").count() == 5, "a query"),
    "columns": lambda s: said(s.table("base").select("v").columns == ["v"], "columns"),
    "a view over a view": over_a_view,
    "new rows": lambda s: said(s.createDataFrame(ROWS, SHAPE).count() == 20, "new rows"),
    "a function": declared,
    "a table of Delta": delta_round,
    # Who writes files looks at all views of files: only the disk knows whether two places are one. So here they are only read.
    "files": lambda s: said(rows(s.read.parquet(os.path.abspath("still"))) == rows(s.table("of_still")), "files"),
}


def costs(s):
    """How many views and versions each question takes out. The first time it may have to work something out."""
    out = {}
    for name, ask in QUESTIONS.items():
        ask(s); tries = []
        # Bytes of a plan can look like the number of another DataFrame by chance, and then what that one means is taken out too. That is never less, and another number has other bytes.
        for _ in range(3):
            before = holds(s); ask(s); now = holds(s)
            # When tables rest in files: how many of these it looks at, to find out whether they can go.
            tries.append((now["taken"] - before["taken"], now.get("looked_at", 0) - before.get("looked_at", 0)))
        out[name] = min(x[0] for x in tries)
        if "looked_at" in now: out[name + ", files"] = min(x[1] for x in tries)
    return out


def made(s, i, added=[]):
    d = s.createDataFrame([(i, 1), (i, 2)], SHAPE)
    d.createOrReplaceTempView("same")
    d.createOrReplaceTempView(f"name_{i % 40}")
    s.sql(f"SELECT k, v + {i} v FROM name_{i % 40}").createOrReplaceTempView("upper")
    s.sql(f"CREATE OR REPLACE TEMP VIEW as_text_{i % 7} AS SELECT k, v + 1 v FROM name_{i % 40}")
    c = s.table("upper").localCheckpoint()
    c.createOrReplaceTempView(f"kept_{i % 9}")
    said(s.sql(f"SELECT sum(v) FROM kept_{i % 9}").first()[0] == 3 + 2 * i, "a kept view")
    if i % 20 == 0:
        s.udf.register("short", lambda x, i=i: x + i, "int")
        s.sql("SELECT short(v) FROM upper").collect()
        s.table("upper").cache().count()
        s.table("upper").unpersist()
        # Rows that are kept for one request, to count what a function adds.
        if not os.environ.get("HOLDS_CONNECT"):
            if not added: added.append(s.sparkContext.accumulator(0))
            def counts(x, a=added[0]): a.add(1); return x
            d = s.range(10).select(F.udf(counts, "int")("id").alias("x"))
            d.cache(); d.count(); d.unpersist()
        delta_round(s)
        of_files(s, i)


def ended(s):
    """Takes away whatever `made` has given a name."""
    for name in ["same", "upper", "changes", "narrow", "of_files", "over_placed"] + [f"name_{i}" for i in range(40)] + [f"as_text_{i}" for i in range(7)] + [f"kept_{i}" for i in range(9)]: s.catalog.dropTempView(name)
    s.sql("DROP TEMPORARY FUNCTION IF EXISTS short")
    s.sql("DROP TABLE placed")
    gc.collect()
    s.range(1).collect(); s.sql("SELECT 1").collect(); s.range(1).collect()


def grown(s, keep, files):
    """Much that stays: of each kind that a session can hold."""
    s.sql("CREATE TABLE long_history (a INT, b INT) USING DELTA")
    for i in range(COUNT):
        keep.append(s.sql(f"SELECT k, v + {i} v FROM base").localCheckpoint())
        s.sql(f"SELECT k, v + {i} v FROM base").createOrReplaceTempView(f"view_{i}")
        s.sql(f"CREATE OR REPLACE TEMP VIEW text_{i} AS SELECT k FROM view_{i}")
        keep.append(s.table(f"view_{i}"))
        if i % 4: continue
        d = put(s, os.path.abspath(f"files_{i}"), i); d.columns; d.cache().count(); files.append(d)
        d.createOrReplaceTempView(f"of_files_{i}"); s.table(f"of_files_{i}").count()
        # Each of them has another list of the same place.
        d = put(s, os.path.abspath("one_place"), i); d.columns; files.append(d)
        d.createOrReplaceTempView(f"of_place_{i}"); s.table(f"of_place_{i}").count()
        s.createDataFrame([(i, i)], "a int, b int").write.format("delta").mode("append").saveAsTable("long_history")
        s.createDataFrame(ROWS, SHAPE).write.mode("overwrite").saveAsTable(f"table_{i}")
        s.udf.register(f"function_{i}", lambda x: x, "int")


def same_counts(a, b, what):
    # A server of Connect keeps the lists of its last 16 plans.
    spare = SPARE | ({"lists", "listed_files", "listed_of"} if os.environ.get("HOLDS_CONNECT") else set())
    a, b = ({k: n for k, n in x.items() if k not in spare | OF_SYSTEM} for x in (a, b))
    said(a == b, f"{what}: {unlike(a, b)}")


def large_functions(s, by_steps):
    """Views over views that call functions, whose bodies are large and come again under the same names, while all DataFrames stay.
    Neither their size nor their number may show, once each layer has been replaced: what a question costs hangs on its own plan only, and that is the same
    in each round. `by_steps`: made with the DataFrames of the views, and not with SQL."""
    kept, under, costs, sizes, own = [], [], [], [], holds(s).get("bodies", 0)
    for i in range(24):
        before = holds(s)
        for j in range(4):
            def f(x, j=j, text="x" * (1000 if i < 12 else 100000)): return x + j + len(text) * 0
            s.udf.register(f"large_{j}", f, "int")
        s.createDataFrame([(1, 2)], "a int, b int").createOrReplaceTempView("layer_0")
        for k in range(6):
            if by_steps:
                under.append(s.table(f"layer_{k}"))
                kept.append(under[-1].selectExpr("a", f"large_{k % 4}(b) b"))
            else: kept.append(s.sql(f"SELECT a, large_{k % 4}(b) b FROM layer_{k}"))
            kept[-1].createOrReplaceTempView(f"layer_{k + 1}")
        now = holds(s)
        costs.append(now["taken"] - before["taken"]); sizes.append(now["taken_bytes"] - before["taken_bytes"])
    said(rows(s.table("layer_6")) == [(1, 2 + 0 + 1 + 2 + 3 + 0 + 1)] and rows(kept[5]) == [(1, 9)], "rows of functions over functions")
    said(max(costs[6:]) == min(costs[6:]), f"what is taken out while functions come again: {costs}")
    said(max(sizes[6:]) < min(sizes[6:]) * 1.1, f"the bytes of that, for bodies of 1 KB and 100 KB: {sizes}")
    said(holds(s)["body_bytes"] > 4 * 12 * 100000, f"each body is there for the DataFrames that run it: {holds(s)}")
    kept.clear(); under.clear(); gc.collect()
    for j in range(4): s.sql(f"DROP TEMPORARY FUNCTION large_{j}")
    for k in range(7): s.catalog.dropTempView(f"layer_{k}")
    s.range(1).collect(); s.range(1).collect()
    said(holds(s).get("bodies", 0) == own, f"bodies that nobody can call: {holds(s)}")


def open_files():
    """What the engine has open, where Linux says it: what this process started and is called `beside`."""
    out = []
    for p in os.listdir("/proc") if os.path.isdir("/proc") else []:
        try:
            if not p.isdigit() or b"\0beside\0" not in open(f"/proc/{p}/cmdline", "rb").read() or f"PPid:\t{os.getpid()}\n" not in open(f"/proc/{p}/status").read(): continue
            for f in os.listdir(f"/proc/{p}/fd"): out.append(f"{f} {os.readlink(f'/proc/{p}/fd/{f}')}")
        except OSError: pass
    return sorted(out)


def given_back(s):
    """Many runs of functions, also of some that fail, and files that are written and read: afterwards the processes have as many threads, open files and helpers as before."""
    def twelve(i, bad):
        d = s.createDataFrame([(1, i), (3, i + 1)], "a int, b int")
        d = d.select(*[F.udf(lambda v, k=k: v // 0 if bad and k == 2 else v + k, "int")("b").alias(f"c{k}") for k in range(12)])
        try: said(rows(d)[0] == tuple(i + k for k in range(12)) and not bad, "twelve functions")
        except Exception as e: said(bad and "ZeroDivisionError" in str(e), f"a function that fails: {e}")
    def some(rounds):
        for i in range(rounds):
            twelve(i, i % 3 == 2)
            d = put(s, os.path.abspath("given_back"), i); said(d.groupBy("id").count().count() == 3, "files between functions")
        return {k: n for k, n in holds(s).items() if k in OF_SYSTEM}
    a, b = some(12), some(60)
    # The engine has a thread for each core when it needs them, and no more. Each has a queue from the first time that it waits for the network.
    cores = int(os.environ.get("FERROROD_CORES") or os.cpu_count())
    # A file may be opened once, at a time that nobody knows. One that each run leaves open shows again after as many runs.
    first, then = a.pop("files"), b.pop("files")
    if then > first:
        before, last = open_files(), some(60)["files"]
        new = sorted(set(open_files()) - set(before))
        print(f"files of the engine: {first}, {then} and {last}; it has {before}")
        said(last <= then, f"files of the engine after many runs: {first}, {then} and {last}, new are {new}")
    for what in ("threads", "queues"):
        first, then = a.pop(what), b.pop(what)
        said(then <= max(first, FIRST_THREADS + cores), f"{what} of the engine after many runs: {first} and now {then}, with {FIRST_THREADS} at the start and {cores} cores")
    said(a == b, f"what the processes have after many runs: {a} and now {b}")


def given_rows(s):
    """Rows of the program: they are there for whoever can ask for them, however that one has them, and no longer."""
    def frame(i, n=2000): return s.createDataFrame([(j, f"{i}:{j}") for j in range(n)], "a int, b string")
    def of(i, n=2000): return (n, f"{i}:{n - 1}" if n < 10 else f"{i}:999")
    total = [F.count("*"), F.max("b")]
    frame(0).agg(*total).collect(); one = holds(s)["given_bytes"]
    for i in range(60): said(tuple(frame(i).agg(*total).first()) == of(i), f"rows that come once, {i}")
    now = holds(s)["given_bytes"]
    said(now <= 3 * one, f"rows of 60 DataFrames that are gone: {now} bytes, and {one} of one")
    # The DataFrame is gone, and its rows are asked for through what was made from it.
    frame("view").createOrReplaceTempView("given_view")
    step = frame("step").filter("a >= 0")
    kept = frame("cache").filter("a >= 0").cache()
    s.sql("SELECT a, b FROM given_view WHERE a >= 0").createOrReplaceTempView("given_above")
    s.sql("SELECT * FROM {d}", d=frame("text")).createOrReplaceTempView("given_text")
    both = frame("left").join(frame("right").withColumnRenamed("b", "c"), "a")
    for i in range(60): frame(100 + i).collect()
    for what, d in {"view": s.table("given_view"), "step": step, "cache": kept, "text": s.table("given_text")}.items(): said(tuple(d.agg(*total).first()) == of(what), f"rows through {what}")
    said(tuple(s.table("given_above").agg(*total).first()) == of("view"), "rows through a view over a view")
    said(tuple(both.agg(F.max("b"), F.max("c")).first()) == ("left:999", "right:999"), "rows of both sides of a join")
    # A setting lets views be worked out again from what they were made of.
    s.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
    said(tuple(s.table("given_above").agg(*total).first()) == of("view"), "rows of a view after a setting")
    s.conf.set("spark.sql.session.timeZone", "UTC")
    # The same rows under another schema, a name of a view among the values, and no rows at all.
    said(s.createDataFrame([(1, "given_view")], "a long, b string").collect() == [(1, "given_view")], "a name among the rows")
    said(s.createDataFrame([(1,)], "a int").collect() == s.createDataFrame([(1,)], "z int").collect() and s.createDataFrame([(1,)], "z int").columns == ["z"], "equal rows under two names")
    said(s.createDataFrame([], "a int").collect() == [], "no rows")
    kept.unpersist()
    for v in ("given_view", "given_above", "given_text"): s.catalog.dropTempView(v)


# Nothing here reads the view that had the name before, though its name is there.
ONLY_NAMED = {
    "values": lambda s: s.sql("SELECT * FROM VALUES (12L, 'm') orders(cn, e)"),
    "a column": lambda s: s.sql("SELECT 12 AS orders"),
    "a string": lambda s: s.sql("SELECT 'all orders' x"),
    "a comment": lambda s: s.sql("SELECT /* orders */ 1 x"),
    "WITH": lambda s: s.sql("WITH orders AS (SELECT 1 x) SELECT * FROM orders"),
    "a column of a DataFrame": lambda s: s.createDataFrame([(1,)], "orders int").selectExpr("orders + 1 orders"),
    "a column beside another view": lambda s: s.table("base").selectExpr("k orders"),
}


def only_named(s):
    """Views that are made again and again, as the fixtures of a test file do it."""
    for what, make in ONLY_NAMED.items():
        costs = []
        for _ in range(8):
            make(s).createOrReplaceTempView("orders")
            before = holds(s).get("taken", 0); s.sql("SELECT count(*) FROM orders").collect(); costs.append(holds(s)["taken"] - before)
        now = holds(s)
        said(len(set(costs)) == 1 and "past" not in now and "hidden" not in now, f"a view whose name is only {what}: {costs}, {now}")
        s.catalog.dropTempView("orders")
    # These do, also without the word SELECT and in an expression.
    for what, over in {"TABLE": lambda: s.sql("TABLE orders"), "EXISTS (TABLE …)": lambda: s.range(2).filter("EXISTS (TABLE orders)"), "EXISTS (FROM …)": lambda: s.range(2).filter("EXISTS (FROM orders)"),
                       "WITH of its own name": lambda: s.sql("WITH orders AS (SELECT * FROM orders) SELECT * FROM orders")}.items():
        s.range(2).createOrReplaceTempView("orders")
        over().createOrReplaceTempView("orders")
        said(rows(s.table("orders")) == [(0,), (1,)], f"a view over the one that had its name, {what}")
        s.catalog.dropTempView("orders")


def inside_a_text(s):
    """A query whose rows are kept is known inside another text, whatever the blanks and capitals. Who keeps rows makes all their columns, so 1/0 shows who reads them. As real Spark 4.0 answers."""
    def asked(q):
        try: return rows(s.sql(q))
        except Exception as e: return str(e).split("]")[0] + "]"
    wrong, both = "[DIVIDE_BY_ZERO]", [(1,), (2,)]
    s.createDataFrame([(1, 1), (2, 0)], SHAPE).createOrReplaceTempView("halves")
    texts = [f"SELECT k, 1/v AS bad, {i} AS n FROM halves" for i in range(4)]
    kept = [s.sql(x).cache() for x in texts[:3]]
    inner = [f"SELECT k FROM ({x}) z" for x in texts]
    said([asked(q) for q in inner] == [wrong, wrong, wrong, both], "kept queries inside of texts, and one that nobody keeps")
    said(asked("select  k from (select k,1/v bad,1 n from halves) z") == wrong, "a kept query that is written otherwise")
    kept[1].unpersist()
    said([asked(q) for q in inner] == [wrong, both, wrong, both], "one of them is let go")
    s.sql(texts[3]).createOrReplaceTempView("by_name")
    s.catalog.cacheTable("by_name")
    said(asked(inner[3]) == wrong, "a view that is kept by its name")
    s.catalog.uncacheTable("by_name")
    said(asked(inner[3]) == both, "a view that is kept no more")
    s.createDataFrame([(5, 0)], SHAPE).createOrReplaceTempView("halves")
    said(asked(inner[0]) == [(5,)], "the same text over another view")
    for d in kept: d.unpersist()
    for v in ("halves", "by_name"): s.catalog.dropTempView(v)


IN_IT, MOST = "EXISTS (SELECT 1 FROM b)", "(SELECT max(y) FROM b)"
# Queries over the view b in the text of an expression, or beside a DataFrame in a text. None of them reads c, though the letter is in `select`.
IN_TEXTS = {
    "filter": lambda s, a: a.filter(IN_IT).withColumn("z", F.expr(MOST)),
    "twice": lambda s, a: a.select(F.expr(MOST).alias("p"), F.expr(MOST).alias("q")),
    "when": lambda s, a: a.select("k", F.when(F.expr(IN_IT), F.expr(MOST)).alias("z")),
    "a window": lambda s, a: a.withColumn("z", F.sum(F.expr(MOST)).over(Window.partitionBy("k"))),
    "groups": lambda s, a: a.groupBy("k").agg(F.expr(f"max(x + {MOST})").alias("z")),
    "a join": lambda s, a: a.alias("l").join(s.table("b").alias("r"), F.expr("l.x = r.k - r.k + 1 AND " + IN_IT)),
    "one DataFrame twice": lambda s, a: (lambda d: d.union(d))(a.withColumn("z", F.expr(MOST))),
    "steps above": lambda s, a: a.withColumn("z", F.expr(MOST)).filter("z > 0").dropDuplicates(["k"]).toDF("p", "q", "r"),
    "a DataFrame in a text": lambda s, a: s.sql("SELECT d.*, " + MOST + " z FROM {d} d", d=a),
    "a DataFrame as a query": lambda s, a: a.withColumn("z", s.table("b").agg(F.max("y")).scalar()),
}


def in_texts(s):
    """A session of many tests that take the same names again: what a question takes out stays the same, and who was made from an old view still has its rows, as in real Spark 4.0."""
    def inputs(i):
        s.createDataFrame([(i, 1), (i + 1, 2)], "k int, x int").createOrReplaceTempView("a")
        s.createDataFrame([(i, i * 10 + 2)], "k int, y int").createOrReplaceTempView("b")
    for what, make in IN_TEXTS.items():
        costs, hidden, made = [], [], {}
        for i in range(24):
            inputs(i)
            d = make(s, s.table("a"))
            d.createOrReplaceTempView("c")
            if i in (3, 4): s.table("c").createOrReplaceTempView(f"kept_{i}"); made[i] = (d, rows(d))
            before = holds(s)["taken"]; s.sql("SELECT *, 1 AS one FROM c").schema; now = holds(s); costs.append(now["taken"] - before); hidden.append(now.get("hidden", 0) + now.get("past", 0))
        said(costs[8] == costs[-1] and hidden[8] == hidden[-1], f"views that are made again and again, {what}: {costs}, {hidden}")
        said(made[3][1] != made[4][1], f"rows that tell the old views apart, {what}")
        for i, (d, first) in made.items():
            said(rows(d) == first and rows(s.table(f"kept_{i}")) == first, f"the rows of the old views, {what}")
        for v in ("a", "b"): s.catalog.dropTempView(v)
        for i, (d, first) in made.items():
            said(rows(d) == first and rows(s.table(f"kept_{i}")) == first, f"the rows of views that are gone, {what}")
        for v in ("c", "kept_3", "kept_4"): s.catalog.dropTempView(v)


# PySpark keeps the answers of these for good, and the DataFrame with them: `functools.cache`.
LET_GO = {
    "groupBy of a name with a dot": lambda d: d.alias("u").filter("u.v = (SELECT max(v) FROM turned)").groupBy("u.k").agg(F.expr("max(u.v) AS v")),
    "d['u.k']": lambda d: (lambda u: u.select(u["u.k"]))(d.alias("u")),
    "isEmpty": lambda d: (d.isEmpty(), d)[1],
    "isLocal": lambda d: (d.isLocal(), d)[1],
    "inputFiles": lambda d: (d.inputFiles(), d)[1],
}


def let_go(s):
    """A DataFrame that the program no longer has is gone here as well, with the views that only it meant."""
    from pyspark.sql.connect.plan import LogicalPlan
    there = lambda: (gc.collect(), sum(isinstance(o, LogicalPlan) for o in gc.get_objects()))[1]
    for what, make in LET_GO.items():
        seen = []
        for i in range(6):
            s.createDataFrame([(1, i)], SHAPE).createOrReplaceTempView("turned")
            make(s.table("turned")).createOrReplaceTempView("over_turned")
            h = holds(s); seen.append((there(), h.get("hidden", 0), h.get("past", 0)))
        said(seen[2] == seen[5], f"{what}: DataFrames, hidden and past views grow from {seen[2]} to {seen[5]}")
    for v in ("turned", "over_turned"): s.catalog.dropTempView(v)


# A word that a query needs, where no query can stand: {w} is the word alone or in a name. `c` stands in `c_at` too, and by chance in many a plan.
NO_QUERY = {
    "the name of a column": lambda s, w: three(s, w).select("k"),
    "the name of a column that is read": lambda s, w: three(s, w).filter(F.col(w) == "q").groupBy(w).count(),
    "the name of a field": lambda s, w: s.createDataFrame([(1, ("q",), "c")], f"k int, s struct<`{w}`: string>, c_at string"),
    "a comment": lambda s, w: three(s, "x").withColumn("z", F.col("k").alias("z", metadata={"comment": f"{w} c"})),
    "an alias": lambda s, w: three(s, "x").alias(w).select(F.col("k").alias(w), "c_at"),
    "a row": lambda s, w: three(s, "x", f"{w} c"),
    "a literal": lambda s, w: three(s, "x").withColumn("z", F.concat(F.lit(f"{w} c"), F.expr(f"'{w} c'"))),
    "a type": lambda s, w: three(s, "x").select(F.struct("x", "c_at").cast(f"struct<`{w}`: string, c_z: string>").alias("z")),
    "a DataFrame in a text with a parameter": lambda s, w: s.sql("SELECT k, c_at FROM {d} WHERE c_at <> :c", {"c": f"{w} c"}, d=three(s, w)),
    "a DataFrame as a query": lambda s, w: three(s, w).withColumn("z", three(s, w).select(F.max("k")).scalar()),
    "a program": lambda s, w: three(s, w).mapInPandas(lambda b: b, f"k int, `{w}` string, c_at string"),
    "other rows": lambda s, w: three(s, w).replace("q", f"{w} c", [w]).fillna({w: f"{w} c"}).unpivot("k", [w, "c_at"], "c_n", "c_v"),
}


def three(s, name, row="q"): return s.createDataFrame([(1, row, "c")], f"k int, `{name}` string, c_at string")


def no_queries(s):
    """A view that only has such a word reads no other view, so the one that it replaces is gone."""
    for what, make in NO_QUERY.items():
        for w in ("from", "my_table", "selected"):
            seen = []
            for i in range(5): make(s, w).createOrReplaceTempView("c"); seen.append(holds(s).get("hidden", 0))
            said(seen[2] == seen[4], f"`{w}` in {what}: hidden views grow, {seen}")
            s.catalog.dropTempView("c")


def main():
    s = SparkSession.builder.config("spark.sql.shuffle.partitions", "1").getOrCreate() if os.environ.get("HOLDS_CONNECT") else \
        SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    global FIRST_THREADS
    FIRST_THREADS = holds(s)["threads"]
    s.createDataFrame(ROWS, SHAPE).createOrReplaceTempView("base")
    inside_a_text(s)
    only_named(s)
    if not os.environ.get("HOLDS_CONNECT"): in_texts(s); let_go(s); no_queries(s)
    given_rows(s)
    given_back(s)
    put(s, os.path.abspath("still"), 5).createOrReplaceTempView("of_still")
    of_files(s)
    fresh = costs(s)
    for by_steps in (False, True):
        large_functions(s, by_steps)
        same_costs(s, fresh, f"after large functions, {by_steps}")
    ended(s)
    start = holds(s)
    for i in range(COUNT): made(s, i)
    same_costs(s, fresh, "after much that was overwritten")
    ended(s)
    same_counts(start, holds(s), "what is left when all is overwritten or dropped")
    keep, files = [], []
    grown(s, keep, files)
    same_costs(s, fresh, "beside much that is held")
    said(s.sql("SELECT count(*) FROM long_history VERSION AS OF 5").first()[0] == 5, "an old version of a long history")
    said(rows(s.table("view_7").filter("v < 9")) == [(0, 7), (1, 8)], "one view of many")
    said(rows(keep[14].filter("v < 9")) == [(0, 7), (1, 8)], "one checkpoint of many")
    full = holds(s)
    said(full["view"] >= 2 * COUNT and full["listed_views"] >= COUNT // 3, f"the views are there: {full}")
    said(rows(s.table("of_files_8")) == [(8,), (9,), (10,)], "one view of files of many")
    print(f"holds: {COUNT} rounds, a question takes out {fresh}, {len(bad)} wrong")
    return 1 if bad else 0


if __name__ == "__main__": sys.exit(main())
