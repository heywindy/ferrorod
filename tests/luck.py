"""Whether a question fixes its answer or leaves it to luck (spec/Fixed.lean, src/engine/fixed.blood). Plans are drawn by chance: each step takes and gives (k int, v int, s string), so that any of them
can stand on any other.

usage: FERROROD_TIES=FILE FERROROD_TIES_LUCK=1 ferrorod run python luck.py ours
                            holds three things against luck.json: an answer that is not the one of Spark has to be told as open, one that is told as fixed may not change when the rows of the tables
                            stand in another order, and what was known to be fixed is still told as fixed
       luck.py show SEED    the questions with these seeds
       luck.py note         as `ours`, and writes down what is told now
       luck.py spark        with a real Spark 4.0: writes its answers there

An entry is the seed, a sum of the text of the question, the answer of Spark with the order of its rows, and what ferrorod tells: fixed, order (the same rows, in another order) or rows."""
import collections, hashlib, json, os, random, re, sys, tempfile, zlib
from pyspark.sql import SparkSession

BOOK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "luck.json")
ALL = 400
TABLES = ["a", "b", "c", "d", "e", "a_v", "b_v", "a_f", "b_f", "c_f", "a_m", "b_m", "c_m"]
JOINS = ["join", "left join", "right join", "full join", "left semi join", "left anti join"]
ON = ["x.k=y.k", "x.k=y.v", "x.k=y.k and x.v<y.v", "x.k<=>y.k", "x.k=y.k and y.v>2", "x.k<y.k", "x.k=y.k and x.s=y.s"]
ONE = {
    "where": ["v>1", "k is not null", "k<3", "s<>'x'", "v in (1,2,3)", "k=1 or v>3"],
    "project": ["k,v+1 v,s", "v k,k v,s", "k,v,concat(s,'y') s", "coalesce(k,0) k,v,s", "k,case when v>2 then v end v,s"],
    "group": ["k,cast(count(*) as int) v,max(s) s|k", "k,cast(sum(v) as int) v,min(s) s|k", "v k,cast(count(distinct k) as int) v,max(s) s|v", "k,max(v) v,s|k,s", "k,first(v) v,first(s) s|k",
              "k,size(collect_list(v)) v,concat_ws('',collect_list(s)) s|k", "cast(max(k) as int) k,cast(count(*) as int) v,min(s) s|"],
    "distinct": [""],
    "window": ["row_number() over(partition by k order by v,s)|r=1", "row_number() over(partition by k order by v)|r=1", "rank() over(order by v)|r<4", "cast(sum(v) over(partition by k order by v,s) as int)|",
               "lag(v) over(partition by s order by k,v)|", "cast(count(*) over(partition by k) as int)|r>1", "max(v) over(partition by k)|v=r",
               "cast(sum(v) over(partition by s order by v rows between 1 preceding and current row) as int)|"],
    "top": ["k,v,s|2", "v desc,k,s|3", "s,k,v|5"],
    "explode": ["array(v,v+1)", "sequence(0,v%3)"],
    "exists": ["exists(select 1 from {t} q where q.k=x.k)", "not exists(select 1 from {t} q where q.k=x.v)", "k in (select v from {t})", "k not in (select k from {t} where k is not null)", "v>(select min(v) from {t})",
               "v>=(select max(q.v) from {t} q where q.k=x.k)"],
    "twice": ["j.k=i.k", "j.v=i.v and j.s=i.s"],
}
TWO = {"union": ["union all", "union", "intersect", "except"], "join": [(j, o, h) for j in JOINS for o in ON for h in ("x", "mix")]}
TOPS = ["select * from {}", "select k from {}", "select k,cast(count(*) as int) n from {} group by k", "select count(*) n,sum(v) v from {}", "select * from {} order by k,v,s", "select distinct k from {}",
        "select * from {} order by v limit 3", "select k,collect_list(v) l from {} group by k"]


def grow(r, depth):
    if depth == 0 or r.random() < .12: return ("table", r.choice(TABLES), ())
    step = r.choice([*ONE, "join", "join", "join", "union"])
    if step in TWO: return (step, r.choice(TWO[step]), (grow(r, depth - 1), grow(r, r.randrange(depth))))
    how = r.choice(ONE[step])
    return (step, how.replace("{t}", r.choice(TABLES)), (grow(r, depth - 1),))


def text(node):
    step, how, below = node
    if step == "table": return how
    a, *b = map(text, below)
    if step == "join":
        join, on, shown = how
        return f"(select {'x.*' if shown == 'x' or 'semi' in join or 'anti' in join else 'y.k,x.v,y.s'} from {a} x {join} {b[0]} y on {on})"
    if step in ("group", "window", "top"): how, more = how.split("|")
    return "(" + {
        "where": lambda: f"select * from {a} where {how}",
        "project": lambda: f"select {how} from {a}",
        "group": lambda: f"select {how} from {a}" + (f" group by {more}" if more else ""),
        "distinct": lambda: f"select distinct k,v,s from {a}",
        "window": lambda: f"select k,{'v' if more else 'r'} v,s from (select *,{how} r from {a})" + (f" where {more}" if more else ""),
        "top": lambda: f"select * from {a} order by {how} limit {more}",
        "explode": lambda: f"select k,explode({how}) v,s from {a}",
        "exists": lambda: f"select * from {a} x where {how}",
        "twice": lambda: f"with w as (select * from {a}) select j.k,i.v,j.s from w j join w i on {how}",
        "union": lambda: f"select * from {a} {how} select * from {b[0]}",
    }[step]() + ")"


def walk(node, path=()):
    yield path, node
    for i, below in enumerate(node[2]): yield from walk(below, path + (i,))


def put(node, path, new):
    if not path: return new
    below = list(node[2])
    below[path[0]] = put(below[path[0]], path[1:], new)
    return (node[0], node[1], tuple(below))


def question(seed):
    "What is kept with cache() and read as `kept`, or nothing, and the question."
    r = random.Random(f"draw{seed}")
    node, top, cache = grow(r, r.choice([1, 2, 2, 3, 3, 4])), r.choice(TOPS), None
    if r.random() < .15:
        inner = [(path, x) for path, x in walk(node) if x[0] != "table" and path]
        if inner:
            path, cache = r.choice(inner)
            node = put(node, path, ("table", "kept", ()))
    return cache and text(cache), top.format(text(node))


def tables(s, folder, turn=None):
    "The same rows for each `turn`, in another order."
    z = random.Random(7)
    for t in "abcd":
        rows = [(z.choice([1, 2, 3, 4, None]), z.randrange(6), z.choice(["1", "2", "x"])) for _ in range(z.choice([4, 6, 8]))]
        if turn is not None: random.Random(f"{t}{turn}").shuffle(rows)
        s.createDataFrame(rows, "k int,v int,s string").createOrReplaceTempView(t)
        s.sql(f"create or replace temporary view {t}_v as select cast(k as int) k,v,s from values {','.join('(%s,%d,%r)' % ('null' if k is None else k, v, x) for k, v, x in rows)} t(k,v,s)")
        s.table(t).coalesce(1).write.parquet(f"{folder}/{t}_f")
        s.read.parquet(f"{folder}/{t}_f").createOrReplaceTempView(t + "_f")
        for i in range(3): s.createDataFrame(rows[i::3] or rows[:1], "k int,v int,s string").coalesce(1).write.parquet(f"{folder}/{t}_m/p={i}")
        s.read.parquet(f"{folder}/{t}_m").drop("p").createOrReplaceTempView(t + "_m")
    s.sql("create or replace temporary view e as select * from a where v>90")


def answer(s, asked):
    cache, q = asked
    kept = None
    try:
        if cache:
            kept = s.sql("select * from " + cache).cache()
            kept.createOrReplaceTempView("kept")
        return [str(tuple(r)) for r in s.sql(q).collect()]
    except Exception as e: return (re.search(r"[A-Z][A-Z_]{5,}[A-Z.]*", str(e)) or [str(e)[:80]])[0]
    finally:
        if kept is not None: kept.unpersist()


def told(s, asked):
    "The answer, and what is told of it."
    ties = os.environ["FERROROD_TIES"]
    before = os.path.getsize(ties) if os.path.exists(ties) else 0
    got, levels = answer(s, asked), set()
    if os.path.exists(ties):
        with open(ties) as f:
            f.seek(before)
            levels = {line["level"] for line in map(json.loads, f) if line["level"].startswith("luck-")}
    return got, "fixed" if not levels else "order" if levels == {"luck-order"} else "rows"


def short(rows, in_order):
    "An answer as it is written down: with the order of its rows, or without."
    if isinstance(rows, str): return rows
    return hashlib.md5(str(rows if in_order else sorted(rows)).encode()).hexdigest()[:12]


def holds(s, book, note):
    OPEN, wrong, kinds = ["fixed", "order", "rows"], 0, collections.Counter()
    first = {}
    for i, _, (ordered, bag), known in book:
        got, kind = first[i] = told(s, question(i))
        if got == "UNSUPPORTED_FEATURE": kinds["refused"] += 1; continue
        kinds[kind] += 1
        why = "its rows are others than those of Spark" if short(got, False) != bag and kind != "rows" else "its order is another one than that of Spark" if short(got, True) != ordered and kind == "fixed" else ""
        if not why and not note and OPEN.index(kind) > OPEN.index(known): why = f"it was known to be {known}"
        if why: wrong += 1; print("WRONG  ", i, f"told as {kind}, but {why}:", *question(i), "\n   ", got)
    for turn in (1, 2):
        tables(s, tempfile.mkdtemp(), turn)
        for i, *_ in book:
            (was, kind), now = first[i], answer(s, question(i))
            if "UNSUPPORTED_FEATURE" in (was, now) or kind == "rows" or short(was, kind == "fixed") == short(now, kind == "fixed"): continue
            wrong += 1; print("WRONG  ", i, f"told as {kind}, but another order of the tables gives another answer:", *question(i), "\n   ", was, "\n   ", now)
    print(f"{len(book)} plans drawn by chance: {', '.join(f'{n} {k}' for k, n in sorted(kinds.items()))}, {wrong} wrong")
    return [[*e[:3], first[e[0]][1]] for e in book], wrong


if __name__ == "__main__":
    way = sys.argv[1]
    if way == "show":
        for i in map(int, sys.argv[2:]): print(i, *question(i))
        sys.exit()
    s = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2").config("spark.sql.ansi.enabled", "true").config("spark.ui.enabled", "false").getOrCreate()
    tables(s, tempfile.mkdtemp())
    sums = [[i, zlib.crc32(str(question(i)).encode())] for i in range(ALL)]
    if way == "spark":
        book = []
        for i, n in sums: got = answer(s, question(i)); book.append([i, n, [short(got, True), short(got, False)], "rows"])
    else:
        with open(BOOK) as f: book = json.load(f)
        assert [e[:2] for e in book] == sums, "luck.json is of other questions"
        book, wrong = holds(s, book, way == "note")
        if way == "ours": sys.exit(1 if wrong else 0)
    with open(BOOK, "w") as f: f.write("[\n" + ",\n".join(json.dumps(e) for e in book) + "\n]\n")
