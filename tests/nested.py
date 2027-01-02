"""Windows over windows, and joins of which Spark takes both sides for large. Which window Spark works out first decides what each sees, and which side of a join it builds
decides the order of the rows. With one core and one partition, as most suites run, and with ten and two hundred. tests/nested.txt has what Spark 4.0.1 answered: a digest of
the rows, for these forms in their order; `chance` where three runs did not agree.

With FERROROD_TIES_FAIL=rows every answer has to be that of Spark, and a `chance` has to be refused: what may be another one is always told, see docs/ties.md. It gives the answer
without it or refuses, so only the questions are asked again whose answer here is not that of Spark (`only_wrong_ones_are_left` in spec/Checks.lean).

usage: nested.py MASTER PARTITIONS               in a program of ferrorod
       nested.py MASTER PARTITIONS --record N    in a program of a real Spark, run N times
"""
import hashlib, json, os, subprocess, sys
import readers

KEPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "nested.txt")
# So many questions there have to be.
ASKED = {"local[1] 1": 1353, "local[10] 200": 279}

# There is no rule for these, and our order is not the one that Spark had three times. It is a race there: `max/k,s/` has the plan of `sum/k,s/`, and another order.
NO_RULE = {"sum/k,s/ p/list jn", "plain and plain, 60 of 80", "plain and plain, 60 of 3000", "window and plain, 60 of 3000"}
# mode(), and a sort by a function that compares, where the order of the rows is left.
NOT_YET = ("amode ", "bmode ", "wcmp ", "gcmp ")


def forms():
    low = lambda k, of="tw", o="order by d", f="sum(v)", h="h": "(select *, %s over (partition by %s %s) %s from %s)" % (f, k, o, h, of)
    up = lambda k, of, a="collect_list(v)", o="": "select *, %s over (%s %s) p from %s" % (a, "partition by " + k if k else "", o, of)
    forms = {"%s over %s" % (a or "all", b): up(a, low(b)) for a, b in (("k", "k, s"), ("k", "s, k"), ("s", "k, s"), ("k, k", "k, s, d"), ("s, k", "k, d, s"), ("k", "k"), ("", "k"), ("k, s", "k"), ("s", "k"), ("k", "s, d"), ("k", "k, k"))}
    forms |= {"its own order": up("k", low("k, s", f="row_number()"), o="order by v desc"), "its own order, made": up("k", "(select *, row_number() over (partition by k, s order by d) * 2 + v h from tw)", o="order by v desc"), "its own order, lists": up("k", low("k, s", f="collect_list(v)"), o="order by v desc"),
        "all in order": up("", low("k, s", f="row_number()"), "row_number()", "order by v desc"), "a made argument": up("k", low("k, s"), "collect_list(v + 1)"), "a made key": up("upper(k)", low("k, s")), "another name": up("j", "(select k j, s, d, v, sum(v) over (partition by k, s order by d) h from tw)"),
        "a made column": up("k", "(select k, s, d, v + 1 v, sum(v) over (partition by k, s order by d) h from tw)"), "made between": up("k", "(select k, s, d, h, v + 1 v from %s)" % low("k, s")), "made beside": up("k", "(select *, h + 1 g, v * 2 w from %s)" % low("k, s")), "reads it": up("k", low("k, s"), "collect_list(h)"), "sorts by it": up("k", low("k, s"), o="order by h"),
        "a key asked": up("k", low("k, s") + " where k <> ONE"), "the other key asked": up("k", low("k, s") + " where s <> 's1'"), "a value asked": up("k", low("k, s") + " where v > 9"), "what it gives asked": up("k", low("k, s") + " where h > 9"), "a limit": up("k", "(select * from %s limit 30)" % low("k, s")), "distinct": up("k", "(select distinct * from %s)" % low("k, s")),
        "sorted": up("k", "(select * from %s order by v)" % low("k, s")), "columns gone": up("k", "(select k, v, h from %s)" % low("k, s")), "three": up("k", low("k, s", low("k, d", h="g"))), "stuck between": up("k", low("k, s", low("s", h="g"))), "turned below": up("k", low("s", low("k, s", h="g"))), "reads the lowest": up("k", "(select *, sum(g) over (partition by k, s order by d) h from %s)" % low("k, s, d", h="g")),
        "two above": "select *, collect_list(v) over (partition by k) p, sum(h) over (partition by s) q from " + low("k, s"), "two go below": "select *, collect_list(v) over (partition by k) p, collect_list(v) over (partition by s) q from " + low("k, s"), "one query": "select *, sum(v) over (partition by s, k order by d) h, collect_list(v) over (partition by k) p from tw",
        "numbers below": up("k", low("k, s", f="row_number()"), "first(v)"), "ranks above": up("k", low("k, s"), "row_number()", "order by s"), "not read": "select k, v, p from (%s)" % up("k", low("k, s")), "four": up("k", low("k, s", low("k, d", low("k, v", h="f"), h="g")), "first(v)")}
    return forms


LOW = {f"{f}/{k}/{o}": f"{e} over (partition by {k}{' order by ' + o if o else ''})" for f, e in (("sum", "sum(v)"), ("max", "max(v)")) for k in ("k,s", "k", "s", "k,s,d") for o in ("", "d")}
LOW |= {f"rn/{k}/{o}": f"row_number() over (partition by {k} order by {o})" for k in ("k,s", "k", "s") for o in ("d", "d,v")}
UP = {"list": "collect_list(v) over (partition by k)", "flist": "collect_list(v) over (partition by k,s)", "first": "first(v) over (partition by k)", "olist": "collect_list(v) over (partition by k order by s,d,v)", "rn": "row_number() over (partition by k order by s)"}
READ = [("h, p", u) for u in UP] + [("p", "list"), ("p", "first"), ("h, size(p) p", "list"), ("h, sort_array(p) p", "list"), ("h, exists(p, x -> x > 5) p", "list")]
SIDES = {"plain": "select * from plain", "distinct": "select distinct k from plain", "groups": "select k, max(v) v from plain group by k", "window": "select k, sum(v) over (partition by k) v from plain"}


def questions(s, alone):
    """name, query, whether the order of the rows counts"""
    s.sql("create or replace temp view vals as select * from values ('a','s1',1,1),('a','s2',2,2),('a','s2',3,3),('b','s1',1,4),('b','s2',1,5),('a','s1',2,6),('c','s3',1,7),('b','s1',0,8) as t(k,s,d,v)")
    s.createDataFrame([(f"k{i % 7}", f"s{i * 5 % 4}", i * 3 % 11, i) for i in range(60)], "k string,s string,d int,v int").createOrReplaceTempView("df")
    s.sql("select d.* from df d join (select distinct k from df) e on d.k=e.k").createOrReplaceTempView("jn")
    asked = [(f"{l} {r}/{u} {t}", f"select k,v,{r} from (select *,{UP[u]} p from (select *,{low} h from {t}))") for t in ("vals", "df", "jn") for l, low in LOW.items() for r, u in READ]
    for i, (name, q) in enumerate(asked):
        if i % 4 == alone: yield name, q, False
    for name, key in (("words", lambda i: f"k{i % 7}"), ("holes", lambda i: None if i % 5 == 2 else i % 7)):
        s.createDataFrame([(key(i), f"s{i * 5 % 4}", i * 3 % 11 % 4, i * 37 % 80) for i in range(80)], "k %s, s string, d int, v int" % ("string" if name == "words" else "long")).createOrReplaceTempView("tw")
        for what, q in forms().items(): yield f"{what}, {name}", q.replace("ONE", "'k1'" if name == "words" else "1"), True
    # Few partitions have rows, and many.
    for n, rows in ((7, 30), (60, 80), (60, 3000)):
        s.createDataFrame([(f"k{i % n}", i) for i in range(rows)], "k string, v int").createOrReplaceTempView("plain")
        for a in SIDES:
            for b in SIDES:
                if b != "window" and (a != "window" or b == "plain"): yield f"{a} and {b}, {n} of {rows}", f"select a.k, {'b' if a == 'distinct' and b != 'distinct' else 'a'}.{'k' if a == b == 'distinct' else 'v'} v from ({SIDES[a]}) a join ({SIDES[b]}) b on a.k = b.k", True
    # What was asked of ten cores, asked of one.
    if alone: yield from ((name, q, False) for name, q in readers.questions(s, [0, 1]))


def answers(s, alone, only=None):
    for name, q, lined in questions(s, alone):
        if only is not None and name not in only: continue
        try: rows = list(map(str, s.sql(q).collect())); yield name, hashlib.md5("".join(rows if lined else sorted(rows)).encode()).hexdigest()[:10]
        except Exception as e: yield name, "refused" if readers.is_refusal(str(e)) else "error"


def main():
    from pyspark.sql import SparkSession
    master, parts = sys.argv[1:3]; how = f"{master} {parts}"
    s = SparkSession.builder.master(master).config("spark.sql.shuffle.partitions", parts).getOrCreate()
    s.conf.set("spark.sql.shuffle.partitions", parts)
    if os.environ.get("NESTED_ONLY"): print(json.dumps(dict(answers(s, master == "local[1]", json.loads(os.environ["NESTED_ONLY"]))))); return 0
    now = dict(answers(s, master == "local[1]"))
    if "--record" in sys.argv: print("\n".join(f"{how}\t{name}\t{a}" for name, a in now.items())); return 0
    want = {name: a for k, name, a in (l.rstrip("\n").split("\t") for l in open(KEPT)) if k == how}
    if list(want) != list(now) or len(now) != ASKED[how]: print(f"WRONG {len(now)} questions were asked, tests/nested.txt has {len(want)}, and it should be {ASKED[how]}"); return 1
    other = [q for q in want if now[q] != want[q]]
    wrong = [q for q in other if not (want[q] == "chance" or q in NO_RULE or now[q] == "refused" and q.startswith(NOT_YET))]
    for q in wrong: print(f"WRONG {q}: Spark {want[q]}, ours {now[q]}")
    left = [q for q in other if now[q] != "refused"]
    # Another program, and not one that asks the server of this one.
    clean = {k: v for k, v in os.environ.items() if not k.startswith("SPARK_")}
    r = subprocess.run([os.environ["FERROROD_PROGRAM"], "run", sys.executable, "-W", "ignore", __file__, master, parts], env={**clean, "FERROROD_TIES_FAIL": "rows", "NESTED_ONLY": json.dumps(left)}, capture_output=True, text=True)
    told = json.loads(r.stdout) if r.returncode == 0 else {}
    if sorted(told) != sorted(left): print(f"WRONG {len(told)} of {len(left)} were asked with FERROROD_TIES_FAIL: {r.stderr[-800:]}"); return 1
    for q, a in told.items():
        if a != "refused": wrong.append(q); print(f"WRONG {q} is not told: Spark {want[q]}, ours {a}")
    print(f"nested: {len(now)} questions with {how}, {sum(a == 'chance' for a in want.values())} a chance in Spark, {sum(a == 'refused' for a in now.values())} refused, {len(left)} that are not as in Spark and were told, {len(wrong)} wrong"); return bool(wrong)


if __name__ == "__main__": sys.exit(main())
