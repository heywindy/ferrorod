"""The order inside a collect_set, which tells in which partition each row was: views, tables, groups and joins with one, two and four cores.

usage: sets.py servers.json [--fresh]   (`classic` in servers.json is a command that runs a Python program with a JVM)
"""
import json, os, subprocess, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
RUNS = [("1", "0"), ("2", "0"), ("4", "0"), ("2", "1"), ("2", "2"), ("2", "3")]

PROGRAM = r'''
import hashlib, json, os, sys
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType
s = SparkSession.builder.master("local[%s]" % sys.argv[2]).config("spark.sql.warehouse.dir", os.path.join(os.getcwd(), "house")).config("spark.ui.enabled", "false").getOrCreate()
s.sparkContext.setLogLevel("OFF")
out = {}
def ask(name, text):
    try: v = hashlib.md5("\\n".join(sorted(json.dumps([list(c) if isinstance(c, (list, tuple)) else c for c in r], default=str) for r in map(tuple, s.sql(text).collect()))).encode()).hexdigest()[:8]
    except Exception as e: v = "ERR " + str(e)[:120]
    out[name] = v
s.createDataFrame([(str(i),) for i in range(3)], "g string").createOrReplaceTempView("a")
s.range(40).selectExpr("cast(id % 3 as string) g", "sha2(cast(id as string), 256) h").createOrReplaceTempView("v")
# The first question of a session: nobody has said yet how many cores there are.
FIRST = ["select a.g, collect_set(v.h) from a left join v on v.g = a.g group by a.g", "select g, collect_set(h) from v group by g", "select g, collect_set(h) from (select distinct g, h from v) group by g",
    "select id % 3 g, collect_set(cast(id as string)) from range(90) where id < 80 group by 1"]
own = FIRST[int(sys.argv[3])]
ask("first", own)
if sys.argv[3] != "0": json.dump(out, open(sys.argv[1], "w")); sys.stdout.flush(); os._exit(0)
ask("then", "select a.g, collect_set(v.h) from a left join v on v.g = a.g group by a.g")
SOURCES = ["v", "p", "tv", "tp", "ti", "(select * from v union all select g, h, 'a', 'b', i from p)", "(select distinct g, h, i from tv)", "(select g, h, max(i) i from p group by g, h)",
    "(select *, row_number() over(partition by g order by i) r from tv)", "(select g, h, i from tp where i > 3 order by i)", "(select g, h, i from v where i < 35)"]
QUESTIONS = ["select g, collect_set(h) from {X} x group by g", "select collect_set(h) from {X} x", "select g, collect_set(h), count(*) from {X} x group by g", "select g, collect_set(h), count(distinct i) from {X} x group by g",
    "select g, collect_set(struct(h, i)) from {X} x group by g", "select a.g, collect_set(x.h) from a left join {X} x on x.g = a.g group by a.g", "select a.g, collect_set(x.h) from a join {X} x on x.g = a.g group by a.g",
    "select x.g, collect_set(x.h) from {X} x left join a on x.g = a.g group by x.g", "select g, collect_set(x.h) from {X} x left join a using (g) group by g", "select x.g, collect_set(x.h) from a right join {X} x on x.g = a.g group by x.g",
    "select x.g, collect_set(x.h) from {X} x join v y on x.i = y.i group by x.g", "select x.g, collect_set(y.h) from {X} x left join tv y on x.i = y.i group by x.g",
    "select x.g, collect_set(x.h) from {X} x where exists (select 1 from tp where tp.i = x.i) group by x.g", "select x.g, collect_set(x.h) from {X} x left join tv y on x.i = y.i left join a on a.g = x.g group by x.g",
    "select x.g, collect_set(x.h) from {X} x left join tv y on x.i = y.i where y.i > 2 group by x.g", "select x.g, collect_set(h) filter (where i % 2 = 0) from {X} x group by x.g"]
for rows in (12, 40, 200):
    s.range(rows).selectExpr("cast(id % 3 as string) g", "sha2(cast(id as string), 256) h", "if(id % 2 = 0, 'yes', 'no') vd", "'ok' st", "cast(id as int) i").createOrReplaceTempView("v")
    s.createDataFrame([(str(i % 3), "w%d" % (i * 7 % 53), i) for i in range(rows)], "g string, h string, i int").createOrReplaceTempView("p")
    for t, of in (("tv", "v"), ("tp", "p")):
        s.sql("drop table if exists " + t); s.table(of).write.saveAsTable(t)
    s.sql("drop table if exists ti"); s.sql("create table ti (g string, h string, i int) using parquet")
    s.sql("insert into ti select g, h, i from v where i % 2 = 0"); s.sql("insert into ti values " + ", ".join("('%d', 'z%d', %d)" % (i % 3, i, i) for i in range(rows)))
    for x in SOURCES:
        for q in QUESTIONS: ask("%d %s" % (rows, q.replace("{X}", x)), q.replace("{X}", x))
# A Python function gets the answer of a query.
s.sql("select * from values (1, 'a'), (2, 'b'), (3, 'c') w(n, p)").createOrReplaceTempView("w")
s.udf.register("long", lambda x: str(len(x)) if x is not None else None, StringType())
for q in ("select p, long((select collect_list(n) from w)) r from w", "select p, long((select max(p) from w where n > 9)) r from w", "select long((select max(p) from w)) r, count(*) from w group by p", "select p from w where long((select max(p) from w)) = '1'",
    "select p, long((select max(x.p) from w x where x.n <= w.n)) r from w", "select p, long(concat(p, (select max(p) from w))) r from w", "select p from w where long((select max(x.p) from w x where x.n < w.n)) is null"): ask(q, q)
json.dump(out, open(sys.argv[1], "w"))
sys.stdout.flush(); os._exit(0)
'''


def run(command, program):
    """The answers for each number of cores and each first question."""
    going = []
    for n, first in RUNS:
        folder = tempfile.mkdtemp()
        env = {k: v for k, v in os.environ.items() if k not in ("SPARK_REMOTE", "FERROROD_CORES")} | {"TZ": "UTC"}
        going.append((n + "/" + first, os.path.join(folder, "answers.json"), subprocess.Popen(command + [program, os.path.join(folder, "answers.json"), n, first], cwd=folder, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)))
    out = {}
    for n, where, p in going:
        said = p.communicate()[1]
        if not os.path.exists(where): raise SystemExit("the program failed: " + said[-1500:])
        out[n] = json.load(open(where))
    return out


def main():
    servers = json.load(open(sys.argv[1]))
    program = os.path.join(tempfile.mkdtemp(), "program.py")
    open(program, "w").write(PROGRAM)
    book = os.path.join(HERE, "spark_sets.json")
    known = json.load(open(book)) if os.path.exists(book) and "--fresh" not in sys.argv else {}
    if known.get("program") != PROGRAM:
        known = {"program": PROGRAM, "answers": run(servers["classic"], program)}
        json.dump(known, open(book, "w"), indent=0)
    ours = run([os.path.join(HERE, "..", "build", "ferrorod"), "run", sys.executable], program)
    many = wrong = refused = 0
    for n in ours:
        for name, a in known["answers"][n].items():
            b = ours[n].get(name, "nothing")
            many += 1
            if a == b: continue
            if "UNSUPPORTED_FEATURE" in b:
                refused += 1
                if "-v" in sys.argv: print("refused", n, name)
            else: wrong += 1; print("WRONG", n, name, a, b)
    print(f"sets: {many} questions, {refused} refused, {wrong} wrong")
    sys.exit(1 if wrong else 0)


main()
