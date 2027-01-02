"""Random programs of one to six views, one over the other: windows, first(), lists, groups, joins, conditions, checkpoints and caches, over tables of one file and of several, with ties and
without. Every view is read whole and by some of its columns. From seed 10000 on a program is one query of many WITHs: read once, twice or five times, one in the other, over views, with
branches that have no rows, a column of NULL without a type, and now and then a number that is drawn. From 20000 on it is the same program in DataFrames, each made by a text that names those before it.

    ferrorod run python tests/programs.py CORES FIRST LAST          each program through its views and as one query: the same answer, or the same refusal
    python tests/programs.py recorded [keep FILE]                   the answers of Spark 4.0.1 in spark_programs.json: what was the same stays so, and nothing ends with an error
    python tests/programs.py compare OLD NEW CORES FIRST LAST       two builds: nothing may break, and what is newly refused or differs is listed
    python tests/programs.py ask CORES FIRST LAST [inline]          only the answers, for Spark too; in place of FIRST LAST also 7,12,30"""
import json
import os
import random
import re
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
# A step that is made of several DataFrames.
FRAMES = "frames"
RECORDED = os.path.join(HERE, "spark_programs.json")
# Which programs are recorded: cores and seeds. Single ones are those where two builds differed once, and those in which Spark shows that an order is open.
ASKED = ((2, range(0, 40)), (1, range(300, 320)), (2, range(400, 420)),
         (1, (246, 320, 325, 327, 351, 379, 383, 385, 635, 637, 652, 665, 669, 670, 681, 686, 725, 727, 754, 759, 764)), (2, (63, 83, 462, 464, 468, 473, 814, 833, 901, 931, 963)),
         (2, range(10000, 10060)), (1, range(10200, 10220)), (2, (10078, 10098, 10110, 10155, 10253, 10258, 10259, 10303)), (2, range(20000, 20040)), (1, (20068, 20075, 20088, 20098, 20155)))


def step(r, below, i):
    """One more view over `below`, and how it is kept. All have the same columns."""
    part, order = r.choice(["k", "k", "k, a"]), r.choice(["o", "o", "o desc", "o, a", "o desc, a desc", "x, o"])
    over = f"over (partition by {part} order by {order})"
    kinds = {
        "number": f"select k, a, o, p, row_number() {over} x from {below}",
        "flag": f"select k, a, o, p and row_number() {over} = 1 p, x from {below}",
        "case": f"select k, a, o, p, case when p then row_number() {over} else 0 end x from {below}",
        "rank": f"select k, a, o, p, rank() {over} x from {below}",
        "lag": f"select k, a, o, p, lag(o) {over} x from {below}",
        "sum": f"select k, a, o, p, sum(o) {over} x from {below}",
        "two": f"select k, a, o, row_number() {over} = 1 p, max(x) over (partition by k) x from {below}",
        "first": f"select k, first(a) a, first(o) o, first(p, true) p, count(*) x from {below} group by k",
        "last": f"select k, last(a, true) a, max(o) o, last(p) p, sum(x) x from {below} group by k",
        "list": f"select k, concat_ws(',', collect_list(a)) a, min(o) o, max(p) p, size(collect_set(x)) x from {below} group by k",
        "group": f"select k, max(a) a, sum(o) o, bool_or(p) p, count(x) x from {below} group by k",
        "join": f"select v.k, v.a, v.o, v.p, d.n x from {below} v {r.choice(['join', 'left join', 'left join'])} d on v.k = d.k",
        "filter": f"select * from {below} where {r.choice(['p', 'x > 1', 'o < 4', 'x is not null', 'x = 1'])}",
        "plain": f"select k, a, o, p, x from {below}",
        "distinct": f"select distinct k, a, o, p, x from {below}",
    }
    return kinds[r.choice(list(kinds))], r.choice(["", "", "", "", "cache", "localCheckpoint", "checkpoint"])


def body(r, known, i):
    """One more query for a WITH. It reads one or two of those before it, and the last one more often than the others."""
    def one(): return known[-1] if r.random() < 0.6 else r.choice(known)
    a, kind = one(), r.random()
    if kind < 0.6: return step(r, a, i)[0].replace(f"from {a}", f"from {a} t").replace(" t v join", " v join").replace(" t v left", " v left")
    b = one()
    more = {
        "union": f"select * from {a} union all select k, a, o, p, x from {b}",
        "and nothing": f"select * from {a} union all select * from {b} where o > 99",
        "anti": f"select l.* from {a} l left anti join {b} r on l.k = r.k and r.x > 1",
        "nobody": f"select l.* from {a} l left anti join none r on l.k = r.k",
        "left": f"select l.k, l.a, l.o, l.p, r.n x from {a} l left join none r on l.k = r.k",
        "set": f"select k, a, o, p, size(collect_set(a) over (partition by k)) x from {a}",
        "most": f"select k, a, o, p, max(case when o > 1 then x end) over (partition by k) x from {a}",
        "json": f"select z.*, row_number() over (partition by k order by o, to_json(struct(*))) x from (select k, a, o, p from {a}) z",
        "by": f"select k, max_by(a, x) a, max(o) o, bool_or(p) p, max(max(x)) over (partition by k) x from {a} group by k",
        "void": f"select k, NULL a, o, p, x from {a}",
        "drawn": f"select k, a, o, p, cast(rand(5) * 4 as int) x from {a}",
        "inner": f"with w0 as (select * from {a} where o < 4), w1 as (select k, a, o, p, row_number() over (partition by k order by o) x from w0) select * from w1 union all select * from w1 where x = 1",
        "twice": f"select l.k, l.a, r.o, l.p, r.x from {a} l join {a} r on l.k = r.k and l.a = r.a and l.x = r.x",
    }
    return more[r.choice(list(more))]


def program_of_with(seed):
    r = random.Random(seed)
    known, out = [r.choice(["one", "one", "many", "ties", "handed", "handed", "stacked"])], []
    for i in range(r.randint(2, 9)):
        # Now and then the name of a table that the ones before it read.
        name = f"w{i}" if r.random() < 0.9 or known[0] in known[1:] else known[0]
        out.append(f"{name} as ({body(r, known, i)})")
        known.append(name)
    parts = []
    for n in range(r.choice([1, 2, 2, 5])):
        what, of = r.choice(["x", "o", "a", "count(*)", "max_by(o, x)", "first(a)", "sum(x)"]), known[-1] if r.random() < 0.7 else r.choice(known)
        parts.append(f"select k, cast({what} as string) x, {n} n from {of}{' group by k' if '(' in what else ''}")
    text = f"with {', '.join(out)} {' union all '.join(parts)}"
    return [(text, "")], [text, "select * from {v}", "select k, x from {v}", "select k, first(x, true) f from {v} group by k", "select distinct k from {v}"]


def cut(text):
    """The names and bodies of `with a as (..), b as (..) select ..`, and what follows them."""
    out, at = [], len("with ")
    while True:
        start = text.index(" as (", at) + 5
        end, depth = start, 1
        while depth: depth += {"(": 1, ")": -1}.get(text[end], 0); end += 1
        out.append((text[at:start - 5], text[start:end - 1]))
        if text[end:end + 2] != ", ": return out, text[end + 1:]
        at = end + 2


def framed(s, text):
    made = {}
    def asked(t):
        used = {}
        def one(m):
            if m[2] not in made: return m[0]
            used[m[2]] = made[m[2]]
            return f"{m[1]} {{{m[2]}}}" + ("" if re.match(r" [a-z]\b", t[m.end():]) else f" {m[2]}")
        return s.sql(re.sub(r"\b(from|join) (\w+)\b", one, t), **used)
    bodies, last = cut(text)
    for name, of in bodies: made[name] = asked(of)
    return asked(last)


def program(seed):
    if seed >= 20000:
        ((text, _),), asks = program_of_with(seed - 10000)
        # Each DataFrame draws for itself, and a WITH in a text is none.
        return ([(text, FRAMES)], asks[1:]) if "rand(" not in text and "(with " not in text else ([], [])
    if seed >= 10000: return program_of_with(seed)
    r = random.Random(seed)
    below, out = r.choice(["one", "many", "many", "ties", "ties", "handed"]), []
    for i in range(r.randint(1, 6)):
        text, kept = step(r, below if not out else "{v}", i)
        out.append((text, kept))
    asks = ["select * from {v}", f"select k, {r.choice('aopx')} from {{v}}", f"select k, first({r.choice('aopx')}, true) f from {{v}} group by k", f"select {r.choice('aopx')} from {{v}}"]
    return out, asks


def answers(cores, seeds, inline):
    from pyspark.sql import SparkSession
    s = SparkSession.builder.master(f"local[{cores}]").config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").config("spark.sql.warehouse.dir", tempfile.mkdtemp()).getOrCreate()
    s.sparkContext.setLogLevel("OFF") if hasattr(s, "_jsc") else None
    try: s.sparkContext.setCheckpointDir(tempfile.mkdtemp())
    except Exception: pass
    kinds = "k string, a string, o int, p boolean, x int"
    for name, files, ties in (("one", 1, True), ("many", 3, False), ("ties", 3, True)):
        rows = [(f"g{i % 3}", f"v{i}", i % 5 if ties else i * 7 % 40, i % 7 == 0, i % 4) for i in range(20)]
        s.createDataFrame(rows, kinds).repartition(files).write.mode("overwrite").saveAsTable(name) if files > 1 else s.createDataFrame(rows, kinds).coalesce(1).write.mode("overwrite").saveAsTable(name)
    s.createDataFrame(rows, kinds).createOrReplaceTempView("handed")
    s.createDataFrame([(f"g{i}", i) for i in range(2)], "k string, n int").coalesce(1).write.mode("overwrite").saveAsTable("d")
    s.createDataFrame([], "k string, n int").createOrReplaceTempView("none")
    s.sql("create or replace temp view low as select * from handed where o < 2 union all select k, a, n, false, 0 from (select d.*, 'd' a from d) union all select * from handed where o > 99")
    s.sql("create or replace temp view stacked as select k, NULL a, o, p, x from low")
    for seed in seeds:
        steps, asks = program(seed)
        name, done = "", []
        for i, (text, kept) in enumerate(steps):
            text = text.replace("{v}", name)
            name = f"v{i}"
            try:
                d = framed(s, text) if kept == FRAMES and not inline else s.sql(text)
                if kept and kept != FRAMES: d = getattr(d, kept)()
                d.createOrReplaceTempView(name)
            except Exception as e:
                print("Q", f"{seed}.{i} made", "|", told(e)); break
            done.append(name)
            if inline and kept in ("", FRAMES): name = f"({text})"
            for j, ask in enumerate(asks):
                try: got = str(sorted(map(str, map(tuple, s.sql(ask.replace("{v}", name)).collect()))))
                except Exception as e: got = told(e)
                print("Q", f"{seed}.{i}.{j}", "|", got)
        for v in done: s.catalog.dropTempView(v)
        s.catalog.clearCache()
    s.stop()


def told(e): return "REFUSED" if "ferrorod cannot do this" in str(e) else "FAILED " + " ".join(str(e).split())[:160]


def run(build, python, *args):
    out = subprocess.run([*([build, "run"] if build else []), python, "-W", "ignore", __file__, "ask", *map(str, args)], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=900, cwd=tempfile.mkdtemp())
    got = dict(line[2:].split(" | ", 1) for line in out.stdout.splitlines() if line.startswith("Q "))
    if out.returncode or not got: sys.exit(out.stdout[-800:] + out.stderr[-2000:])
    return got


def compare(old, new):
    """Broken, newly refused and different ones."""
    broken, refused, other = [], [], []
    for n, a in old.items():
        # A view that could not be made says why, and nothing is asked of it or of those above.
        if n.endswith(" made"): continue
        b = new.get(n) or next((new[m] for i in range(7) if (m := f"{n.split('.')[0]}.{i} made") in new), "FAILED it is not there")
        if a == b: continue
        if b.startswith("FAILED"): broken.append(n)
        elif b == "REFUSED": refused.append(n)
        elif not a.startswith(("REFUSED", "FAILED")): other.append(n)
    return broken, refused, other


def our_build(): return os.environ.get("FERROROD") or sys.exit("programs: FERROROD says which build")


def ours_recorded():
    got = {}
    for cores, seeds in ASKED: got.update(run(our_build(), sys.executable, cores, ",".join(map(str, seeds))))
    return got


def recorded(keep):
    """`keep`: what Spark printed for `ask`. Each answer is kept with a word for what we said: `same`, `refused`, or `told`, where ours is another one and the report tells it."""
    ours = ours_recorded()
    made = {n.split(" ")[0]: v for n, v in ours.items() if n.endswith(" made")}
    def said(n, spark):
        seed, step = n.split(".")[:2]
        mine = ours.get(n) or next((v for m, v in made.items() if m.split(".")[0] == seed and int(m.split(".")[1]) <= int(step)), "FAILED it is not there")
        return ("failed" if mine.startswith("FAILED") else "refused" if mine == "REFUSED" else "same" if mine == spark else "told"), mine
    if keep:
        wanted = {n for c, seeds in ASKED for n in seeds}
        lines = (line[2:].rstrip("\n").split(" | ", 1) for line in open(keep) if line.startswith("Q "))
        known = {n: a for n, a in lines if int(n.split(".")[0]) in wanted and not a.startswith("FAILED") and not n.endswith("made")}
        with open(RECORDED, "w") as f: f.write("{\n" + ",\n".join(f"{json.dumps(n)}: {json.dumps([said(n, a)[0], a])}" for n, a in known.items()) + "\n}\n")
        return 0
    bad = []
    counts = {}
    for n, (was, spark) in json.load(open(RECORDED)).items():
        now, mine = said(n, spark)
        counts[now] = counts.get(now, 0) + 1
        if now == "failed" or was == "same" != now or was == "refused" and now == "told": bad.append(n); print(f"{n} was {was} and is {now}: {program(int(n.split('.')[0]))[0][:int(n.split('.')[1]) + 1]}\n   Spark {spark[:300]}\n   ours  {mine[:300]}")
    print(f"programs: {sum(counts.values())} answers of Spark, {counts.get('same', 0)} the same, {counts.get('refused', 0)} refused, {counts.get('told', 0)} told, {len(bad)} wrong")
    return 1 if bad else 0


def main(args):
    if args[0] == "ask": return answers(int(args[1]), [int(n) for n in args[2].split(",")] if "," in args[2] else range(int(args[2]), int(args[3])), args[-1] == "inline")
    if args[0] == "recorded": return recorded(args[2] if args[1:2] == ["keep"] else None)
    if args[0] == "compare":
        old, new = run(args[1], sys.executable, *args[3:6]), run(args[2], sys.executable, *args[3:6])
    else:
        build = our_build()
        old, new = run(build, sys.executable, *args, "inline"), run(build, sys.executable, *args)
    found = compare(old, new)
    if args[0] != "compare":
        back = compare(new, old)
        found = tuple(sorted({*x, *y}) for x, y in zip(found, back))
    for what, names in zip(("broken", "refused only here", "different"), found):
        for n in names[:12]: print(f"{what} {n}: {program(int(n.split('.')[0]))[0][:int(n.split(' ')[0].split('.')[1]) + 1]}\n   {old.get(n, '')[:300]}\n   {new.get(n, '')[:300]}")
    print(f"programs: {len(old)} questions with {args[3] if args[0] == 'compare' else args[0]} cores, {sum(v == 'REFUSED' for v in new.values())} refused, {len(found[0])} broken, {len(found[1])} refused only here, {len(found[2])} different")
    # One query may be answered where its views are refused: what is not read is left out there before it is worked out. Which of the refusals are right, `recorded` says.
    return 1 if found[0] or found[2] or args[0] == "compare" and found[1] else 0


if __name__ == "__main__": sys.exit(main(sys.argv[1:]))
