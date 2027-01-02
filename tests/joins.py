"""Joins drawn by chance: two to four sides of any origin, keys that are NULL, conditions that fail for a row, and somebody who reads the result. Grids made by hand ask what
their author thought of. These found rows that were lost, and conditions asked in another order than Spark asks them (spec/Turns.lean).

usage: joins.py ours        `ferrorod run python joins.py ours` holds the answers against joins.json
       joins.py told        the same with FERROROD_TIES_FAIL=1: what is not the answer of Spark is refused or an error, and it is counted how many are neither
       joins.py luck        with FERROROD_TIES=FILE and FERROROD_TIES_LUCK=1: whoever differs from Spark has to be told that the question leaves it open, and it is counted what is told of the others
       joins.py show SEED   the questions with these seeds and their answers
       joins.py spark       with a real Spark 4.0: writes its answers there. With seeds it asks these again, and keeps every answer that it gets

A question is known by its seed. An entry is the seed, a sum of the text of the question, and the answer of Spark: a list where it gives now one and now another. A fourth part is what ferrorod
answers instead, and docs/differences.md says why. An answer longer than its digest is kept as that."""
import collections, hashlib, json, os, random, re, sys, tempfile, zlib
from pyspark.sql import SparkSession

BOOK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "joins.json")
# The first ones have sides that were handed over and two conditions that fail or may not.
# From GUARDED on WHERE has a condition on both sides that fails, and one on a side alone that sends such rows away.
FIRST, GUARDED, ALL = 700, 2700, 3000
JOINS = ["join", "left join", "left join", "right join", "full join", "left semi join", "left anti join"]
TOPS = ["select k from ({})", "select * from ({})", "select max(k) x from ({})", "select distinct k from ({})", "select count(*) n from ({})", "select k,count(*) n from ({}) group by k", "with j as ({}) select j.k from j left join j i on i.k=j.k"]
MORE_TOPS = TOPS + ["select k,v from ({}) where k is not null", "select k from ({}) where k<3", "select k,row_number() over(partition by k order by v,s) r from ({})", "select * from ({}) order by k,v,s limit 3", "select k from ({}) union all select k from c",
                    "select i.k from a i left join ({}) j on i.k=j.k", "select i.k from a i where i.k in (select k from ({}))", "with j as ({}) select k from j where v<4 union all select v from j"]


def source(r, wide):
    if not wide:
        t = r.choice("aabbccdde")
        return r.choice([t, t, f"(select k,count(*) v,max(s) s from {t} group by k)", f"(select distinct k,v,s from {t})", f"(select k,v,s from (select *,row_number() over(partition by k order by v,s) r from {t}) where r=1)",
                         f"(select * from {t} where v>{r.randrange(5)})", f"(select k,v,s from {t} union all select v,k,s from {r.choice('abcd')})"])
    t, u = (r.choice("aabbccdde") + r.choice(["", "", "_v", "_f", "_f"]) for _ in "12")
    return r.choice([t, t, t, f"(select k,count(*) v,max(s) s from {t} group by k)", f"(select k,min(v) v,max(s) s from {t} group by k)", f"(select distinct k,v,s from {t})", f"(select k,v,s from (select *,row_number() over(partition by k order by v,s) r from {t}) where r=1)",
                     f"(select k,v,s from (select *,row_number() over(partition by v order by k,s) r from {t}) where r=1)", f"(select k,v,s from (select *,sum(v) over(partition by k) r from {t}))", f"(select * from {t} where v>{r.randrange(5)})",
                     f"(select k,v,s from {t} union all select v,k,s from {u})", f"(select * from {t} order by k,v,s limit {r.randrange(1, 5)})", f"(select k+0 k,v,s from {t})", f"(select x.k,y.v,x.s from {t} x left join {u} y on y.k=x.k)",
                     f"(select * from {t} where k is not null)", f"(select k,v,s from {t} where k in (select v from {u}))"])


def condition(r, x, ys, wide):
    y = r.choice(ys)
    out = [f"{x}.k={y}.k", f"{x}.k={y}.k", f"{x}.k={y}.v", f"{x}.v={y}.k and {x}.v<{r.randrange(2, 7)}", f"{x}.k={y}.k and {r.choice(ys)}.v>{r.randrange(4)}", f"{x}.k={y}.k and 6/{r.choice([x, y])}.v>1", f"{x}.k={y}.k and try_cast({x}.s as int)>0"]
    if not wide: return r.choice(out)
    z = r.choice([x, y])
    out += [f"{x}.k={y}.k and {z}.k<{r.randrange(2, 5)} and 6/{z}.v>1", f"{x}.k={y}.k and 6/{z}.v>1 and {z}.k<{r.randrange(2, 5)}", f"{x}.k={y}.k and {z}.k is not null and 6/{x}.v>1", f"{x}.k<=>{y}.k and 6/{z}.v>1", f"{x}.k={y}.k and cast({z}.s as int)>0",
            f"{x}.k={y}.k and {y}.k in (1,2) and 6/{x}.v>1", f"{x}.k={y}.k and {x}.v<{y}.v", f"{x}.k<{y}.k and 6/{z}.v>1"]
    return r.choice(out)


def guarded(r, seen):
    x, y = r.sample(seen, 2) if len(seen) > 1 else seen * 2
    guard, fails = r.choice([(f"{x}.v>0", f"6/{x}.v>{y}.k"), (f"{x}.v<>0", f"{y}.v+6/{x}.v>1"), (f"{x}.s<>'x'", f"cast({x}.s as int)<={y}.v"), (f"coalesce({x}.s,'x')<>'x'", f"cast({x}.s as int)<{y}.k+{r.randrange(3)}"),
                             (f"{x}.s in ('1','2')", f"{y}.v>=cast({x}.s as int)"), (f"{x}.v>0 and {y}.k<4", f"6/{x}.v>{y}.k"), (f"{y}.k is not null", f"6/{x}.v>{y}.k")])
    parts = [guard, fails] if r.random() < .7 else [fails, guard]
    if r.random() < .3: parts.insert(r.randrange(3), f"{r.choice(seen)}.k<{r.randrange(2, 5)}")
    return " where " + " and ".join(parts)


def body(r, wide, guards=False):
    text, seen = source(r, wide) + " t0", ["t0"]
    for i in range(1, r.randrange(2, 5)):
        join, x = r.choice(JOINS), f"t{i}"
        text += f" {join} {source(r, wide)} {x} on {condition(r, x, seen, wide)}"
        if "semi" not in join and "anti" not in join: seen.append(x)
    where = ["", "", f" where {r.choice(seen)}.v<{r.randrange(2, 7)}", f" where exists(select 1 from {r.choice('abcde')} q where q.k={r.choice(seen)}.v)", f" where {r.choice(seen)}.k in (select v from {r.choice('abcd')})"]
    if wide: z = r.choice(seen); where += [f" where {z}.k<3 and 6/{z}.v>1", f" where 6/{z}.v>1", f" where {z}.k is null", f" where 6/{z}.v>1 and {r.choice(seen)}.k=1"]
    w, h = guarded(r, seen) if guards else r.choice(where), r.choice(seen)
    return f"select {h}.* from {text}{w}" if r.random() < .6 else f"select {h}.k,{r.choice(seen)}.v,{h}.s from {text}{w}"


def question(seed):
    r, wide = random.Random(seed), seed >= FIRST
    inner = body(r, wide, seed >= GUARDED)
    return r.choice(MORE_TOPS if wide else TOPS).format(inner)


def tables(s, folder):
    z = random.Random(7)
    for t in "abcd":
        rows = [(z.choice([1, 2, 3, 4, None]), z.randrange(6), z.choice(["1", "2", "x"])) for _ in range(z.choice([4, 6, 8]))]
        s.createDataFrame(rows, "k int,v int,s string").createOrReplaceTempView(t)
        s.sql(f"create or replace temporary view {t}_v as select cast(k as int) k,v,s from values {','.join('(%s,%d,%r)' % ('null' if k is None else k, v, x) for k, v, x in rows)} t(k,v,s)")
        s.table(t).coalesce(1).write.parquet(f"{folder}/{t}")
        s.read.parquet(f"{folder}/{t}").createOrReplaceTempView(t + "_f")
    for end in ("", "_v", "_f"): s.sql(f"create or replace temporary view e{end} as select * from a{end} where v>90")


def answer(s, q, whole=False):
    try: rows = str(sorted(map(str, map(tuple, s.sql(q).collect()))))
    except Exception as e: return (re.search(r"[A-Z][A-Z_]{5,}[A-Z.]*", str(e)) or [str(e)[:80]])[0]
    short = hashlib.md5(rows.encode()).hexdigest()
    return rows if whole or len(rows) <= len(short) else short


def luck(s, asked):
    "Asks each question, and holds what is told of it against whether Spark gives the same answer."
    ties, kinds, silent = os.environ["FERROROD_TIES"], collections.Counter(), 0
    for i, q, want in asked:
        before = os.path.getsize(ties) if os.path.exists(ties) else 0
        got = answer(s, q)
        told = set()
        if os.path.exists(ties):
            with open(ties) as f:
                f.seek(before)
                told = {line["level"] for line in map(json.loads, f) if line["level"].startswith("luck-")}
        if got == "UNSUPPORTED_FEATURE": kinds["refused"] += 1; continue
        same = got == want
        # The answers here are without their order.
        open_ = told - {"luck-order"}
        kinds["as Spark" if same else "not as Spark", "an error" if re.fullmatch("[A-Z_.]+", got) else "rows", " ".join(sorted(open_)) or "fixed"] += 1
        if not same and not open_: silent += 1; print("SILENT ", i, q, "\n    spark:   ", want, "\n    ferrorod:", answer(s, q, True))
    for kind, n in sorted(kinds.items(), key=str): print(f"{n:6} {kind}")
    print(f"{len(asked)} questions, {silent} that are not as in Spark and nobody was told")
    return 1 if silent else 0


if __name__ == "__main__":
    way, seeds = sys.argv[1], list(map(int, sys.argv[2:]))
    s = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2").config("spark.sql.ansi.enabled", "true").config("spark.ui.enabled", "false").getOrCreate()
    tables(s, tempfile.mkdtemp())
    if way == "show":
        for i in seeds: print(i, question(i), "\n   ", answer(s, question(i), True))
        sys.exit()
    book, bad, other, silent = json.load(open(BOOK)) if way != "spark" or seeds else [], 0, 0, 0
    if way == "spark":
        by = {e[0]: e for e in book}
        for i in seeds or range(ALL):
            old = by.get(i, [i, 0, []])[2]
            got = sorted({*([old] if isinstance(old, str) else old), *(answer(s, question(i)) for _ in range(4 if seeds else 1))})
            by[i] = [i, zlib.crc32(question(i).encode()), got[0] if len(got) == 1 else got, *by.get(i, [])[3:]]
        with open(BOOK, "w") as f: f.write("[\n" + ",\n".join(json.dumps(by[i]) for i in sorted(by)) + "\n]\n")
        sys.exit()
    assert [e[:2] for e in book] == [[i, zlib.crc32(question(i).encode())] for i in range(ALL)], "joins.json is of other questions"
    if way == "luck": sys.exit(luck(s, [(e[0], question(e[0]), e[2]) for e in book]))
    for i, _, want, *ours in book:
        got = answer(s, question(i))
        if got == want or isinstance(want, list) and got in want: continue
        if way == "told" and got == "UNSUPPORTED_FEATURE": other += 1; continue
        if ours and (got == ours[0] or isinstance(ours[0], list) and got in ours[0]):
            other += 1; silent += way == "told" and not re.fullmatch("[A-Z_.]+", got)
            continue
        bad += 1; print("WRONG  ", i, question(i), "\n    spark:   ", want, "\n    ferrorod:", answer(s, question(i), True))
    print(f"{len(book)} joins drawn by chance, {other} of them known to differ, {f'{silent} of these by rows that are not told, ' if way == 'told' else ''}{bad} wrong")
    sys.exit(1 if bad else 0)
