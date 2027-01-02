"""The report of orders that have no rule, FERROROD_TIES and FERROROD_TIES_FAIL: see docs/ties.md. One query for each of the three answers, with each setting; the number at
the end equals the lines; two programs at once do not mix theirs.

usage: report.py path/to/ferrorod
"""
import json, os, re, shutil, subprocess, sys, tempfile

# The join is a race of two sides of its own rows, for which there is no rule. What a list of it shows, and what clears it.
KINDS = {"collect_list": 3, "max_by": 1, "monotonically_increasing_id": 1, "first": 2, "rows": 7, "limit": 1}
NO_RULE = {
    "list": ("select k, collect_list(v) l from jn group by k", "l", "collect_list(v)"),
    "window": ("select k, v, first(v + 7) over (partition by k) f from jn order by k, v", "f", "first((v + ?)) OVER (PARTITION BY k"),
    "view": ("select f from shown order by k", "f", "first(v)"),
    "rows": ("select k, v from jn", "", "the order of all rows"),
    "limit": ("select k, v from jn limit 3", "k", "LIMIT"),
    "best": ("select k, max_by(v, v % 2) m from jn group by k", "m", "max_by(v, (v % ?))"),
    "handed_on": ("select k, filter(l, x -> x > 2) l from (select k, collect_list(v) l from jn group by k)", "l", "collect_list(v)"),
    "compared": ("select k, array_sort(collect_list(v), (a, b) -> a % 2 - b % 2) l from jn group by k", "l", "collect_list(v)"),
    "numbered": ("select k, v, monotonically_increasing_id() i from jn", "", "monotonically_increasing_id()"),
}
KNOWN = {
    "known": "select k, collect_list(v) l from df group by k",
    "cleared": "select k, sort_array(collect_list(v)) l, size(collect_list(v)) n from jn group by k order by k",
    "agreed": "select k, first(k) l from jn group by k order by k",
    "counted": "select count(*) from jn",
    "one_best": "select k, max_by(v / 2, v) m, min_by(struct(k, v), v) n from jn group by k order by k",
    "compared_later": "select e.k, array_sort(l, (a, b) -> case when a.v < b.v then -1 when a.v > b.v then 1 else 0 end) s from (select k, collect_list(struct(v, k)) l from jn group by k) c join (select distinct k from df) e on c.k = e.k order by e.k",
    "dropped": "select k, v from (select *, row_number() over (partition by k order by v % 2) n from jn) order by k, v",
    "unread": "select k from shown order by k",
}
OPEN = {"left": "select k, v, row_number() over (partition by k order by v % 2) n from dealt limit 100"}

# These have no ORDER BY, so that the order of their rows is a second place.
ROWS_TOO = {"list", "limit", "best", "handed_on", "compared", "numbered"}
# Each place of a query has its line: level, kind, view, column, how many groups, the largest.
PLACES = {
    "two": ("select k, first(v) a, last(v + 1) b from jn group by k order by k", [("open", "first", "", "a", 7, 5), ("open", "last", "", "b", 7, 5)]),
    "below another": ("select max(f) m, first(f) n from (select f from shown)", [("open", "first", "shown", "m", 7, 5), ("open", "first", "", "n", 1, 7)]),
    "tie": ("select k, first(k || 'x') a from jn group by k order by k", [("tie", "first", "", "a", 7, 5)]),
    "one group": ("select k, first(if(k = 'k1', v, 0)) a from jn group by k order by k", [("open", "first", "", "a", 1, 5)]),
    "window": ("select k, v, first(v + 7) over (partition by k order by v % 2) f from jn order by k, v", [("open", "first", "", "f", 14, 3)]),
    "best of a flag": ("select sum(v) s from (select *, row_number() over (partition by k order by v % 2) n from jn) where n = 1", [("open", "row_number", "", "", 14, 3)]),
    "counted after a flag": ("select count(*) c from (select *, row_number() over (partition by k order by v % 2) n from jn) where n = 1", [("tie", "row_number", "", "", 14, 3)]),
    "equal rows": ("select 1 a from jn limit 3", [("tie", "limit", "", "a", 1, 30)]),
    "bits": ("select k, sum(x) a, stddev(x) b from real group by k order by k", [("open", "bits", "", "a", 7, 5), ("open", "bits", "", "b", 7, 5)]),
    "bits of a window": ("select k, v, sum(x) over (partition by k order by v % 2) a from real order by k, v", [("open", "bits", "", "a", 14, 3)]),
    "no bits": ("select k, sum(h) a, avg(v) b, sum(v) c from real group by k order by k", []),
    "no bits of a window": ("select k, v, sum(h) over (partition by k) a, avg(v) over (partition by k order by v % 2) b from real order by k, v", []),
    "a running sum": ("select k, v, sum(h) over (partition by k order by v % 2 rows between unbounded preceding and current row) a from real order by k, v", [("open", "sum", "", "a", 14, 3)]),
    "function": ("select k, first(plus(v, 2)) a from jn group by k order by k", [("open", "first", "", "a", 7, 5)]),
    "another function": ("select k, first(minus(v, 2)) a from jn group by k order by k", [("open", "first", "", "a", 7, 5)]),
    "one row each": ("select k, v, first(v) a from jn group by k, v order by k, v", []),
}


def program(all):
    from pyspark.sql import SparkSession
    from refusal import is_refusal
    s = SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions", 1).getOrCreate()
    s.conf.set("spark.sql.shuffle.partitions", 1)
    s.createDataFrame([(f"k{i % 7}", i) for i in range(30)], "k string, v int").createOrReplaceTempView("df")
    s.sql("select d.* from df d join (select distinct k from df) e on d.k = e.k").createOrReplaceTempView("jn")
    s.sql("select k, first(v) f from jn group by k").createOrReplaceTempView("shown")
    s.range(0, 3000, 1, 5).selectExpr("id % 7 k", "id v").repartition(3).createOrReplaceTempView("dealt")
    s.sql("select k, v, v * 0.1D x, v * 0.5D h from jn").createOrReplaceTempView("real")
    for name, f in (("plus", lambda a, b: a + b), ("minus", lambda a, b: a - b)): s.udf.register(name, f, "int")
    for name, q in all.items():
        try: print(name.replace(" ", "_"), json.dumps(s.sql(q).collect()))
        except Exception as e:
            assert is_refusal(str(e)), e
            print(name.replace(" ", "_"), "REFUSED", str(e).split(" yet: ")[1].split("\n")[0])
    # Somebody else writes over the file below a view that has its rows. The run for the report may not keep that from the question itself.
    with tempfile.TemporaryDirectory() as at:
        for i in (1, 2): s.range(i, 2 * i).coalesce(1).write.parquet(f"{at}/{i}")
        s.sql(f"create temp view filed as select id from parquet.`{at}/1`")
        s.sql("select id + 1 id from filed").createOrReplaceTempView("above")
        for i in (1, 2):
            print(f"written-{i}", json.dumps(s.sql("select count(*), sum(id) from above").collect()))
            own, new = (next(f"{at}/{k}/{f}" for f in os.listdir(f"{at}/{k}") if f.startswith("part-")) for k in (1, 2))
            shutil.copyfile(new, own); os.utime(own, (4e9, 4e9))


def looked_at(at):
    """Looking must not change what is looked at: every call of a function is written down, and every command that writes is there once."""
    import pandas as pd
    from pyspark.sql import SparkSession, functions as F
    from refusal import is_refusal
    s = SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions", 1).getOrCreate()
    s.conf.set("spark.sql.shuffle.partitions", 1)
    s.createDataFrame([(f"k{i % 7}", i) for i in range(30)], "k string, v int").createOrReplaceTempView("df")
    jn = s.sql("select d.* from df d join (select distinct k from df) e on d.k = e.k")
    jn.createOrReplaceTempView("jn")
    log = at + "/calls"
    def wrote(what):
        with open(log, "a") as f: f.write(what + "\n")
    def called():
        try: all = open(log).read().split()
        except FileNotFoundError: return {}
        os.remove(log)
        return {n: all.count(n) for n in sorted(set(all))}
    def said(name, f):
        try: answer = repr(f())
        except Exception as e:
            assert is_refusal(str(e)), e
            answer = "REFUSED"
        print(name, json.dumps([answer, called()]))
    def one(v): wrote("one"); return v + 1
    s.udf.register("one", one, "int")
    plus = F.udf(lambda v: (wrote("plus"), v + 2)[1], "int")
    @F.pandas_udf("int")
    def frame(v): wrote("frame"); return v + 3
    def mapped(all):
        for p in all: wrote("mapped"); yield p
    def grouped(p): wrote("grouped"); return p.head(1)
    first = lambda f: f.groupBy("k").agg(F.first("v").alias("f"))
    said("sql", lambda: s.sql("select k, first(one(v)) f from jn group by k").collect())
    said("sql above", lambda: s.sql("select k, one(f) from (select k, first(v) f from jn group by k)").collect())
    said("column", lambda: jn.select("k", plus("v").alias("v")).groupBy("k").agg(F.collect_list("v")).collect())
    said("pandas", lambda: jn.select("k", frame("v").alias("v")).limit(3).collect())
    said("mapInPandas", lambda: first(jn.mapInPandas(mapped, "k string, v int")).collect())
    said("applyInPandas", lambda: jn.groupBy("k").applyInPandas(grouped, "k string, v int").collect())
    twice = jn.select("k", plus("v").alias("v"))
    said("once", twice.collect)
    said("the same again", twice.collect)
    kept = first(twice).cache()
    said("cached", kept.count)
    said("from the cache", kept.collect)
    first(twice).createOrReplaceTempView("seen")
    said("a view", lambda: s.sql("select * from seen").collect())
    said("a view again", lambda: s.sql("select f from seen where f > 1").collect())
    said("foreach", lambda: jn.foreach(lambda r: wrote("row")))
    said("foreachPartition", lambda: jn.foreachPartition(lambda rows: wrote("part")))
    said("rand", lambda: s.sql("select k, first(v) f from (select k, v + rand(7) v from jn) group by k").collect())
    def written(name, f):
        said(name, f)
        for t in ["t", "u"]: said(name + ", then " + t, lambda: sorted(map(repr, s.table(t).collect())))
    s.sql("create table t (k string, v int) using parquet")
    s.sql("create table u (k string, v int) using delta")
    written("append", lambda: first(jn).write.mode("append").insertInto("t"))
    written("insert", lambda: s.sql("insert into u select k, first(one(v)) from jn group by k").collect())
    written("merge", lambda: s.sql("merge into u using (select k, first(v) v from jn group by k) n on u.k = n.k and n.v > 2 when matched then update set v = u.v + 100 when not matched then insert *").collect())
    written("update", lambda: s.sql("update u set v = v + 1 where v > 3").collect())
    written("delete", lambda: s.sql("delete from u where v > 105").collect())
    for _ in range(2): said("files", lambda: first(jn).write.mode("append").parquet(at + "/p"))
    said("files, then", lambda: os.path.exists(at + "/p") and (s.read.parquet(at + "/p").count(), len([f for f in os.listdir(at + "/p") if f.endswith(".parquet")])))


def places(binary, check, started, ended):
    """Every place is found, also behind another one. What is in the file of known places is passed over, and only that."""
    with tempfile.TemporaryDirectory() as at:
        def asked(known=None, **env):
            path = at + "/told.jsonl"
            if os.path.exists(path): os.remove(path)
            if known is not None:
                with open(at + "/known.jsonl", "w") as f: f.writelines(json.dumps(l) + "\n" for l in known)
                env["FERROROD_TIES_KNOWN"] = at + "/known.jsonl"
            said, err = ended(started("--places", FERROROD_TIES=path, **env))
            return {n.replace("_", " "): a for n, a in said.items()}, [json.loads(l) for l in open(path)], err
        plain = {n.replace("_", " "): a for n, a in ended(started("--places"))[0].items()}
        said, lines, _ = asked()
        check("the report changes no answer with more places", said == plain, said)
        got = [(l["level"], l["kind"], l["view"], l["column"], l.get("groups"), l.get("largest")) for l in lines[:-1]]
        want = [w for _, all in PLACES.values() for w in all]
        for a, b in zip(got, want): check("a line for each place", a == b, (a, b))
        check("as many lines as places", len(got) == len(want), got)
        own = [l for l in lines if "(v, ?))" in l.get("expression", "")]
        check("a place says which function it has", [l["expression"] for l in own] == ["first(plus(v, ?))", "first(minus(v, ?))"] and own[0]["name"] != own[1]["name"], own)
        check("queries and places at the end", (lines[-1]["queries"], lines[-1]["places"]) == (sum(bool(all) for _, all in PLACES.values()), len(want)), lines[-1])
        refused = lambda said: {n for n, a in said.items() if a.startswith("REFUSED")}
        reads = {n for n, (_, all) in PLACES.items() if any(l == "open" and k != "bits" for l, k, *_ in all)}
        bits = {n for n, (_, all) in PLACES.items() if any(k == "bits" for _, k, *_ in all)}
        check("1 refuses what reads an order", refused(asked(FERROROD_TIES_FAIL="1")[0]) == reads)
        check("bits refuses the last digits too", refused(asked(FERROROD_TIES_FAIL="rows,bits")[0]) == reads | bits)
        # The way in docs/ties.md from a report to the file.
        docs = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "docs", "ties.md")).read()
        with open(at + "/known.py", "w") as f: f.write(re.search(r"<!-- known.py -->\n((?:    .*\n)+)", docs).group(1).replace("\n    ", "\n")[4:])
        with open(at + "/report.jsonl", "w") as f: f.writelines(json.dumps(l) + "\n" for l in lines)
        made = subprocess.run([sys.executable, at + "/known.py", "seen by me", at + "/report.jsonl"], capture_output=True, text=True, check=True).stdout
        known = [json.loads(l) for l in made.splitlines()]
        said, rest, _ = asked(known, FERROROD_TIES_FAIL="rows,bits")
        check("nothing that is known is told or refused", said == plain and [l["level"] for l in rest] == ["known"] * len({l["name"] for l in known}) + ["end"] and rest[-1]["known"] == len(want) and rest[-1]["met_no_query"] == [], rest)
        two = [l for l in known if l["column"] == "a" and l["expression"] == "first(v)"]
        said, rest, _ = asked(two + [{**two[0], "name": "0" * 12}])
        check("a second place behind a known one is told", [(l["level"], l.get("column")) for l in rest[:2]] == [("open", "b"), ("known", None)] and len([l for l in rest if l["level"] in ("open", "tie")]) == len(want) - 1, rest)
        check("who met no query is named", rest[-1]["met_no_query"] == ["0" * 12] and rest[-1]["known"] == 1, rest[-1])
        for key, value in [("column", "z"), ("rule", "there is no rule yet for another plan"), ("level", "tie"), ("name", "1" * 12)]:
            rest = asked([{**two[0], key: value}])[1]
            check(f"another {key} is not known", len(rest) == len(lines) and rest[-1]["known"] == 0, rest)
        for bad, why in [({**two[0], "reason": " "}, "line 1 has no reason"), ({"name": "x"}, "line 1 has no rule")]:
            with open(at + "/known.jsonl", "w") as f: f.write(json.dumps(bad))
            out, err = started("--places", FERROROD_TIES_KNOWN=at + "/known.jsonl").communicate()
            check("a list that is not right stops the run: " + why, why in err and "two" not in out, err[-300:])

        # One line at the end of pytest, or none. The names of tests are in the report.
        with open(at + "/test_it.py", "w") as f: f.write(TESTS)
        def tested(*args, **env):
            env = {**{k: v for k, v in os.environ.items() if not k.startswith("FERROROD_TIES") and k != "FERROROD_SHUFFLE"}, **env}
            r = subprocess.run([binary, "run", sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-W", "error", *args, "test_it.py"], cwd=at, env=env, capture_output=True, text=True)
            return r.returncode, [l for l in r.stdout.splitlines() if l.startswith("ferrorod:")]
        check("pytest says how many there were", (said := tested(FERROROD_TIES="all-%p.jsonl"))[0] == 0 and len(said[1]) == 1 and said[1][0].startswith("ferrorod: 1 place shows an open order (1 first), 1 only all rows in one, 1 only the last digits of a sum: all-"), said)
        told = [json.loads(l) for f in os.listdir(at) if f.startswith("all-") for l in open(f"{at}/{f}")]
        check("with the test", {l["test"] for l in told if l["level"] == "open"} == {"test_it.py::test_first[28]", "test_it.py::test_rows"}, told)
        check("pytest says nothing where nothing is", (said := tested("-k", "sure", FERROROD_TIES="none.jsonl")) == (0, []), said)
        gone = {"level": "open", "name": "0" * 12, "column": "", "rule": "gone"}
        with open(at + "/one.jsonl", "w") as f: f.writelines(json.dumps({**l, "reason": "seen"}) + "\n" for l in [l for l in told if l["level"] == "open"] + [gone])
        check("pytest says which known places met no query", (said := tested(FERROROD_TIES="known.jsonl", FERROROD_TIES_KNOWN="one.jsonl")) == (0, ["ferrorod: 3 of 4 known ones passed over, no query met 000000000000"]), said)
        check("pytest says the number when a test fails", any(r[0] == 1 and r[1] == [f"ferrorod: open orders were shuffled with FERROROD_SHUFFLE={n}, which gives the same ones again"] for n in range(1, 9) for r in [tested(FERROROD_SHUFFLE=str(n))]))


TESTS = '''
import pytest
from pyspark.sql import SparkSession
@pytest.fixture(scope="session")
def s():
    s = SparkSession.builder.master("local[1]").config("spark.sql.shuffle.partitions", 1).getOrCreate()
    s.conf.set("spark.sql.shuffle.partitions", 1)
    s.createDataFrame([(f"k{i % 7}", i, i * 0.1) for i in range(30)], "k string, v int, x double").createOrReplaceTempView("df")
    s.sql("select d.* from df d join (select distinct k from df) e on d.k = e.k").createOrReplaceTempView("jn")
    return s
@pytest.mark.parametrize("n", [28])
def test_first(s, n): assert s.sql("select k, first(v) f from jn group by k order by k").collect()[0].f == n
def test_rows(s): assert len(s.sql("select k, v from jn").collect()) == 30 and round(s.sql("select sum(x) a from jn").collect()[0].a, 6) == 43.5
def test_sure(s): assert s.sql("select k, max(v) f from jn group by k order by k").collect()[0].f == 28
'''


def main(binary):
    wrong, binary = [], os.path.abspath(binary)
    def check(what, ok, seen=""):
        if not ok: wrong.append(what); print(f"WRONG {what}: {str(seen)[:600]}")
    def started(*args, **env):
        env = {**{k: v for k, v in os.environ.items() if not k.startswith("FERROROD_TIES") and k != "FERROROD_SHUFFLE"}, **env}
        return subprocess.Popen([binary, "run", sys.executable, "-W", "ignore", os.path.abspath(__file__), *(args or ["--program"])], env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    def ended(p):
        out, err = p.communicate()
        check("the program ends well", p.returncode == 0, err)
        return dict(l.split(" ", 1) for l in out.splitlines()), [l for l in err.splitlines() if l.startswith("ferrorod:")]
    def lines_are_right(how, lines):
        want = [w for name in NO_RULE for w in [name] + ["rows"] * (name in ROWS_TOO)]
        check(f"{how}: one line for each place without a rule, and one at the end", len(lines) == len(want) + 1, lines)
        for name, l in zip(want, lines):
            _, column, call = NO_RULE[name]
            check(f"{how}: the line of {name}", l["level"] == "open" and l["kind"] in KINDS and (l["kind"] == "rows") == (name == "rows") and l["column"] == column and l["expression"].startswith(call) and l["rule"].startswith("there is no rule yet for " + ("" if name == "rows" else "the two sides")) and l["line"].endswith("report.py:" + here) and re.fullmatch("[0-9a-f]{12}", l["name"]), l)
        check(f"{how}: the number at the end", lines[-1:] == [{"level": "end", "queries": len(NO_RULE), "places": len(want), "kinds": KINDS}], lines[-1:])
    here = next(str(i) for i, l in enumerate(open(__file__), 1) if "s.sql(q).collect()" in l)

    answers, said = ended(started())
    check("nothing is said when nobody asks", not said, said)
    for n in answers: check(f"{n} is {'refused' if n in OPEN else 'answered'}", answers[n].startswith("REFUSED") == (n in OPEN), answers[n])
    check("a view sees the new file", (answers["written-1"], answers["written-2"]) == ("[[1, 2]]", "[[2, 7]]"), answers)
    told, said = ended(started(FERROROD_TIES="-"))
    check("the report changes no answer", told == answers, told)
    check("a line for each in the errors, and the number", len(said) == len(NO_RULE) + len(ROWS_TOO) + 1 and said[-1].startswith(f"ferrorod: {len(NO_RULE)} queries showed an order for which there is no rule yet, in {len(said) - 1} places: "), said)
    with tempfile.TemporaryDirectory() as at:
        # Two at once, each with its own file, and two with one file.
        both = [started(FERROROD_TIES=f"{at}/own-%p.jsonl") for _ in range(2)] + [started(FERROROD_TIES=f"{at}/one.jsonl") for _ in range(2)]
        for p in both: check("the report in a file changes no answer", ended(p) == (answers, []))
        for p in both[:2]:
            mine = [f for f in os.listdir(at) if f.startswith("own-")]
            check("a file for each process", len(mine) == 2, mine)
        for f in mine: lines_are_right("own file", [json.loads(l) for l in open(f"{at}/{f}")])
        one = [json.loads(l) for l in open(f"{at}/one.jsonl")]
        check("lines of two programs in one file stay whole", len(one) == 2 * len(NO_RULE) + 2 * len(ROWS_TOO) + 2 and sum(l.get("queries", 0) for l in one) == 2 * len(NO_RULE), one)
        refused, said = ended(started(FERROROD_TIES_FAIL="1", FERROROD_TIES=f"{at}/fail.jsonl"))
        lines_are_right("refused too", [json.loads(l) for l in open(f"{at}/fail.jsonl")])
        strict, _ = ended(started(FERROROD_TIES_FAIL="rows"))
    for n in answers:
        check(f"{n} with FERROROD_TIES_FAIL=rows", strict[n].startswith("REFUSED") if n == "rows" else strict[n] == refused[n], strict[n])
        if n in NO_RULE and n != "rows": check(f"{n} is refused with FERROROD_TIES_FAIL", refused[n].startswith("REFUSED") and "there is no rule yet for" in refused[n], refused[n])
        else: check(f"{n} is as before with FERROROD_TIES_FAIL", refused[n] == answers[n], refused[n])
    places(binary, check, started, ended)
    seen = {}
    for how in ["", "ties", "fail"]:
        with tempfile.TemporaryDirectory() as at:
            env = {"ties": {"FERROROD_TIES": f"{at}/ties.jsonl"}, "fail": {"FERROROD_TIES_FAIL": "1"}}.get(how, {})
            p = started("--looked-at", at, **env)
            out, err = p.communicate()
            check(f"the program with every way to call a function ends well {how}", p.returncode == 0, err[-600:])
            seen[how] = [l.replace(at, "") for l in out.splitlines()]
            if how == "ties":
                lines = [json.loads(l) for l in open(f"{at}/ties.jsonl")]
                check("every query was checked", all(l["level"] in ("open", "tie", "end") for l in lines), lines)
                check("and the orders were told", len(lines) > 12, lines)
    for a, b in zip(seen[""], seen["ties"]): check("the report calls no function and writes nothing", a == b, (a, b))
    check("as many queries", len(seen[""]) == len(seen["ties"]) == len(seen["fail"]) > 30, [len(x) for x in seen.values()])
    for l in seen["fail"]: check("no function is called twice for what is refused", not any(n > 30 for n in json.loads(l[l.index(" ["):])[1].values()), l)
    print(f"report: {len(answers) + len(seen[''])} queries in 25 programs, {len(wrong)} wrong")
    return 1 if wrong else 0


if __name__ == "__main__": sys.exit(program({**{n: q[0] for n, q in NO_RULE.items()}, **KNOWN, **OPEN}) if sys.argv[1] == "--program" else program({n: q[0] for n, q in PLACES.items()}) if sys.argv[1] == "--places" else looked_at(sys.argv[2]) if sys.argv[1] == "--looked-at" else main(sys.argv[1]))
