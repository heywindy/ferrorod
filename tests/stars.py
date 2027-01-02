"""A question that is read through a star, or under another name, has to give its own rows, and so it has when a part of it is laid down as a table first. Needs no Spark: each question is
compared with itself.

usage: ferrorod run python stars.py [HOW MANY [SEED]]

`SELECT c.* FROM (..) c` and `SELECT c.*, 1 FROM (..) c` once gave NULL for what a LEFT JOIN had found, as nobody inside knew what `c.*` reads (`past_the_alias` in spec/Reads.lean). The questions
are drawn: tables, joins of every kind with one row for each key on a side, groups, DISTINCT, windows, UNION ALL and WHERE, one inside of another. What goes wrong
between two steps, because one of them is told too little of the other, shows when the rows between them are kept: then each step stands alone. An order that nobody asked for may be another one."""
import random, shutil, sys, tempfile
from pyspark.sql import Row, SparkSession, functions as F

WAYS = {
    "star": lambda s, q: s.sql(f"SELECT c.* FROM ({q}) c"),
    "star and more": lambda s, q: s.sql(f"SELECT c.*, 1 AS more FROM ({q}) c").drop("more"),
    "more before": lambda s, q: s.sql(f"SELECT 1 AS more, c.* FROM ({q}) c").drop("more"),
    "star of a star": lambda s, q: s.sql(f"SELECT d.* FROM (SELECT c.* FROM ({q}) c) d"),
    "WITH": lambda s, q: s.sql(f"WITH c AS ({q}) SELECT c.* FROM c"),
    "beside one row": lambda s, q: s.sql(f"SELECT c.* FROM ({q}) c CROSS JOIN (SELECT 1 AS one) o"),
    "EXCEPT": lambda s, q: s.sql(f"SELECT * EXCEPT (n), n FROM ({q}) c"),
    "WITH and EXCEPT": lambda s, q: s.sql(f"WITH c AS ({q}), d AS (SELECT c.* FROM c) SELECT * EXCEPT (k), k FROM d").select("k", "v", "n"),
    "one side and EXCEPT": lambda s, q: s.sql(f"SELECT c.* EXCEPT (v), c.v + 0 AS v FROM ({q}) c CROSS JOIN (SELECT 1 AS one) o").select("k", "v", "n"),
    "the names": lambda s, q: s.sql(f"SELECT c.k, c.v, c.n FROM ({q}) c"),
    "alias": lambda s, q: s.sql(q).alias("c").select("c.*"),
    "alias and more": lambda s, q: s.sql(q).alias("c").select("c.*", F.lit(1).alias("more")).drop("more"),
}

AT = tempfile.mkdtemp(prefix="stars")
AGAIN = iter(range(10**9))


def written(d):
    at = f"{AT}/{next(AGAIN)}"
    d.write.parquet(at)
    return d.sparkSession.read.parquet(at)


def made(d, insert):
    s, name = d.sparkSession, f"made{next(AGAIN)}"
    d.createOrReplaceTempView("given")
    if insert:
        s.sql(f"CREATE TABLE {name} (k INT, v BIGINT, n BIGINT) USING parquet LOCATION '{AT}/{name}'")
        s.sql(f"INSERT INTO {name} SELECT c.* FROM given c")
    else:
        s.sql(f"CREATE TABLE {name} USING parquet LOCATION '{AT}/{name}' AS SELECT c.* FROM given c")
    return s.table(name)


# Every way for the rows to leave: who keeps or writes them says otherwise what it reads than who collects them.
OUT = {
    "localCheckpoint": lambda d: d.localCheckpoint().collect(),
    "localCheckpoint later": lambda d: d.localCheckpoint(eager=False).collect(),
    "cache": lambda d: d.cache().collect(),
    "parquet": lambda d: written(d).collect(),
    "CREATE TABLE AS": lambda d: made(d, False).collect(),
    "INSERT": lambda d: made(d, True).collect(),
    "unionByName": lambda d: d.unionByName(d).distinct().unionByName(d).exceptAll(d.distinct()).collect(),
    "exceptAll": lambda d: d.collect() + d.exceptAll(d).collect(),
    "toArrow": lambda d: [Row(**r) for r in d.toArrow().to_pylist()],
    "toLocalIterator": lambda d: list(d.toLocalIterator()),
    "first": lambda d: d.collect() if d.count() != 1 else [d.first()],
}


def view(s, q):
    s.sql(q).createOrReplaceTempView("seen")
    return s.sql("SELECT c.* FROM seen c")


WAYS["view"] = view


# What is asked of such a question: often only some of its columns.
OUTER = [
    "SELECT * FROM {} c", "SELECT c.* FROM {} c", "SELECT v FROM {} c", "SELECT n FROM {} c", "SELECT c.* FROM {} c WHERE v > 1", "SELECT c.k, c.v FROM {} c WHERE n IS NOT NULL", "SELECT c.k FROM {} c WHERE n IS NULL", "SELECT c.* FROM {} c WHERE coalesce(v, 0) = 0", "SELECT count(*) a FROM {} c WHERE v IS NULL OR n IS NULL",
    "SELECT k, count(n) m FROM {} c GROUP BY k", "SELECT DISTINCT k, n FROM {} c", "SELECT max(v) a, count(n) b FROM {} c", "SELECT c.k, c.n, b.v FROM b LEFT JOIN {} c ON b.k = c.k", "SELECT d.v FROM (SELECT c.* FROM {} c) d WHERE k < 4",
]


def drawn(r, depth, parts):
    """Always the columns k, v and n. `parts`: the questions inside, each in its brackets."""
    if depth == 0 or r.random() < 0.1:
        return f"SELECT k, v, n FROM {r.choice('abf')}"
    one = f"({drawn(r, depth - 1, parts)})"
    parts.append(one)
    kind = r.choice(["side", "side", "side", "side", "group", "distinct", "window", "where", "star", "both", "union"])
    if kind == "side":
        other = f"({drawn(r, r.randrange(depth), parts)})"
        parts.append(other)
        what = r.choice(["count(*) c, max(v) m", "sum(v) c, count(n) m", "max(v) c, min(n) m", "min(n) c, count(DISTINCT v) m"])
        side = r.choice([f"(SELECT k, {what} FROM {other} o GROUP BY k)", f"(SELECT k, {what} FROM {other} o GROUP BY k)", f"(SELECT DISTINCT k, k c, k + 1 m FROM {other} o)"])
        how = r.choice(["LEFT", "LEFT", "LEFT", "RIGHT", "FULL", "INNER"])
        key = r.choice(["y.k = x.k", "x.k = y.k", "x.k <=> y.k", "x.v = y.k", "x.k = y.k AND y.m > 0"])
        if r.random() < 0.4:
            return f"SELECT x.*, {r.choice(['y.c', 'coalesce(y.c, 0)'])} v, {r.choice(['y.m', 'y.c'])} n FROM (SELECT k FROM {one} o) x {how} JOIN {side} y ON {r.choice(['y.k = x.k', 'x.k <=> y.k'])}"
        return f"SELECT x.k, {r.choice(['y.c', 'coalesce(y.c, 0)', 'x.v'])} v, {r.choice(['y.m', 'y.c', 'y.k'])} n FROM {one} x {how} JOIN {side} y ON {key}"
    if kind == "union":
        two = r.choice([f"SELECT k, 1 v, row_number() OVER (PARTITION BY v ORDER BY k, n) n FROM {r.choice('abf')}", f"SELECT k, v, n FROM {r.choice('abf')}"])
        return f"SELECT k, v, n FROM {one} x UNION ALL {two}" if r.random() < 0.5 else f"{two} UNION ALL SELECT x.* FROM {one} x"
    if kind == "both":
        return f"SELECT x.k, y.v, x.n FROM {one} x {r.choice(['LEFT', 'INNER', 'FULL'])} JOIN ({drawn(r, r.randrange(depth), parts)}) y ON x.k = y.k"
    return {
        "group": f"SELECT k, max(v) v, count(*) n FROM {one} x GROUP BY k",
        "distinct": f"SELECT DISTINCT k, v, n FROM {one} x",
        "window": f"SELECT k, count(*) OVER (PARTITION BY k) v, n FROM {one} x",
        "where": f"SELECT k, v, n FROM {one} x WHERE {r.choice(['v > 1', 'n IS NOT NULL', 'k IS NULL OR k < 3', 'n IS NULL', 'coalesce(v, 0) < 2', 'v IS NULL OR n > 1'])}",
        "star": f"SELECT x.* FROM {one} x",
    }[kind]


def rows(d, out=lambda d: d.collect()):
    try:
        return sorted(map(repr, out(d)))
    except Exception as e:
        return "an error: " + str(e).split("\n")[0][:160]


def main():
    many, seed = (int(x) for x in (sys.argv[1:] + ["300", "1"][len(sys.argv) - 1:]))
    s = SparkSession.builder.master("local[2]").getOrCreate()
    r = random.Random(seed)
    cell = lambda: r.choice(["NULL", "1", "2", "3", "4"])
    for name in "ab":
        s.sql(f"SELECT CAST(k AS INT) k, CAST(v AS BIGINT) v, CAST(n AS BIGINT) n FROM VALUES {', '.join(f'({cell()}, {cell()}, {cell()})' for _ in range(6))} AS t(k, v, n)").createOrReplaceTempView(name)
    got = s.table("a").collect()
    s.createDataFrame(got, s.table("a").schema).createOrReplaceTempView("f")
    wrong, answered, cut, left = 0, 0, 0, 0
    for number in range(many):
        parts = []
        q = drawn(r, r.choice([1, 2, 2, 3]), parts)
        own = rows(s.sql(q))
        answered += not isinstance(own, str)
        for name, way in WAYS.items():
            other = rows(way(s, q))
            if other != own and not (isinstance(own, str) and isinstance(other, str)):
                wrong += 1
                if wrong <= 5:
                    print(f"{name}: {q}\n  itself {own}\n  so     {other}")
        # Each way out with one of the ways in, in turn.
        ways = list(WAYS.items())
        for at, (name, out) in enumerate(OUT.items()):
            way, into = ways[(number + at) % len(ways)]
            other = rows(into(s, q), out)
            left += 1
            if other != own:
                wrong += 1
                if wrong <= 5:
                    print(f"{way}, {name}: {q}\n  itself {own}\n  so     {other}")
        for part in {*parts, f"({q})"}:
            d = s.sql(part[1:-1])
            s.createDataFrame(d.collect(), d.schema).createOrReplaceTempView("kept")
            for outer in r.sample(OUTER, 2):
                asked = outer.format(f"({q})")
                itself, apart = rows(s.sql(asked)), rows(s.sql(asked.replace(part, "kept") if part != f"({q})" else outer.format("kept")))
                cut += 1
                if itself != apart:
                    wrong += 1
                    if wrong <= 5:
                        print(f"{asked}\n  itself {itself}\n  with {part} laid down {apart}")
    print(f"{cut} times cut in two, {left} times led out; {many} questions in {len(WAYS)} ways, {answered} with an answer, {wrong} wrong")
    shutil.rmtree(AT, ignore_errors=True)
    return 1 if wrong or answered < many * 0.9 else 0


if __name__ == "__main__":
    sys.exit(main())
