"""Why assertDataFrameEqual failed (python/rows.py), against all ways to pair small tables: whether each row has a partner, how many have one, and that what is named as
the reason is one. Which cells are equal is asked of PySpark's own `compare_rows`. Then how long it takes beside the assertion itself.

usage: ferrorod run python tests/rows.py
"""
import itertools, math, os, random, sys, time
from decimal import Decimal

from pyspark.sql import Row
import pyspark.testing.utils as testing

# PySpark 4.0 cannot load pyspark.pandas beside pandas 3, and asks for it in every assertion.
sys.modules["pandas"] = None
# It starts a program for each failed assertion, to ask whether the terminal has colors.
testing._terminal_color_support = lambda: False
Reasons = sys.modules["sitecustomize"].Reasons
bad = 0


def wrong(what, *more):
    global bad
    bad += 1
    if bad < 10: print("WRONG", what, *more)


def known(actual, expected, **how):
    """The variables of the assertion where it failed, and its error."""
    taken = []
    own = Reasons.own["reason"] if Reasons.own else None
    if own: Reasons.own["reason"] = lambda known, seconds: taken.append((known, seconds)) or own(known, seconds)
    try: testing.assertDataFrameEqual(actual, expected, **how)
    except AssertionError as e: return (*taken[0], e) if taken else None
    finally:
        if own: Reasons.own["reason"] = own


known([Row(a=1)], [Row(a=2)])
Search = Reasons.own["Search"]


def most(edges):
    """How many expected rows can have partners of their own: every set of the actual rows that were used."""
    best = {0: 0}
    for row in edges:
        new = dict(best)
        for used, n in best.items():
            for p in row:
                if not used >> p & 1: new[used | 1 << p] = max(new.get(used | 1 << p, 0), n + 1)
        best = new
    return max(best.values())


def looked_at(same, actual, expected):
    edges = [[p for p, a in enumerate(actual) if same(a, e)] for e in expected]
    search = Search(same, actual, expected, math.inf)
    pairs = search.pairs()
    if len(set(pairs.values())) != len(pairs) or any(p not in edges[n] for n, p in pairs.items()): wrong("pairs", actual, expected, pairs)
    if len(pairs) != most(edges): wrong("so many have a partner", actual, expected, len(pairs), most(edges))
    sets = 0
    for b in search.buckets:
        alone, rest = b.lonely()
        if any(edges[b.expected[i]] for i in alone) or any(not edges[b.expected[i]] for i in rest): wrong("without a partner", actual, expected)
        for i in rest:
            rows, met = b.crowd(i, math.inf)
            sets += 1
            if len(rows) != len(met) + 1 or len(set(rows)) != len(rows) or {p for n in rows for p in edges[n]} != set(met): wrong("a set of Hall", actual, expected, rows, met)
        alone, rest = b.lonely_actual()
        back = lambda p: {n for n, row in enumerate(edges) if p in row}
        if any(back(b.actual[p]) for p in alone) or any(not back(b.actual[p]) for p in rest): wrong("without a partner, actual", actual, expected)
        for p in rest:
            rows, met = b.crowd_actual(p, math.inf)
            sets += 1
            if len(rows) != len(met) + 1 or len(set(rows)) != len(rows) or set().union(*map(back, rows)) != set(met): wrong("a set of Hall, actual", actual, expected, rows, met)
    return len(actual) == len(expected) == len(pairs), sets


nan, inf = math.nan, math.inf
CELLS = {
    "text": lambda r: r.choice(["a", "b", None]),
    "number": lambda r: r.choice([1, 2, None, True]),
    "double": lambda r: r.choice([1.0, 1.3, 1.6, 1.9, 2.3, -1.0, -1.3, -1.7, 0.0, -0.0]),
    "fine": lambda r: 1 + r.randrange(5) * 0.7e-5,
    "odd": lambda r: r.choice([1.0, 1.4, -2.0, 1e308, nan, inf, -inf, None]),
    "decimal": lambda r: r.choice([Decimal("1.0"), Decimal("1.4"), Decimal("-1.8"), None]),
    "mixed": lambda r: r.choice([1, 1.0, 1.4, Decimal("1.4"), "1", None, [1.0], (1,)]),
    "bytes": lambda r: bytearray(r.choice([b"a", b"b"])),
    "struct": lambda r: r.choice([None, Row(u=r.choice([1.0, 1.4]), v=r.choice("ab"))]),
    "list": lambda r: [r.choice([1.0, 1.4, None]) for _ in range(r.randrange(3))],
    "map": lambda r: {k: r.choice([1.0, 1.4]) for k in r.sample("ab", r.randrange(3))},
    "set": lambda r: {k: r.choice([1, 2]) for k in r.sample("ab", r.randrange(3))},
}
draw, tables, equal, sets, as_spark = random.Random(7), 0, 0, 0, 0
for rtol, atol in itertools.product((0, 1e-5, 0.3, 1, 2.5), (0, 1e-8, 0.35)):
    same = known([Row(a=1)], [Row(a=2)], rtol=rtol, atol=atol)[0]["compare_rows"]
    for _ in range(1000):
        columns = draw.choices(list(CELLS), k=draw.choice((1, 1, 2, 2, 3)))
        made = lambda n: [Row(**{f"c{i}": CELLS[c](draw) for i, c in enumerate(columns)}) for _ in range(n)]
        n = draw.randrange(1, 7)
        actual = made(n)
        # Half of them are the same rows again, each a little beside itself, so that many are equal.
        near = lambda x: x + draw.choice((-1, 0, 1)) * (atol + rtol * abs(x)) * draw.random() if type(x) is float and math.isfinite(x) else x
        expected = [Row(**{k: near(x) for k, x in r.asDict().items()}) for r in draw.sample(actual, n)] if draw.random() < 0.5 else made(draw.choice((n, n, n, draw.randrange(1, 7))))
        yes, some = looked_at(same, actual, expected)
        if len(actual) == len(expected) and n < 6 and yes != any(all(map(same, p, expected)) for p in itertools.permutations(actual)): wrong("equal", actual, expected)
        tables, equal, sets = tables + 1, equal + yes, sets + some
        # And as a user sees it: what Spark passes is equal, and the reason agrees with what was found out.
        failed = known(actual, expected, rtol=rtol, atol=atol)
        if failed is None:
            if not yes: wrong("Spark passes what has no pairing", actual, expected)
            as_spark += 1
        elif ("the tables are equal within" in str(failed[2])) != yes or ("the tables differ however" in str(failed[2])) == yes: wrong("the text", actual, expected, failed[2])
print(f"rows: {tables:,} tables, {equal:,} equal, {as_spark:,} of them for Spark too; {sets:,} sets of rows with too few partners")
if min(equal - as_spark, as_spark, sets) < 100: wrong("too few of one kind to say anything")


def table(kind, n):
    """Two tables that are equal within the tolerance, each row a little beside its partner."""
    a, e = [], []
    for i in range(n):
        x, y = draw.uniform(1, 1e6), draw.uniform(1, 1e6)
        if kind == "close": x, y = 1 + draw.random() * 3e-5, 1 + draw.random() * 3e-5
        # As text these two stand far from each other.
        if i == 0: x = 10.0
        b = (x * (1 - 1e-11), y * (1 + 1e-11)) if kind != "close" else (x * (1 + draw.uniform(-9e-6, 9e-6)), y * (1 + draw.uniform(-9e-6, 9e-6)))
        a.append({"key": Row(x=x, k=i), "one": Row(x=x), "two": Row(x=x, y=y), "close": Row(x=x, y=y)}[kind])
        e.append({"key": Row(x=b[0], k=i), "one": Row(x=b[0]), "two": Row(x=b[0], y=b[1]), "close": Row(x=b[0], y=b[1])}[kind])
    draw.shuffle(e)
    return a, e


# In processor time: the computer does other things too. `close`: everyone may be paired with many, which has no short way and may be stopped.
cpu = time.process_time
for n in (10, 1000, 10000):
    for kind in ("key", "one", "two", "close"):
        for other in ("equal", "one row wrong"):
            a, e = table(kind, n)
            if other != "equal": e[0] = Row(**{**e[0].asDict(), "x": 5e7})
            at = cpu()
            found = known(a, e)
            all = cpu() - at
            if found is None: continue
            at = cpu()
            verdict, said = Reasons.own["reason"](found[0], found[1])
            took = cpu() - at
            print(f"rows: {n:6} {kind:5} {other:13}: the assertion {1000 * (all - took):8.1f} ms, the reason {1000 * took:8.1f} ms more, {'stopped' if 'stopped' in said else 'found'}")
            if verdict is not (other == "equal") and kind != "close": wrong("large", n, kind, other, said[:500])
            # As long again, as long as loading took, and one look at each cell: in no case the square of the rows.
            if took > 5 * (all - took) + 0.2: wrong("too slow", n, kind, other, took)
print(f"rows: {bad} wrong")
sys.exit(1 if bad else 0)
