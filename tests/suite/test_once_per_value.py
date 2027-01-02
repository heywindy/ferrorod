"""A Python function that provably remembers nothing is called once for each different value. The proof must never hold for a
function that does remember, and the answers must be those of one call for each row.
"""
import collections
import datetime
import decimal
import functools
import itertools
import json
import os
import pathlib
import random
import re
import sys
import time
import unicodedata

import pyarrow as pa
import pytest
from pyspark import cloudpickle
from pyspark.sql import functions as F
from pyspark.sql import types as T

cloudpickle.register_pickle_by_value(sys.modules[__name__])
SOURCE = pathlib.Path(__file__).parents[2] / "python" / "worker.py"
TABLE, WORDS, SEEN, BAG = {"a": "x", "b": "y"}, ["a", "b"], [], set()
PATTERN = re.compile(r"\s+")
COUNTER = itertools.count()
TIMES = 0


@pytest.fixture(scope="module")
def worker():
    if not SOURCE.exists(): pytest.skip("only beside the source")
    text = SOURCE.read_text()
    code = text[text.index("code = r'''") + 11:]
    space = {"__name__": "worker"}
    exec(code[:code.index("if sys.argv[-1] == 'worker'")], space)
    return space


def clean(s):
    if s is None: return None
    s = PATTERN.sub(" ", unicodedata.normalize("NFKC", s)).strip().lower()
    for k, v in TABLE.items(): s = s.replace(k, v)
    out = []
    for c in s:
        if c not in WORDS: out[-1:] = [c] if not out else [out[-1], c]
    return "".join(out)


def words(s): return ",".join(sorted({w for w in s.split()}, key=lambda w: (len(w), w)))
def day(s):
    try: return datetime.datetime.strptime(s, "%Y-%m-%d").date().isoformat()
    except ValueError as e: return str(e)
def price(v): return (decimal.Decimal(v) * decimal.Decimal("1.1")).quantize(decimal.Decimal("0.01"), rounding=decimal.ROUND_HALF_UP)
def inner(s):
    import re
    n = 0
    def add(m):
        nonlocal n
        n += 1
        return str(n)
    return re.sub("a", add, s)
def table_and_parts(s):
    parts = []
    for c in s: parts.append(TABLE.get(c, c))
    n = 0
    n += len(parts)
    return "".join(parts) + str(n)
def reads_a_table(s):
    out = {}
    for c in WORDS: out[c] = TABLE[c]
    out["n"] = len(WORDS) + len(sorted(TABLE))
    return "".join(f"{k}{v}" for k, v in out.items()) + s
RULES = {"a": ["1", "2"], "b": []}
PAIRS = ((re.compile("a+"), "x"), (re.compile("b"), "y"))
def nested_tables(s, strict=False):
    out = []
    for p, w in PAIRS: s = p.sub(w, s)
    for c in s: out.append("".join(RULES.get(c, [])) or c)
    seen = dict.fromkeys(out)
    return f"{RULES}{sorted(seen)}{isinstance(out, list)}" + json.dumps(RULES)
def fib(n): return n if n < 2 else fib(n - 1) + fib(n - 2)
@functools.lru_cache
def known(s): return s.upper()
def with_known(s): return known(s) + "!"
def maker(suffix): return lambda s: s + suffix


def counts(s):
    global TIMES
    TIMES += 1
    return TIMES
def appends(s): SEEN.append(s); return len(SEEN)
def by_default(s, seen=[]): seen.append(s); return len(seen)
def by_attribute(s): by_attribute.n = getattr(by_attribute, "n", 0) + 1; return by_attribute.n
def by_alias(s): x = SEEN; x += [s]; return len(x)
def by_one_of_many(s): MANY[0].append(s); return len(MANY[0])
MANY = [[], []]
def by_a_part(s):
    for x in MANY: x.append(s)
    return len(MANY[1])
def by_a_choice(s): x = SEEN or WORDS; x.append(s); return len(x)
def by_get(s): BOXES.get("a").append(s); return len(BOXES["a"])
BOXES = {"a": []}
def by_shadow(s): len = list; x = len; return x.append(SEEN, s) or [*SEEN].__len__()
def another_len():
    space = {'SEEN': []}
    exec('def len(x): x.append(1); return x[-1] + x.count(1)\ndef f(s): return len(SEEN)', space)
    return space['f']
def by_swallowing(s):
    try: SEEN.append(s)
    except: pass  # noqa: E722
    return len(SEEN)
def by_type(s): t = list; t.append(SEEN, s); return len(SEEN)
def by_the_last(s): RULES["a"][-1] += s; return RULES["a"][-1]
def by_nested(s): RULES.get("a").append(s); return len(RULES["a"])
def by_item(s): TABLE[s] = 1; return len(TABLE)
def by_slice(s): SEEN[len(SEEN):] = [s]; return len(SEEN)
def by_bag(s): b = BAG; b |= {s}; return len(b)
def by_method_of_the_type(s): list.append(SEEN, s); return len(SEEN)
def by_map(s): return len(list(map(SEEN.append, [s]))) + len(SEEN)
def by_iterator(s): return next(COUNTER)
def by_chance(s): return random.random()
def by_clock(s): return time.time()
def by_now(s): return str(datetime.datetime.now())
def by_today(s): return str(datetime.date.today())
def by_file(s):
    with open("/dev/null", "a") as f: f.write(s)
def by_print(s): print(s)
def by_environment(s): return os.environ.get(s)
def by_place(s): return id(s)
def by_hash(s): return hash(s)
def by_import(s):
    import random
    return random.random()
def by_from(s):
    from random import random
    return random()
def by_eval(s): return eval("counts(s)")
def by_getattr(s): return getattr(SEEN, "append")(s)
def by_another(s): return appends(s)
def by_generator(s): yield s
def by_class(s):
    class A: pass
    return str(A())
class Box:
    n = 0
    def __call__(self, s): self.n += 1; return self.n
BOX = Box()
def by_object(s): return BOX(s)
def by_deque(s): QUEUE.append(s); return len(QUEUE)
QUEUE = collections.deque()
COUNTS = collections.defaultdict(int)
def by_reading(s): COUNTS[s]; return len(COUNTS)
@functools.lru_cache
def cached_list(s): return []
def by_cached(s): x = cached_list(1); x.append(s); return len(x)
def closed_over():
    n = 0
    def f(s):
        nonlocal n
        n += 1
        return n
    return f
def list_around():
    seen = []
    return lambda s: seen.append(s) or len(seen)
def missing_name(s): return nobody_knows_this(s)  # noqa: F821


REMEMBER_NOTHING = [clean, words, day, price, inner, table_and_parts, nested_tables, reads_a_table, fib, with_known, maker("!"), functools.partial(lambda a, b: a + b, "x"), len]
REMEMBER = [counts, appends, by_default, by_attribute, by_alias, by_one_of_many, by_a_part, by_a_choice, by_get, by_shadow, another_len(), by_type, by_the_last, by_nested, by_item, by_slice, by_bag, by_method_of_the_type, by_map, by_iterator, by_chance, by_clock, by_now,
            by_today, by_file, by_print, by_environment, by_place, by_hash, by_import, by_from, by_eval, by_getattr, by_another, by_generator, by_class, BOX, by_object,
            by_deque, by_reading, by_cached, closed_over(), list_around(), missing_name]


@pytest.mark.parametrize("f", REMEMBER_NOTHING, ids=lambda f: getattr(f, "__name__", "partial"))
def test_proved(worker, f):
    how = worker["proof_of"](f)
    assert how
    if how == "locked":
        g = worker["locked"](f)
        for s in ("a", "ab cd", "Ｂ  x", ""): assert g(s) == f(s) and not worker["TOUCHED"]


@pytest.mark.parametrize("f", REMEMBER, ids=lambda f: getattr(f, "__name__", "object"))
def test_not_proved(worker, f):
    how = worker["proof_of"](f)
    if how == "locked":
        # There are changes by name; whether they reach what stays, shows when it runs.
        worker["TOUCHED"].clear()
        before = repr((SEEN, BAG, TABLE, MANY, BOXES))
        with pytest.raises(worker["Changed"]): worker["locked"](f)("a")
        assert worker["TOUCHED"] and before == repr((SEEN, BAG, TABLE, MANY, BOXES))
    else: assert not how


def test_different_rows(worker):
    nan, other = float("nan"), -float("nan")
    t = pa.table({"a": [1.0, 0.0, -0.0, nan, other, None, 1.0, None] * 9, "b": ["x", None, None, "", "", "x", "x", "x"] * 9})
    some, places = worker["different"](t)
    assert some.num_rows == 6 and worker["stream_of"](some.take(places).combine_chunks()) == worker["stream_of"](t.combine_chunks())
    if not os.environ.get("FERROROD_PATHS"): assert worker["different"](pa.table({"a": list(range(100))})) is None
    assert worker["different"](pa.table({"a": [[1]] * 100})) is None


def test_answers(spark):
    d = spark.range(20000).repartition(2).selectExpr("id", "case when id % 7 = 0 then null else concat(' a B', cast(id % 50 as string), ' ') end s", "cast(id % 9 as double) / 3 x")
    got = d.select("id", F.udf(clean, "string")("s").alias("r"), F.udf(lambda s, x: f"{s}{x}", "string")("s", "x").alias("two")).orderBy("id").collect()
    text = lambda i: None if i % 7 == 0 else f" a B{i % 50} "
    assert [tuple(r) for r in got] == [(i, clean(text(i)), f"{text(i)}{(i % 9) / 3}") for i in range(20000)]


def test_kinds(spark):
    d = spark.range(3000).selectExpr("cast(id % 5 as decimal(9,2)) v", "date'2026-01-01' + cast(id % 3 as int) day", "id % 2 = 0 even")
    pair = F.udf(lambda v, e: (v, [e, None]), T.StructType([T.StructField("v", T.DecimalType(9, 2)), T.StructField("l", T.ArrayType(T.BooleanType()))]))
    got = d.select(pair("v", "even").alias("p"), F.udf(lambda x: x.isoformat(), "string")("day").alias("d")).groupBy("p", "d").count().collect()
    assert len(got) == 30 and {r["count"] for r in got} == {100}


def test_calls_of_a_function_that_remembers(spark):
    seen = []

    def f(s): seen.append(s); return len(seen)
    r = spark.range(5000).repartition(1).selectExpr("id % 3 k").select(F.udf(f, "bigint")("k").alias("n")).agg(F.max("n"), F.countDistinct("n")).collect()[0]
    assert tuple(r) == (5000, 5000)


def test_the_first_error(spark):
    f = F.udf(lambda v: 1 // (v - 3), "bigint")
    with pytest.raises(Exception, match="ZeroDivisionError"): spark.range(5000).selectExpr("id % 10 v").select(f("v")).collect()


def test_a_change_that_is_swallowed(spark):
    r = spark.range(3000).repartition(1).selectExpr("cast(id % 3 as string) s").select(F.udf(by_swallowing, "bigint")("s").alias("n")).agg(F.max("n") - F.min("n"), F.countDistinct("n")).collect()[0]
    assert tuple(r) == (2999, 3000)


def test_a_map_over_a_series(spark):
    d = spark.range(6000).repartition(2).selectExpr("id", "case when id % 7 = 0 then null else concat('a B', cast(id % 50 as string)) end s", "cast(null as string) e")
    text = lambda i: None if i % 7 == 0 else f"a B{i % 50}"

    # NULL is None or NaN, by the version of pandas, and the function sees which.
    clean_or_type = lambda s: clean(s) if isinstance(s, str) else type(s).__name__
    null = type(pa.array(["a", None], pa.string()).to_pandas()[1]).__name__
    def series(s): return s.map(clean_or_type)
    some = lambda s: None if not isinstance(s, str) or s.endswith("1") else nested_tables(s)
    got = d.select("id", F.pandas_udf(series, "string")("s"), F.pandas_udf(lambda s: s.map(some), "string")("s"), F.pandas_udf(series, "string")("e")).orderBy("id").collect()
    assert [tuple(r) for r in got] == [(i, clean(text(i)) or null, some(text(i)), null) for i in range(6000)]


def test_a_map_that_is_not_text(spark):
    """What pandas makes of numbers depends on the whole batch, so these go the usual way."""
    d = spark.range(4000).repartition(1).selectExpr("id", "cast(id % 5 as string) s")
    number = lambda s: None if s == "4" else int(s)
    got = d.select("id", F.pandas_udf(lambda s: s.map(number), "bigint")("s"), F.pandas_udf(lambda s: s.map(number), "double")("s")).orderBy("id").collect()
    assert [tuple(r) for r in got] == [(i, None if i % 5 == 4 else i % 5, None if i % 5 == 4 else float(i % 5)) for i in range(4000)]


def test_the_pattern(worker):
    yes = [lambda s: s.map(clean), lambda s: s.map(lambda v: v), maker_of_maps(clean)]
    no = [lambda s: s.map(clean, None), lambda s: s.map(clean).str.upper(), lambda s: s.map(TABLE), lambda s: s, lambda s: s.str.map(clean), lambda s, t: s.map(clean), lambda s: s.apply(clean), len]
    assert all(map(worker["mapped"], yes)) and not any(map(worker["mapped"], no))


def maker_of_maps(f): return lambda s: s.map(f)


def test_a_function_with_an_accumulator_runs_once_for_each_row(worker, spark, tmp_path):
    a, seen = spark.sparkContext.accumulator(0), str(tmp_path / "rows")
    def by_name(s): a.add(1); return s
    def by_sign(s):
        nonlocal a
        a += 1
        return s
    def by_default(s, b=a): b.add(1); return s
    for f in (by_name, by_sign, by_default, functools.partial(by_default, "x")):
        assert not worker["proof_of"](f) and worker["counts"](cloudpickle.dumps(f))
    assert not worker["counts"](cloudpickle.dumps(clean))

    def noted(x):
        sum(range(4000))
        a.add(1)
        with open(seen, "a") as f: f.write("x")
        return x % 5
    # Slow, and in so many pieces that a function without one would run in several processes, twice for some rows.
    spark.range(20000).repartition(1).select(F.udf(noted, "bigint")("id").alias("x")).agg(F.sum("x")).collect()
    assert a.value == 20000 and os.path.getsize(seen) == 20000
