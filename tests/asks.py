"""Whose errors an expression asks for: every form with an error, a NULL and values in each place of its operands, with and without ANSI.
The answers are those of Spark 4.0.1. Also: many rows at once give what each row gives alone, and the table in src/functions/asks.blood is the
one of spec/Errors.lean, where the law is proved.

usage: ferrorod run python tests/asks.py [-v]      or, with a real Spark, python tests/asks.py --fresh
"""
import hashlib, itertools, json, os, re, sys
from collections import Counter
from pyspark.sql import SparkSession
from refusal import is_refusal

HERE = os.path.dirname(os.path.abspath(__file__))
KEPT = os.path.join(HERE, "spark_asks.json")
# What differs, and how many answers of each. A new one is wrong, and so is one that is gone: then it has to leave this list.
KNOWN = {
    # In Spark the plan decides here, not the form: `by_plan` in spec/Errors.lean.
    **dict.fromkeys(["and false: A", "or true: A", "if of equals: A", "case: A,null,null", "if: A,null,null", "nvl2: A,null,null", "power: A,null", "field of a struct: a,A", "field of a struct: null,A",
                     "item of an array: a,A", "item of an array: null,A"], 3),
    "key: A,s": 1, "key: A,null": 1, "key: A,B": 1, "concat: null,A in VALUES": 1, "rlike: null,'('": 2,
    # Spark takes the item for one that is never NULL, and shows a 0.
    "element_at: arr,null in VALUES": 1, "index: arr,null in VALUES": 1,
    # Which rows and columns a step asks for: `ends_early`, `reads_all` and `steps_by_plan`.
    **dict.fromkeys(["agg first: A", "agg any_value: A", "agg first of ordered: A", "unread field: A", "unread in exists: A", "scalar query unread: A"], 3),
    # The client of Spark Connect makes no dict with two fields of one name. The answers here are from a Spark without Connect.
    "struct: null,null": 2, "struct: null,null in VALUES": 1,
}

s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
ROW = (6, 2, 0, 2147483647, None, "12", "x", None, True, False, None, [1, 2, 3], None, {"k": 1}, "2020-01-31", 1.5, "0", "%zz")
SCHEMA = "a int, b int, z int, big int, n int, s string, w string, sn string, tt boolean, ff boolean, nb boolean, arr array<int>, an array<int>, m map<string,int>, day string, d double, zero string, url string"
s.createDataFrame([ROW], SCHEMA).createOrReplaceTempView("rows")
s.sql("create or replace temp view here as select * from values (6, 2, 0, 2147483647, cast(null as int), '12', 'x', cast(null as string), true, false, cast(null as boolean), array(1, 2, 3), cast(null as array<int>), map('k', 1), '2020-01-31', 1.5D, '0', '%zz') as t(a, b, z, big, n, s, w, sn, tt, ff, nb, arr, an, m, day, d, zero, url)")
s.createDataFrame([(1, 1, 5), (1, 2, 0), (2, 3, 7)], "g int, i int, v int").createOrReplaceTempView("many")
TYPES = {"i": "int", "t": "string", "b": "boolean", "l": "array<int>", "m": "map<string,int>", "d": "double"}
NULLS = {"i": "n", "t": "sn", "b": "nb", "l": "an", "m": "cast(null as map<string,int>)", "d": "cast(null as double)"}
OWN = {"i": ("cast(6 div z as int)", "cast(w as int)"), "t": ("cast(6 div z as string)", "cast(cast(w as int) as string)"), "b": ("(6 div z) = 1", "cast(w as int) = 1"), "l": ("array(cast(6 div z as int))", "array(cast(w as int))"),
    "m": ("map('k', cast(6 div z as int))", "map('k', cast(w as int))"), "d": ("6 / z", "cast(w as double)")}
def error(kind, t, which): return OWN[t][which] if kind == "own" else "cast(raise_error(concat('%s', s)) as %s)" % ("AB"[which], TYPES[t])

# A form: how it is written, and for each operand its type and the values that matter to it. NULL is always tried as well.
F = {}
def form(name, text, *operands): F[name] = (text, [(o[0], o[2:].split(";" if ";" in o else ",")) for o in operands])
for op in "+ - * /".split() + ["%", "div"]: form(op, "{0} %s {1}" % op, "i:a,big", "i:b,z" if op in ("/", "%", "div") else "i:b")
form("pmod", "pmod({0}, {1})", "i:a", "i:b,z"); form("minus", "- {0}", "i:a"); form("abs", "abs({0})", "i:a")
for op in ("=", "<=>", "<", "<>"): form(op, "{0} %s {1}" % op, "i:a", "i:b")
form("and", "{0} and {1}", "b:tt,ff", "b:tt,ff"); form("or", "{0} or {1}", "b:tt,ff", "b:tt,ff"); form("not", "not {0}", "b:tt")
form("case", "case when {0} then {1} else {2} end", "b:tt,ff", "i:a", "i:b"); form("case without else", "case when {0} then {1} end", "b:tt,ff", "i:a")
form("case of two", "case when {0} then a when {1} then {2} end", "b:tt,ff", "b:tt,ff", "i:b"); form("case of a value", "case {0} when {1} then {2} else z end", "i:a", "i:a,b", "i:b")
form("if", "if({0}, {1}, {2})", "b:tt,ff", "i:a", "i:b")
form("coalesce", "coalesce({0}, {1}, {2})", "i:a", "i:b", "i:z"); form("nvl", "nvl({0}, {1})", "i:a", "i:b"); form("ifnull", "ifnull({0}, {1})", "i:a", "i:b"); form("nvl2", "nvl2({0}, {1}, {2})", "i:a", "i:b", "i:z")
form("nullif", "nullif({0}, {1})", "i:a", "i:a,b"); form("nullifzero", "nullifzero({0})", "i:a,z"); form("zeroifnull", "zeroifnull({0})", "i:a"); form("nanvl", "nanvl({0}, {1})", "d:d,double('NaN')", "d:d")
form("in", "{0} in ({1}, {2})", "i:a", "i:a,b", "i:a,b"); form("not in", "{0} not in ({1}, {2})", "i:a", "i:a,b", "i:a,b"); form("in literals", "{0} in (6, 7)", "i:a,b"); form("between", "{0} between {1} and {2}", "i:a,z", "i:b", "i:big")
form("is null", "{0} is null", "i:a"); form("is not null", "{0} is not null", "i:a"); form("isnan", "isnan({0})", "d:d"); form("is true", "{0} is true", "b:tt")
form("cast int", "cast({0} as int)", "t:s,w"); form("cast string", "cast({0} as string)", "i:a"); form("cast date", "cast({0} as date)", "t:day,w"); form("cast boolean", "cast({0} as boolean)", "t:zero,w"); form("cast tinyint", "cast({0} as tinyint)", "i:a,big")
form("try_cast int", "try_cast({0} as int)", "t:s,w"); form("try_cast date", "try_cast({0} as date)", "t:day,w"); form("try_cast tinyint", "try_cast({0} as tinyint)", "i:a,big")
for f in ("try_add", "try_subtract", "try_multiply"): form(f, f + "({0}, {1})", "i:a,big", "i:b")
for f in ("try_divide", "try_mod"): form(f, f + "({0}, {1})", "i:a", "i:b,z")
form("element_at", "element_at({0}, {1})", "l:arr", "i:b,z,a"); form("try_element_at", "try_element_at({0}, {1})", "l:arr", "i:b,z,a"); form("index", "{0}[{1}]", "l:arr", "i:b,a"); form("key", "{0}[{1}]", "m:m", "t:'k',s")
form("try_to_number", "try_to_number({0}, '99')", "t:s,w"); form("to_number", "to_number({0}, '99')", "t:s,w"); form("try_to_timestamp", "try_to_timestamp({0})", "t:day,w"); form("to_timestamp", "to_timestamp({0})", "t:day,w")
form("to_date", "to_date({0})", "t:day,w"); form("try_to_binary", "try_to_binary({0}, 'hex')", "t:s,w"); form("to_binary", "to_binary({0}, 'hex')", "t:s,w"); form("url_decode", "url_decode({0})", "t:s,url"); form("try_url_decode", "try_url_decode({0})", "t:s,url")
form("parse_json", "to_json(parse_json({0}))", "t:s,w"); form("try_parse_json", "to_json(try_parse_json({0}))", "t:s,w"); form("make_date", "make_date({0}, {1}, {2})", "i:a", "i:b,z", "i:b"); form("try_make_timestamp", "try_make_timestamp({0}, {1}, 1, 1, 1, 1)", "i:a", "i:b,z")
form("concat", "concat({0}, {1})", "t:s", "t:w"); form("concat_ws", "concat_ws(',', {0}, {1})", "t:s", "t:w"); form("substr", "substr({0}, {1}, {2})", "t:s", "i:b", "i:b"); form("upper", "upper({0})", "t:s"); form("length", "length({0})", "t:s")
form("greatest", "greatest({0}, {1})", "i:a", "i:b"); form("least", "least({0}, {1})", "i:a", "i:b"); form("array", "array({0}, {1})", "i:a", "i:b"); form("struct", "struct({0}, {1})", "i:a", "i:b"); form("field of a struct", "struct({0} as p, {1} as q).p", "i:a", "i:b")
form("map", "map({0}, {1})", "t:s", "i:b"); form("item of an array", "array({0}, {1})[0]", "i:a", "i:b"); form("size of an array", "size(array({0}, {1}))", "i:a", "i:b"); form("like", "{0} like {1}", "t:s", "t:s"); form("rlike", "{0} rlike {1}", "t:s", "t:s;'('")
form("replace", "replace({0}, {1}, {2})", "t:s", "t:w", "t:w"); form("round", "round({0}, 1)", "d:d"); form("date_add", "date_add(cast({0} as date), {1})", "t:day", "i:b"); form("array_contains", "array_contains({0}, {1})", "l:arr", "i:b"); form("hash", "hash({0}, {1})", "i:a", "i:b")
form("elt", "elt({0}, {1}, {2})", "i:1,b,a", "t:s", "t:w"); form("format_string", "format_string('%s %s', {0}, {1})", "i:a", "t:s"); form("power", "power({0}, {1})", "d:d", "d:d"); form("&", "{0} & {1}", "i:a", "i:b"); form("shiftleft", "shiftleft({0}, {1})", "i:a", "i:b")
form("decode", "decode({0}, {1}, {2}, z)", "i:a", "i:a,b", "i:b"); form("assert_true", "assert_true({0})", "b:tt,ff"); form("sequence", "sequence({0}, {1})", "i:b", "i:a"); form("typeof", "typeof({0})", "i:a"); form("times zero", "{0} * 0", "i:a"); form("same in both", "{0} = {0}", "i:a")
form("and false", "{0} and false", "b:tt"); form("false and", "false and {0}", "b:tt"); form("or true", "{0} or true", "b:tt"); form("if of equals", "if({0}, b, b)", "b:tt")
form("transform", "transform({0}, x -> x + {1})", "l:arr;array()", "i:b"); form("filter", "filter({0}, x -> {1})", "l:arr;array()", "b:tt"); form("aggregate", "aggregate({0}, {1}, (p, x) -> p + x)", "l:arr;array()", "i:b"); form("size of transform", "size(transform({0}, x -> {1}))", "l:arr", "i:b")
form("exists", "exists({0}, x -> if(x = 2, {1}, x = 1))", "l:arr;array(3, 2);array(3)", "b:tt"); form("forall", "forall({0}, x -> if(x = 2, {1}, x <> 1))", "l:arr;array(3, 2);array(3)", "b:tt")
form("zip_with", "zip_with({0}, {1}, (x, y) -> x + y)", "l:arr", "l:arr"); form("array_sort", "array_sort({0}, (x, y) -> {1})", "l:arr,array(1)", "i:1")

# Whole queries: where the error stands in a row that may not be asked, or in a column that nobody reads. {0}: an INT that fails in the row with i = 2.
Q = {}
for f in ("count", "sum", "max", "min", "avg", "first", "last", "any_value", "collect_list", "count_if", "bool_or", "bool_and", "stddev", "try_sum", "try_avg", "approx_count_distinct", "median"):
    Q["agg " + f] = "select %s(%s) from many" % (f, "{0} > 0" if f.startswith(("count_", "bool")) else "{0}")
Q |= {"agg count distinct": "select count(distinct {0}) from many", "agg count of two": "select count({0}, i) from many", "agg count null first": "select count(cast(null as int), {0}) from many", "agg max_by value": "select max_by({0}, i) from many", "agg max_by order": "select max_by(i, {0}) from many",
    "agg filter sends it away": "select sum({0}) filter (where i <> 2) from many", "agg filter fails": "select sum(i) filter (where {0} > 0) from many", "agg of a group": "select g, sum({0}) from many group by g having g = 2", "agg by it": "select count(*) from many group by {0}",
    "agg sum overflows": "select sum(9223372036854775807L + 0 * i) from many", "agg try_sum overflows": "select try_sum(9223372036854775807L + 0 * i) from many", "agg first of ordered": "select first({0}) from (select * from many order by i)",
    "unread column": "select i from (select i, {0} e from many)", "unread count": "select count(*) from (select {0} e from many)", "unread count of another": "select count(i) from (select i, {0} e from many)", "unread below limit": "select i from (select i, {0} e from many limit 3)",
    "unread below sort": "select i from (select i, {0} e from many order by i)", "unread below distinct": "select i from (select distinct i, {0} e from many)", "unread below union": "select i from (select i, {0} e from many union all select i, v from many)",
    "unread aggregate": "select g from (select g, sum({0}) e from many group by g)", "unread window": "select i from (select i, sum({0}) over (partition by g) e from many)", "unread field": "select x.p from (select struct(i as p, {0} as q) x from many)",
    "unread in with": "with c as (select i, {0} e from many) select i from c", "unread in exists": "select i from many where exists (select {0} from many)", "unread join side": "select a.i from many a join (select i, {0} e from many) b on a.i = b.i",
    "sent away before": "select {0} from many where i <> 2", "sent away after": "select e from (select i, {0} e from many) where i <> 2", "sent away by it": "select i from many where {0} > 0", "sent away second": "select i from many where i <> 2 and {0} > 0", "sent away first": "select i from many where {0} > 0 and i <> 2",
    "sent away two filters": "select i from (select * from many where i <> 2) where {0} > 0", "sent away two filters turned": "select i from (select * from many where {0} > 0) where i <> 2", "sort by it": "select i from many order by {0}", "sort by it last": "select i from many order by i, {0}",
    "limit before": "select {0} from many limit 1", "limit after order": "select {0} from many order by i limit 1", "limit sort key": "select i from many order by {0} limit 1", "join key": "select a.i from many a join many b on a.i = {0}".replace("{0}", "{1}"), "join second": "select a.i from many a join many b on a.i = b.i and b.i <> 2 and {1} > 0",
    "window order": "select row_number() over (order by {0}) from many", "window lag": "select lag({0}) over (order by i) from many", "distinct": "select distinct {0} from many", "scalar query": "select i, (select max({0}) from many) from many", "scalar query unread": "select i from (select i, (select max({0}) from many) m from many)",
    "case saves it": "select case when i <> 2 then {0} end from many", "coalesce saves it": "select coalesce(i, {0}) from many", "twice, one saved": "select case when i <> 2 then {0} + 1 else 0 end, case when i <> 2 then {0} + 2 end from many", "twice, one asked": "select if(i <> 2, {0}, 0), {0} from many", "explode": "select explode(array({0})) from many", "generate unread": "select i from (select i, explode(array({0})) from many)"}
IN_ROW = {"own": "cast(6 div v as int)", "raised": "if(i = 2, cast(raise_error('A') as int), i)"}


def told(e):
    c = getattr(e, "getCondition", getattr(e, "getErrorClass", lambda: None))() or type(e).__name__
    return "%s %s" % (c, str(e).split("] ", 1)[-1][:1]) if c == "USER_RAISED_EXCEPTION" else c


def plain(c): return c.asDict() if hasattr(c, "asDict") else c


def ask(text):
    try: return "value " + json.dumps([[plain(c) for c in r] for r in s.sql(text).collect()], default=str)
    except Exception as e: return "error " + told(e)


def questions():
    """name, the operands as `a` a value, `null`, `A` or `B` an error, and the text"""
    for name, (text, operands) in F.items():
        k = len(operands); plain = [v + [NULLS[t]] for t, v in operands]
        for kind in ("raised", "own"):
            for which in [()] + [(i,) for i in range(k)] + list(itertools.combinations(range(k), 2)):
                if not which and kind == "own": continue
                # Two errors together only show who is first, so the others need no NULL.
                for own in itertools.product(*[[None] if i in which else plain[i] if len(which) < 2 else plain[i][:-1] for i in range(k)]):
                    parts, said = list(own), [("null" if v == NULLS[operands[i][0]] else v) for i, v in enumerate(own)]
                    for n, i in enumerate(which): parts[i] = "(" + error(kind, operands[i][0], n) + ")"; said[i] = "AB"[n]
                    yield name, kind, said, "select %s r from {T}" % text.replace("{0}", parts[0]).replace("{1}", parts[1] if k > 1 else "").replace("{2}", parts[2] if k > 2 else "")


def asked():
    """All questions: with ANSI or without, the form, the operands, and the text."""
    for ansi in ("true", "false"):
        for name, kind, said, text in questions():
            if ansi == "false" and kind == "own": continue
            for place in ("rows", "here") if kind == "raised" and ansi == "true" else ("rows",): yield ansi, name, ",".join(said) + (" in VALUES" if place == "here" else ""), text.replace("{T}", place)
        for name, text in Q.items():
            for kind in ("raised", "own"):
                if ansi == "false" and kind == "own" and "overflow" not in name: continue
                there = IN_ROW[kind].replace(" v ", " b.v ").replace("i = 2", "b.i = 2").replace(", i)", ", b.i)")
                yield ansi, name, "A", text.replace("{0}", IN_ROW[kind]).replace("{1}", there)


def alike(spark, ours):
    # Without Spark Connect the class of an error of Java is not told.
    return ours.startswith("error ") if spark == "error Py4JJavaError" else ours == spark


def compared(all_of_them, loud):
    kept = json.load(open(KEPT))
    if kept["questions"] != mark(all_of_them): sys.exit("the questions are not those that Spark was asked: --fresh")
    differ, first, now, refused, own = Counter(), {}, None, 0, {}
    for (ansi, name, said, text), k in zip(all_of_them, kept["of"]):
        if ansi != now: s.conf.set("spark.sql.ansi.enabled", ansi); now = ansi
        ours, spark = ask(text), kept["answers"][k]
        own[ansi, text] = ours
        if is_refusal(ours): refused += 1; continue
        if alike(spark, ours): continue
        key = name + ": " + said
        differ[key] += 1; first.setdefault(key, (text, spark, ours))
        if loud: print(ansi, key, "|", text, "|", spark, "|", ours)
    wrong = 0
    for key in sorted(set(differ) | set(KNOWN)):
        if differ[key] == KNOWN.get(key, 0): continue
        wrong += 1; print("WRONG  ", key, "differs %d times, and not %d\n    " % (differ[key], KNOWN.get(key, 0)), " | ".join(first.get(key, ("it agrees now: take it out of KNOWN",))))
    return wrong, refused, sum(differ.values()), own


def at_once(own):
    """Each form over many rows, where every row has other operands: it gives what each row gave alone, and fails exactly if a row is asked that failed."""
    wrong = asked = 0
    for ansi in ("true", "false"):
        s.conf.set("spark.sql.ansi.enabled", ansi)
        for name, (text, operands) in F.items():
            values = [v + [NULLS[t], "(" + error("raised", t, 0) + ")"] for t, v in operands]
            good, bad = [], []
            for n, row in enumerate(itertools.product(*[range(len(v)) for v in values])):
                said = [values[i][k] for i, k in enumerate(row)]
                one = own.get((ansi, "select %s r from rows" % filled(text, said)))
                if one is None or is_refusal(one): continue
                (bad if one.startswith("error") else good).append((n, row, one))
            if not good: continue
            sizes = [len(v) for v in values]
            picks, step = [], 1
            for v in reversed(values): picks.insert(0, "(case q %s end)" % " ".join("when %d then %s" % (n, v[n // step % len(v)]) for n in range(len_all(sizes)))); step *= len(v)
            query = "select line, %s r from (select id line, cast(element_at(array(%s), cast(id %% %d as int) + 1) as int) q, rows.* from range(%d) cross join rows)"
            # Without a message it says its operand as text, which is refused for a CASE like this one.
            if name == "assert_true": text = "assert_true({0}, 'no')"
            for rows, fails in [(good, False)] + ([(good + bad[:1], True)] if bad else []):
                asked += 1
                got = ask(query % (filled(text, picks), ", ".join(str(n) for n, _, _ in rows), len(rows), max(48, 3 * len(rows))) + " order by line")
                want = [json.loads(one[6:])[0][0] for _, _, one in rows] if not fails else None
                if fails and got.startswith("error") and not is_refusal(got) or not fails and got.startswith("value") and all(unnamed(r[1]) == unnamed(want[r[0] % len(rows)]) for r in json.loads(got[6:])): continue
                wrong += 1; print("WRONG  ", ansi, name, "over many rows,", "one of which fails" if fails else "none of which fails", "\n    ", got[:300])
    return asked, wrong


def unnamed(v): return json.dumps(list(v.values()) if isinstance(v, dict) else v)


def len_all(sizes):
    n = 1
    for k in sizes: n *= k
    return n


def filled(text, parts):
    for i, p in enumerate(parts): text = text.replace("{%d}" % i, p)
    return text


def tables():
    """The table of the engine against the one in which the law is proved."""
    blood, lean = open(os.path.join(HERE, "../src/functions/asks.blood")).read(), open(os.path.join(HERE, "../spec/Errors.lean")).read()
    ours = {n.replace("\\0", ""): way.lower() for names, way in re.findall(r'((?:"[^"]+"[ |\n]*)+)=> \.(\w+)', blood.split("match name {")[1]) for n in re.findall(r'"([^"]+)"', names)}
    proved = dict(re.findall(r'\("([^"]+)", \.(\w+)\)', lean.split("def listed")[1].split("def asks_of")[0]))
    for n in sorted(set(ours) | set(proved)):
        if ours.get(n) != proved.get(n): print("WRONG  ", n, "asks as", ours.get(n), "in the engine and as", proved.get(n), "in spec/Errors.lean")
    return len(ours), sum(ours.get(n) != proved.get(n) for n in set(ours) | set(proved))


def mark(all_of_them): return hashlib.sha256(json.dumps(all_of_them).encode()).hexdigest()[:16]


def main():
    all_of_them = list(asked())
    if "--fresh" in sys.argv:
        got, now = [], None
        for ansi, _, _, text in all_of_them:
            if ansi != now: s.conf.set("spark.sql.ansi.enabled", ansi); now = ansi
            got.append(ask(text))
        answers = sorted(set(got)); at = {a: k for k, a in enumerate(answers)}
        json.dump({"questions": mark(all_of_them), "answers": answers, "of": [at[g] for g in got]}, open(KEPT, "w"), separators=(",", ":"))
        return print("asks: %d answers of Spark kept" % len(got))
    wrong, refused, known, own = compared(all_of_them, "-v" in sys.argv)
    many, lost = at_once(own)
    names, other = tables()
    print("asks: %d questions, %d refused, %d differ as is known, %d over many rows, a table of %d names, %d wrong" % (len(all_of_them), refused, known, many, names, wrong + lost + other))
    if wrong + lost + other: sys.exit(1)


main()
