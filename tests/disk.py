"""Files of CSV, JSON, text and Parquet: which ones df.write leaves, with how many bytes, and in which order they are read again (spec/Files.lean). A text has the
same size whoever writes it, so there the order of Spark is known but for files of one size. With ten cores and with one, against what Spark 4.0.1 answered, in tests/disk.txt.

In which partitions files are read depends on the cores and on their sizes (`plan` there), and not on FERROROD_PATHS. What does is how many rows make a step go the way for many,
and with FERROROD_PATHS a table with many rows goes the way of one with few (`large_hides_size`, `small_hides_size` and `three_pieces` in spec/Checks.lean). So the texts
with many rows are asked with ten cores and with one where their size decides, and not each way again. All others are, and so is Parquet, whose pages and far reads go by size.

A sorted limit is asked below another step: when its rows are collected at once, those of equal keys come as the tasks of Spark end, which changes from run to run.

usage: disk.py 10|1              in a program of ferrorod with so many cores (FERROROD_CORES)
       disk.py 10|1 --record     in a program of a real Spark: writes its part of tests/disk.txt
       disk.py 10|1 --record listed   only the questions of `listed`
A question with ! is about several files of one size, or of Parquet, whose sizes here are others. It may be refused. It may not get another answer.
"""
import collections, hashlib, itertools, os, sys, tempfile

from pyspark.sql import SparkSession, functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
KEPT = os.path.join(HERE, "disk.txt")
CORES = sys.argv[1]
TMP = tempfile.mkdtemp()
FORMS = {"csv": {"header": "true"}, "bare csv": {}, "json": {}, "text": {}, "parquet": {}}


# Which row goes where is not followed here: the files have as many rows as those of Spark, but not the same ones.
SPREAD = "spread"


# In how many partitions these are read depends on how Spark packs Parquet, on where it cuts a large file, or is not followed after repartition(n). ferrorod takes one partition, or
# its own rows of each (docs/differences.md). One that is right fails too.
PACKED = {f"10 {x}: parts" for x in ("parquet more files than cores", "parquet folders", "parquet lines", "large and small", *(f"{form} spread" for form in ("csv", "bare csv", "json", "text", "parquet")))}


# Text with many rows. Seven eighths of the time of this test were theirs.
MANY = {"lines", "large and small"}
# The limits that stay with `small` are for written lists, for how far keys lie apart beside the number of rows, and for 64 MB of rows: none of these files crosses one.
def once(form, name): return bool(os.environ.get("FERROROD_PATHS")) and form != "parquet" and name in MANY


def with_keys(d): return d.select("id", (F.col("id") % 7).alias("k"), F.expr("repeat('x', cast(id % 50 as int))").alias("t"))


def made(s):
    """What is written: each time a list of DataFrames, one after the other, and the columns that make folders."""
    rows = lambda *of: with_keys(s.range(*of))
    return {
        "range": ([rows(40)], ()), "values": ([s.createDataFrame([(i * i * i, i % 4, f"p{i}") for i in range(24)], "id long, k int, t string")], ()), "three": ([with_keys(s.sql("SELECT * FROM VALUES (1L), (20L), (300L) v(id)"))], ()),
        "many": ([rows(16000)], ()), "filter": ([rows(40).where("id > 17")], ()), "one left": ([rows(40).where("id = 17")], ()), "nothing": ([rows(40).where("id < 0")], ()), "parts": ([rows(0, 30, 1, 4)], ()),
        "more files than cores": ([rows(0, 90, 1, 25)], ()), "one": ([rows(40).coalesce(1)], ()), "sorted": ([rows(40).orderBy(F.desc("id"))], ()), "groups": ([with_keys(s.range(40).groupBy((F.col("id") % 11).alias("id")).count()).orderBy("id")], ()),
        SPREAD: ([rows(40).repartition(3)], ()), "union": ([rows(3).union(rows(5))], ()), "appended": ([rows(0, 50, 1, 1), rows(100, 103, 1, 1), rows(200, 300, 1, 1)], ()), "appended the same": ([rows(0, 9, 1, 1), rows(0, 9, 1, 1)], ()),
        "folders": ([rows(0, 60, 1, 2)], ("k",)), "folder": ([rows(0, 60, 1, 1).where("k = 3")], ("k",)), "lines": ([rows(0, 60000, 1, 2).withColumn("t", F.sha2(F.col("id").cast("string"), 256))], ()),
    }


ASKED = {
    "rows": lambda t: t.collect(), "limit": lambda t: t.limit(3).collect(), "head": lambda t: t.head(), "first": lambda t: t.agg(F.first("id"), F.last("id")).collect(), "groups": lambda t: t.groupBy("k").agg(F.first("id"), F.last("t")).orderBy("k").collect(),
    "list": lambda t: t.agg(F.collect_list("id")).collect(), "lists": lambda t: t.groupBy("k").agg(F.collect_list("id")).orderBy("k").collect(), "once": lambda t: sorted(t.dropDuplicates(["k"]).select("k", "id").collect()), "sorted limit": lambda t: t.orderBy("k").limit(3).agg(F.sort_array(F.collect_list("id"))).collect(),
    "window": lambda t: sorted(t.selectExpr("id", "row_number() OVER (PARTITION BY k ORDER BY k) n").where("n = 1").collect()), "sets": lambda t: t.groupBy("k").agg(F.collect_set("id")).orderBy("k").collect(), "numbers": lambda t: t.select("id", F.monotonically_increasing_id()).collect(),
}
# The order does not show.
SURE = {"set": lambda t: sorted(map(tuple, t.collect())), "count": lambda t: t.count(), "parts": lambda t: sorted(collections.Counter(r[0] for r in t.select(F.spark_partition_id()).collect()).values()), "in order": lambda t: t.orderBy("id", "k", "t").limit(3).collect()}


def there(path, text):
    """The files with the numbers of their partitions, and the bytes of each when they are text."""
    found = [(os.path.relpath(at, path), f) for at, _, names in os.walk(path) for f in names if f.startswith("part-")]
    return collections.Counter((at, f[5:10]) + ((os.path.getsize(os.path.join(path, at, f)),) if text else ()) for at, f in found)


def sizes(path): return [os.path.getsize(os.path.join(at, f)) for at, _, names in os.walk(path) for f in names if f.startswith("part-")]


def short(x): return hashlib.sha256(repr(x).encode()).hexdigest()[:16]


def asked(f):
    try: return short(f())
    except Exception as e: return "ERROR " + " ".join(str(e).split())[:200]


def answers():
    s = SparkSession.builder.master(f"local[{CORES}]").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    for form, options in FORMS.items():
        kind = form.split()[-1]
        for i, (name, (given, by)) in enumerate(made(s).items()):
            if kind == "text" and by or once(form, name): continue
            path = os.path.join(TMP, f"{form.replace(' ', '_')}_{i}")
            for d in given: (d.select(F.concat_ws("|", "id", "k", "t")) if kind == "text" else d).write.format(kind).options(**options).mode("append").partitionBy(*by).save(path)
            own = f"{CORES} {form} {name}"
            yield f"{own}: files", short(sorted(there(path, kind != "parquet" and name != SPREAD).items()))
            empty = 0 if "header" not in options else min(sizes(path), default=0) if name in ("filter", "one left", "nothing", "union") else 0
            full = [n for n in sizes(path) if n > empty] if kind != "parquet" else sizes(path)
            # Parquet of a partition without rows is there, but for the first one it counts nothing.
            if kind == "parquet": full = full[1:] if name in ("filter", "one left", "nothing") or name == "union" and CORES == "10" else full
            open_ = len(full) > 1 if kind == "parquet" or name == SPREAD else len(set(full)) < len(full)
            columns = "k int, t string" if by else "id long, k int, t string"
            def read():
                r = s.read.format(kind).options(**options)
                if kind == "text": return r.load(path).selectExpr("cast(split(value, '[|]')[0] as bigint) id", "cast(split(value, '[|]')[1] as int) k", "split(value, '[|]')[2] t")
                return (r if kind == "parquet" else r.schema("id long, t string" if by else columns)).load(path).select("id", "k", "t")
            for ask, f in (ASKED | SURE).items(): yield f"{'!' if open_ and ask in ASKED else ''}{own}: {ask}", asked(lambda: f(read()))
    # Files of others: of several sizes, of one, and too large to be read in one piece beside another one.
    for name, files in {"others": {"a": 3, "b": 9, "c": 6}, "others of one size": {"a": 3, "b": 9, "c": 3}, "large and small": {"a": 700000, "b": 5}}.items():
        if once("", name): continue
        path = os.path.join(TMP, name.replace(" ", "_")); os.mkdir(path)
        for k, (f, n) in enumerate(files.items()): open(os.path.join(path, f + ".csv"), "w").writelines(f"{k}{i:06},{i % 3},{f}\n" for i in range(n))
        for ask, f in (ASKED | SURE).items(): yield f"{'!' if name != 'others' and ask in ASKED else ''}{CORES} {name}: {ask}", asked(lambda: f(s.read.schema("id long, k int, t string").csv(path)))


def apart(question):
    """The form and the name in `!10 bare csv lines: first`."""
    of = question.lstrip("!").split(" ", 1)[1].split(": ")[0]
    return next(((f, of[len(f) + 1:]) for f in FORMS if of.startswith(f + " ")), ("", of))


def listed():
    """Files of one size, with names that nobody drew by chance, come as the folder lists them: as the names stand on this disk, and not as they are sorted or were made."""
    s = SparkSession.builder.master(f"local[{CORES}]").getOrCreate()
    for n in (2, 3, 5, 12, 40):
        path = os.path.join(TMP, f"listed_{n}"); os.mkdir(path)
        for i in range(n): name = short((n, i))[:8]; open(os.path.join(path, name + ".csv"), "w").write(name + "\n")
        there = [x[:-4] for x in os.listdir(path) if x.endswith(".csv") and x[0] != "."]
        t = s.read.schema("t string").csv(path)
        yield f"!{CORES} {n} listed: list", asked(lambda: t.agg(F.collect_list("t")).collect()[0][0] == there)
        yield f"!{CORES} {n} listed: first", asked(lambda: t.first()[0] == there[0])


def main():
    kept = [l.rstrip("\n").split(" = ") for l in open(KEPT)] if os.path.exists(KEPT) else []
    if "--record" in sys.argv:
        again = "listed" not in sys.argv
        got = [x for x in kept if not again and x[0].lstrip("!").split()[0] == CORES and " listed: " not in x[0]] + (list(answers()) if again else []) + list(listed())
        with open(KEPT, "w") as f: f.writelines(f"{k} = {v}\n" for k, v in [x for x in kept if x[0].lstrip("!").split()[0] != CORES] + got)
        return 0
    from refusal import is_refusal
    large = os.environ.get("FERROROD_PATHS") == "large"
    marked = {k.lstrip("!"): k for k, _ in kept}
    want, wrong, refused, asked_, plain, packed = {k: v for k, v in kept if k.lstrip("!").split()[0] == CORES}, 0, 0, 0, 0, 0
    for name, said in itertools.chain(answers(), listed()):
        asked_ += 1
        # The sizes in Spark decide whether it may be refused, and not those here.
        name = marked.get(name.lstrip("!"), name)
        if name in PACKED and said != want.get(name): packed += 1; continue
        if said == want.get(name) and name not in PACKED: continue
        # As a large table, one of Parquet is one file for several, nobody knows in how many partitions its groups are, and LIMIT does not see that rows are the same.
        if large and ("parquet" in name and name.endswith((": files", ": parts")) or is_refusal(said) and (" groups: " in name or name.endswith(": in order"))): refused += 1; continue
        if name[0] == "!" and is_refusal(said): refused += 1; continue
        # All rows, in the order of other files of the same size: see docs/differences.md.
        if name[0] == "!" and (name.split(": ")[1] in ("rows", "numbers") or name.endswith(" three: limit")): plain += 1; continue
        wrong += 1; print(f"WRONG {name}\n  Spark {want.get(name)}\n  ours  {said}")
    want = {k: v for k, v in want.items() if not once(*apart(k))}
    if asked_ != len(want): wrong += 1; print(f"WRONG {asked_} questions, and {len(want)} answers")
    print(f"disk: {asked_} answers with {CORES} cores, {refused} refused since files have one size or are of Parquet, {plain} plain rows in another order, {packed} partitions that are not followed, {wrong} wrong")
    return 1 if wrong else 0


if __name__ == "__main__": sys.exit(main())
