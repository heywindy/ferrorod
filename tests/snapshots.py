"""Which files a DataFrame reads when those at its path have changed since it was made (src/connect/listed.blood). A Spark with a JVM and a Spark Connect server do not do the same,
so both were asked, Spark 4.0.1 each: tests/snapshots.txt.

usage: snapshots.py classic              in a program of ferrorod with two cores (FERROROD_CORES)
       snapshots.py connect PROGRAM      against a server that this starts
       snapshots.py classic --record     in a program of a real Spark: writes its part of tests/snapshots.txt
       snapshots.py connect --record     against the real Spark at SPARK_REMOTE

Refusals are counted, and there may not be more of them than here. An error where Spark has an answer is right in one case: a file is gone, and Spark does not come to it (EARLY).
"""
import collections, glob, os, re, shutil, socket, subprocess, sys, tempfile, time

from ports import free_port
from pyspark.sql import SparkSession

KEPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "snapshots.txt")
HOW, RECORD = sys.argv[1], "--record" in sys.argv
REFUSED = {"classic": 212, "connect": 174}
# Spark stops before the file that is gone, or asks nobody for it: it has all rows that were wanted, no row is, or a filter leaves its folder out.
EARLY = ("limit 1", "head", "limit 7", "limit 1 count", "no rows", "input files", "the other folder")
# The DataFrame of a table that has another place now: Spark still reads the old one. ferrorod knows a table only by its name.
MISSED = {f"classic {form} table: saveAsTable overwrite: {what}" for form in ("parquet", "csv") for what in ("made before", "cached")}
TMP = tempfile.mkdtemp()


class Places:
    """Folders with files, and names for views and tables."""
    def __init__(self, s, form): self.s, self.form, self.n = s, form, 0

    def name(self): self.n += 1; return f"n{self.n}_{self.form}"
    def put(self, path, first, many, mode="error", parts=2): self.s.range(first, first + many, 1, parts).write.format(self.form).mode(mode).save(path)
    def new(self): path = os.path.join(TMP, self.name()); self.put(path, 0, 10); return path
    def read(self, path): return self.s.read.parquet(path) if self.form == "parquet" else self.s.read.schema("id long").csv(path)

    def table(self):
        name = self.name(); path = os.path.join(TMP, name)
        self.s.range(0, 10, 1, 2).write.format(self.form).option("path", path).saveAsTable(name)
        return name, path


def files(path): return sorted(glob.glob(path + "/**/part-*", recursive=True))


def without_sum(file):
    """Hadoop keeps a sum beside each file, and another file with the old sum is an error."""
    own = os.path.join(os.path.dirname(file), "." + os.path.basename(file) + ".crc")
    if os.path.exists(own): os.remove(own)


def remove(file): without_sum(file); os.remove(file)


def other(at, path, first, many):
    """Another file with the name of the first one."""
    from_ = os.path.join(TMP, at.name()); at.put(from_, first, many, parts=1); to = files(path)[0]
    without_sum(to); shutil.copyfile(files(from_)[0], to); os.utime(to, (time.time() + 100,) * 2)


CHANGES = {
    "none": lambda at, p: None, "added": lambda at, p: at.put(p, 90, 2, "append", 1), "overwritten": lambda at, p: at.put(p, 90, 2, "overwrite", 1),
    "first gone": lambda at, p: remove(files(p)[0]), "last gone": lambda at, p: remove(files(p)[-1]), "folder gone": lambda at, p: shutil.rmtree(p),
    "a longer one": lambda at, p: other(at, p, 1000000, 40), "a shorter one": lambda at, p: other(at, p, 7, 1), "one as long": lambda at, p: other(at, p, 5, 5),
}


def ids(d): return sorted(r[0] for r in d.select("id").collect())


def asked(f):
    try: return str(f())
    except Exception as e:
        found = re.search(r"\[([A-Z_0-9.]+)\]", str(e))
        return "error " + (found.group(1) if found else type(e).__name__)


def of_a_path(s, at, made, change):
    """A DataFrame, what is made from it before and after, and a view of it."""
    path = at.new(); d = made(path); before = d.where("id >= 0"); view = at.name(); d.createOrReplaceTempView(view); CHANGES[change](at, path)
    yield "rows", lambda: ids(d)
    yield "made before", lambda: before.count()
    yield "made after", lambda: d.where("id >= 0").count()
    yield "view", lambda: s.table(view).count()
    yield "view in SQL", lambda: s.sql(f"SELECT count(*) FROM {view}").collect()[0][0]
    for n in (1, 7): yield f"limit {n}", lambda: len(d.limit(n).collect())
    yield "head", lambda: len(d.head(1))
    yield "limit 1 count", lambda: d.limit(1).count()
    yield "no rows", lambda: d.where("false").count()
    yield "columns", lambda: d.columns
    yield "input files", lambda: len(d.inputFiles())
    yield "anew", lambda: ids(at.read(path))
    yield "with a new one", lambda: d.join(at.read(path), "id").count()
    yield "once more", lambda: ids(d)
    if change in ("added", "first gone", "overwritten"):
        s.catalog.refreshByPath(path)
        yield "refreshByPath", lambda: ids(d)
        yield "view, refreshByPath", lambda: s.table(view).count()


def of_cache(s, at, full, change):
    path = at.new(); d = at.read(path).cache(); before = d.where("id >= 0")
    if full: d.count()
    CHANGES[change](at, path)
    yield "rows", lambda: ids(d)
    yield "made before", lambda: before.count()
    yield "anew", lambda: ids(at.read(path))
    yield "unpersist", lambda: ids(d.unpersist())


def of_a_table(s, at, change):
    name, path = at.table(); d, text = s.table(name), s.sql(f"SELECT * FROM {name}"); d.count(); view = at.name(); s.sql(f"CREATE TEMP VIEW {view} AS SELECT * FROM {name}").collect(); CHANGES[change](at, path)
    def all_(when):
        yield "made before" + when, lambda: ids(d)
        yield "SQL made before" + when, lambda: ids(text)
        yield "anew" + when, lambda: ids(s.table(name))
        yield "SQL anew" + when, lambda: s.sql(f"SELECT count(*) FROM {name}").collect()[0][0]
        yield "view" + when, lambda: s.table(view).count()
    yield from all_("")
    s.sql(f"REFRESH TABLE {name}").collect()
    yield from all_(", REFRESH TABLE")


def of_statements(s, at):
    """Which statement about a table makes Spark list its files again. Each time somebody else added one."""
    def about(what):
        name, path = at.table(); s.table(name).count(); at.put(path, 90, 2, "append", 1); what(name, path); return lambda: ids(s.table(name))
    for text in ("INSERT INTO {} VALUES (50)", "ALTER TABLE {} SET TBLPROPERTIES ('a' = 'b')", "ANALYZE TABLE {} COMPUTE STATISTICS", "DESCRIBE {}"): yield text.format("t"), about(lambda n, p: s.sql(text.format(n)).collect())
    yield "refreshTable", about(lambda n, p: s.catalog.refreshTable(n))
    yield "refreshByPath", about(lambda n, p: s.catalog.refreshByPath(p))
    yield "clearCache", about(lambda n, p: s.catalog.clearCache())
    path = at.new(); name = at.name(); s.sql(f"CREATE TABLE {name} (id bigint) USING {at.form} LOCATION '{path}'").collect(); at.put(path, 90, 2, "append", 1)
    yield "nobody read it", lambda: ids(s.table(name))
    path2 = at.new(); name2 = at.name(); s.sql(f"CREATE TABLE {name2} (id bigint) USING {at.form} LOCATION '{path2}'").collect(); s.table(name2); at.put(path2, 90, 2, "append", 1)
    yield "only named", lambda: ids(s.table(name2))
    for mode in ("append", "overwrite"):
        own, _ = at.table(); d = s.table(own); d.count(); kept = s.table(own).where("id < 5").cache(); kept.count(); s.range(90, 92, 1, 1).write.format(at.form).mode(mode).saveAsTable(own)
        yield f"saveAsTable {mode}: made before", lambda: ids(d)
        yield f"saveAsTable {mode}: anew", lambda: ids(s.table(own))
        yield f"saveAsTable {mode}: cached", lambda: ids(kept)


def of_times(s, at):
    """One DataFrame, and files that come again and again."""
    path = at.new(); d = at.read(path); d.count(); at.put(path, 90, 2, "append", 1)
    yield "counted before", lambda: d.count()
    d.cache()
    yield "cache() after", lambda: d.count()
    at.put(path, 190, 2, "append", 1)
    yield "added after cache()", lambda: d.count()
    d.unpersist(); at.put(path, 290, 2, "append", 1)
    yield "added after unpersist()", lambda: d.count()
    path2 = at.new(); e = at.read(path2); kept = at.read(path2).where("id > 1").cache(); at.put(path2, 90, 2, "append", 1)
    yield "another one is cached", lambda: e.count()
    yield "the cached one", lambda: kept.count()
    path3 = at.new(); f = at.read(path3); f.where("id < 3").write.format(at.form).mode("append").save(path3)
    yield "appended to what it reads", lambda: ids(f)
    path4 = os.path.join(TMP, at.name()); s.range(0, 10, 1, 1).selectExpr("id", "id % 2 k").write.format(at.form).partitionBy("k").save(path4)
    g = s.read.parquet(path4) if at.form == "parquet" else s.read.schema("id long, k int").csv(path4)
    for x in files(path4):
        if "k=0" in x: remove(x)
    yield "the other folder", lambda: g.where("k = 1").count()
    yield "the folder that is gone", lambda: g.where("k = 0").count()
    yield "both folders", lambda: g.count()


def questions(s):
    for form in ("parquet", "csv"):
        at = Places(s, form)
        def with_columns(path): d = at.read(path); d.columns; return d
        made = {"load": at.read, "columns": with_columns}
        if form == "parquet": made["SQL"] = lambda path: s.sql(f"SELECT * FROM parquet.`{path}`")
        for change in CHANGES:
            for how, f in made.items():
                for name, f in of_a_path(s, at, f, change): yield f"{form} {how}: {change}: {name}", asked(f)
            for full in (True, False):
                for name, f in of_cache(s, at, full, change): yield f"{form} {'read and cached' if full else 'cached'}: {change}: {name}", asked(f)
            for name, f in of_a_table(s, at, change): yield f"{form} table: {change}: {name}", asked(f)
            if form == "parquet":
                path = at.new(); view = at.name(); s.sql(f"CREATE TEMP VIEW {view} AS SELECT * FROM parquet.`{path}`").collect(); d = s.table(view); CHANGES[change](at, path)
                yield f"{form} view of a text: {change}: made before", asked(lambda: ids(d))
                yield f"{form} view of a text: {change}: anew", asked(lambda: ids(s.table(view)))
        for name, f in of_statements(s, at): yield f"{form} table: {name}", asked(f)
        for name, f in of_times(s, at): yield f"{form} times: {name}", asked(f)


def session():
    """And what ends the server, if this started one."""
    b = SparkSession.builder.config("spark.sql.warehouse.dir", tempfile.mkdtemp()) if HOW == "classic" else SparkSession.builder
    if HOW == "classic": return b.master("local[2]").getOrCreate(), lambda: None
    if RECORD: return b.remote(os.environ["SPARK_REMOTE"]).getOrCreate(), lambda: None
    port = free_port()
    server = subprocess.Popen([sys.argv[2], str(port)], stdout=subprocess.DEVNULL)
    for _ in range(100):
        with socket.socket() as x:
            if x.connect_ex(("127.0.0.1", port)) == 0: break
        time.sleep(0.05)
    s = b.remote(f"sc://127.0.0.1:{port}").getOrCreate()
    # A client that still has a session asks a server that has ended again and again.
    return s, lambda: (s.stop(), server.terminate())


def main():
    kept = [l.rstrip("\n").rsplit(" = ", 1) for l in open(KEPT)] if os.path.exists(KEPT) else []
    s, end = session()
    try: got = [(f"{HOW} {k}", v) for k, v in questions(s)]
    finally: end()
    if RECORD:
        with open(KEPT, "w") as f: f.writelines(f"{k} = {v}\n" for k, v in [x for x in kept if x[0].split()[0] != HOW] + got)
        return 0
    want, n, wrong = {k: v for k, v in kept if k.split()[0] == HOW}, collections.Counter(), 0
    for k, v in got:
        spark = want.get(k)
        if v == "error UNSUPPORTED_FEATURE": n["refused"] += 1
        elif k in MISSED and v != spark: n["missed"] += 1
        elif v == spark and k not in MISSED: continue
        elif v == "error FAILED_READ_FILE.FILE_NOT_EXIST" and k.split(": ")[-1] in EARLY: n["early"] += 1
        else: wrong += 1; print(f"WRONG {k}\n  Spark {spark}\n  ours  {v}")
        if "-v" in sys.argv: print(k, "|", spark, "|", v)
    if len(got) != len(want): wrong += 1; print(f"WRONG {len(got)} questions, and {len(want)} answers")
    if n["refused"] > REFUSED[HOW]: wrong += 1; print(f"WRONG {n['refused']} are refused, and it was {REFUSED[HOW]}")
    print(f"snapshots: {len(got)} answers of files that changed, {HOW}, {n['refused']} refused, {n['early']} an error where Spark does not come to the file that is gone, {n['missed']} missed, {wrong} wrong")
    return 1 if wrong else 0


if __name__ == "__main__": sys.exit(main())
