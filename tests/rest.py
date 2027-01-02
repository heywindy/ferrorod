"""Checkpoints that rest in files: the same answers in the same order as in memory, whatever the limit is, and nothing is left behind.
usage: rest.py SERVER"""
import gc; gc.disable()

from ports import free_port
import os, pickle, signal, stat, subprocess, sys, tempfile, time
import socket
from pyspark.sql.connect.session import SparkSession
from pyspark.sql import functions as F
import tasks
from refusal import answered

SERVER = os.path.abspath(sys.argv[1])
place = tempfile.mkdtemp()
bad = []

def said(ok, what):
    if not ok: bad.append(what); print("WRONG", what, flush=True)

class Server:
    def __init__(self, limit=None, tmp=place):
        self.port = free_port()
        env = dict(os.environ, TMPDIR=tmp, FERROROD_PYTHON=sys.executable)
        env.pop("FERROROD_MEMORY", None)
        if limit is not None: env["FERROROD_MEMORY"] = str(limit)
        self.p = subprocess.Popen([SERVER, str(self.port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
        for _ in range(200):
            try: socket.create_connection(("127.0.0.1", self.port), 0.2).close(); break
            except OSError: time.sleep(0.05)
    def session(self): return SparkSession.builder.remote(f"sc://127.0.0.1:{self.port}").create()
    def folder(self):
        own = [d for d in os.listdir(place) if d.startswith(f"ferrorod-rest-{self.p.pid}-")]
        return os.path.join(place, own[0]) if own else None
    def end(self, how=signal.SIGTERM): self.p.send_signal(how); self.p.wait()

def soon(ask):
    for _ in range(100):
        if ask(): return True
        time.sleep(0.05)
    return False

N = 150000
KINDS = f"""SELECT id, CAST(id % 100 AS TINYINT) tiny, CAST(id % 30000 AS SMALLINT) small, CAST(id * 7 AS INT) i, id % 3 = 0 flag, CASE WHEN id % 7 > 0 THEN id END hole,
 CASE id % 5 WHEN 0 THEN CAST('NaN' AS DOUBLE) WHEN 1 THEN -0.0D WHEN 2 THEN CAST('-Infinity' AS DOUBLE) WHEN 3 THEN id / 7 END d, CAST(id / 3 AS FLOAT) f,
 CAST(id AS DECIMAL(12, 3)) / 7 m, CAST(id AS DECIMAL(38, 0)) * 12345678901234567890123 big, CAST(NULL AS STRING) none, CASE WHEN id % 11 > 0 THEN concat('t\u00e4xt ', id % 1000, repeat('x', id % 9)) END t,
 CAST(concat('b', id) AS BINARY) b, date_add(DATE'1900-01-01', CAST(id % 60000 AS INT)) dt, timestamp_micros(id * 1234567) ts, CAST(timestamp_micros(id * 1234567) AS TIMESTAMP_NTZ) tn,
 array(id, NULL, id % 5) a, CASE WHEN id % 13 > 0 THEN array(concat('a', id % 7), 'b') END ta, named_struct('x', id, 'y', concat('s', id % 9), 'z', array(id % 2 = 0)) s,
 map(concat('k', id % 3), id) mp, parse_json(concat('{{"a": ', id, ', "b": ["x", ', id % 7, ']}}')) v, make_interval(0, 1, 0, id % 9) c, INTERVAL '1' DAY * (id % 5) sp, INTERVAL '2' MONTH * (id % 5) ym
 FROM range({N})"""

def told(d):
    """Every row in its order, every number by its bits."""
    return [repr(r) for r in d.collect()], d.schema.jsonValue() if False else str(d.schema)

def answers(s):
    """What is asked of kept DataFrames; the shape is that of real programs: many steps, each of them kept."""
    from pyspark.sql import Window
    out = {}
    shown = ["tiny", "small", "i", "flag", "hole", "d", "f", "m", "big", "none", "t", "b", "dt", "ts", "tn", "a", "ta", "s", "mp", "to_json(v) v", "CAST(c AS STRING) c", "CAST(sp AS STRING) sp", "CAST(ym AS STRING) ym"]
    k = s.sql(KINDS).localCheckpoint()
    for x in shown: out[f"column {x}"] = told(k.selectExpr("id", x).filter("id % 97 = 5 OR id < 40"))
    out["whole"] = told(k.filter("id > 65500 AND id < 65600").selectExpr("id", *shown))
    out["count"] = k.count()
    out["first rows"] = told(k.select("id", "s", "t").limit(30))
    out["last rows"] = told(s.createDataFrame(k.select("id", "t").tail(30)))
    two = k.withColumn("side", F.explode(F.expr("array(1, 2)"))).filter("id % 50 > 0").localCheckpoint()
    out["order"] = told(two.select("id", "side").filter("id % 1000 = 1"))
    w = Window.partitionBy("i7").orderBy("id", "side")
    three = two.withColumn("i7", F.expr("i % 700")).withColumn("r", F.row_number().over(w)).withColumn("l", F.lag("t").over(w)).withColumn("sd", F.sum("f").over(w)).localCheckpoint()
    out["window"] = told(three.select("id", "side", "i7", "r", "l", "sd").filter("id % 333 = 1"))
    out["group"] = told(three.groupBy("i7").agg(F.sum("f"), F.max_by("t", "id"), F.count("hole"), F.min("dt"), F.first("s"), F.collect_set("tiny")))
    four = three.filter("r = 1").select("i7", F.col("id").alias("first_id"), F.col("v").alias("w"), F.col("s").alias("first_s")).localCheckpoint()
    out["join"] = told(three.join(four, "i7").select("i7", "id", "side", "first_id", "first_s", F.to_json("w")).filter("id % 500 = 3"))
    five = three.unionByName(two, allowMissingColumns=True).localCheckpoint()
    out["union"] = told(five.select("id", "r", "sd", "a", "mp").filter("id % 700 = 9"))
    up = F.udf(lambda x: None if x is None else x.upper() + "!", "string")
    out["python"] = told(five.select("id", up("t").alias("u")).filter("id % 400 = 3"))
    k.createOrReplaceTempView("kept")
    out["view"] = told(s.sql("SELECT flag, count(*), sum(id), avg(d), max(s) FROM kept GROUP BY flag"))
    out["two"] = told(s.sql("SELECT * FROM (SELECT id, t FROM {x} WHERE id % 1000 = 7) JOIN (SELECT id, dt FROM {y}) USING (id)", x=k, y=three.filter("side = 1")))
    out["sorted"] = told(five.orderBy(F.desc("d"), "id", "side", F.col("r")).select("id", "side", "d", "r").limit(200))
    out["distinct"] = told(five.select("flag", "tiny").distinct().orderBy("tiny", "flag"))
    out["wrong"] = None
    try: k.selectExpr("id", "CAST(t AS INT) x").localCheckpoint(); said(False, "a checkpoint of what fails did not fail")
    except Exception as e: out["wrong"] = answered(str(e))[:200]
    # With a text beside the keys it is large enough to rest in files.
    out["as Spark at 128 groups"] = tasks.answers(s, [tasks.Large()], lambda d: d.withColumn("wide", F.expr("repeat('x', 200)")).localCheckpoint())
    said(out["as Spark at 128 groups"] == tasks.recorded("large"), "a large table does not answer as Spark does at its own limit of 128 groups")
    return out

M = 500000
WORDS = "concat('row ', (id * 7919) % 100003, repeat(chr(97 + int(id % 26)), int(id % 200)))"

def large(s):
    """Steps over a table that is larger than the limit: they work with their keys, or with parts of them."""
    from pyspark.sql import Window
    k = s.range(M).selectExpr("id", WORDS + " t", "(id * 2654435761 % 4294967296) / 4294967296D r", "id % 1000 g", "(id * 31) % 160000 u", "if(id % 9 = 0, NULL, id % 50) h").localCheckpoint()
    o = s.range(M).selectExpr(f"(id * 7) % {M + 1} id", "concat('other ', id, repeat('y', int(id % 150))) w").localCheckpoint()
    w = Window.partitionBy("u").orderBy("r")
    asks = {
        "sort by text": k.orderBy("t", "id"), "sort by number": k.orderBy(F.desc("r")), "sort with NULL": k.orderBy(F.col("h").desc_nulls_first(), "id"),
        "group": k.groupBy("u").agg(F.max("t"), F.sum("id"), F.min("r")), "group by text": k.groupBy("t").agg(F.count("*")), "group by two": k.groupBy("h", "g").agg(F.avg("r"), F.first("t")),
        "no keys": k.agg(F.max("t"), F.count("h"), F.sum("id")), "distinct": k.select("t", "g").distinct(), "one row for each key": k.dropDuplicates(["u"]),
        "join": k.join(o, "id"), "left join": k.join(o.filter("id % 50 = 0").withColumnRenamed("w", "x"), "id", "left"), "full join": k.select("id", "t").join(o.filter("id % 3 > 0"), "id", "full"),
        "semi join": k.join(o.filter("id % 3 = 0"), "id", "left_semi"), "anti join": k.join(o.filter("id % 3 = 0"), "id", "left_anti"), "join with more": k.join(o, (k.id == o.id) & (k.r > 0.5) & (F.length("t") > F.length("w"))).select("t", "w"),
        "window": k.withColumn("n", F.row_number().over(w)).withColumn("l", F.lag("t").over(w)), "explode": k.withColumn("e", F.explode(F.array(F.lit(1), F.lit(2)))),
        "lists": k.groupBy("g").agg(F.size(F.collect_list("t")), F.expr("hash(sort_array(collect_list(t)))")), "limit": k.limit(M // 2),
        "sql": s.sql("SELECT a.*, b.w FROM {k} a JOIN {o} b ON a.id = b.id AND a.r > 0.1 WHERE b.w LIKE '%7%'", k=k, o=o), "union": k.select("id", "t").union(o).distinct(),
    }
    out = {}
    for name, d in asks.items():
        c = d.localCheckpoint(); names = c.columns
        # One number for each column that depends on every value and its place.
        c = c.toDF(*[f"c{i}" for i in range(len(names))]).withColumn("n", F.monotonically_increasing_id())
        out[name] = (names, *c.agg(F.count("*"), *[F.sum(F.hash("n", f"c{i}")) for i in range(len(names))]).collect()[0])
    return out

def files_in(folder): return sorted(os.listdir(folder)) if folder and os.path.isdir(folder) else []

def steps(s, folder, server):
    a = s.range(400000).selectExpr("id", "id * 2 x").localCheckpoint()
    said(len(files_in(folder)) == 2 and all(stat.S_IMODE(os.stat(os.path.join(folder, f)).st_mode) == 0o600 for f in files_in(folder)), "the files are not there, or others may read them")
    first = files_in(folder)
    b = a.withColumn("y", F.expr("x + 1")).drop("id").localCheckpoint()
    said(set(first) < set(files_in(folder)), "a DataFrame lost its files to the next one")
    del a; gc.collect(); s.range(1).collect()
    said(len(set(first) & set(files_in(folder))) == 1, f"of a DataFrame that is gone only the column stays that another one has: {first} {files_in(folder)}")
    said(b.agg(F.sum("y")).collect()[0][0] == sum(range(400000)) * 2 + 400000, "a sum from files")
    s.stop(); said(soon(lambda: not files_in(folder)), "the files of a session that ended stay")

def killed(s, folder, server):
    # What goes away tells the server, and would wait for one that is gone.
    global c
    up = F.udf(lambda x: x + 1, "long")
    c = s.range(400000).selectExpr("id").localCheckpoint(); c.select(up("id")).agg(F.count("*")).collect()
    said(len(files_in(folder)) == 1, "no file before the kill")
    os.kill(int(server), signal.SIGKILL)

def in_memory(s, folder, server): said(s.range(400000).localCheckpoint().count() == 400000, "without a folder")


if len(sys.argv) > 2:
    # A session in a process of its own: a client with several of them can wait for itself for ever while it cleans up.
    _, _, port, ask, *more = sys.argv
    s = SparkSession.builder.remote(f"sc://127.0.0.1:{port}").create()
    if ask in ("answers", "large"): pickle.dump(globals()[ask](s), open(more[0], "wb"))
    else: globals()[ask](s, *more)
    sys.stdout.flush(); os._exit(1 if bad else 0)

def client(v, *how, last=True):
    """Whether it went well; None if it was refused for want of memory and may be asked again."""
    r = subprocess.run([sys.executable, "-W", "ignore", __file__, SERVER, str(v.port), *how], capture_output=True, text=True, timeout=120)
    if r.returncode and not last and "WRONG" not in r.stdout and "[UNABLE_TO_ACQUIRE_MEMORY]" in r.stderr: return None
    if r.returncode: said(False, f"{how[0]}: {r.stdout[-300:]} {r.stderr.strip()[-300:]}")
    return r.returncode == 0

# How much is held at one moment depends on how soon a busy machine lets go of what the questions before had. So a refusal near the limit
# is no wrong answer, and a new server is asked again. What really takes more than the limit is refused each time.
TIMES = 3
refused = 0

def asked(limit, what="answers"):
    global refused
    out = os.path.join(place, "answers")
    for turn in range(1, TIMES + 1):
        v = Server(limit)
        good = client(v, what, out, last=not limit or turn == TIMES)
        folder = v.folder()
        v.end()
        if good is not None: break
        refused += 1; print(f"limit {limit}, {what}: refused for want of memory, turn {turn} of {TIMES}", flush=True)
    if not good: return None
    said(folder is None or soon(lambda: not os.path.exists(folder)), f"limit {limit}: the folder is still there")
    return pickle.load(open(out, "rb"))

memory = asked(0)
for limit in (None, 1, 0.3):
    files = asked(limit)
    for k in memory or {}:
        if files is not None and files[k] != memory[k]:
            at = next((i for i in range(len(memory[k][0])) if i >= len(files[k][0]) or memory[k][0][i] != files[k][0][i]), None) if isinstance(memory[k], tuple) else None
            said(False, f"limit {limit}, {k}: {memory[k][0][at][:300] if at is not None else str(memory[k])[:200]} in memory, {files[k][0][at][:300] if at is not None and at < len(files[k][0]) else str(files[k])[:200]} from files")

whole = asked(0, "large")
for limit in (None, 0.3):
    parts = asked(limit, "large")
    for k in whole or {}: said(parts is not None and parts[k] == whole[k], f"limit {limit}, {k}: {whole[k]} in memory, {parts and parts[k]} in parts")

v = Server(); folder = v.folder()
said(folder is not None and stat.S_IMODE(os.stat(folder).st_mode) == 0o700, "the folder is not for its owner alone")

client(v, "steps", folder, "0"); client(v, "killed", folder, str(v.p.pid)); v.p.wait()
said(soon(lambda: not os.path.exists(folder)), "after a kill the folder stays")
# A server that went together with its guard: the next one cleans up.
gone = os.path.join(place, f"ferrorod-rest-{v.p.pid}-0123456789abcdef"); os.mkdir(gone); open(os.path.join(gone, "x"), "w").close()
other = os.path.join(place, f"ferrorod-rest-{os.getpid()}-0123456789abcdef"); os.mkdir(other)
v = Server(); said(soon(lambda: not os.path.exists(gone)), "what a dead server left stays"); said(os.path.exists(other), "the folder of a living process went"); v.end()
# Where no folder can be made everything stays in memory.
v = Server(tmp="/nosuch"); client(v, "in_memory", "", "0"); v.end()
print(f"{'WRONG: ' + str(len(bad)) if bad else 'all right'}: checkpoints in files, {refused} times refused for want of memory and asked again")
import shutil; shutil.rmtree(place, ignore_errors=True)
sys.stdout.flush(); os._exit(1 if bad else 0)
