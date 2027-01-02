"""How deep a query may be: the least `spark.sql.analyzer.maxIterations` with which Spark takes each program. With that setting it has to pass, and with
one less it has to fail as in Spark. `vague` in the file: programs of which ferrorod only says between which limits it is. For those it may warn instead.

usage: rounds.py servers.json [--fresh]   (`spark` in servers.json is the port of a real Spark, or a command that starts one at $PORT)
"""
import collections, json, os, socket, subprocess, sys, tempfile, time

from ports import free_port
from pyspark.sql import functions as F, Window as W
from pyspark.sql.connect.session import SparkSession

HERE = os.path.dirname(os.path.abspath(__file__))
KEY = "spark.sql.analyzer.maxIterations"
TEXT = "(java.lang.RuntimeException) Max iterations (%d) reached for batch Resolution, please set 'spark.sql.analyzer.maxIterations' to a larger value."
VIEWS = ["create or replace temp view base as select id k, id x0, array(id) a, cast(id as int) i, cast(id as string) t from range(3)",
    """create or replace temp view wide as select id k, cast(id as int) i, cast(id as string) t, array(id) a, cast(id as double) f, cast(id as decimal(10,2)) m, date'2024-01-01' d,
       timestamp'2024-01-01 10:00:00' ts, named_struct('p', id, 'q', cast(id as string)) st, map('u', id) mp, id > 1 b from range(3)""",
    "drop table if exists saved", "create table saved using parquet as select k, i, t, a, f, m from wide", "drop table if exists into_it", "create table into_it (k bigint) using parquet",
    "create or replace temp view tv as select *, k + 1 y from wide", "create or replace view pv as select k, i, t, f from saved"]
# Every step is one level more. The default of the setting is 100.
STEPS = {"withColumn": "d.withColumn('c', F.col('k') + 1)", "cast": "d.withColumn('c', F.col('k').cast('int'))", "window": "d.withColumn('c', F.sum('k').over(W.partitionBy('i')))", "select": "d.select((F.col('k') + 1).alias('k'))",
    "filter": "d.filter(F.col('k') > 1)", "join": "d.join(s.range(3).toDF('j%d' % i), F.col('k') == F.col('j%d' % i))", "agg": "d.groupBy('k').agg(F.sum('k').alias('s'))", "names": "d.select('k')", "kept": "d.withColumn('c', F.col('k') + 1).localCheckpoint()"}
DEEP = "d = s.table('base')\nfor i in range(%d): d = %s\nr = d"
NESTED = "q = 'select k from saved'\nfor i in range(7): q = 'select k + 1 k from (%s)' % q\nd = s.sql('select 1 k')\nfor i in range(7): d = d.select((F.col('k') + 1).alias('k'))\n"
COMMANDS = ["s.sql('drop table if exists made'); s.sql('create table made using parquet as ' + q)", "s.sql('insert into into_it ' + q)", "s.sql('create or replace temp view v1 as ' + q)", "s.sql('create or replace view v2 as ' + q)",
    "s.sql('describe query ' + q)", "d.collect()", "d.count()", "d.createOrReplaceTempView('v3')", "d.createOrReplaceGlobalTempView('v4')", "d.localCheckpoint()", "d.write.mode('overwrite').saveAsTable('made2')", "d.write.insertInto('into_it')", "d.persist()", "d.isLocal()"]


def programs(known):
    # A chain is asked at its own depth, where the default is just enough or just too little.
    return known + [DEEP % (n, x) for x in STEPS.values() for n in (1, 5, 47)] + [NESTED + c for c in COMMANDS]


def tried(s, code, most):
    s.conf.set(KEY, str(most))
    try:
        names = {"s": s, "F": F, "W": W}
        exec(code, names)
        if "r" in names: names["r"]._cached_schema = None; names["r"].schema
        return None
    except Exception as e: return e


def least(s, code):
    """The least limit that passes, or None for a program that fails for another reason."""
    low, high = 2, 128
    if tried(s, code, high) is not None: return None
    while low < high:
        half = (low + high) // 2
        e = tried(s, code, half)
        if e is None: high = half
        elif "Max iterations" in str(e): low = half + 1
        else: return None
    return low


def connected(port):
    deadline = time.time() + 60
    while True:
        try: socket.create_connection(("localhost", port), 1).close(); break
        except OSError:
            if time.time() > deadline: raise
            time.sleep(0.05)
    s = SparkSession.builder.remote("sc://localhost:%d" % port).create()
    for v in VIEWS: s.sql(v).collect()
    return s


def asked_at_each_step(s):
    """A program that asks for the columns after each step fails at the step where Spark does, also when the setting changes on the way."""
    def chain(n, d=None, change=None):
        d = d if d is not None else s.range(3).withColumn("x", F.lit(1))
        for i in range(1, n + 1):
            if change and i == change[0]: s.conf.set(KEY, change[1])
            d = d.withColumn("x", F.col("x") + 1)
            try: d.schema
            except Exception as e: return i if "Max iterations" in str(e) else str(e)
        return d
    # What each of these gives in Spark 4.1.
    s.conf.unset(KEY); found = [("with the usual limit", chain(60), 50)]
    s.conf.set(KEY, "100"); found.append(("lowered to 12", chain(40, change=(10, "12")), 10))
    s.conf.set(KEY, "12"); found.append(("raised to 40", chain(40, change=(5, "40")), 20))
    s.conf.set(KEY, "20"); found.append(("after a checkpoint", chain(40, chain(6).localCheckpoint()), 10))
    for name, got, want in found:
        if got != want: print("WRONG: a chain that asks at each step, %s: it fails at %s, and in Spark at %d" % (name, str(got)[:200], want))
    return sum(got != want for _, got, want in found)


def main():
    servers = json.load(open(sys.argv[1])); path = os.path.join(HERE, "spark_rounds.json"); known = json.load(open(path)); fresh = "--fresh" in sys.argv
    all = [compile(p, "program", "exec") for p in programs(known["programs"])]
    which = servers["spark" if fresh else "ours"]; port = which; p = None; said = tempfile.TemporaryFile("w+")
    if not isinstance(which, int):
        port = free_port()
        p = subprocess.Popen(which, env=dict(os.environ, PORT=str(port)), stdout=-3, stderr=said)
    try:
        s = connected(port)
        if fresh:
            known["least"] = [least(s, c) for c in all]
            json.dump(known, open(path, "w"), indent=0)
            print("rounds: asked Spark; run again to compare"); sys.stdout.flush(); p and p.kill(); os._exit(0)
        assert len(known["least"]) == len(all), "ask Spark again: --fresh"
        n = collections.Counter(); vague = set(known["vague"]); now = []
        for i, (code, need) in enumerate(zip(all, known["least"])):
            if need is None: continue
            text = programs(known["programs"])[i][:300]
            e = tried(s, code, 1000)
            if e is not None: n["refused"] += "cannot do this yet" in str(e); n["wrong"] += "cannot do this yet" not in str(e); print("WRONG" if "cannot do this yet" not in str(e) else "refused:", text, str(e)[:200]); continue
            e = tried(s, code, need)
            if e is not None: n["wrong"] += 1; print("WRONG: Spark takes it with %d, and here it fails: %s\n  %s" % (need, text, str(e)[:200])); continue
            if need == 2: n["right"] += 1; continue
            e = tried(s, code, need - 1)
            if e is None:
                now.append(i); n["not told"] += 1
                if i not in vague: n["wrong"] += 1; print("WRONG: Spark refuses it with %d, and here it passes: %s" % (need - 1, text))
            elif type(e).__name__ == "UnknownException" and str(e).startswith(TEXT % (need - 1)): n["right"] += 1
            else: n["wrong"] += 1; print("WRONG: another error: %s\n  %s" % (text, str(e)[:300]))
        n["wrong"] += asked_at_each_step(s)
        if "--vague" in sys.argv: known["vague"] = now; json.dump(known, open(path, "w"), indent=0)
        if not fresh:
            # The rounds of these are not counted, and that is said once.
            s = connected(port); s.sql("create table rounds_kept (id long, v long) using delta"); s.conf.set(KEY, 20)
            for _ in range(2): s.sql("merge into rounds_kept t using (select id, max(v) v from (values (1L, 2L), (1L, 3L), (2L, 4L)) s(id, v) group by id) s on t.id = s.id when matched then update set v = s.v when not matched then insert *").collect()
            assert s.table("rounds_kept").count() == 2
            said.seek(0); n["wrong"] += sum("is not checked for this MERGE" in l for l in said) != 1
        said.seek(0); lines = [l for l in said if "rounds of Spark's analyzer" in l]
        if len(lines) != 1: n["wrong"] += 1; print("WRONG: a warning is given once in a session, and not %d times" % len(lines))
    finally:
        if p: p.kill(); p.wait()
    print("rounds: %d programs, %d exactly as deep as in Spark, %d of which it is not told, %d refused, %d wrong" % (sum(x is not None for x in known["least"]), n["right"], n["not told"], n["refused"], n["wrong"]))
    sys.stdout.flush(); os._exit(n["wrong"] > 0)


if __name__ == "__main__": main()
