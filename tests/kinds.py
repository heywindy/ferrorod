"""Every operator over every pair of types, with and without ANSI, and the names of queries that use the row around them.

usage: kinds.py servers.json [--fresh]   (`spark` in servers.json is the port of a real Spark, or a command that starts one at $PORT)
"""
import json, os, socket, subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor

from pyspark.sql.connect.session import SparkSession

HERE = os.path.dirname(os.path.abspath(__file__))
VALUES = {"int": "1", "big": "2L", "small": "3S", "dbl": "1.5D", "flt": "cast(1.5 as float)", "dec": "1.5", "str": "'1'", "bool": "true", "bin": "X'31'",
    "date": "date'2024-01-02'", "ts": "timestamp'2024-01-02 03:04:05'", "ntz": "timestamp_ntz'2024-01-02 03:04:05'", "arr": "array(1)", "sarr": "array('a')", "map": "map(1,2)",
    "st": "struct(1 as a)", "null": "null", "dt": "interval '1' day", "ym": "interval '1' month"}
OPERATORS = ["+", "-", "*", "/", "%", "=", "<", "<=>", "<>", "and", "pmod"]

VIEWS = ["create or replace temp view t as select * from values (1,2,date'2024-01-01','a',array(1)),(2,3,date'2024-01-02','b',array(2)) as t(a,b,d,s,l)",
    "create or replace temp view w as select * from values (1,5,'a'),(1,6,'b'),(2,7,'b') as w(a,c,s)"]
INNER = ["select max(c) from w where w.a=t.a and c>b", "select max(c) from w where w.a=t.a and w.a<=t.b+t.a", "select sum(x) from (select c x from w where w.a=t.a union all select c from w where c>b)",
    "select sum(x) from (select b x from w where w.a=t.a union all select a from w where c>b)", "select max(x) from (select w.a+t.b x from w where w.s=t.s)",
    "select max(w.c) from w join w v on w.a=v.a and v.c>t.b where v.a=t.a", "select max(c) from w where w.a=t.a group by w.a having max(c)>b",
    "select count(*) from w where w.a=t.a and t.a=w.a group by w.a having count(*)>t.b", "select max(c) from w where w.a in (t.a,t.b)", "select max(c) from w where w.a=coalesce(t.a,t.b)",
    "select max(c) from w where w.a=nvl(t.a,t.b)", "select max(c) from w where upper(w.s)=upper(t.s) and t.b>1", "select max(c) from w where nullif(t.a,t.b)=w.a", "select t.a where t.a=1",
    "select max(c) from w where -t.a=-w.a and not t.b=0", "select max(c) from (select * from w where w.a=t.a) q where q.c>t.b", "select w.a from w where w.a=t.a and c>b order by w.a limit 1",
    "select count(1) from w where t.a=1 or t.b=3 and t.a=2", "select max(c) from w where s=t.s and a=t.a", "select max(c) from w where w.a=t.a and w.s like t.s"]
JOINED = ["select max(w.c) from w %s join w v on w.a=v.a and v.c>t.b" % j for j in ("", "left", "right", "full", "left semi", "left anti", "cross")] + \
    ["select max(w.c) from w %s join (select 1 k) v on w.a=t.a where w.c>5" % j for j in ("", "left", "right", "full", "left semi", "left anti")] + \
    ["select max(w.c) from w join w v on w.a=t.a and v.a=t.a", "select max(w.c) from w join w v on w.a=v.a and v.c>nope.b", "select max(w.c) from w join w v using (a) where v.c>t.b",
    "select max(w.c) from w join w v on b=v.a", "select max(w.c) from w join w v on s=v.s and b>1"]


def questions():
    out = ["select pmod(%s,%s)" % (VALUES[a], VALUES[b]) if o == "pmod" else "select %s %s %s" % (VALUES[a], o, VALUES[b]) for o in OPERATORS for a in VALUES for b in VALUES]
    out += [f % v for f in ("select +%s", "select -%s", "select cast(%s as binary)", "select try_cast(%s as binary)") for v in VALUES.values()]
    out = [("", q) for q in out] + [("old", q) for q in out]
    named = ["select (%s) from t" % q for q in INNER] + ["select (%s) x from t" % q for q in JOINED] + ["select a from t where exists(%s)" % q for q in JOINED]
    named += ["select exists(%s) from t" % q for q in INNER] + ["select t.a in (%s) from t" % q for q in INNER[:7]] + ["select (%s)+1 from t" % q for q in INNER[:7]]
    return out + [("", q) for q in named]


def ask(port, all):
    deadline = time.time() + 60
    while True:
        try: socket.create_connection(("localhost", port), 1).close(); break
        except OSError:
            if time.time() > deadline: raise
            time.sleep(0.05)
    sessions = {}
    for mode in ("", "old"):
        s = sessions[mode] = SparkSession.builder.remote("sc://localhost:%d" % port).create()
        s.conf.set("spark.sql.session.timeZone", "UTC"); s.conf.set("spark.sql.ansi.enabled", "false" if mode else "true")
        for v in VIEWS: s.sql(v).collect()

    def one(q):
        try:
            d = sessions[q[0]].sql(q[1])
            return d.schema.simpleString() + " " + ("" if d.schema[0].nullable else "sure ") + str(sorted(map(str, d.collect())))
        except Exception as e:
            t = str(e)
            return "REFUSED" if "cannot do this yet" in t else "ERR " + (t[t.find("[") + 1:t.find("]")] if t.startswith("[") else "inside Spark")
    with ThreadPoolExecutor(6) as pool: return list(pool.map(one, all))


def main():
    servers = json.load(open(sys.argv[1])); all = questions(); path = os.path.join(HERE, "spark_kinds.json"); going = []

    def answers(which):
        if isinstance(which, int): return ask(which, all)
        with socket.socket() as s: s.bind(("localhost", 0)); port = s.getsockname()[1]
        p = subprocess.Popen(which, env=dict(os.environ, PORT=str(port)), stdout=-3, stderr=-3)
        try: return ask(port, all)
        finally: p.kill()
    if "--fresh" in sys.argv:
        got = answers(servers["spark"]); kinds = sorted(set(got)); at = {k: i for i, k in enumerate(kinds)}
        json.dump({"answers": kinds, "of": [at[g] for g in got]}, open(path, "w"), separators=(",", ":"))
        # No server can be started any more once a client has run.
        print("kinds: asked Spark; run again to compare"); sys.stdout.flush(); os._exit(0)
    known = json.load(open(path)); ours = answers(servers["ours"]); refused = wrong = 0
    assert len(known["of"]) == len(all), "ask Spark again: --fresh"
    for q, k, o in zip(all, known["of"], ours):
        spark = known["answers"][k]
        if o == spark: continue
        if o == "REFUSED": refused += 1; continue
        # Spark breaks off inside itself, where there is an answer.
        if spark == "ERR inside Spark": continue
        wrong += 1; print("WRONG", *q, "\n  Spark:", spark[:300], "\n  ours: ", o[:300])
    print("kinds: %d questions, %d refused, %d wrong" % (len(all), refused, wrong))
    sys.stdout.flush(); os._exit(wrong > 0)


main()
