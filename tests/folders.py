"""Folders of Delta that one writes and the other reads: ferrorod and a Spark with Delta.

usage: folders.py servers.json   (servers.json names `ours` and `delta`)
"""
import json, os, subprocess, sys, tempfile, time
from concurrent.futures import ThreadPoolExecutor

from pyspark.sql import SparkSession

ROWS = """SELECT id, CAST(id AS INT) i, CAST(id AS SMALLINT) s, CAST(id AS TINYINT) t, id / 3 d, CAST(id AS FLOAT) f, id %% 2 = 0 b,
 CAST(id * 1.25 AS DECIMAL(10,2)) m, CAST(id * 1.000001 AS DECIMAL(38,6)) big, if(id %% 3 = 0, NULL, concat('é', id)) x, CAST(concat('b', id) AS BINARY) y,
 DATE'2024-02-28' + CAST(id AS INT) day, TIMESTAMP'2024-02-28 12:34:56.789012' + make_interval(0, 0, 0, CAST(id AS INT)) at,
 array(id, NULL) l, map(concat('k', id), id) p, named_struct('a', id, 'b', array(named_struct('c', 'z'))) r FROM range(%d, %d)"""


def write(s, root):
    s.sql(ROWS % (0, 50)).write.format("delta").save(root + "/plain")
    s.sql(ROWS % (50, 60)).write.format("delta").mode("append").save(root + "/plain")
    s.sql("SELECT 1 id, 'q' extra").selectExpr("CAST(id AS BIGINT) id", "extra").write.format("delta").mode("append").option("mergeSchema", "true").save(root + "/plain")
    parts = s.sql("SELECT id, if(id = 5, NULL, CAST(id % 3 AS INT)) k, DATE'2024-01-01' + CAST(id % 2 AS INT) day FROM range(12)")
    parts.write.format("delta").partitionBy("k", "day").save(root + "/parts")
    parts.where("id > 8").write.format("delta").mode("append").save(root + "/parts")
    s.range(3).write.format("delta").save(root + "/over")
    s.range(9).write.format("delta").mode("overwrite").save(root + "/over")
    s.range(0).write.format("delta").save(root + "/empty")


def read(s, root):
    out = []
    for name, version in [("plain", None), ("plain", 0), ("plain", 1), ("parts", None), ("parts", 0), ("over", None), ("over", 0), ("empty", None)]:
        r = s.read.format("delta")
        if version is not None: r = r.option("versionAsOf", version)
        d = r.load(root + "/" + name)
        out.append((name, version, d.dtypes, sorted(map(repr, d.collect()))))
    return out


def start(command, port):
    log = tempfile.TemporaryFile()
    p = subprocess.Popen(command, env=dict(os.environ, PORT=str(port), TZ="UTC"), stdout=log, stderr=log)
    for _ in range(300):
        try:
            s = SparkSession.builder.remote(f"sc://127.0.0.1:{port}").create()
            s.range(1).collect()
            s.conf.set("spark.sql.session.timeZone", "UTC")
            return p, s
        except Exception: time.sleep(0.2)
    p.kill()
    raise SystemExit("a server did not start: " + str(command))


def main():
    servers = json.load(open(sys.argv[1]))
    with ThreadPoolExecutor(2) as pool:
        a, b = pool.map(lambda x: start(*x), [(servers["ours"], 15170), (servers["delta"], 15171)])
    wrong = steps = 0
    try:
        for writer, (_, w) in [("ferrorod", a), ("Delta", b)]:
            root = tempfile.mkdtemp()
            write(w, root)
            for x, y in zip(read(a[1], root), read(b[1], root)):
                steps += 1
                if x != y: wrong += 1; print("WRONG", writer, "wrote", x[:2], "\n  ours ", str(x[2:])[:600], "\n  delta", str(y[2:])[:600])
        # Both add to the same folder in turns.
        for _ in range(2):
            for _, s in (a, b): s.range(2).write.format("delta").mode("append").save(root + "/over")
        steps += 1
        if [s.read.format("delta").load(root + "/over").count() for _, s in (a, b)] != [17, 17]: wrong += 1; print("WRONG after turns")
    finally:
        for p, _ in (a, b): p.terminate()
    print(f"folders: {steps} readings, {wrong} wrong")
    sys.stdout.flush(); os._exit(1 if wrong else 0)  # The client would go on calling servers that are gone.


main()
