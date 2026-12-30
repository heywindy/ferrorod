"""speed.py SERVER [OLD_SERVER]: how long the steps of a test suite take. With an older server, fails when a step became slower.

Every step is what a suite does many times: it makes its small tables again, puts views on top of them and reads a few.
The two servers take turns, and the best of several rounds counts, so other work on the machine matters little.
"""
import os, socket, subprocess, sys, time
from pyspark.sql.connect.session import SparkSession
import pyspark.sql.functions as F

ROUNDS, SLOWER, LEAST = 5, 1.3, 3.0  # a step fails when it takes 1.3 times as long, and 3 ms more
COLUMNS = [f"c{i}" for i in range(25)]
KEEP = []


def started(server):
    with socket.socket() as s: s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
    process = subprocess.Popen([server, str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(200):
        try: socket.create_connection(("127.0.0.1", port), 0.2).close(); break
        except OSError: time.sleep(0.05)
    spark = SparkSession.builder.remote(f"sc://localhost:{port}").create()
    KEEP.append(spark)
    return process, spark


def tables(s, k):
    kinds = "id int, g int, " + ", ".join(c + " string" for c in COLUMNS)
    for i in range(8): s.createDataFrame([(j, j % 2) + tuple(f"{k}{c}" for c in COLUMNS) for j in range(4)], kinds).createOrReplaceTempView(f"m{i}")


def views(s, k):
    some = ", ".join(f"coalesce({c}, concat(c0, g)) AS {c}" for c in COLUMNS)
    for i in range(20):
        a, b = f"m{i % 8}" if i < 8 else f"v{i - 8}", f"m{(i + 3) % 8}" if i < 4 else f"v{i - 4}"
        s.sql(f"CREATE OR REPLACE TEMP VIEW v{i} AS WITH x AS (SELECT * FROM {a} WHERE id >= 0), y AS (SELECT id, g, max(c1) AS top FROM {b} GROUP BY id, g), "
              f"z AS (SELECT x.*, row_number() OVER (PARTITION BY x.g ORDER BY x.id) rn FROM x LEFT JOIN y ON x.id = y.id AND x.g = y.g) SELECT id, g, {some} FROM z WHERE rn < 9")


def joins(s, k):
    d = s.table("m0")
    for i in range(12):
        d = d.join(s.table(f"m{i % 8}").select("id", F.col("c2").alias(f"k{i}")), "id", "left").withColumn(f"q{i}", F.upper(f"k{i}"))
        d.createOrReplaceTempView(f"w{i}"); d = s.table(f"w{i}")
    d.collect()


def kept(s, k):
    s.sql("DROP TABLE IF EXISTS kept"); s.sql("CREATE TABLE kept (a INT, b STRING)")
    for i in range(10): s.sql(f"INSERT INTO kept VALUES ({i}, 'x{k}')")
    s.sql("SELECT b, count(*) FROM kept GROUP BY b").collect()


def many(s, k):
    r = s.range(200000).selectExpr("id", "id % 1000 g", "CAST(id AS STRING) t")
    r.groupBy("g").agg(F.sum("id"), F.max("t")).orderBy("g").collect()


STEPS = [("small tables", tables), ("views on them", views), ("small tables below views", tables), ("one row", lambda s, k: s.sql("SELECT 1").collect()),
         ("the last view", lambda s, k: s.table("v19").collect()), ("small tables and one view", lambda s, k: (tables(s, k), s.table("v5").collect())), ("every view", lambda s, k: [s.table(f"v{i}").collect() for i in range(20)]),
         ("columns of every view", lambda s, k: [s.table(f"v{i}").columns for i in range(20)]), ("joined DataFrames", joins), ("a kept table", kept), ("200,000 rows", many)]


def main():
    servers = [started(s) for s in sys.argv[1:3]]
    best = [[float("inf")] * len(STEPS) for _ in servers]
    for k in range(ROUNDS):
        for n, (name, step) in enumerate(STEPS):
            for w, (_, spark) in enumerate(servers):
                start = time.perf_counter(); step(spark, k); best[w][n] = min(best[w][n], (time.perf_counter() - start) * 1000)
    worse = []
    for n, (name, _) in enumerate(STEPS):
        now, old = best[0][n], best[1][n] if len(best) > 1 else None
        if old is not None and now > old * SLOWER and now > old + LEAST: worse.append(name)
        print(f"{name:28}{now:9.1f} ms" + (f"{old:9.1f} ms before{'   SLOWER' if name in worse else ''}" if old is not None else ""))
    for process, _ in servers: process.kill()
    print(f"speed: {len(STEPS)} steps" + (f", {len(worse)} slower than before" if len(best) > 1 else ""), flush=True)
    os._exit(1 if worse else 0)


main()
