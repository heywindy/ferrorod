"""Records a small suite, then replays its tests alone, backwards, and after commands that do not concern them. None may miss its recording, and none may get an old answer.
usage: order.py servers.json book-folder"""
import json, os, shutil, signal, sys, time
from against_spark import plain, serve

servers, book = json.load(open(sys.argv[1])), os.path.abspath(sys.argv[2])


def sales(s):
    s.sql("CREATE TABLE sales (id INT, n INT) USING parquet"); s.sql("INSERT INTO sales VALUES (1, 10), (2, 20)")
    s.sql("CREATE OR REPLACE TEMP VIEW big AS SELECT id, array(n) AS ns FROM sales WHERE n > 15")
    a = s.sql("SELECT * FROM big ORDER BY id").collect()
    s.sql("INSERT INTO sales VALUES (3, 30)")
    b = s.sql("SELECT * FROM big ORDER BY id").collect()
    s.sql("DROP VIEW big"); s.sql("DROP TABLE sales"); return [a, b]


def people(s):
    s.sql("CREATE TABLE people (name STRING, tags ARRAY<STRING>) USING parquet"); s.sql("INSERT INTO people VALUES ('x', array('p', 'q'))")
    a = s.sql("SELECT name, size(tags) AS n FROM people").collect()
    s.sql("DROP TABLE people"); return a


def frames(s):
    s.createDataFrame([(1, [1, 2])], "id int, xs array<int>").createOrReplaceTempView("lists")
    a = s.sql("SELECT sum(x) AS n FROM lists LATERAL VIEW explode(xs) AS x").collect()
    s.createDataFrame([(1, [5])], "id int, xs array<int>").createOrReplaceTempView("lists")
    b = s.sql("SELECT sum(x) AS n FROM lists LATERAL VIEW explode(xs) AS x").collect()
    s.catalog.dropTempView("lists"); return [a, b]


def hidden(s):
    s.sql("CREATE TABLE both USING parquet AS SELECT 'table' AS x"); s.sql("CREATE TEMP VIEW both AS SELECT 'view' AS x")
    a = s.sql("SELECT x FROM both").collect(); s.catalog.dropTempView("both")
    b = s.sql("SELECT x FROM both").collect(); s.sql("DROP TABLE both"); return [a, b]


ALL = [sales, people, frames, hidden]
WANT = {"sales": "[[[2, [20]]], [[2, [20]], [3, [30]]]]", "people": "[['x', 2]]", "frames": "[[[3]], [[5]]]", "hidden": "[[['view']], [['table']]]"}
listed = lambda v: [listed(x) for x in v] if isinstance(v, (list, tuple)) else v
shutil.rmtree(book, ignore_errors=True)
os.environ["FERROROD_BOOK"] = book
real, _, _ = serve(servers["spark"], 15070)
os.environ["FERROROD_SPARK"] = "localhost:15070"
alive, bad = [], 0
for step, tests in enumerate([ALL, ALL, ALL[::-1], *[[t] for t in ALL]]):
    if step == 1: os.killpg(real.pid, signal.SIGKILL); del os.environ["FERROROD_SPARK"]
    p, s, _ = serve(servers["ours"], 15071 + step); alive.append(s)
    for t in tests:
        try: got = str(listed(t(s)))
        except Exception as e: got = f"{type(e).__name__}: {str(e)[:150]}"
        if got != WANT[t.__name__]: bad += 1; print(f"step {step} {t.__name__}: {got}")
    os.killpg(p.pid, signal.SIGKILL)
print(f"order: {bad} wrong of {len(ALL) * 4}")
sys.stdout.flush(); os._exit(bad > 0)  # The client would go on calling servers that are gone.
