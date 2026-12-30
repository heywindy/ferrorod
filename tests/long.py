"""Does a server get slower, or bigger, while one session lives? A suite of tests runs in one session, for hours.

usage: ferrorod run python tests/long.py [rounds]

Each round does what a test does: it makes tables of its own, puts views on views over them, replaces those of the round before,
writes a table and reads it. The last rounds may cost the server at most twice what the first ones did.

Then the same questions are asked before and after the session has kept 300 functions and 300 views that they do not use, as the
files of a suite leave them behind. That may cost the server at most twice as much, too.
"""
import os, subprocess, sys
from pyspark.sql import SparkSession, functions as F

ROUNDS = int(sys.argv[1]) if len(sys.argv) > 1 else 240
s = SparkSession.builder.master("local[1]").getOrCreate()

def server():
    # The one that this process started: its CPU in ms and its memory in MB.
    # A whole path and `close_fds=False` start a program without a fork, which gRPC does not always survive on a Mac.
    for line in subprocess.check_output(["/bin/ps", "-axo", "pid=,ppid=,rss=,time=,command="], text=True, close_fds=False).splitlines():
        pid, parent, size, time, command = line.split(None, 4)
        if parent == str(os.getpid()) and command.endswith(" beside"):
            total = 0.0
            for part in time.replace("-", ":").split(":"): total = total * 60 + float(part)
            return total * 1000, int(size) / 1024
    sys.exit("no server")

def a_round(i):
    for t in "ab": s.createDataFrame([(x, x % 3, i) for x in range(30)], "id int, k int, v int").createOrReplaceTempView("in_" + t)
    last = "in_a"
    for j in range(5):
        s.table(last).join(s.table("in_b").select("id", F.col("v").alias("x%d" % j)), "id").createOrReplaceTempView("step%d" % j)
        last = "step%d" % j
    s.sql("create or replace temp view report as select k, count(*) as n, max(v) as v from %s group by k" % last)
    rows = sorted(map(tuple, s.table("report").collect()))
    if rows != [(k, 10, i) for k in range(3)]: sys.exit("WRONG in round %d: %s" % (i, rows))
    s.sql("create table if not exists long_out (k int, n bigint) using parquet")
    s.sql("insert overwrite long_out select k, n from report")
    if s.table("long_out").count() != 3: sys.exit("WRONG in round %d" % i)

part = ROUNDS // 4
marks = [server()]
for i in range(ROUNDS):
    a_round(i)
    if (i + 1) % part == 0: marks.append(server())
first, last = marks[1][0] - marks[0][0], marks[4][0] - marks[3][0]
grown = marks[4][1] - marks[1][1]
print("long: %d rounds, server %.1f ms a round at first and %.1f at the end, %d MB and %d MB" % (ROUNDS, first / part, last / part, marks[1][1], marks[4][1]))
s.sql("drop table long_out")

def questions():
    before = server()[0]
    for i in range(150):
        s.createDataFrame([(1, "a")], "id int, t string").createOrReplaceTempView("small")
        s.sql("create or replace temp view over_it as select id, own(t) as t from small where id > 0")
        if s.sql("select count(t) from over_it").first()[0] != 1: sys.exit("WRONG beside what is left behind")
        s.range(3).select("id").collect()
    return (server()[0] - before) / 150

s.sql("create or replace temporary function own(t string) returns string return upper(t)")
alone = questions()
for i in range(300):
    s.udf.register("left_function_%d" % i, lambda x: x, "string")
    s.sql("create or replace temp view left_view_%d as select id from range(3) where id > %d" % (i, i))
beside = questions()
print("long: %.1f ms a round alone, and %.1f beside 300 functions and 300 views" % (alone, beside))
# ps counts CPU in steps of 10 ms, and Linux in seconds.
bad = last > 2 * first + 1000 or grown > 40 or beside > 2 * alone + 7
sys.stdout.flush(); s.stop()
sys.exit(1 if bad else 0)
