"""Whether a slow Python function really gets several processes. Who gets them is not promised: all programs on a machine share them, and a
quick function has none. So this has its own folder for them (TMPDIR), where all places are free, and a function that is slow by the
clock and not by work: it waits until a second process has come, or two seconds.
usage: TMPDIR=an/empty/folder ferrorod run python tests/together.py"""
import os, sys, tempfile, time
from pyspark.sql import SparkSession, functions as F

if (os.cpu_count() or 1) < 4: print("together: not tried, a computer with less than 4 cores uses one process"); sys.exit(0)
s = SparkSession.builder.master("local[1]").getOrCreate()
seen = os.path.join(tempfile.mkdtemp(), "processes")


def minus(x):
    with open(seen, "a") as f: f.write(f"{os.getpid()}\n")
    for _ in range(100):
        if len(set(open(seen).read().split())) > 1: break
        time.sleep(0.02)
    return -x


ROWS = 60000
got = s.range(ROWS).repartition(1).select(F.pandas_udf(minus, "bigint")("id").alias("a")).agg(F.sum("a"), F.count("a")).collect()[0]
processes = len(set(open(seen).read().split()))
bad = tuple(got) != (-ROWS * (ROWS - 1) // 2, ROWS), processes < 2
print("%stogether: %d processes, the sum %s, %d wrong" % ("WRONG " if any(bad) else "", processes, got[0], sum(bad)))
s.stop()
sys.exit(any(bad))
