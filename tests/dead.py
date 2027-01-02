"""What a program sees when the engine ends in the middle of it: an error at once, and never ten minutes of asking again.
usage: ferrorod run python tests/dead.py"""
import os, signal, sys, time
from pyspark.sql import SparkSession

s = SparkSession.builder.master("local[2]").getOrCreate()
kept = s.sql("select 1 a")
assert kept.collect()[0].a == 1
server = sys.modules["sitecustomize"].Server
os.kill(server.process.pid, signal.SIGKILL)
bad = 0
for name, f in {"a query": kept.collect, "a schema": lambda: s.sql("select 2").schema, "rows of its own": lambda: s.createDataFrame([(1,)], "a int").count(),
                "another session": lambda: SparkSession.builder.getOrCreate().sql("select 3").collect()}.items():
    began = time.time()
    try: f(); said = "an answer"
    except RuntimeError as e: said = str(e)
    took = time.time() - began
    if "ended from outside by signal 9" not in said or took > 5: bad += 1; print("WRONG %s after %.1f s: %s" % (name, took, said))
print("dead: 4 uses of an engine that is gone, %d wrong" % bad)
sys.stdout.flush(); os._exit(1 if bad else 0)
