"""Nothing that a program waits for stays away for ever. The rule and its proof are in spec/Waits.lean."""
import threading
import time

import apart
from pyspark.sql import functions as F


def test_stop_does_not_wait_for_a_forked_process():
    # That process holds the input of the server too, so its end alone does not come.
    out = apart.run("""
import os, time
from pyspark.sql import SparkSession
s = SparkSession.builder.master("local[2]").getOrCreate()
s.range(3).count()
child = os.fork()
if child == 0:
    for n in range(3): os.close(n)
    time.sleep(30)
    os._exit(0)
start = time.time()
s.stop()
print(time.time() - start < 10)
os.kill(child, 9)
""", timeout=60)
    assert out.stdout.strip() == "True", out.stderr


def test_ctrl_c_comes_to_the_program_and_the_session_goes_on():
    out = apart.run("""
import signal, time
from pyspark.sql import SparkSession, functions as F
s = SparkSession.builder.master("local[2]").getOrCreate()
def slow(x): time.sleep(1); return x
signal.signal(signal.SIGALRM, signal.default_int_handler)
signal.setitimer(signal.ITIMER_REAL, 0.5)
try: s.range(1).select(F.udf(slow, "long")("id")).collect()
except KeyboardInterrupt: print("told")
print(s.range(5).count(), len(s.range(300000).select("id", F.lit("x" * 20)).toArrow()))
""", timeout=60)
    assert out.stdout.split() == ["told", "5", "300000"], out.stderr


def test_answers_of_more_than_4_mb_beside_another_thread(spark):
    # One of the two asks over gRPC, because the other has the pipe.
    rows = spark.range(300000).select("id", F.lit("x" * 20).alias("t"))
    found = []
    threads = [threading.Thread(target=lambda: found.extend(len(rows.toArrow()) for _ in range(4)), daemon=True) for _ in range(3)]
    for t in threads: t.start()
    end = time.time() + 60
    for t in threads: t.join(max(0, end - time.time()))
    assert found == [300000] * 12
