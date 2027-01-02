"""Many sessions at the same time against one server: none may see the views of another.
usage: many.py command [sessions]   (the server must listen on the port in $PORT)"""
import os, signal, sys, time
from concurrent.futures import ThreadPoolExecutor
from pyspark.sql import SparkSession
from against_spark import footprint, free_port, serve

n = int(sys.argv[2]) if len(sys.argv) > 2 else 40
port = free_port()
p, _, _ = serve(["sh", "-c", "exec " + sys.argv[1]], port)
try:
    spark = [SparkSession.builder.remote(f"sc://localhost:{port}").create() for _ in range(n)]

    def work(i):
        spark[i].sql(f"SELECT {i} AS x").createOrReplaceTempView("mine")
        return all(spark[i].sql("SELECT x FROM mine").collect()[0].x == i for _ in range(20))

    at = time.time()
    with ThreadPoolExecutor(n) as pool: good = sum(pool.map(work, range(n)))
    print(f"{good} of {n} sessions right, {n * 21} queries in {time.time() - at:.2f} s, {footprint(p):.1f} MB")
finally: os.killpg(p.pid, signal.SIGKILL); p.wait()
sys.stdout.flush(); os._exit(good != n)  # The client would go on calling servers that are gone.
