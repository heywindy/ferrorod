import sys, time, traceback
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
t=time.time(); spark=SparkSession.builder.remote(f"sc://localhost:{sys.argv[1]}").getOrCreate(); 
def step(name, f):
    s=time.time()
    try: r=f(); print(f"ok   {name} {1000*(time.time()-s):.0f} ms: {r}", flush=True)
    except BaseException as e: print(f"FAIL {name}: {type(e).__name__}: {str(e)[:400]}", flush=True)
step("select 1", lambda: spark.sql("SELECT 1 AS one").collect())
rows=[(1,"a",10,None),(2,"a",30,"x-1"),(3,"b",20,"y-2"),(4,"b",None,"z")]
def frame():
    df=spark.createDataFrame(rows,"id long, grp string, amount long, note string"); df.createOrReplaceTempView("t"); return df.collect()
step("createDataFrame", frame)
step("names only", lambda: spark.createDataFrame([(1,"a"),(2,None)],["id","name"]).collect())
step("window + QUALIFY", lambda: spark.sql("SELECT id, grp, amount FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY grp ORDER BY amount DESC) = 1 ORDER BY id").collect())
step("lookahead", lambda: spark.sql(r"SELECT regexp_replace('1234567', '(?<=[0-9])(?=([0-9]{3})+$)', ',') AS x").collect())
step("schema", lambda: spark.sql("SELECT id, note FROM t").schema)
step("toPandas", lambda: spark.sql("SELECT id, amount FROM t").toPandas().to_dict("list"))
step("version", lambda: spark.version)
def refuses(q):
    try: r=spark.sql(q).collect()
    except Exception as e: return f"refused: {type(e).__name__}: {str(e)[:110]}"
    raise AssertionError(f"gave {r}")
step("unsupported SQL", lambda: refuses("SELECT percentile_approx(id, 0.5) FROM t"))
step("division by zero", lambda: refuses("SELECT 1/0"))
def api():
    try: r=spark.range(3).groupBy().count().collect()
    except Exception as e: return f"refused: {type(e).__name__}: {str(e)[:110]}"
    raise AssertionError(r)
step("unsupported API", api)
print(f"all {time.time()-t:.2f} s"); spark.stop()
