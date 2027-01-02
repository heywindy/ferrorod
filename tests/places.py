"""Where rows are, for tables on both sides of the size up to which it is known for each row: numbers of partitions, ids and sums of DOUBLE by bits.
What real Spark 4.0.1 answered is in tests/places.txt.

usage: places.py 4|10 [--record]   The number of cores: ids and partitions with 4, sums with 10. FERROROD_CORES has to be the same.
"""
import os, shutil, struct, sys, tempfile

from pyspark.sql import SparkSession, Window, functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
CORES = sys.argv[1]
s = SparkSession.builder.master(f"local[{CORES}]").config("spark.sql.session.timeZone", "UTC").getOrCreate()
tmp = tempfile.mkdtemp()
got = []
# Differences that docs/differences.md explains, and at which sizes. One that is gone fails too.
BOTH, LARGE = (90000, 1000000), (1000000,)
KNOWN = {
    "three_last": LARGE, "parquet": LARGE, "parquet_filter": LARGE, "sort": LARGE,
    "dedup": BOTH, "grouped": BOTH, "repart": BOTH, "full": LARGE, "window": LARGE,
}


def show(name, n, d):
    r = d.select("id", F.monotonically_increasing_id().alias("m"), F.spark_partition_id().alias("p")).agg(F.count("*"), F.countDistinct("m"), F.max("m"), F.sum("m"), F.sum(F.col("id") % 1000 * F.col("p")), F.countDistinct("p")).collect()[0]
    got.append(" ".join(map(str, (CORES, name, n, *r))))


def ids(n):
    f = "id % 4 != 1"
    small = s.range(4).withColumnRenamed("id", "k")
    show("named", n, s.range(0, n, 1, 4).where(f))
    show("range", n, s.range(n).where(f))
    show("sql", n, s.sql(f"select id from range({n}) where {f}"))
    show("twice", n, s.range(n).where(f).where("id % 3 = 0 or id > 5"))
    show("projected", n, s.range(n).selectExpr("id", "id / 7 x").where("x > 3"))
    show("union", n, s.range(n).where(f).union(s.range(n).where(f)))
    show("coalesce", n, s.range(n).where(f).coalesce(2))
    show("named_join", n, s.range(0, n, 1, 4).join(small, F.expr("id % 5 = k")))
    show("join", n, s.range(n).join(small, F.expr("id % 5 = k")))
    show("left", n, s.range(n).join(small, F.expr("id % 5 = k"), "left"))
    show("semi", n, s.range(n).join(small, F.expr("id % 5 = k"), "semi"))
    show("filter_join", n, s.range(n).where(f).join(small, F.expr("id % 5 = k")))
    c = s.range(n).where(f).localCheckpoint()
    show("checkpoint", n, c)
    show("checkpoint_filter", n, c.where("id % 3 = 0 or id > 5"))


def more_ids(n):
    a, b = s.range(4).withColumnRenamed("id", "k"), s.range(3).withColumnRenamed("id", "j")
    a.createOrReplaceTempView("a"); b.createOrReplaceTempView("b"); s.range(n).createOrReplaceTempView("t")
    show("three", n, s.sql("select t.id from t join a on t.id % 5 = a.k join b on t.id % 4 = b.j"))
    show("three_from", n, s.sql("select t.id from t, a, b where t.id % 5 = a.k and t.id % 4 = b.j"))
    show("three_last", n, s.sql("select t.id from a join t on t.id % 5 = a.k join b on t.id % 4 = b.j"))
    show("right_stays", n, a.join(s.range(n), F.expr("id % 5 = k")))
    show("right", n, a.join(s.range(n), F.expr("id % 5 = k"), "right"))
    show("cross", n, s.range(n).crossJoin(b))
    c = s.range(n).selectExpr("id", "id % 7 g").localCheckpoint()
    show("cp_join", n, c.join(a, F.expr("id % 5 = k")))
    show("cp_union", n, c.where("g < 5").union(c.where("g > 3")))
    show("explode", n, c.where("g < 5").select("id", F.explode(F.array(F.lit(1), F.lit(2)))))
    show("sample", n, s.range(n).sample(0.5, 3))
    show("local", n, s.createDataFrame([(i,) for i in range(n // 5)], "id bigint").where("id % 4 != 1"))
    w = s.range(n).withColumn("r", F.row_number().over(Window.orderBy("id")))
    show("window_unread", n, w)
    show("sort", n, s.range(n).orderBy(F.desc("id")))
    show("sort_limit", n, s.range(n).where("id % 4 != 1").limit(n // 2))
    s.range(n).where("id % 4 != 1").write.parquet(f"{tmp}/p{n}")
    show("parquet", n, s.read.parquet(f"{tmp}/p{n}"))
    show("parquet_filter", n, s.read.parquet(f"{tmp}/p{n}").where("id % 3 != 1"))


bits = lambda v: struct.pack(">d", v).hex() if isinstance(v, float) else v


def sums(n):
    r=s.range(n).withColumn("x", (F.col("id")*7919%10007)/F.lit(7.0)).withColumn("k", F.col("id")%3).withColumn("u", F.col("id")*3)
    d3=s.range(3).withColumnRenamed("id","k"); d2=s.range(2).withColumnRenamed("id","k")
    big=s.range(n).withColumnRenamed("id","u").withColumn("y",(F.col("u")*104729%9973)/F.lit(3.0))
    c=r.localCheckpoint()
    f=r.filter("id % 4 != 1")
    S=lambda q: q.agg(F.sum("x"),F.avg("x"),F.stddev("x"))
    cases=dict(all=S(r), filter=S(f), filter2=S(f.filter("id%5!=2")), filter_new=S(f.withColumn("x",F.col("x")*2)), join3=S(r.join(d3,"k")), join2=S(r.join(d2,"k")), left=S(r.join(d2,"k","left")),
      joinbig=S(r.join(big,"u")), joinbig_y=r.join(big,"u").agg(F.sum("y")), broadcast=S(r.join(F.broadcast(big),"u")), semi=S(r.join(d2,"k","left_semi")), anti=S(r.join(d2,"k","left_anti")), full=S(r.join(big,"u","full")),
      union=S(r.union(r)), union_f=S(f.union(f)), union_join=S(r.join(d2,"k").select("x").union(r.select("x"))), cp=S(c), cp_filter=S(c.filter("id % 4 != 1")), cp_join=S(c.join(d2,"k")),
      dedup=S(r.dropDuplicates(["id"])), grouped=S(r.groupBy((F.col("id")%70000).alias("g")).agg(F.sum("x").alias("x"))), explode=S(r.select("x",F.explode(F.array(F.lit(1),F.lit(2))))), sorted_=S(r.orderBy("x")),
      limit=S(r.limit(n-7)), window=S(r.withColumn("x",F.col("x")+F.row_number().over(Window.partitionBy("k").orderBy("id")))), coalesce=S(r.coalesce(3)), repart=S(r.repartition(4)), repart_k=S(r.repartition(4,"id")),
      by_filter=S(f.groupBy("k")).orderBy("k"), by_join=S(r.join(d2,"k").groupBy("k")).orderBy("k"), by_all=S(r.groupBy("k")).orderBy("k"))
    for name,q in cases.items(): got.append(" ".join(map(str, (CORES, name, n, *(bits(v) for row in q.collect() for v in row)))))


def first_groups(n):
    """Which groups a LIMIT takes, of a table whose order is sure and of one that was sorted and kept."""
    rows = s.range(n).selectExpr("id", "id % 700 k")
    for name, d in {"groups": rows, "groups_kept": rows.orderBy("k").localCheckpoint()}.items():
        got.append(" ".join(map(str, (CORES, name, n, *(r[0] for r in d.selectExpr("id % 97 g").groupBy("g").agg(F.collect_set("g")).limit(5).collect())))))


for n in BOTH:
    if CORES == "4": ids(n); more_ids(n)
    else: sums(n); first_groups(n)
shutil.rmtree(tmp)
if "--record" in sys.argv: print("\n".join(got)); sys.exit()
want = {tuple(l.split()[:3]): l for l in open(os.path.join(HERE, "places.txt")).read().split("\n") if l}
wrong = 0
for line in got:
    cores, name, n = line.split()[:3]
    same, known = line == want[cores, name, n], int(n) in KNOWN.get(name, ())
    if same == known: wrong += 1; print("WRONG", line, "\n  no longer different, take it out of KNOWN" if same else "\n  Spark: " + want[cores, name, n])
print(f"places: {len(got)} questions about where rows are, {wrong} wrong")
sys.exit(1 if wrong else 0)
