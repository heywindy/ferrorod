"""What a setting changes, and what it does not. Each question is asked with Spark's own settings and then with others, one by one and many
together. An answer that Spark changes must not be given unchanged: it has to be the changed one or a refusal with the name of the setting. One that
Spark does not change should be given, as if the setting were not there. The law is in spec/Settings.lean, the table of who reads which setting in
src/functions/settings.blood, and every row of it has to be tried here.

usage: ferrorod run python tests/settings.py [-v] [part of a name]      with a real Spark and Delta: python tests/settings.py --fresh [--rest]
"""
import datetime, glob, json, os, re, shutil, sys, tempfile, time
from collections import Counter
from decimal import Decimal
from pyspark.sql import DataFrame, SparkSession, functions as F, types as T
from refusal import is_refusal

HERE = os.path.dirname(os.path.abspath(__file__))
KEPT = os.path.join(HERE, "spark_settings.json")
FRESH = "--fresh" in sys.argv
HOME = tempfile.mkdtemp(prefix="settings")

# Each with a value that is not the usual one. Of two values for one setting only one is in a group.
TRIED = [tuple(line.split("=", 1)) for line in open(os.path.join(HERE, "settings.txt")).read().split("\n") if line and not line.startswith("#")]

b = SparkSession.builder.master("local[4]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4").config("spark.sql.session.timeZone", "UTC")
b = b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
b = b.config("spark.sql.warehouse.dir", HOME + "/warehouse").config("spark.databricks.delta.snapshotPartitions", "1")
if os.environ.get("DELTA_JARS"): b = b.config("spark.jars", os.environ["DELTA_JARS"])
s = b.getOrCreate()
# Questions where our answer differs from that of Spark with its own settings, for a reason that docs/differences.md tells.
OTHERWISE = {
    "frame: fill": "what may be NULL in the schema", "catalog: show columns": "what may be NULL in the schema", "number: cast decimal": "what may be NULL in the schema",
    "catalog: tables": "the table with CHAR is not there", "read: chars": "CHAR in a file", "read: chars compared": "CHAR in a file", "read: chars schema": "CHAR in a file", "write: chars": "CHAR in a file",
    "table: chars": "CHAR in Delta", "table: chars too long": "CHAR in Delta", "sql: schema with chars": "VARCHAR in a cast of a DataFrame",
    "read: bad csv, dropped": "what is dropped when one column is asked for", "read: bad json": "the types of lines that cannot be read", "read: a file that goes": "the class of the error",
    "read: many files, partitions": "how files are laid into partitions", "read: many files, ids": "how files are laid into partitions",
    "write: numbers, footer": "no compression, and what may be NULL", "write: moments, footer": "no compression, and what may be NULL", "write: lists, footer": "no compression, and what may be NULL",
    "write: text, footer": "no compression", "table: delta folder, footer": "no compression", "write: lists": "the order of a map", "group: map as key": "the order of a map",
    "write: csv with a pattern": "an empty file more", "table: as select": "numFiles is not told", "table: many rows": "numFiles is not told", "table: truncate": "the class of the error",
    "date: try_cast(own as timestamp)": "the name of the column", "date: from_json of a type": "a number as a moment", "name: window": "the error of a window that is not there", "sql: bang": "the class of the error",
    "sql: unicode": "the capital of one letter", "number: negative scale": "a scale below zero is taken", "call: from_json('{\"s\":{\"k\":  1.0}}', 's string')": "white space in JSON that is kept as text",
    "call: elt(1, bin, bin)": "bytes become text", "call: format_string('%0$s', 'a')": "a place of zero is taken",
}

s.sparkContext.setLogLevel("OFF")

Q, WAYS = {}, set()
def q(name, ask, ordered=False):
    assert name not in Q, name
    Q[name] = ask
    if ordered: WAYS.add(name)
def sql(name, text, ordered=False): q(name, lambda: s.sql(text), ordered)

count = 0
def place():
    global count; count += 1
    return "%s/out%d" % (HOME, count)
def files(path, end=""): return sorted(f for f in glob.glob(path + "/**/*" + end, recursive=True) if os.path.isfile(f) and not os.path.basename(f).startswith(("_", ".")) and "_delta_log" not in f)
def back(path, kind="parquet"): return [s.read.format(kind).load(path), len(files(path))]
def footer(path):
    import pyarrow.parquet as pq
    f = pq.ParquetFile(files(path, ".parquet")[0])
    return [str(f.schema).split("\n", 1)[1], f.metadata.row_group(0).column(0).compression]
def texts(path): return sorted(line for f in files(path) for line in open(f).read().split("\n"))
def table(make, *then):
    """A new table of Delta, and what these statements say of it. `{t}` is its name."""
    def ask():
        global count; count += 1
        t = "made%d" % count
        try:
            for x in make if isinstance(make, (list, tuple)) else [make]: s.sql(x.format(t=t))
            return [plain(x(t) if callable(x) else s.sql(x.format(t=t))) for x in then]
        finally: s.conf.unset("spark.sql.caseSensitive"); s.sql("drop table if exists " + t)
    return ask
def parts(t): return s.sql("describe detail " + t).select("partitionColumns", "numFiles")
def properties(t): return s.sql("describe detail " + t).select("properties", "minReaderVersion", "minWriterVersion", "tableFeatures")


# What the questions read. All of it was made before any setting was changed.
def set_up():
    s.sql("""create or replace temp view t as select * from values
      (1, 'a', 10, 1.5D, date'2024-01-31', timestamp'2024-01-31 10:20:30.123456', 1.10, true), (2, 'b', 20, 2.5D, date'2024-02-29', timestamp'2024-02-29 00:00:00', 2.25, false),
      (3, 'a', 30, cast(null as double), date'1999-12-31', timestamp'1999-12-31 23:59:59', 3.33, true), (4, null, null, 4.0D, null, null, null, null) as t(id, k, v, x, d, ts, m, b)""")
    s.sql("create or replace temp view u as select * from values (1, 'x'), (2, 'y'), (2, 'z'), (9, 'w') as u(id, w)")
    s.sql("create or replace temp view n as select array(1, 2, null) a, map('k', 1, 'j', null) m, struct(1 as p, 'x' as q) st, '' e, X'414243' bin")
    s.sql("create or replace temp view texts as select * from values ('2024-01-31', '31/01/2024', '2024-01-31 10:20:30', '2024-1-1', '{\"a\":1,\"b\":null}'), ('2023-12-01', '01/12/2023', '2023-12-01 00:00:00', '2023-2-3', '{\"a\":2,\"b\":\"x\"}') as texts(iso, own, full, short, j)")
    s.sql("create or replace temp view big as select cast(1234567890123456789.123456789012345678 as decimal(38,18)) a, cast(3.000000000000000001 as decimal(38,18)) b, cast(1.25 as decimal(5,2)) c")
    s.sql("create or replace temp view v_sum as select k, sum(v) total from t group by 1 order by 2 desc nulls last")
    s.sql("create or replace temp view v_day as select id, date_format(ts, 'yyyy/MM/dd') day, to_date('31/01/2024', 'dd/MM/yyyy') own from t")
    s.sql("create or replace temp view v_cast as select id, cast(iso as timestamp) at from t join texts on id = 1")
    s.sql("create or replace temp view v_json as select to_json(struct(id, k)) j from t")
    s.table("t").select("id", F.date_format("ts", "yyyy/MM/dd").alias("day")).createOrReplaceTempView("frame_day")
    s.table("t").groupBy("k").agg(F.sum("v").alias("total")).createOrReplaceTempView("frame_sum")
    t = s.table("t")
    t.coalesce(1).write.parquet(HOME + "/one")
    t.repartition(3, "id").write.parquet(HOME + "/three")
    t.where("k is not null").coalesce(1).write.partitionBy("k").parquet(HOME + "/byk")
    s.sql("select id, '0' || id as p, v from t").coalesce(1).write.partitionBy("p").parquet(HOME + "/byp")
    t.select("id").coalesce(1).write.parquet(HOME + "/two/x"); t.select("id", "v").coalesce(1).write.mode("append").parquet(HOME + "/two/x")
    t.select("id", "k", "v", "d", "ts").coalesce(1).write.option("header", True).csv(HOME + "/csv")
    t.select("id", "k", "v", "d", "ts").coalesce(1).write.json(HOME + "/json")
    os.makedirs(HOME + "/badjson"); open(HOME + "/badjson/a.json", "w").write('{"a": 1, "b": "x"}\n{"a": "", "b": ""}\n{"a": nope\n{"a": 4, "b": null}\n')
    os.makedirs(HOME + "/mixjson"); open(HOME + "/mixjson/a.json", "w").write('{"a": {"x": 1, "y": "no"}, "b": 1, "s": {"k":  1.0}}\n')
    os.makedirs(HOME + "/badcsv"); open(HOME + "/badcsv/a.csv", "w").write("1,2024-01-31,a\n2,2024-1-5,b\nx,31/01/2024,\n")
    os.makedirs(HOME + "/lines"); open(HOME + "/lines/a.txt", "w").write("one\ntwo\n"); open(HOME + "/lines/b.txt", "w").write("three\n")
    os.makedirs(HOME + "/broken"); shutil.copy(files(HOME + "/one", ".parquet")[0], HOME + "/broken/a.parquet"); open(HOME + "/broken/b.parquet", "w").write("this is no parquet")
    import pyarrow as pa, pyarrow.parquet as pq
    os.makedirs(HOME + "/raw")
    pq.write_table(pa.table({"bin": pa.array([b"abc", b"d"], pa.binary()), "n": pa.array([1, 2], pa.int32()), "at": pa.array([datetime.datetime(2024, 1, 31, 10), None], pa.timestamp("us")), "utc": pa.array([datetime.datetime(2024, 1, 31, 10), None], pa.timestamp("us", tz="UTC"))}), HOME + "/raw/a.parquet")
    os.makedirs(HOME + "/nanos"); pq.write_table(pa.table({"at": pa.array([1706695200123456789], pa.timestamp("ns"))}), HOME + "/nanos/a.parquet", version="2.6")
    os.makedirs(HOME + "/many")
    for i in range(6): pq.write_table(pa.table({"i": pa.array(range(i * 100, i * 100 + 40 * (i + 1)), pa.int64()), "s": pa.array(["%030d" % (x * 7919) for x in range(40 * (i + 1))])}), HOME + "/many/f%d.parquet" % i)
    s.sql("create table plain (id int, k string, v int) using delta"); s.sql("insert into plain select id, k, v from t")
    s.sql("create table pieces (id int, k string, v int) using delta partitioned by (k)"); s.sql("insert into pieces select id, k, v from t")
    s.sql("create table wide (a tinyint, b date, c timestamp, e string) using delta"); s.sql("insert into wide values (1, date'2024-01-01', timestamp'2024-01-01 01:02:03', 'x')")
    try: s.sql("create table chars (c char(5), vc varchar(5)) using delta"); s.sql("insert into chars values ('ab', 'cd')")
    except Exception as e:
        if FRESH or "CHAR" not in str(e): raise
    s.sql("create view kept_sum as select k, sum(v) total from plain group by 1")
    s.sql("create view kept_day as select id, date_format(date'2024-01-31', 'dd.MM.yyyy') day from plain")
    s.sql("create view kept_all as select * from plain")


# Plain ones: no setting of these has anything to say.
sql("plain: where", "select id, v from t where v > 10"); sql("plain: count", "select count(*), sum(v), avg(x), min(k), max(d) from t")
sql("plain: group", "select k, count(*) c, sum(v) s from t group by k"); sql("plain: join", "select t.id, w from t join u on t.id = u.id")
sql("plain: left join", "select t.id, w from t left join u on t.id = u.id where t.v is not null"); sql("plain: order", "select id, v from t order by v desc nulls last, id", True)
sql("plain: window", "select id, row_number() over (partition by k order by id) r, sum(v) over (order by id) s from t"); sql("plain: union", "select id from t union select id from u")
sql("plain: with", "with a as (select * from t where id < 3), c as (select * from a) select count(*) from c"); sql("plain: in", "select id from t where id in (select id from u)")
sql("plain: case", "select case when v > 15 then 'big' when v is null then 'none' else 'small' end c from t"); sql("plain: text", "select upper(k), concat(k, '-', id), length(k), substr('hello', 2, 3) from t")
sql("plain: division", "select v / 3, v % 7, v div 3, -v from t"); sql("plain: cast", "select cast(v as string), cast('12' as int), cast(x as int), cast(id as double) from t")
sql("plain: dates", "select year(d), date_add(d, 1), datediff(d, date'2024-01-01'), last_day(d), add_months(d, 1) from t"); sql("plain: date as text", "select cast(d as string), cast(ts as string) from t")
sql("plain: moments", "select hour(ts), date_trunc('hour', ts), ts + interval 1 day, cast(ts as date) from t"); sql("plain: text as date", "select cast(iso as date), to_date(iso) from texts")
sql("plain: explode", "select explode(a) from n"); sql("plain: nested", "select a[0], m['k'], st.p from n"); sql("plain: lambda", "select transform(a, x -> x + 1), filter(a, x -> x > 1) from n")
sql("plain: exists", "select id from t where exists (select 1 from u where u.id = t.id)"); sql("plain: scalar", "select id, (select max(w) from u where u.id = t.id) from t"); sql("plain: distinct", "select distinct k from t")
sql("plain: values", "select * from values (1, 'a'), (2, 'b') as x(p, q)"); sql("plain: error", "select nope from t"); sql("plain: divide by zero", "select 1 / 0"); sql("plain: overflow", "select cast(300 as tinyint)")
q("frame: select", lambda: s.table("t").select("id", F.col("v") + 1)); q("frame: group", lambda: s.table("t").groupBy("k").agg(F.sum("v").alias("s"), F.count("*")))
q("frame: join", lambda: s.table("t").join(s.table("u"), "id")); q("frame: join on", lambda: s.table("t").alias("a").join(s.table("u").alias("c"), F.col("a.id") == F.col("c.id"), "left").select("a.id", "w"))
q("frame: made", lambda: s.createDataFrame([(1, "a", 1.5), (2, None, None)], "a int, b string, c double").where("a > 1")); q("frame: made by guess", lambda: s.createDataFrame([(1, "a", datetime.date(2024, 1, 31))], ["a", "b", "c"]))
q("frame: made with a moment", lambda: s.createDataFrame([(1, datetime.datetime(2024, 1, 31, 10))], ["a", "at"])); q("frame: made of moments", lambda: s.createDataFrame([(1, datetime.datetime(2024, 1, 31, 10))], "a int, at timestamp"))
q("frame: made by types", lambda: s.createDataFrame([(1, datetime.datetime(2024, 1, 31, 10))], T.StructType([T.StructField("a", T.IntegerType()), T.StructField("at", T.TimestampType())])))
q("frame: range", lambda: s.range(5).withColumn("x", F.col("id") * 2)); q("frame: show", lambda: shown(s.table("t").select("id", "k", "v"))); q("frame: pandas", lambda: s.table("t").select("id", "v").toPandas().to_dict("list"))
q("frame: schema", lambda: s.table("t").schema.json()); q("frame: count", lambda: s.table("t").count()); q("frame: sort", lambda: s.table("t").sort(F.desc("id")), True)
q("frame: when", lambda: s.table("t").select(F.when(F.col("v") > 15, "a").otherwise("b"))); q("frame: drop duplicates", lambda: s.table("t").dropDuplicates(["k"]).count()); q("frame: fill", lambda: s.table("t").select("id", "v").na.fill(0))
q("frame: union by name", lambda: s.table("t").select("id").unionByName(s.table("u").select("id", "w"), allowMissingColumns=True)); q("frame: udf", lambda: s.table("t").select(F.udf(lambda x: None if x is None else x + 1, "int")("v")))
def pandas_plus():
    import pandas as pd
    @F.pandas_udf("long")
    def plus(x: pd.Series) -> pd.Series: return x + 1
    return s.table("t").where("v is not null").select(plus("v"))
q("frame: pandas udf", pandas_plus); q("frame: udf of a date", lambda: s.table("t").select(F.udf(lambda x: str(x), "string")("d"))); q("frame: udf that gives the wrong type", lambda: s.range(1).select(F.udf(lambda x: "7", "int")("id"), F.udf(lambda x: 7, "string")("id")))
q("frame: udf gives a moment", lambda: s.range(1).select(F.udf(lambda x: datetime.datetime(2024, 1, 31), "timestamp")("id")))
q("frame: apply in pandas", lambda: s.table("t").select("id", "v").where("v is not null").groupBy("id").applyInPandas(lambda p: p.assign(v=p.v * 2), "id int, v int"))
def shown(df, *a):
    import contextlib, io
    with contextlib.redirect_stdout(io.StringIO()) as out: df.show(*a)
    return out.getvalue()
q("view: made before, group by 1", lambda: s.table("v_sum")); q("view: made before, pattern", lambda: s.table("v_day")); q("view: made before, cast", lambda: s.table("v_cast")); q("view: made before, json", lambda: s.table("v_json"))
q("view: of a frame, pattern", lambda: s.table("frame_day")); q("view: of a frame, group", lambda: s.table("frame_sum")); q("view: kept, group by 1", lambda: s.table("kept_sum")); q("view: kept, pattern", lambda: s.table("kept_day")); q("view: kept, plain", lambda: s.table("kept_all").where("id = 1"))
q("view: made now", lambda: (s.table("t").where("id < 3").createOrReplaceTempView("now1"), s.sql("select count(*) from now1"))[1]); q("view: made now of sql", lambda: (s.sql("create or replace temp view now2 as select id, v from t where id < 3"), s.sql("select sum(v) from now2"))[1])
q("catalog: tables", lambda: sorted(x.name for x in s.catalog.listTables())); q("catalog: columns", lambda: [(x.name, x.dataType) for x in s.catalog.listColumns("plain")]); sql("catalog: describe", "describe plain"); sql("catalog: show columns", "show columns in plain")
q("catalog: conf", lambda: s.conf.get("spark.sql.session.timeZone")); q("catalog: exists", lambda: (s.catalog.tableExists("plain"), s.catalog.tableExists("PLAIN"))); sql("catalog: schemas", "show schemas"); sql("catalog: create", "show create table plain")

# Reading files.
R = lambda: s.read
q("read: parquet", lambda: R().parquet(HOME + "/one")); q("read: parquet, one column", lambda: R().parquet(HOME + "/one").where("v > 10").select("id")); q("read: three files", lambda: R().parquet(HOME + "/three"))
q("read: partitions", lambda: R().parquet(HOME + "/byk").where("k = 'a'")); q("read: partitions like numbers", lambda: R().parquet(HOME + "/byp")); q("read: other columns in each", lambda: R().parquet(HOME + "/two/x")); q("read: other columns, merged", lambda: R().option("mergeSchema", True).parquet(HOME + "/two/x"))
q("read: bytes and moments of others", lambda: R().parquet(HOME + "/raw")); q("read: bytes with a schema", lambda: R().schema("bin binary, n int").parquet(HOME + "/raw")); q("read: numbers of others", lambda: R().parquet(HOME + "/raw").select("n")); q("read: nanoseconds", lambda: R().parquet(HOME + "/nanos"))
q("read: with a schema", lambda: R().schema("id int, v int").parquet(HOME + "/one")); q("read: no such folder", lambda: R().parquet(HOME + "/none")); q("read: a broken file", lambda: R().schema("id int").parquet(HOME + "/broken")); q("read: without a format", lambda: R().load(HOME + "/one"))
sql("read: sql on files", "select id from parquet.`%s/one`" % HOME); q("read: csv", lambda: R().option("header", True).csv(HOME + "/csv")); q("read: csv by guess", lambda: R().option("header", True).option("inferSchema", True).csv(HOME + "/csv"))
q("read: csv with a schema", lambda: R().option("header", True).schema("id int, k string, v int").csv(HOME + "/csv")); q("read: csv with dates", lambda: R().option("header", True).schema("id int, k string, v int, d date, ts timestamp").csv(HOME + "/csv")); q("read: csv, one column", lambda: R().option("header", True).schema("id int, k string, v int").csv(HOME + "/csv").select("v"))
q("read: bad csv", lambda: R().schema("a int, d date, c string").csv(HOME + "/badcsv")); q("read: bad csv noted", lambda: R().schema("a int, d date, c string, _corrupt_record string").csv(HOME + "/badcsv")); q("read: bad csv, strict", lambda: R().schema("a int, d date, c string").option("mode", "FAILFAST").csv(HOME + "/badcsv"))
q("read: bad csv, dropped", lambda: R().schema("a int, d date, c string").option("mode", "DROPMALFORMED").csv(HOME + "/badcsv").select("c")); q("read: csv with a pattern", lambda: R().schema("a string, d date, c string").option("dateFormat", "dd/MM/yyyy").csv(HOME + "/badcsv"))
q("read: json", lambda: R().json(HOME + "/json")); q("read: json with a schema", lambda: R().schema("id int, k string").json(HOME + "/json")); q("read: json with dates", lambda: R().schema("id int, d date, ts timestamp").json(HOME + "/json")); q("read: json, moments by guess", lambda: R().option("inferTimestamp", True).json(HOME + "/json"))
q("read: bad json", lambda: R().json(HOME + "/badjson").select("a", "b")); q("read: bad json with a schema", lambda: R().schema("a int, b string").json(HOME + "/badjson")); q("read: bad json noted", lambda: R().schema("a int, b string, _corrupt_record string").json(HOME + "/badjson")); q("read: bad json, all", lambda: R().json(HOME + "/badjson").columns)
q("read: json, half wrong", lambda: R().schema("a struct<x:int,y:int>, b int").json(HOME + "/mixjson")); q("read: json, part as text", lambda: R().schema("s string").json(HOME + "/mixjson"))
q("read: text", lambda: R().text(HOME + "/lines")); q("read: many files", lambda: R().parquet(HOME + "/many").agg(F.count("*"), F.sum("i"), F.max("s"))); q("read: many files, groups", lambda: R().parquet(HOME + "/many").groupBy((F.col("i") % 3).alias("g")).agg(F.count("*"), F.min("s")))
q("read: many files, in their order", lambda: [r.i for r in R().parquet(HOME + "/many").collect()], True); q("read: many files, the first", lambda: R().parquet(HOME + "/many").limit(3), True); q("read: many files, a list", lambda: R().parquet(HOME + "/many").agg(F.collect_list("i")), True)
q("read: many files, first()", lambda: R().parquet(HOME + "/many").agg(F.first("i"), F.last("i"))); q("read: many files, sorted", lambda: R().parquet(HOME + "/many").sort("i").limit(5), True); q("read: many files, partitions", lambda: R().parquet(HOME + "/many").select(F.spark_partition_id()).distinct().count())
q("read: many files, sum of doubles", lambda: R().parquet(HOME + "/many").agg(F.sum(F.col("i") / 7))); q("read: one file, in its order", lambda: [r.id for r in R().parquet(HOME + "/one").collect()], True); q("read: many files, ids", lambda: R().parquet(HOME + "/many").select("i", F.monotonically_increasing_id().alias("m")).where("i in (0, 119, 500)"))
q("read: one file, the first", lambda: R().parquet(HOME + "/one").limit(2), True); q("read: names of files", lambda: R().parquet(HOME + "/one").select(F.regexp_extract(F.input_file_name(), "(parquet)$", 1))); q("read: a file that goes", lambda: gone())
def gone():
    p = place(); shutil.copytree(HOME + "/three", p); d = s.read.parquet(p); d.count()
    for f in files(p, ".parquet")[:1]: os.remove(f)
    return d.select("id").count()
q("read: binary files", lambda: R().format("binaryFile").load(HOME + "/lines").select("length")); q("read: a table", lambda: s.table("plain")); q("read: a table in parts", lambda: s.table("pieces").where("k = 'a'")); q("read: chars", lambda: s.sql("select c, length(c), vc from chars"))
q("read: chars compared", lambda: s.sql("select count(*) from chars where c = 'ab'")); q("read: chars schema", lambda: s.table("chars").schema.simpleString()); sql("read: an older version", "select count(*) from plain version as of 0"); q("read: an older version by option", lambda: R().format("delta").option("versionAsOf", 0).table("plain").count())

# Writing files.
W = lambda text: s.sql(text).coalesce(1).write
def written(text, kind="parquet", after=back, **options):
    def ask(): p = place(); W(text).options(**options).format(kind).save(p); return after(p) if after is not back else back(p, kind)
    return ask
q("write: numbers", written("select id, v from t")); q("write: numbers, footer", written("select id, v from t", after=footer)); q("write: dates", written("select id, d from t")); q("write: old dates", written("select date'1500-01-01' d, date'2024-01-01' e")); q("write: old moments", written("select timestamp'1500-01-01 01:02:03' d, timestamp'1899-01-01 00:00:00' e"))
q("write: moments", written("select id, ts from t")); q("write: moments, footer", written("select id, ts from t", after=footer)); q("write: lists, footer", written("select a, m, cast(1.5 as decimal(9,2)) c from n", after=footer)); q("write: lists", written("select a, m, cast(1.5 as decimal(9,2)) c from n")); q("write: text, footer", written("select k from t", after=footer))
q("write: by partitions", lambda: byk(place())); q("write: over partitions", lambda: over(place(), "k")); q("write: over no partitions", lambda: over(place(), None)); q("write: over partitions, said", lambda: over(place(), "k", "static"))
def byk(p): W("select id, k, v from t").partitionBy("k").parquet(p); return [s.read.parquet(p), sorted(os.listdir(p))[-3:]]
def over(p, by, mode=None):
    w = lambda text: (W(text).partitionBy(by) if by else W(text))
    w("select id, k from t where id < 3").parquet(p); x = w("select 9 id, 'a' k").mode("overwrite")
    (x.option("partitionOverwriteMode", mode) if mode else x).parquet(p)
    return s.read.parquet(p)
q("write: append", lambda: appended(place()))
def appended(p): W("select id from t").parquet(p); W("select id from u").mode("append").parquet(p); return s.read.parquet(p)
q("write: without a format", lambda: nameless(place()))
def nameless(p): W("select id from t").save(p); return sorted({f.split(".")[-1] for f in files(p)})
q("write: csv", written("select id, k, v from t", "csv", texts)); q("write: csv with dates", written("select id, d, ts from t", "csv", texts)); q("write: csv with empty text", written("select '' e, cast(null as string) n, 1 i", "csv", texts)); q("write: csv with a pattern", written("select d from t", "csv", texts, dateFormat="dd/MM/yy"))
q("write: json", written("select id, k, v from t", "json", texts)); q("write: json, no nulls", written("select id from t", "json", texts)); q("write: json with dates", written("select id, d, ts from t where d is not null", "json", texts)); q("write: text", written("select w from u", "text", texts))
q("write: chars", written("select * from chars")); q("write: no columns", lambda: written("select id from t where false", after=lambda p: s.read.parquet(p).count())())
q("write: bucketed", table("create table {t} (id int, v int) using parquet clustered by (id) into 2 buckets", "select count(*) from {t}"))

# Tables of Delta.
q("table: insert", table("create table {t} (id int, v int) using delta", "insert into {t} select id, v from t", "select * from {t}")); q("table: properties", table("create table {t} (id int) using delta", properties)); q("table: as select", table("create table {t} using delta as select id, k from t", "select * from {t}", parts))
q("table: without a format", table("create table {t} (id int)", lambda t: [r.data_type for r in s.sql("describe extended " + t).collect() if r.col_name == "Provider"])); q("table: saved without a format", lambda: saved())
def saved():
    global count; count += 1; t = "saved%d" % count
    try: s.sql("select id from t").write.saveAsTable(t); return [[r.data_type for r in s.sql("describe extended " + t).collect() if r.col_name == "Provider"], plain(s.table(t))]
    finally: s.sql("drop table if exists " + t)
q("table: insert other types", table("create table {t} (a int, b string, c double) using delta", "insert into {t} select 1L, 2, 3", "select * from {t}")); q("table: insert too large", table("create table {t} (a tinyint) using delta", "insert into {t} values (300)", "select * from {t}"))
q("table: insert text as number", table("create table {t} (a int) using delta", "insert into {t} values ('7')", "select * from {t}")); q("table: insert the same types", table("create table {t} (a int, b string) using delta", "insert into {t} select id, k from t where id = 1", "select * from {t}")); q("table: insert a number as date", table("create table {t} (a date) using delta", "insert into {t} values (1)", "select * from {t}"))
q("table: insert into parquet", table("create table {t} (a int, b string) using parquet", "insert into {t} select 1L, 2", "select * from {t}")); q("table: insert too large into parquet", table("create table {t} (a tinyint) using parquet", "insert into {t} values (300)", "select * from {t}"))
q("table: overwrite", table("create table {t} (id int, k string) using delta", "insert into {t} values (1, 'a'), (2, 'b')", "insert overwrite {t} values (9, 'a')", "select * from {t}")); q("table: overwrite one in parts", table("create table {t} (id int, k string) using delta partitioned by (k)", "insert into {t} values (1, 'a'), (2, 'b')", "insert overwrite {t} values (9, 'a')", "select * from {t}"))
q("table: overwrite one part", table("create table {t} (id int, k string) using delta partitioned by (k)", "insert into {t} values (1, 'a'), (2, 'b')", "insert overwrite {t} partition (k = 'a') values (9)", "select * from {t}"))
def frame_over(part, how):
    def ask(t):
        d = s.sql("select 9 id, 'a' k").write.mode("overwrite").format("delta")
        if how == "insert": s.sql("select 9 id, 'a' k").write.mode("overwrite").insertInto(t)
        elif how == "where": d.option("replaceWhere", "k = 'a'").saveAsTable(t)
        elif how == "where not": d.option("replaceWhere", "k = 'b'").saveAsTable(t)
        elif how == "where data": d.option("replaceWhere", "id > 1").saveAsTable(t)
        else: (d.partitionBy("k") if part else d).saveAsTable(t)
        return s.table(t)
    return table(["create table {t} (id int, k string) using delta" + (" partitioned by (k)" if part else ""), "insert into {t} values (1, 'a'), (2, 'b')"], ask)
q("table: frame over", frame_over(False, "")); q("table: frame over parts", frame_over(True, "")); q("table: frame inserts over", frame_over(False, "insert")); q("table: frame inserts over parts", frame_over(True, "insert")); q("table: replace where", frame_over(True, "where")); q("table: replace where not", frame_over(True, "where not")); q("table: replace where of data", frame_over(False, "where data"))
q("table: delta folder", lambda: folder(place())); q("table: delta folder over parts", lambda: folder_over(place())); q("table: delta folder, footer", lambda: folder_footer(place()))
def folder(p): W("select id, k from t").format("delta").save(p); W("select id, w k from u").format("delta").mode("append").save(p); return [s.read.format("delta").load(p), len(files(p))]
def folder_footer(to):
    W("select id, ts from t").format("delta").save(to)
    return footer(to)


def folder_over(p): W("select id, k from t where id < 3").format("delta").partitionBy("k").save(p); W("select 9 id, 'a' k").format("delta").mode("overwrite").save(p); return s.read.format("delta").load(p)
MADE = ["create table {t} (id int, v int, k string) using delta", "insert into {t} values (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'a')"]
q("table: update", table(MADE, "update {t} set v = v + 1 where id = 2", "select * from {t}")); q("table: update with another type", table(MADE, "update {t} set v = '7' where id = 2", "select * from {t}")); q("table: delete", table(MADE, "delete from {t} where id = 1", "select * from {t}"))
q("table: merge", table(MADE, "merge into {t} a using (select 1 id, 99 v, 'z' k union all select 7, 70, 'n') b on a.id = b.id when matched then update set v = b.v when not matched then insert *", "select * from {t}")); q("table: merge, kinds", table(MADE, "merge into {t} a using (select 1 id, 99L v) b on a.id = b.id when matched then update set v = b.v", "select * from {t}"))
q("table: changes", table(MADE, "update {t} set v = 0 where id = 1", lambda t: s.read.option("readChangeFeed", "true").option("startingVersion", 0).table(t).select("id", "v", "_change_type"))); q("table: rename a column", table(MADE, "alter table {t} rename column v to w", "select * from {t}")); q("table: drop a column", table(MADE, "alter table {t} drop column v", "select * from {t}"))
q("table: add a column", table(MADE, "alter table {t} add column n int", "select * from {t}")); q("table: history", table(MADE, lambda t: s.sql("describe history " + t).select("version", "operation"))); q("table: many rows", table("create table {t} using delta as select id from range(0, 20, 1, 1)", parts, "select count(*) from {t}"))
q("table: old date", table("create table {t} (d date) using delta", "insert into {t} values (date'1500-01-01')", "select * from {t}")); q("table: moments", table("create table {t} (d timestamp) using delta", "insert into {t} values (timestamp'2024-01-01 01:02:03.123456')", "select * from {t}")); q("table: a moment by name", table("create table {t} (d timestamp) using delta", lambda t: s.table(t).schema.simpleString()))
q("table: chars", table("create table {t} (c char(4), v varchar(4)) using delta", "insert into {t} values ('ab', 'cd')", "select c, length(c), v from {t}")); q("table: chars too long", table("create table {t} (c varchar(2)) using delta", "insert into {t} values ('abc')", "select * from {t}")); q("table: in a folder with files", lambda: full_folder(place()))
def full_folder(p):
    global count; count += 1; t = "there%d" % count
    os.makedirs(p); open(p + "/x.txt", "w").write("x")
    try: s.sql("create table %s using parquet location '%s' as select 1 id" % (t, p)); return plain(s.table(t))
    finally: s.sql("drop table if exists " + t)
q("table: default of a column", table("create table {t} (a int, b int default 5) using parquet", "insert into {t} (a) values (1)", "select * from {t}")); q("table: fewer columns", table("create table {t} (a int, b int) using delta", "insert into {t} (a) values (1)", "select * from {t}")); q("table: parquet", table("create table {t} using parquet as select id, k from t", "select * from {t}"))
q("table: parquet overwrite parts", table("create table {t} (id int, k string) using parquet partitioned by (k)", "insert into {t} values (1, 'a'), (2, 'b')", "insert overwrite {t} values (9, 'a')", "select * from {t}")); q("table: truncate", table(MADE, "truncate table {t}", "select count(*) from {t}")); q("table: null part", table("create table {t} (id int, k string) using parquet partitioned by (k)", "insert into {t} partition (k = null) values (1)", "select * from {t}"))

# Dates and moments by a pattern, and by their name.
for i, x in enumerate(["to_date(own, 'dd/MM/yyyy')", "to_date(short, 'yyyy-MM-dd')", "to_timestamp(full, 'yyyy-MM-dd HH:mm:ss')", "unix_timestamp(full)", "unix_timestamp(full, 'yyyy-MM-dd HH:mm:ss')", "to_unix_timestamp(full)", "date_format(cast(iso as date), 'EEEE, d MMM yyyy')", "date_format(full, 'u')",
    "from_unixtime(0)", "from_unixtime(0, 'yyyy')", "try_to_timestamp(own, 'dd/MM/yyyy')", "to_timestamp(full)", "to_date(short)", "from_csv(own, 'd date', map('dateFormat', 'dd/MM/yyyy'))", "from_json('{\"d\":\"2024-01-31\"}', 'd date')", "from_json('{\"d\":\"2024-1-3\"}', 'd date')", "to_json(struct(cast(iso as date) d))", "to_csv(struct(cast(iso as date) d))",
    "to_json(struct(cast(full as timestamp) d))", "to_json(struct(cast(iso as date) d), map('dateFormat', 'dd/MM/yy'))", "date_format(date'1500-01-01', 'yyyy-MM-dd')", "to_date(iso, 'yyyy-MM')", "make_timestamp(2024, 1, 31, 10, 0, 0)", "timestamp_seconds(0)", "current_timestamp() > timestamp'2020-01-01 00:00:00'", "typeof(now())", "timestamp'2024-01-31 10:00:00'",
    "cast(full as timestamp)", "typeof(cast(iso as timestamp))", "timestamp(iso)", "cast(full as timestamp_ntz)", "cast(full as timestamp_ltz)", "to_timestamp_ntz(full)", "date_trunc('month', iso)", "date_trunc('month', cast(iso as date))", "typeof(date_trunc('month', iso))", "from_utc_timestamp(full, 'Asia/Tokyo')", "window('2024-01-31 10:00:00', '1 hour')", "trunc(iso, 'MM')",
    "try_cast(own as timestamp)", "hour('2024-01-31 10:20:30')", "typeof(cast(iso as date) + interval 1 hour)", "timestampadd(HOUR, 1, '2024-01-31 10:20:30')", "schema_of_json('{\"a\":\"2024-01-31T10:00:00\"}', map('inferTimestamp', 'true'))", "schema_of_csv('2024-01-31 10:00:00')", "unix_timestamp(date'2024-01-31')", "from_json('{\"d\":\"2024-01-31T10:00:00\"}', 'd timestamp')",
    "sequence(date'2024-01-01', date'2024-01-03', interval 1 day)", "next_day(iso, 'MON')", "months_between(iso, '2024-01-01')", "typeof(make_timestamp(2024, 1, 31, 10, 0, 0))", "typeof(to_timestamp(full))", "convert_timezone('UTC', 'Asia/Tokyo', full)", "typeof(cast(null as array<timestamp>))", "parse_json('{\"a\": \"x\"variant_get(parse_json('{\"a\": \"2024-01-31 10:00:00\"}'), '$.a', 'timestamp')"]):
    sql("date: " + x, "select %s from texts" % x)
q("date: a schema in words", lambda: s.createDataFrame([], "a timestamp").schema.simpleString()); q("date: cast by word", lambda: s.table("texts").select(F.col("full").cast("timestamp"))); q("date: cast by type", lambda: s.table("texts").select(F.col("full").cast(T.TimestampType()))); q("date: lit", lambda: s.range(1).select(F.lit(datetime.datetime(2024, 1, 31, 10)))); q("date: frame to_date", lambda: s.table("texts").select(F.to_date("own", "dd/MM/yyyy")))
q("date: frame to_timestamp", lambda: s.table("texts").select(F.to_timestamp("full"))); q("date: frame date_format", lambda: s.table("t").select(F.date_format("d", "yyyyMM"))); q("date: from_json of a type", lambda: s.table("texts").select(F.from_json("j", T.StructType([T.StructField("a", T.TimestampType())]))))

# Names.
sql("name: other letters", "select ID, K from t where Id = 1"); sql("name: of a table", "select id from T"); sql("name: of an alias", "select X.id from t x"); q("name: in a frame", lambda: s.table("t").select("ID")); q("name: with_column", lambda: s.table("t").select("id", "v").withColumn("V", F.lit(1))); q("name: join", lambda: s.table("t").select("id").join(s.table("u").withColumnRenamed("id", "ID"), "id"))
sql("name: twice", "select id, 1 as ID from t"); sql("name: twice, asked", "select id from (select 1 id, 2 ID)"); sql("name: a field", "select st.P from n"); sql("name: a key", "select m['K'] from n"); sql("name: a function", "select SUM(v), Count(*) from t"); sql("name: with", "with A as (select 1 x) select * from a"); q("name: range", lambda: s.range(2).select("ID")); q("name: drop", lambda: s.table("u").drop("ID"))
q("name: pivot", lambda: s.sql("select * from values (1, 'a', 1), (1, 'A', 2) as p(g, k, v)").groupBy("g").pivot("k").sum("v").select("g", "a")); q("name: made twice", lambda: s.createDataFrame([(1, 2)], ["a", "A"])); q("name: read", lambda: R().parquet(HOME + "/one").select("ID", "K")); q("name: read with a schema", lambda: R().schema("ID int, V int").parquet(HOME + "/one")); q("name: json with a schema", lambda: R().schema("ID int, K string").json(HOME + "/json"))
sql("name: from_json", "select from_json('{\"A\":1}', 'a int')"); q("name: count", lambda: s.table("t").groupBy("k").count().select("Count")); sql("name: explode", "select COL from (select explode(a) from n)"); sql("name: values", "select COL1 from values (1)"); q("name: table twice", table("create table {t} (a int, A int) using delta", "select * from {t}")); sql("name: of sum", "select `SUM(v)` from (select sum(v) from t)"); q("name: generated, asked", lambda: s.table("t").agg(F.sum("v")).select("SUM(v)"))
sql("name: same as written", "select `id`, T.v from t T where T.id = 2"); sql("name: order", "select id as Key from t order by KEY", True); sql("name: group", "select k as Name, count(*) from t group by NAME"); q("name: metadata", lambda: R().parquet(HOME + "/one").select("_METADATA.file_size").count()); q("name: fields", lambda: s.sql("select struct(1 as a, 2 as A) x").select("x.a")); q("name: merge", table(MADE, "merge into {t} a using (select 1 ID, 99 V) b on a.Id = b.iD when matched then update set V = b.v", "select * from {t}"))
q("name: union by name", lambda: s.sql("select 1 a").unionByName(s.sql("select 2 A"))); q("name: insert by name", table("create table {t} (a int, b int) using delta", "insert into {t} by name select 1 B, 2 A", "select * from {t}")); q("name: has", lambda: (s.catalog.tableExists("Plain"), "ID" in s.table("t").columns)); q("name: describe history", lambda: s.sql("describe history plain").select("VERSION").count()); sql("name: lateral", "select id as A, a + 1 from t"); sql("name: window", "select sum(v) over W from t window w as (order by id)")

# Places in a list, groups, sorts, joins.
sql("place: group by 1", "select k, count(*) from t group by 1"); sql("place: order by 1", "select id from t order by 1 desc", True); sql("place: order by 2, 1", "select id, k from t order by 2, 1", True); sql("place: group by alias", "select upper(k) as g, count(*) from t group by g"); sql("place: group by 7", "select k from t group by 7"); q("place: sort(1)", lambda: s.table("t").select("id").sort(F.lit(1)), True)
q("place: groupBy(lit)", lambda: s.table("t").groupBy(F.lit(1)).count()); q("place: groupBy(1)", lambda: s.table("t").groupBy(1).count()); q("place: orderBy(1)", lambda: s.table("t").select("id").orderBy(1), True); sql("place: group by rollup(1)", "select k, sum(v) from t group by rollup(1)"); sql("place: group by all", "select k, count(*) from t group by all"); sql("place: order by all", "select k, id from t order by all", True); sql("place: sort by 1", "select id from t sort by 1")
sql("place: group by 1, in a query", "select * from (select k, count(*) from t group by 1)"); sql("place: over order by 1", "select id, row_number() over (partition by 1 order by id) from t"); sql("join: cross", "select t.id, w from t cross join u"); sql("join: comma", "select t.id, w from t, u"); sql("join: comma with where", "select t.id, w from t, u where t.id = u.id"); sql("join: without on", "select t.id, w from t join u"); sql("join: less than", "select t.id, w from t join u on t.id < u.id")
sql("join: left, less than", "select t.id, w from t left join u on t.id < u.id"); q("join: frame without on", lambda: s.table("t").select("v").join(s.table("u").select("w"))); q("join: crossJoin", lambda: s.table("t").select("v").crossJoin(s.table("u").select("w"))); sql("join: on true", "select t.id, w from t join u on true"); sql("join: full", "select t.id, w from t full join u on t.id = u.id"); sql("join: anti", "select id from t where id not in (select id from u)")
q("join: with itself", lambda: itself()); q("group: keys kept", lambda: s.table("t").groupBy("k").agg(F.max("v"))); sql("group: having without group", "select 1 from t having true"); sql("group: grouping_id", "select k, grouping_id() from t group by cube(k)"); sql("group: grouping sets", "select k, b, count(*) from t group by grouping sets ((k), (b))"); sql("group: count(t.*)", "select count(t.*) from t"); sql("group: count()", "select count() from t")
def itself(): d = s.table("t").select("id", "v"); e = d.where("v > 10"); return d.join(e, d.id == e.id).count()
sql("group: percentile_disc", "select percentile_disc(0.5) within group (order by v) from t"); sql("group: deviation of one", "select stddev(v), var_samp(v), corr(v, v) from t where id = 1"); sql("group: pivot", "select * from (select k, b, v from t where k is not null) pivot (sum(v) for k in ('a', 'b'))"); q("group: pivot by what is there", lambda: s.table("t").where("k is not null").groupBy("b").pivot("k").sum("v")); q("group: pivot named", lambda: s.table("t").groupBy("b").pivot("k", ["a", "b"]).sum("v"))
q("group: transpose", lambda: s.sql("select * from values ('p', 1), ('q', 2) as x(n, v)").transpose()); sql("group: histogram", "select histogram_numeric(v, 2) from t"); sql("group: scalar, counted", "select id, (select count(*) from u where u.id = t.id) c from t"); sql("group: scalar by key", "select id, (select max(w) from u where u.id = t.id group by u.id having count(*) = 1) c from t")
q("group: first", lambda: s.table("t").agg(F.first("v"), F.collect_list("id"))); q("group: many, a list", lambda: s.range(0, 400, 1, 4).groupBy((F.col("id") % 200).alias("g")).agg(F.collect_list("id").alias("l")).where("g = 7")); q("group: sorted list", lambda: s.range(0, 400, 1, 4).groupBy((F.col("id") % 200).alias("g")).agg(F.sort_array(F.collect_list("id")).alias("l")).where("g = 7"))
q("group: limit without order", lambda: s.range(0, 40, 1, 4).limit(3)); q("group: ties", lambda: s.sql("select id, 1 o from range(0, 40, 1, 4)").sort("o").limit(3)); q("group: session", lambda: s.table("t").where("ts is not null").groupBy(F.session_window("ts", "5 minutes")).count().select("count")); q("group: cached", lambda: cached())
def cached(): d = s.table("t").select("id", "v").where("v > 5").cache(); d.count(); return d.agg(F.sum("v"))
q("group: repartition", lambda: s.range(0, 40, 1, 4).repartition(3).count()); q("group: sample", lambda: s.range(0, 100, 1, 4).sample(0.1, 3)); q("group: counted", lambda: s.table("t").select("id").count()); sql("group: map as key", "select m, count(*) from n group by m"); sql("group: bool", "select bool_and(b), max_by(id, v), mode(k) from t")

# What the text of SQL says.
sql("sql: set operations", "select 1 union select 2 intersect select 3"); sql("sql: two unions", "select 1 union select 2 union all select 2"); sql("sql: in brackets", "(select 1 union select 2) intersect select 2"); sql("sql: except", "select id from t except select id from u"); sql("sql: backslash", r"select 'a\tb', 'x\\d'"); sql("sql: like a backslash", r"select 'a%' like 'a\%', 'a1' rlike '\\d'"); sql("sql: raw text", r"select r'a\tb'")
sql("sql: double quotes", 'select "k" from t'); sql("sql: double quotes inside", "select 'say \"k\"'"); sql("sql: exponent", "select 1e3, typeof(1e3), 1e3BD"); sql("sql: decimal", "select 1.50, typeof(1.50), 1.5D"); sql("sql: decimal and whole", "select typeof(cast(1.5 as decimal(38,10)) * 2), typeof(1.5 + 2), typeof(m + 1) from t"); sql("sql: not equal", "select 1 != 2, not 1 = 2, ! true"); sql("sql: bang", "select 1 ! in (2)")
sql("sql: variable of hive", "select '${spark.sql.shuffle.partitions}'"); sql("sql: dollar", "select '$1', 'a$b'"); sql("sql: pipe", "from t |> where id = 1 |> select id"); sql("sql: names of arguments", "select mask('AbC1', lowerChar => 'x')"); sql("sql: alias used beside", "select id + 1 as a, a * 2 as b from t"); sql("sql: pattern of names", "select `(id|v)` from t"); sql("sql: quoted name", "select `id` from t"); sql("sql: reserved word", "select 1 as order, 2 as end")
sql("sql: alias without as", "select id one, v two from t"); sql("sql: with in with", "with a as (select 1 x), b as (with a as (select 2 x) select * from a) select * from b"); sql("sql: with in a query", "with a as (select 1 x) select * from (with a as (select 2 x) select * from a)"); sql("sql: comma and join", "select count(*) from t, u join n on true where t.id = u.id"); sql("sql: interval", "select interval 1 day, interval '1' month, interval '1 day 2 hours'"); sql("sql: interval of two", "select interval 1 month 2 days")
sql("sql: begin", "begin select 1; end"); sql("sql: literal kinds", "select X'1A', 7L, 3S, 2Y, 1.5F, true, null"); sql("sql: cast chars", "select cast('abcdef' as char(3)), cast('ab' as varchar(3))"); q("sql: schema with chars", lambda: s.createDataFrame([("ab",)], "a string").select(F.col("a").cast("varchar(5)")).schema.simpleString()); sql("sql: end twice", "select 1;"); sql("sql: having alias", "select k, count(*) c from t group by k having c > 1"); sql("sql: lateral view", "select x from n lateral view explode(a) as x")
q("sql: argument", lambda: s.sql("select :a + 1", {"a": 1})); q("sql: arguments", lambda: s.sql("select ? , ?", [1, "x"])); q("sql: expr", lambda: s.table("t").select(F.expr("v + 1 as w")).where("w > 1")); q("sql: expr backslash", lambda: s.range(1).select(F.expr(r"'a\tb'"))); q("sql: expr double quotes", lambda: s.table("t").select(F.expr('concat("k", k)'))); sql("sql: table function", "select * from range(3)"); sql("sql: table of a function", "select * from explode(array(1, 2))")
sql("sql: identifier", "select identifier('id') from t"); sql("sql: between", "select id from t where v between 10 and 20"); sql("sql: in empty", "select id from t where v in (null)"); sql("sql: names made", "select id + 1, upper(k), v > 1, cast(v as string) from t where id = 1"); sql("sql: names of literals", "select 1.0, 'x', -1, 2 * 3"); sql("sql: array of view", "select array(1, 2)[0]"); sql("sql: set a setting", "set spark.sql.shuffle.partitions")
sql("sql: view of a view", "select * from kept_all where id = 2"); sql("sql: escape", "select 'a_b' like 'a/_b' escape '/'"); sql("sql: unicode", "select lower('ÀÉ'), upper('ß'), initcap('ab cd')"); sql("sql: reserved function", "select current_date() > date'2020-01-01', current_user() is not null")

# Functions and types.
for x in ["m * 2", "m / 3", "m + 1.005", "m % 2", "avg(m) over ()", "sum(m) over ()", "cast(m as decimal(20,4)) * cast(m as decimal(20,4))", "round(m, 1)", "m div 1", "m = 1.10", "coalesce(m, 0)"]: sql("number: " + x, "select %s from t" % x)
for x in ["a * b", "a / b", "a + b", "a * c", "a / c", "c / 3", "c * c", "a % b", "typeof(a * b)", "typeof(a / c)", "typeof(a - c)", "c + 1", "a * 2"]: sql("number: big, " + x, "select %s from big" % x)
q("number: frame", lambda: s.table("big").select(F.col("a") * F.col("b"))); sql("number: cast decimal", "select cast(1.23456789 as decimal(5,2)), cast('1.5' as decimal(3,1))"); sql("number: negative scale", "select cast(123 as decimal(3,-1))"); sql("number: many digits", "select 0.1234567890123456789012345678901234567890")
for x in ["size(cast(null as array<int>))", "cardinality(a)", "size(m)", "to_json(struct(1 as a, null as b))", "to_json(st)", "to_json(named_struct('a', a))", "to_json(m)", "from_json('{\"a\":\"\"}', 'a int')", "from_json('', 'a int')", "from_json('{\"a\":1}', 'a int')", "from_json('{\"a\":\"x\",\"b\":1}', 'a int, b int')", "from_json('{\"s\":{\"k\":  1.0}}', 's string')",
    "from_json('{bad', 'a int, _corrupt_record string')", "get_json_object('{\"a\":1}', '$.a')", "schema_of_json('{\"a\":1}')", "schema_of_json('{\"a\":\"\"}')", "cast(a as string)", "cast(m as string)", "cast(st as string)", "concat(bin, bin)", "elt(1, bin, bin)", "base64(repeat('abc', 40))", "base64('abc')", "hash(1)", "hash(m)", "array_sort(a, (x, y) -> null)", "exists(a, x -> x > 5)", "exists(a, x -> x > 1)",
    "array_insert(array(1, 2), -1, 9)", "array_insert(array(1, 2), 1, 9)", "lpad(bin, 5, bin)", "lpad('a', 3, '*')", "format_string('%0$s', 'a')", "format_string('%1$s', 'a')", "printf('%d', 1)", "array()", "typeof(array())", "typeof(map())", "map('a', 1, 'a', 2)", "map(0.0D, 1)[-0.0D]", "map_from_arrays(array(-0.0D), array(1))", "encode('é', 'ascii')", "encode('a', 'utf-8')", "decode(X'E9', 'utf-8')", "encode('a', 'cp500')", "parse_json('{\"a\":1,\"a\":2}')", "parse_json('{\"a\":1}')",
    "current_date() = '2000-01-01'", "date'2024-01-31' = '2024-01-31'", "concat(date'2024-01-31', 'x')", "greatest(date'2024-01-31', '2024-01-31')", "timestamp'2024-01-31 00:00:00' > '2024'", "length(bin)", "cast(bin as string)", "bin", "hex(bin)", "null in (1)", "1 in (1, null)", "raise_error('x')", "assert_true(false)", "from_csv('1,', 'a int, b string')", "to_csv(struct(1, null, ''))", "levenshtein('a', 'b')", "aggregate(a, 0, (x, y) -> x + coalesce(y, 0))",
    "zeroifnull(null)", "nvl2(null, 1, 2)", "1 / 3", "cast(1.5D as string)", "cast(1e20D as string)", "cast(true as int)", "split('a,b', ',')", "str_to_map('a:1')", "sort_array(a)", "array_contains(a, 1)", "arrays_zip(a, a)", "xpath_string('<a>1</a>', 'a')", "url_encode('a b')", "'a' like all ('a')", "try_add(1, 2147483647)", "interval 1 day * 2", "named_struct('a', 1)", "make_interval(1, 2)", "uuid() is not null", "monotonically_increasing_id()", "cast('1 day 2 hours' as interval day to hour)"]:
    sql("call: " + x, "select %s from n" % x)
q("call: show nested", lambda: shown(s.table("n").select("a", "m", "st"))); q("call: show bytes", lambda: shown(s.table("n").select("bin"))); q("call: toJSON", lambda: s.table("t").select("id", "k").toJSON().collect() if FRESH else [r[0] for r in s.table("t").select(F.to_json(F.struct("id", "k"))).collect()]); q("call: frame to_json", lambda: s.table("t").select(F.to_json(F.struct("id", "k")))); q("call: frame size", lambda: s.table("n").select(F.size(F.lit(None).cast("array<int>"))))
sql("call: in with nulls", "select id, v in (select cast(null as int)) from t"); sql("call: not in with nulls", "select id from t where id not in (select cast(null as int))"); q("call: date against text", lambda: s.table("t").where("d > '2024-02-01'")); q("call: date in a union with text", lambda: s.sql("select d from t where id = 1 union all select 'x'")); q("call: udf with a struct", lambda: s.table("n").select(F.udf(lambda x: x.p + 1, "int")("st")))
q("call: sql function", lambda: (s.sql("create or replace temporary function twice(x int) returns int return x * 2"), s.sql("select twice(4)"))[1]); q("call: variable", lambda: (s.sql("declare or replace variable nn int default 5"), s.sql("select nn + 1"))[1])

# The same with ANSI switched off, where other settings count.
def old(text):
    s.conf.set("spark.sql.ansi.enabled", "false")
    try: return plain(s.sql(text))
    finally: s.conf.unset("spark.sql.ansi.enabled")
for x in ["size(cast(null as array<int>))", "size(a)", "cast(date'2024-01-31' as string)", "concat(date'2024-01-31', 'x')", "elt(3, 'a', 'b')", "cast('x' as int)", "try_to_timestamp('2024-1-1', 'yyyy-MM-dd')", "to_date('2024-1-1', 'yyyy-MM-dd')", "to_date('01/02/2024', 'dd/MM/yyyy')", "unix_timestamp('2024-01-31')", "cast('2024-01-31' as date) = '2024-01-31 00:00:00'", "1 / 0"]: q("old: " + x, lambda x=x: old("select %s from n" % x))

# Patterns, in which the classes of Java of before are to say the same as those of now.
for x in ["to_date('1/2/2024', 'd/M/yyyy')", "to_date('01/02/2024', 'd/M/yyyy')", "to_timestamp('2024-01-31 09:05 PM', 'yyyy-MM-dd hh:mm a')", "to_date('31 Jan 2024', 'dd MMM yyyy')", "to_date('31 January 2024', 'dd MMMM yyyy')", "to_date('2024-01-31 10:00', 'yyyy-MM-dd')", "to_date('2024-02-30', 'yyyy-MM-dd')", "to_date('20240131', 'yyyyMMdd')", "to_timestamp('2024-01-31T10:20:30', \"yyyy-MM-dd'T'HH:mm:ss\")",
    "try_to_timestamp('2024-1-1', 'yyyy-MM-dd')", "date_format(timestamp'2024-01-31 21:05:07', 'EEE, d MMM yyyy hh:mm:ss a')", "date_format(timestamp'2024-01-31 21:05:07', 'EEEE MMMM H:m:s')", "date_format(timestamp'2024-01-31 21:05:07', 'yyyyMMdd_HHmmss')", "date_format(timestamp'2024-01-31 21:05:07.123', 'ss.SSS')", "date_format(timestamp'2024-01-31 21:05:07', 'yy')", "date_format(timestamp'1850-01-31 21:05:07', 'yyyy-MM-dd')", "from_unixtime(86400, 'yyyy-MM-dd HH:mm')"]:
    sql("pattern: " + x, "select " + x)

# A condition of two sides that WHERE makes a constant.
sql("join: with a constant", "select count(*) from t join u on t.id = u.id where t.id = 1"); sql("join: using a constant", "select count(*) from t join u using (id) where id = 1"); sql("join: of a literal", "select count(*) from t join (select 1 id) b on t.id = b.id"); sql("join: semi of a literal", "select count(*) from t left semi join (select 1 id) b on t.id = b.id"); sql("join: cross said", "select count(*) from t cross join u")


def shape(t):
    """A type with what may be NULL in it, which simpleString() leaves out."""
    if isinstance(t, T.StructType): return "struct<%s>" % ",".join("%s:%s%s" % (f.name, shape(f.dataType), "?" if f.nullable else "") for f in t.fields)
    if isinstance(t, T.ArrayType): return "array<%s%s>" % (shape(t.elementType), "?" if t.containsNull else "")
    if isinstance(t, T.MapType): return "map<%s,%s%s>" % (shape(t.keyType), shape(t.valueType), "?" if t.valueContainsNull else "")
    return t.simpleString()


def plain(v):
    """An answer as text that is the same in every run."""
    if isinstance(v, DataFrame): return [shape(v.schema), [plain(tuple(r)) for r in v.collect()]]
    if isinstance(v, (list, tuple)): return [plain(x) for x in v]
    if isinstance(v, dict): return {str(k): plain(x) for k, x in v.items()}
    if isinstance(v, float): return float("%.12g" % v) if v == v else "NaN"
    if isinstance(v, (int, str, bool, type(None))): return v
    if isinstance(v, (bytearray, bytes)): return "X" + bytes(v).hex()
    if type(v).__name__ == "VariantVal": return "VariantVal(%r, %r)" % (bytearray(v.value), bytearray(v.metadata))
    return repr(v)


def sort_rows(v, ordered):
    if isinstance(v, list) and len(v) == 2 and isinstance(v[0], str) and v[0].startswith("struct<") and isinstance(v[1], list): return [v[0], v[1] if ordered else sorted(v[1], key=json.dumps)]
    return [sort_rows(x, ordered) for x in v] if isinstance(v, list) else v


def ask(name):
    try: return json.dumps(sort_rows(plain(Q[name]()), name in WAYS)).replace(HOME, "HOME")
    except Exception as e:
        if not FRESH and is_refusal(e): return "refused: " + str(e).split("\n")[0]
        kind = e.getCondition() if hasattr(e, "getCondition") else ""
        # What a task threw is inside of an error of Java.
        if not kind: kind = ([c for c in re.findall(r"\[([A-Z_0-9]+(?:\.[A-Z_0-9]+)*)\]", str(e)) if c != "FAILED_READ_FILE"] or re.findall(r"\[([A-Z_0-9]+(?:\.[A-Z_0-9]+)*)\]", str(e)) or [""])[0]
        return "fails: " + re.sub(r"made\d+|saved\d+|there\d+", "T", kind or type(e).__name__ + " " + re.sub(r"\bo\d+", "o", str(e)).split("\n")[0][:60]).replace(HOME, "HOME")


# A group has hundreds of settings, and a call for each of them took nine tenths of this test. The protocol takes them in one, and the server sets one after the other all the same.
def put(settings):
    if FRESH or len(settings) < 2:
        for k, v in settings: s.conf.set(k, v)
    else: s.conf._set_all(dict(settings), False)


def take_back(settings):
    if FRESH or len(settings) < 2:
        for k, _ in settings: s.conf.unset(k)
    else:
        from pyspark.sql.connect.proto import ConfigRequest
        s.client.config(ConfigRequest.Operation(unset=ConfigRequest.Unset(keys=[k for k, _ in settings])))


def under(name, settings):
    """The answer with these settings, or why Spark does not take one of them."""
    put(settings)
    try: return ask(name)
    finally: take_back(settings)


def changing(name, settings, usual):
    """Which of these settings change the answer, each alone, and to what. Many together that change nothing are done with at one blow."""
    if not settings or under(name, settings) == usual: return {}
    if len(settings) == 1: return {"=".join(settings[0]): under(name, settings)}
    half = len(settings) // 2
    return {**changing(name, settings[:half], usual), **changing(name, settings[half:], usual)}


def groups(but):
    """All settings but these, so that each is in one group and no group has two values for one setting."""
    out = []
    for k, v in TRIED:
        if "%s=%s" % (k, v) in but: continue
        for g in out:
            if k not in (x for x, _ in g): g.append((k, v)); break
        else: out.append([(k, v)])
    return out


def fresh(names):
    kept = json.load(open(KEPT)) if os.path.exists(KEPT) else {}
    began = time.time()
    # With --rest only what has no answer yet: a run can be taken up where it ended.
    if "--rest" in sys.argv: names = sorted((n for n in names if n not in kept), key=lambda n: n.startswith("table"))
    for name in names:
        usual, hint = ask(name), kept.get(name, {}).get("changed", {})
        changed = {}
        for x in hint:
            if tuple(x.split("=", 1)) not in TRIED: continue
            a = under(name, [tuple(x.split("=", 1))])
            if a != usual: changed[x] = a
        for g in groups(changed): changed.update(changing(name, g, usual))
        if ask(name) != usual: print("NOT THE SAME TWICE  ", name); usual = None
        kept[name] = {"usual": usual, "changed": dict(sorted(changed.items()))}
        json.dump(kept, open(KEPT, "w"), indent=0, ensure_ascii=False)
        if "-v" in sys.argv: print("%5.0f" % (time.time() - began), name, "|", (usual or "")[:80], "|", *["%s: %s" % (k.replace("spark.sql.", ""), v[:60]) for k, v in changed.items()], sep="  ", flush=True)
    kept = {n: kept[n] for n in Q if n in kept}
    json.dump(kept, open(KEPT, "w"), indent=0, sort_keys=False, ensure_ascii=False)
    print("settings: %d questions with %d settings, %d answers changed, %d settings changed none, in %.0f s" % (len(names), len(TRIED), sum(len(k["changed"]) for k in kept.values()), len({"=".join(t) for t in TRIED} - {c for k in kept.values() for c in k["changed"]}), time.time() - began))


def alike(a, c): return a == c or (a.startswith("fails: ") and c.startswith("fails: ") and a.split(".")[0] == c.split(".")[0])


def compare(names):
    """Our answers beside those of Spark: how many of each kind, and what is wrong."""
    kept, wrong, needless = json.load(open(KEPT)), [], Counter()
    table = re.findall(r'\("(spark\.[^"*]+)(\*?)", "[^"]*", \.\w+, ', open(os.path.join(HERE, "..", "src", "functions", "settings.blood")).read())
    assert len(table) > 100, "the table of settings is not where it was"
    for k, many in table:
        if not any(t == k or many and t.startswith(k) for t, _ in TRIED): wrong.append((k, "no value in settings.txt", "", ""))
    n = Counter()
    # What is refused for every question needs no more asking.
    always = {"=".join(t) for t in TRIED if under("plain: where", [t]).startswith("refused: ")}
    for name in names:
        usual, changed = kept[name]["usual"], kept[name]["changed"]
        own = ask(name)
        if own.startswith("refused: "): n["questions refused as they are"] += 1; continue
        if usual is None or not alike(own, usual):
            n["questions answered in another way as they are"] += 1
            if usual is not None and name not in OTHERWISE: wrong.append((name, "its own settings", own, usual))
            # It is not the setting that makes them wrong. But what changes with one may not be given as if it did not.
            for pair, told in changed.items():
                if pair in always or under(name, [tuple(pair.split("=", 1))]) != own: continue
                # An error is no answer, and neither is a number that is not told.
                if own.startswith("fails: ") or "not told" in OTHERWISE.get(name, ""): n["changed, where ferrorod has no answer anyway"] += 1
                else: wrong.append((name, pair, own, told))
            continue
        for pair, told in changed.items():
            if pair in always: n["changed, refused"] += 1; continue
            a = under(name, [tuple(pair.split("=", 1))])
            kind = "refused" if a.startswith("refused: ") else "followed" if alike(a, told) else "WRONG"
            n["changed, " + kind] += 1
            if kind == "WRONG": wrong.append((name, pair, a, told))
            if kind == "refused" and pair.split("=")[0] not in a: wrong.append((name, pair, a, "a refusal that names the setting"))
        for g in groups({*changed, *always}):
            for pair, a in changing(name, g, own).items():
                n["not changed, refused"] += 1; n["not changed, given"] -= 1
                needless[pair] += 1
                if "-v" in sys.argv: print("needless ", name, "|", pair, "|", a)
                if not a.startswith("refused: "): wrong.append((name, pair, a, "the usual answer"))
            n["not changed, given"] += len(g)
        n["not changed, refused for every question"] += len(always - set(changed))
    for name, pair, a, told in wrong: print("WRONG  %s  with %s\n    ours:  %s\n    Spark: %s" % (name, pair, a[:400], told[:400]))
    if needless and "-v" in sys.argv: print("refused where Spark changes nothing:", *["%s %d" % x for x in needless.most_common()], sep="\n    ")
    print("refused for every question:", *sorted(always))
    for k in sorted(n): print("%6d  %s" % (n[k], k))
    print("settings: %d questions with %d settings, %d WRONG" % (len(names), len(TRIED), len(wrong)))
    return not wrong


set_up()
words = [a for a in sys.argv[1:] if not a.startswith("-")]
NAMES = [n for n in Q if not words or any(w in n for w in words)]
good = True
if FRESH: fresh(NAMES)
else: good = compare(NAMES)
shutil.rmtree(HOME, ignore_errors=True)
if FRESH: s.stop()
sys.exit(0 if good else 1)
