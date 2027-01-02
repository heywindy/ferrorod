"""What programs ask of the JVM behind Spark, answered without one. The numbers and texts are those of Spark 4.0 with four cores."""
import os
import re
import sys

import pytest
from pyspark import cloudpickle
from pyspark.errors import AnalysisException, IllegalArgumentException, ParseException
from pyspark.sql import Window
from pyspark.sql import functions as F

cloudpickle.register_pickle_by_value(sys.modules[__name__])


# ---- the parser ----

def parse(spark, sql): return spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)


@pytest.mark.parametrize("sql", ["select * from nowhere", "select nothing(1)", "select :x", "merge into a using b on a.x = b.x when matched then delete", "create table x (a int) using delta",
                                 "optimize t zorder by (a)", "restore table t to version as of 1", "set a = b", "with a as (select 1) select * from a", "table a |> where x"])
def test_what_is_sql_is_parsed_and_not_looked_up(spark, sql): parse(spark, sql)


@pytest.mark.parametrize("sql", ["selec 1", "", "select 1 +", "select 1; select 2", "select 'a", "drop tabel x", "select a b c", "select a from t group by", "/* x", "select cast(1 as nope)", "select date 'x'"])
def test_what_is_no_sql_fails_as_in_spark(spark, sql):
    with pytest.raises(ParseException): parse(spark, sql)


def test_the_error_says_where(spark):
    with pytest.raises(ParseException) as e: parse(spark, "selec 1")
    assert e.value.getCondition() == "PARSE_SYNTAX_ERROR" and e.value.getSqlState() == "42601" and "'selec'" in str(e.value)


# ---- plans ----

def analyzed(d): return d._jdf.queryExecution().analyzed().toString()
def optimized(d): return d._jdf.queryExecution().optimizedPlan().toString()


@pytest.fixture
def rows(spark): return spark.createDataFrame([(1, "a", 2.0), (2, "b", 3.0), (3, None, 4.0)], "id long, name string, v double")


def test_a_filter_is_in_the_plan_only_if_there_is_one(rows):
    assert "Filter" in analyzed(rows.where("id > 1")) and "Filter" not in analyzed(rows.select("id"))


def test_columns_that_nobody_reads_are_gone(rows):
    d = rows.withColumn("extra", F.col("id") * 2).select("id")
    assert "extra#" in analyzed(d) and "extra#" not in optimized(d)
    assert "extra#" in optimized(rows.withColumn("extra", F.col("id") * 2))


def test_a_window_that_nobody_reads_is_gone(rows):
    d = rows.withColumn("n", F.row_number().over(Window.partitionBy("name").orderBy("id")))
    assert "Window" in analyzed(d.select("id")) and "Window" not in optimized(d.select("id"))
    assert "Window" in optimized(d) and "Window" in optimized(d.where("n = 1").select("id"))


def test_what_the_smaller_plan_leaves_out_is_not_worked_out(rows, tmp_path):
    seen = tmp_path / "calls"
    seen.write_text("")

    @F.udf("long")
    def noisy(x):
        with open(seen, "a") as f: f.write("x")
        return x
    d = rows.withColumn("u", noisy("id"))
    assert "u#" not in optimized(d.select("id"))
    d.select("id").collect()
    assert seen.read_text() == ""
    assert "u#" in optimized(d)
    d.collect()
    assert len(seen.read_text()) == 3


def test_the_plan_of_a_query(spark, rows):
    rows.createOrReplaceTempView("plan_rows")
    told = analyzed(spark.sql("select name, count(*) c from plan_rows where id > 1 group by name"))
    assert "Aggregate [name#" in told and "Filter (id#" in told and "SubqueryAlias plan_rows" in told


def through(text):
    """The columns of each line of a plan by name and number, and the numbers in the order in which they come."""
    seen = {}
    return [[f"{name}{seen.setdefault(n, len(seen))}" for name, n in re.findall(r"(\w+)#(\d+)", line)] for line in text.strip().split("\n")]


# The columns of each line of the plan that Spark 4.0 gives.
PLANS = {
    "two stars": (lambda s: s.sql("select *, * from plan_a"), ["id0 name1 v2 id0 name1 v2", "", "id0 name1 v2", "id0 name1 v2"]),
    "the fields of a struct": (lambda s: s.sql("select s.*, id from plan_b"), ["s0 p1 s0 q2 id3", "", "id3 xs4 m5 s0", "id3 xs4 m5 s0"]),
    "an item of two columns": (lambda s: s.sql("select id, explode(m) from plan_b").where("value > 0"), ["value0", "id1 key2 value0", "m3 key2 value0", "", "id1 xs4 m3 s5", "id1 xs4 m3 s5"]),
    "a step after two stars": (lambda s: s.sql("select *, * from plan_a").toDF(*"abcdef"), ["id0 a1 name2 b3 v4 c5 id0 d6 name2 e7 v4 f8", "id0 name2 v4 id0 name2 v4", "", "id0 name2 v4", "id0 name2 v4"]),
}


@pytest.mark.parametrize("name", PLANS)
def test_a_column_has_one_number_through_the_whole_plan(spark, rows, name):
    rows.createOrReplaceTempView("plan_a")
    spark.createDataFrame([(1, [1, 2], {"x": 1}, (5, "q"))], "id long, xs array<int>, m map<string,int>, s struct<p:int,q:string>").createOrReplaceTempView("plan_b")
    make, want = PLANS[name]
    assert [" ".join(x) for x in through(analyzed(make(spark)))] == want


def test_stars_and_items_of_several_columns_have_a_plan(spark, rows):
    rows.createOrReplaceTempView("plan_a")
    d = spark.sql("select a.*, a.id + 1 j, a.* from plan_a a")
    assert through(analyzed(d))[0] == "id0 name1 v2 id0 j3 id0 name1 v2".split()
    less = optimized(d.select("j"))
    assert "j#" in less and "v#" not in less.split("\n")[0]


def test_other_things_of_a_plan_are_refused(rows):
    with pytest.raises(Exception, match="executedPlan"): rows._jdf.queryExecution().executedPlan()
    with pytest.raises(Exception, match="_jdf.showString"): rows._jdf.showString()


# ---- accumulators ----

def counted(a):
    @F.udf("long")
    def f(x): a.add(1); return x
    return f


def test_calls_are_counted(spark):
    a = spark.sparkContext.accumulator(0)
    d = spark.range(10).select(counted(a)("id").alias("x"))
    assert a.value == 0
    d.collect()
    assert a.value == 10
    d.collect()
    assert a.value == 20 and str(a) == "20"
    a.value = 0
    d.agg(F.sum("x")).collect()
    assert a.value == 10


def test_a_column_that_nobody_reads_counts_nothing(spark):
    a = spark.sparkContext.accumulator(0)
    d = spark.range(10).withColumn("x", counted(a)("id"))
    assert d.count() == 10 and len(d.select("id").collect()) == 10 and a.value == 0


def test_kept_rows_are_counted_once(spark):
    a = spark.sparkContext.accumulator(0)
    d = spark.range(10).select("id", counted(a)("id").alias("x")).cache()
    assert a.value == 0
    # Nobody reads the column, and it is kept with the others all the same.
    assert d.count() == 10 and a.value == 10
    d.collect()
    assert d.where("x > 1").count() == 8 and len(d.join(d.select("id"), "id").collect()) == 10 and a.value == 10
    d.unpersist()
    d.collect()
    assert a.value == 20


# What Spark 4.0 says after one collect() and after two of the same DataFrame. None: ferrorod may say that only Spark knows.
SEEN = {
    "made again": (lambda d: d.withColumn("x", F.col("id") + 1), [0, 0]),
    "only counted": (lambda d: d.groupBy("id").agg(F.max("x")).agg(F.count(F.lit(1))), [0, 0]),
    "other names": (lambda d: d.toDF("a", "b").agg(F.sum("a")), [None, None]),
    "watched": (lambda d: d.observe("o", F.count(F.lit(1)).alias("n")).select("id"), [0, 0]),
    "there once": (lambda d: d.dropDuplicates(["id"]).distinct().agg(F.sum("id")), [None, None]),
    "with NULL": (lambda d: d.withColumn("x", F.col("x") + F.lit(None).cast("long")), [None, None]),
    "a part": (lambda d: d.select(F.struct("x", "id").alias("s")).select("s.id"), [None, None]),
    "never NULL": (lambda d: d.fillna(0).agg(F.count("x")), [None, None]),
    "a fixed case": (lambda d: d.withColumn("id", F.lit(1)).select(F.when(F.col("id") > 3, F.col("x")).otherwise(7)), [None, None]),
    "grouped": (lambda d: d.groupBy("id").agg(F.max("x")), [10, None]),
    "new partitions": (lambda d: d.repartition(3), [10, None]),
    "plain": (lambda d: d.withColumn("y", F.col("x") + 1), [10, 20]),
}


@pytest.mark.parametrize("name", SEEN)
def test_a_count_is_that_of_spark_or_none(spark, name):
    above, seen = SEEN[name]
    a = spark.sparkContext.accumulator(0)
    d = above(spark.range(10).withColumn("x", counted(a)("id")))
    for want in seen:
        d.collect()
        if want is not None: assert a.value == want
        else:
            with pytest.raises(Exception, match="the value of this accumulator, because"): a.value


def test_a_dataframe_that_is_kept_after_it_was_read(spark):
    a = spark.sparkContext.accumulator(0)
    d = spark.range(10).withColumn("x", counted(a)("id"))
    d.collect(); d.cache(); d.count()
    assert a.value == 20
    d.collect()
    with pytest.raises(Exception, match="before they were kept"): a.value
    a.value = 0
    d.select("x").collect(); d.cache(); d.select("x").collect()
    assert a.value == 0
    d.unpersist()


@pytest.mark.parametrize("above", [lambda d: d.mapInPandas(lambda it: it, d.schema), lambda d: d.toDF("a", "b"), lambda d: d.fillna(0), lambda d: d.union(d), lambda d: d.join(d.select("id"), "id"), lambda d: d.groupBy("id").count()])
def test_kept_rows_are_counted_once_below_every_step(spark, above):
    a = spark.sparkContext.accumulator(0)
    d = spark.range(10).select("id", counted(a)("id").alias("x")).cache()
    for _ in range(3): above(d).collect()
    assert a.value == 10
    d.unpersist()


@pytest.mark.parametrize("rows", [10, 30000])
def test_each_row_counts_once_however_many_processes_there_are(spark, rows):
    a = spark.sparkContext.accumulator(0)

    @F.udf("long")
    def slow(x): sum(range(500)); a.add(1); return x % 7
    spark.range(rows, numPartitions=2).select(slow("id").alias("x")).agg(F.sum("x")).collect()
    assert a.value == rows


def test_equal_values_count_each_time(spark):
    a = spark.sparkContext.accumulator(0)

    @F.udf("string")
    def same(x): a.add(1); return "x"
    spark.range(5000, numPartitions=1).select((F.col("id") % 3).cast("string").alias("k")).select(same("k").alias("x")).agg(F.count("x")).collect()
    assert a.value == 5000


def test_functions_in_pandas_and_two_accumulators(spark):
    a, b = spark.sparkContext.accumulator(0), spark.sparkContext.accumulator(1.5)

    @F.pandas_udf("long")
    def f(x): a.add(len(x)); b.add(0.5 * len(x)); return x
    spark.range(10).select(f("id")).collect()
    assert (a.value, b.value) == (10, 6.5)

    def group(x): a.add(1); return x
    spark.range(10).withColumn("k", F.expr("id % 3")).groupBy("k").applyInPandas(group, "id long, k long").collect()
    assert a.value == 13


def test_a_function_with_a_name(spark):
    a = spark.sparkContext.accumulator(0)
    def f(x): a.add(1); return x
    spark.udf.register("counted_by_name", f, "long")
    spark.sql("select counted_by_name(id) from range(7)").collect()
    assert a.value == 7


@pytest.mark.parametrize("name, step", [
    ("sort", lambda d: d.orderBy("x").collect()), ("take", lambda d: d.take(3)), ("filter", lambda d: d.where("id < 3").collect()),
    ("join", lambda d: d.join(d.sparkSession.range(5), "id").collect()), ("union", lambda d: d.union(d).collect())])
def test_where_only_spark_knows_the_number_it_is_not_guessed(spark, name, step):
    a = spark.sparkContext.accumulator(0)
    d = spark.range(10).withColumn("x", counted(a)("id"))
    step(d)
    with pytest.raises(Exception, match="the value of this accumulator, because"): a.value
    a.value = 0
    d.collect()
    assert a.value == 10


def test_the_same_function_of_itself_is_not_guessed(spark):
    a = spark.sparkContext.accumulator(0)
    f = counted(a)
    spark.range(10).select(f(f("id"))).collect()
    with pytest.raises(Exception, match="the same call twice"): a.value


def test_accumulators_of_rdds_and_of_no_number(spark):
    sc = spark.sparkContext
    a = sc.accumulator(0)
    sc.parallelize([1, 2, 3]).foreach(lambda x: a.add(x))
    a += 4
    assert a.value == 10
    with pytest.raises(TypeError, match="No default accumulator param"): sc.accumulator("x")


# ---- files ----

@pytest.fixture
def folder(spark, tmp_path):
    path = str(tmp_path / "d")
    for i in range(3): spark.range(i, i + 2).coalesce(1).write.format("delta").mode("append").save(path)
    return path


def live(path): return sorted("file:" + os.path.join(path, f) for f in os.listdir(path) if f.endswith(".parquet"))


def test_input_files_of_delta(spark, folder):
    d, all_files = spark.read.format("delta").load(folder), live(folder)
    assert len(all_files) == 3 and sorted(d.inputFiles()) == all_files
    assert sorted(d.select("id").distinct().inputFiles()) == all_files
    assert len(spark.read.format("delta").option("versionAsOf", 0).load(folder).inputFiles()) == 1
    spark.sql(f"create table placed_files using delta location '{folder}'")
    assert sorted(spark.table("placed_files").inputFiles()) == all_files
    spark.sql(f"optimize delta.`{folder}`")
    # The old files are still there, and nobody reads them, but a DataFrame that was asked before says the same again.
    assert sorted(d.inputFiles()) == all_files
    now = spark.read.format("delta").load(folder).inputFiles()
    assert len(now) == 1 and now[0] not in all_files and now[0] in live(folder)
    spark.sql("drop table placed_files")


def test_is_empty_asks_again(spark, tmp_path):
    spark.range(0).write.format("delta").save(str(tmp_path / "d"))
    d = spark.read.format("delta").load(str(tmp_path / "d"))
    assert d.isEmpty() and d.inputFiles() == []
    spark.range(5).write.format("delta").mode("append").save(str(tmp_path / "d"))
    assert not d.isEmpty() and d.inputFiles() == [] and d.count() == 5


def test_input_files_that_may_be_left_out_are_not_guessed(spark, folder):
    d = spark.read.format("delta").load(folder)
    assert d.where("false").inputFiles() == []
    for x in (d.where("id > 1"), d.limit(1), d.agg(F.max("id"))):
        with pytest.raises(Exception, match="only Spark knows which files"): x.inputFiles()


def test_files_by_way_of_hadoop(spark, folder):
    conf = spark._jsc.hadoopConfiguration()
    path = spark._jvm.org.apache.hadoop.fs.Path(folder)
    found = path.getFileSystem(conf).listFiles(path, True)
    seen = {}
    while found.hasNext():
        f = found.next()
        seen[f.getPath().toString()] = f.getLen()
    want = {os.path.join(at, f) for at, _, files in os.walk(folder) for f in files if not f.endswith(".crc")}
    assert seen == {"file:" + f: os.path.getsize(f) for f in want}
    with pytest.raises(Exception, match="No more entry"): found.next()
    nowhere = spark._jvm.org.apache.hadoop.fs.Path(folder + "/nope")
    with pytest.raises(Exception, match="FileNotFoundException"): nowhere.getFileSystem(conf).listFiles(nowhere, True)


@pytest.mark.parametrize("text, want", [("a//b/", "a/b"), ("file:///a/b/", "file:/a/b"), ("s3://x/y/../z", "s3://x/z"), ("/a/./b", "/a/b")])
def test_paths_are_those_of_hadoop(spark, text, want): assert spark._jvm.org.apache.hadoop.fs.Path(text).toString() == want


# ---- what is kept, and the rest ----

def test_kept_rows_can_be_counted(spark):
    kept = lambda: spark.sparkContext._jsc.getPersistentRDDs().size()
    spark.catalog.clearCache()
    before = kept()
    d = spark.range(10).where("id > 1").cache()
    assert kept() == before
    d.count()
    assert kept() == before + 1 and len(spark.sparkContext._jsc.getPersistentRDDs().values()) == before + 1
    # The same plan once more is the same rows.
    spark.range(10).where("id > 1").cache().count()
    assert kept() == before + 1
    d.unpersist()
    assert kept() == before


def test_what_there_is_not_is_refused_with_its_way(spark):
    with pytest.raises(Exception, match="_jvm.java"): spark._jvm.java.lang.System
    with pytest.raises(Exception, match="_jsparkSession.sharedState"): spark._jsparkSession.sharedState()


def test_reading_nothing(spark, folder):
    d = spark.read.text([])
    assert d.columns == ["value"] and d.collect() == []
    with pytest.raises(IllegalArgumentException, match="Can not create a Path from an empty string"): spark.read.parquet("").collect()
    with pytest.raises(AnalysisException, match="UNRESOLVED_COLUMN"): spark.read.format("delta").load(folder).where("nope = 1").collect()


# ---- OPTIMIZE and RESTORE ----

# Delta gives the answer by way of pandas, in words that pandas 3 is about to forget.
@pytest.mark.filterwarnings("ignore:The copy keyword")
def test_optimize_and_restore(spark, folder):
    from delta.tables import DeltaTable
    t = DeltaTable.forPath(spark, folder)
    said = t.optimize().executeCompaction().collect()[0]
    assert (said.metrics.numFilesAdded, said.metrics.numFilesRemoved) == (1, 3) and len(t.toDF().inputFiles()) == 1
    said = spark.sql(f"restore table delta.`{folder}` to version as of 1").collect()[0]
    assert (said.num_restored_files, said.num_removed_files) == (2, 1)
    assert sorted(r.id for r in t.toDF().collect()) == [0, 1, 1, 2]
    t.restoreToVersion(0)
    assert sorted(r.id for r in t.toDF().collect()) == [0, 1]
    assert [r.operation for r in t.history().collect()][:3] == ["RESTORE", "RESTORE", "OPTIMIZE"]


def test_optimize_of_some_partitions_in_an_order(spark, tmp_path):
    path = str(tmp_path / "p")
    for i in range(2): spark.range(6).selectExpr("id", "id % 2 k").coalesce(1).write.format("delta").partitionBy("k").mode("append").save(path)
    spark.sql(f"optimize delta.`{path}` where k = 1 zorder by (id)")
    count = lambda k: len([f for f in spark.read.format("delta").load(path).inputFiles() if f"k={k}/" in f])
    assert (count(0), count(1)) == (2, 1)
    with pytest.raises(AnalysisException): spark.sql(f"optimize delta.`{path}` where id = 1").collect()


def test_an_unknown_type_in_a_text_is_no_wrong_syntax(spark):
    from pyspark.errors import AnalysisException, ParseException
    for sql in ["select variant_get(parse_json('1'), '$', 'nope')", "select from_json('{}', 'a nope')", "select from_csv('1', 'a nope')"]:
        with pytest.raises(AnalysisException) as e: spark.sql(sql).collect()
        assert not isinstance(e.value, ParseException)
    with pytest.raises(ParseException, match="UNSUPPORTED_DATATYPE"): spark.sql("select cast(1 as nope)").collect()


def test_a_checkpoint_has_no_steps_before_it(spark):
    spark.sql("create or replace temp view t1 as select * from values (1, 'a', 1, 5), (2, 'b', 2, 6) as x(id, k, v, t)")
    q = spark.sql("select k, v from t1 where v > 0")
    assert "Filter" in analyzed(q)
    for eager in (True, False):
        c = q.localCheckpoint(eager)
        bare = lambda text: re.sub(r"#\d+", "#", text)
        assert bare(analyzed(c)) == bare(optimized(c)) == "LogicalRDD [k#, v#], false\n"
        c.createOrReplaceTempView("s1")
        assert bare(analyzed(spark.table("s1"))) == "SubqueryAlias s1\n+- View (`s1`, [k#, v#])\n   +- LogicalRDD [k#, v#], false\n"
        assert bare(analyzed(c.where("v = 1"))) == "Filter (v# = 1)\n+- LogicalRDD [k#, v#], false\n"
        assert bare(analyzed(c.localCheckpoint())) == "LogicalRDD [k#, v#], false\n"
