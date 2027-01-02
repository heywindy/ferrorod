"""A DataFrame that is made from the one before it twice, again and again: each step is asked, sent and worked out once."""
import copy
import os
import pickle
import time

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import Observation, Window
from pyspark.sql import functions as F


def latest(d, n):
    for i in range(n):
        top = d.groupBy("k").agg(F.max("v").alias(f"m{i}"))
        d = d.join(top, "k", "left").withColumn("v", F.coalesce(F.col(f"m{i}"), F.col("v")) + 1)
    return d


@pytest.fixture
def rows(spark):
    return spark.createDataFrame([(1, 1), (1, 5), (2, 7), (3, None)], "k int, v long")


def test_thirty_steps_that_double(rows):
    # Written out it would be two to the power of thirty.
    began = time.monotonic()
    d = latest(rows, 30)
    assert len(d.columns) == 32
    assert sorted(((r.k, r.v) for r in d.select("k", "v").collect()), key=str) == [(1, 35), (1, 35), (2, 37), (3, None)]
    assert time.monotonic() - began < 20


def test_what_each_step_gives(rows):
    d, own = rows, [(1, 1), (1, 5), (2, 7), (3, None)]
    for i in range(8):
        d = latest(d, 1).drop("m0")
        top = {k: max((v for j, v in own if j == k and v is not None), default=None) for k, _ in own}
        own = [(k, None if top[k] is None and v is None else (top[k] if top[k] is not None else v) + 1) for k, v in own]
        assert sorted(map(tuple, d.collect()), key=str) == sorted(own, key=str)


def test_a_mistake_is_found_at_its_step(rows):
    d = latest(rows, 6)
    with pytest.raises(AnalysisException, match="UNRESOLVED_COLUMN"):
        d.withColumn("x", F.col("nothing"))
    with pytest.raises(AnalysisException, match="DATATYPE_MISMATCH"):
        d.withColumn("x", F.col("v") + F.array(F.lit(1)))
    assert d.count() == 4


def test_a_view_that_changes_between(spark, rows):
    rows.createOrReplaceTempView("shared_steps")
    a = spark.table("shared_steps")
    b = a.join(a.groupBy("k").count(), "k")
    spark.range(2).createOrReplaceTempView("shared_steps")
    c = b.union(b)
    assert c.count() == 8
    assert spark.table("shared_steps").join(c, F.col("id") == F.col("k")).count() == 4


def test_steps_that_the_program_drops(spark, rows):
    for i in range(300):
        d = rows.filter(F.col("k") > i % 3)
        e = d.join(d.select("k").distinct(), "k")
        del d
        assert e.count() == (4, 2, 1)[i % 3]


def test_a_copy(rows):
    d = latest(rows, 2)
    again = copy.copy(d)
    want = d.collect()
    del d
    assert again.filter("k = 1").union(again.filter("k <> 1")).count() == len(want)


def test_each_place_draws_by_itself(spark):
    # The same step twice is the same rows with a seed, also where numbers are given.
    a = spark.range(5).withColumn("r", F.rand(3)).withColumn("n", F.monotonically_increasing_id())
    assert a.intersect(a).count() == 5
    assert a.join(a.select("id", F.col("r").alias("s")), "id").filter("r <> s").count() == 0


def test_an_accumulator_after_steps_that_are_known(spark):
    seen = spark.sparkContext.accumulator(0)

    def see(x):
        seen.add(1)
        return x

    d = spark.range(3).withColumn("y", F.udf(see, "long")("id"))
    assert len(d.collect()) == 3
    assert len(d.withColumn("z", F.lit(1)).collect()) == 3
    assert seen.value == 6


def test_an_observation_in_both_sides(rows):
    seen = Observation("seen")
    d = rows.observe(seen, F.count(F.lit(1)).alias("n"))
    assert d.filter("k = 1").union(d.filter("k > 1")).count() == 4
    assert seen.get == {"n": 4}


def test_the_other_questions(rows):
    d = latest(rows, 5)
    d.explain()
    d.persist()
    assert d.count() == 4 and d.storageLevel.useMemory
    d.unpersist()
    assert d.isLocal() is False and d.inputFiles() == []
    w = d.withColumn("n", F.row_number().over(Window.partitionBy("k").orderBy("v")))
    assert w.filter(w["n"] == 1).count() == 3
    assert pickle.loads(pickle.dumps(d.collect())) == d.collect()


def test_steps_that_are_analyzed_one_by_one_need_no_rounds(spark):
    # With a JVM each step is analyzed when it is made, so no chain is too long for the analyzer.
    key = "spark.sql.analyzer.maxIterations"
    d = spark.range(3).withColumn("x", F.lit(1))
    try:
        for i in range(120):
            if i == 60: spark.conf.set(key, "5")
            d = d.withColumn("x", F.col("x") + 1)
            assert d.columns == ["id", "x"]
        assert d.first().x == 121
    finally: spark.conf.unset(key)


@pytest.mark.parametrize("how", ["inner", "left", "left_semi"])
def test_a_key_that_can_be_seen_comes_before_a_hidden_one(spark, how):
    d = spark.createDataFrame([(1, 1), (2, 0), (3, 1)], "id long, k long")
    twice = d.alias("a").join(d.alias("b"), "k", how).join(d.alias("a"), "k")
    assert twice.select("a.k").count() == {"inner": 9, "left": 9, "left_semi": 5}[how]


# As large, what is known is forgotten after each question, on purpose: then only the answers are compared, and not how they were found.
FORGETS = os.environ.get("FERROROD_PATHS") == "large"


def ways(spark):
    told = spark.conf.get("ferrorod.schema.ways")
    return {line.split(" ", 1)[1]: int(line.split(" ", 1)[0]) for line in told.split("\n") if line}


def test_an_old_view_slows_only_those_who_read_it(spark):
    first = spark.range(5).selectExpr("id", "cast(id as string) c")
    first.createOrReplaceTempView("low")
    spark.sql("create or replace temp view high as select * from low")
    first.withColumn("d", first.id + 1).createOrReplaceTempView("low")
    other = spark.range(3).toDF("x")
    assert other.columns == ["x"]
    # From here on: whether the engine was asked for the one before is a matter of FERROROD_COLUMNS.
    before = ways(spark)
    for j in range(5):
        other = other.withColumn(f"n{j}", other.x + j)
        assert other.columns[-1] == f"n{j}"
    after = ways(spark)
    assert FORGETS or after.get("only what is new", 0) - before.get("only what is new", 0) == 5
    # Only who reads the old view waits for it, and it keeps the columns that it was made with, as in Spark.
    assert other.select("x").join(spark.table("high"), how="cross").columns == ["x", "id", "c"]


def test_a_step_that_reads_the_clock_leaves_the_others_known(spark):
    """The time changes what is in a column, and not which columns there are. `known_at` only looks as if it asked for it."""
    d = spark.range(5).selectExpr("id", "id as known_at")
    assert d.columns == ["id", "known_at"]
    before = ways(spark)
    for j in range(4):
        d = d.withColumns({f"t{j}": F.expr("current_timestamp()"), f"k{j}": F.expr("known_at + 1")})
        assert d.columns[-1] == f"k{j}"
        assert d.alias("c").select("c.id").columns == ["id"]
    after = ways(spark)
    whole = lambda w: {k: n for k, n in w.items() if k.startswith("whole plan")}
    assert FORGETS or whole(after) == whole(before)
    first, second = (d.select("t0").first()[0] for _ in range(2))
    assert second > first
