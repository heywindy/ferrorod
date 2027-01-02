"""A DataFrame joined with a table that it was made from. The answers are those of Spark 4.0.1 with a JVM."""
import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

col = F.col


@pytest.fixture
def steps(spark):
    whole = spark.createDataFrame([("P", "S"), ("S", "T")], "a string, b string")
    return whole, whole.select(col("a").alias("p"), col("b").alias("q"))


def rows(df):
    return [tuple(r) for r in df.collect()]


def test_the_condition_may_name_both(steps):
    whole, few = steps
    assert rows(few.join(whole, few["q"] == whole["a"]).select("p", col("b").alias("q"))) == [("P", "T")]
    assert rows(few.join(whole, (few["q"] == whole["a"]) & (whole["b"] != "zz"), "left_anti")) == [("S", "T")]
    assert rows(whole.join(few, (few["q"] == whole["a"]) & (whole["b"] != "zz"), "left").select(whole["a"], few["p"])) == [("P", None), ("S", "P")]


def test_a_chain_of_such_joins(steps):
    whole, few = steps
    for _ in range(2):
        few = few.join(whole, few["q"] == whole["a"], "left").withColumn("q", F.coalesce("b", "q")).drop("a", "b")
    assert rows(few) == [("P", "T"), ("S", "T")]


@pytest.mark.parametrize("what", [
    lambda few, whole: whole["b"],
    lambda few, whole: F.coalesce(whole["b"], few["q"]),
])
def test_later_steps_cannot_tell_which_one_is_meant(steps, what):
    whole, few = steps
    with pytest.raises(AnalysisException, match="ambiguous"):
        few.join(whole, few["q"] == whole["a"]).select(few["p"], what(few, whole)).collect()


def test_a_join_that_keeps_one_side_hides_no_name(spark):
    # `rows` was made from `keys`, and a semi join shows nothing of its right side.
    keys = spark.createDataFrame([("1", "x"), ("2", "y")], "corp string, nm string")
    more = spark.createDataFrame([("h1", "x"), ("h2", "y")], "k string, nm string")
    kept = more.join(keys, more["nm"] == keys["nm"], "left_semi")
    both = kept.join(keys, kept["nm"] == keys["nm"]).select("k", "corp")
    assert rows(both.groupBy(both["corp"]).count().orderBy("corp")) == [("1", 1), ("2", 1)]
    with pytest.raises(AnalysisException, match="ambiguous"):
        kept.join(keys, kept["nm"] == keys["nm"]).select(keys["corp"]).collect()


def test_a_field_of_every_struct_in_a_list(spark):
    df = spark.createDataFrame([(1, [("x", 1), ("y", 2)]), (2, None)], "id int, cs array<struct<a:string,b:int>>")
    assert rows(df.select(col("cs.a"), df["cs.b"])) == [(["x", "y"], [1, 2]), (None, None)]
    assert rows(df.select(F.explode("cs.a"))) == [("x",), ("y",)]
