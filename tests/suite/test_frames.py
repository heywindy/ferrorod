from decimal import Decimal

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession, Window, functions as F, types as T
from pyspark.testing import assertSchemaEqual


@F.udf(T.StringType())
def shout(x): return None if x is None else x.upper() + "!"


@pytest.fixture
def orders(spark):
    return spark.createDataFrame([(1, "a", Decimal("10.50")), (2, "a", Decimal("4.25")), (3, "b", None)], "id int, who string, amount decimal(38,6)")


def test_sum(orders):
    got = orders.groupBy("who").agg(F.sum("amount").alias("total")).orderBy("who")
    assert [tuple(r) for r in got.collect()] == [("a", Decimal("14.750000")), ("b", None)]
    assertSchemaEqual(got.schema, T.StructType([T.StructField("who", T.StringType()), T.StructField("total", T.DecimalType(38, 6))]))


def test_latest(orders):
    w = Window.partitionBy("who").orderBy(F.desc("id"))
    assert [r.id for r in orders.withColumn("n", F.row_number().over(w)).where("n = 1").orderBy("id").collect()] == [2, 3]


def test_udf(orders): assert [r[0] for r in orders.orderBy("id").select(shout("who")).collect()] == ["A!", "A!", "B!"]


def test_mistake_is_found_at_once(orders):
    with pytest.raises(AnalysisException): orders.select("nope")


def test_variant(spark): assert spark.sql("""SELECT variant_get(parse_json('{"a": [1, 2]}'), '$.a[1]', 'int') x""").first().x == 2


def test_settings(spark):
    assert spark.conf.get("spark.sql.extensions") == "io.delta.sql.DeltaSparkSessionExtension"
    assert spark.conf.get("spark.sql.shuffle.partitions") == "1"
    assert SparkSession.builder.getOrCreate().range(3).count() == 3


def test_a_setting_that_changes_answers_is_named(spark):
    spark.conf.set("spark.sql.caseSensitive", "true")
    try:
        with pytest.raises(Exception, match="spark.sql.caseSensitive"): spark.range(1).collect()
    finally: spark.conf.unset("spark.sql.caseSensitive")
    assert spark.range(1).count() == 1


@pytest.mark.parametrize("n", range(20))
def test_many(spark, n): assert spark.range(n).agg(F.count("*")).first()[0] == n
