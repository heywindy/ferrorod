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
        with pytest.raises(Exception, match="spark.sql.caseSensitive"): spark.range(1).select("ID").collect()
        with pytest.raises(Exception, match="spark.sql.caseSensitive"): spark.sql("SELECT 1 AS a, 2 AS A").collect()
        # Nobody reads the setting here.
        assert spark.range(1).collect()[0][0] == 0
    finally: spark.conf.unset("spark.sql.caseSensitive")
    assert spark.range(1).count() == 1


# Spark puts the value of a setting into the text before it reads any of it, also inside of a string. Each text here stays as it is in Spark 4.0.1.
OPEN = "$" + "{"


@pytest.mark.parametrize("text", ["foo:name}", "a b}", "}", " name}", "name }", "name:x}", "x:y:z}", "name"])
def test_a_text_that_is_no_setting(spark, text):
    assert spark.sql(f"SELECT '{OPEN}{text}' AS r, '}}' AS q").first()[0] == OPEN + text


@pytest.mark.parametrize("text", ["name}", "spark.name}", "hivevar:name}", "spark:name}", "env:NAME}", "system:name}", "a.b}", "hivevar:}", OPEN + "name}}"])
def test_a_text_with_a_setting_is_refused(spark, text):
    for ask in (lambda: spark.sql(f"SELECT '{OPEN}{text}'"), lambda: spark.sql(f"SELECT {OPEN}{text} + 1"), lambda: spark.range(1).select(F.expr(f"'{OPEN}{text}'")).collect()):
        with pytest.raises(Exception, match="the value of a setting"): ask()
    # These are no SQL.
    assert spark.range(1).select(F.lit(OPEN + text)).first()[0] == OPEN + text
    assert spark.sql("SELECT :a", {"a": OPEN + text}).first()[0] == OPEN + text


@pytest.mark.parametrize("n", range(20))
def test_many(spark, n): assert spark.range(n).agg(F.count("*")).first()[0] == n
