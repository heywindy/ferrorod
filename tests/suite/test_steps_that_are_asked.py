"""Programs that ask for the columns after each step, while views get other meanings. What Spark 4.0 answers is written down."""
import pytest
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException


def rows(df):
    return sorted(tuple(r) for r in df.collect())


@pytest.fixture
def two(spark):
    a = spark.createDataFrame([(1, 2, "x"), (1, 3, "y")], "id int, g int, t string")
    b = spark.createDataFrame([(1, 5), (2, 6)], "id int, g int")
    yield a, b
    for v in ("va", "vb", "vc"):
        spark.catalog.dropTempView(v)


@pytest.mark.parametrize("again", [False, True])
def test_a_dataframe_keeps_what_its_views_meant(spark, two, again):
    a, b = two
    a.createOrReplaceTempView("va")
    spark.sql("CREATE OR REPLACE TEMP VIEW vb AS SELECT id, g FROM va")
    spark.sql("CREATE OR REPLACE TEMP VIEW vc AS SELECT * FROM vb")
    direct, through = spark.sql("SELECT g FROM vb"), spark.sql("SELECT g FROM vc")
    assert through.columns == ["g"]
    b.createOrReplaceTempView("va")
    if again:
        spark.sql("CREATE OR REPLACE TEMP VIEW vb AS SELECT id, g + 100 AS g FROM va")
    assert rows(direct) == rows(through) == [(2,), (3,)]
    now = [(105,), (106,)] if again else [(5,), (6,)]
    assert rows(spark.sql("SELECT g FROM vc")) == now


def test_a_view_in_an_expression(spark, two):
    a, b = two
    b.select((F.col("id") + 1).alias("k")).createOrReplaceTempView("va")
    asked = a.filter(F.expr("g IN (SELECT k FROM va)"))
    assert asked.columns == ["id", "g", "t"]
    spark.createDataFrame([(7,)], "other int").createOrReplaceTempView("va")
    with pytest.raises(AnalysisException):
        a.filter(F.expr("g IN (SELECT k FROM va)")).columns


@pytest.mark.parametrize("steps", [3, 40])
def test_known_plans_on_both_sides(spark, two, steps):
    a, b = two
    left, right = a, b
    for i in range(steps):
        left, right = left.withColumn("l%d" % i, F.col("g") + i), right.withColumn("r%d" % i, F.col("g") * i)
        assert left.columns[-1] == "l%d" % i and right.columns[-1] == "r%d" % i
    joined = left.join(right, left.id == right.id)
    assert len(joined.columns) == 5 + 2 * steps
    picked = joined.select(left.g, right.g, left["l2"], right["r2"])
    assert picked.columns == ["g", "g", "l2", "r2"]
    assert rows(picked) == [(2, 5, 4, 10), (3, 5, 5, 10)]
    twice = left.alias("p").join(left.alias("q"), F.col("p.g") == F.col("q.g")).select("p.l1", "q.l2")
    assert twice.columns == ["l1", "l2"]
    assert rows(twice) == [(3, 4), (4, 5)]
    both = left.unionByName(right, allowMissingColumns=True)
    assert len(both.columns) == 3 + 2 * steps
    assert both.count() == 4
    both.createOrReplaceTempView("vc")
    assert rows(spark.sql("SELECT l1, r1 FROM vc")
                .dropDuplicates().na.fill(0)) == [(0, 5), (0, 6), (3, 0), (4, 0)]


def test_names_that_two_columns_have(two):
    a, b = two
    j = a.join(b, a.id == b.id)
    assert j.join(b, "id").columns == ["id", "g", "t", "id", "g", "g"]
    assert rows(b.join(j, "g", "right")) == [(2, None, 1, "x", 1, 5), (3, None, 1, "y", 1, 5)]
    assert rows(j.dropDuplicates(["g"])) == [(1, 2, "x", 1, 5), (1, 3, "y", 1, 5)]
    for left, right in ((j, a), (a, j)):
        with pytest.raises(AnalysisException, match="COLUMN_ALREADY_EXISTS.*`g`"):
            left.unionByName(right).columns
