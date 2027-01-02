"""Python functions that are called with the names of their parameters."""
import pandas as pd
import pytest
from pyspark.sql import functions as F

ROWS = [3, 5000]  # Many rows go other ways: each different row once, and several processes.
TABLE = {"a": 1}


def frame(spark, n):
    return spark.range(n, numPartitions=2).selectExpr("int(id) % 7 a", "int(id) % 11 b", "concat('t', id % 5) c")


def tens(n):
    return [(i % 7 * 10 + i % 11,) for i in range(n)]


def functions():
    # Made here, so that they are sent with their code.
    def pure(x, y): return x * 10 + y
    def looks(x, y): return x * 10 * TABLE["a"] + y
    def series(x: pd.Series, y: pd.Series) -> pd.Series: return x * 10 + y
    return {"pure": F.udf(pure, "int"), "looks": F.udf(looks, "int"), "arrow": F.udf(pure, "int", useArrow=True), "pandas": F.pandas_udf(series, "int")}


@pytest.mark.parametrize("n", ROWS)
@pytest.mark.parametrize("name", ["pure", "looks", "arrow", "pandas"])
def test_order_of_names_does_not_matter(spark, name, n):
    f, d = functions()[name], frame(spark, n)
    want = tens(n)
    assert [tuple(r) for r in d.select(f(y=F.col("b"), x=F.col("a"))).collect()] == want
    assert [tuple(r) for r in d.select(f(F.col("a"), y=F.col("b"))).collect()] == want


@pytest.mark.parametrize("n", ROWS)
def test_map_of_one_named_column(spark, n):
    def low(v): return v.upper()
    def go(s: pd.Series) -> pd.Series: return s.map(low)
    f = F.pandas_udf(go, "string")
    assert [r[0] for r in frame(spark, n).select(f(s=F.col("c"))).collect()] == ["T%d" % (i % 5) for i in range(n)]


@pytest.mark.parametrize("n", ROWS)
def test_defaults_and_a_name_in_the_middle(spark, n):
    def f(x, y=100, z=1000): return x + y + z
    f = F.udf(f, "int")
    got = frame(spark, n).select(f("a", z=F.lit(5)), f(z=F.col("b"), x=F.col("a"))).collect()
    assert [tuple(r) for r in got] == [(i % 7 + 105, i % 7 + 100 + i % 11) for i in range(n)]


@pytest.mark.parametrize("n", ROWS)
def test_aggregate(spark, n):
    def f(v: pd.Series, w: pd.Series) -> float: return float(v.sum() - w.sum())
    f = F.pandas_udf(f, "double")
    got = frame(spark, n).groupBy("c").agg(f(w=F.col("b"), v=F.col("a")).alias("r")).orderBy("c").collect()
    want = {}
    for i in range(n): want["t%d" % (i % 5)] = want.get("t%d" % (i % 5), 0.0) + i % 7 - i % 11
    assert [tuple(r) for r in got] == sorted(want.items())


@pytest.mark.parametrize("n", ROWS)
def test_from_sql(spark, n):
    all_of = functions()
    spark.udf.register("named_pure", all_of["pure"])
    spark.udf.register("named_pandas", all_of["pandas"])
    frame(spark, n).createOrReplaceTempView("named_rows")
    got = spark.sql("SELECT named_pure(y => b, x => a), named_pandas(a, y => b) FROM named_rows").collect()
    assert [tuple(r) for r in got] == [(v, v) for (v,) in tens(n)]


def test_keyword_only(spark):
    def f(*, left, right): return left - right
    f = F.udf(f, "int")
    assert spark.range(1).select(f(right=F.lit(1), left=F.lit(9))).first()[0] == 8


def test_wrong_name(spark):
    f = functions()["pure"]
    with pytest.raises(Exception, match="unexpected keyword argument 'q'"):
        spark.range(1).select(f(F.lit(1), q=F.lit(2))).collect()
