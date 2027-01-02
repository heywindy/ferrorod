"""What is drawn after a sort depends on the partitions that the sort leaves."""
import pytest
from pyspark.sql import functions as F


def drawn(d): return [round(r[0], 6) for r in d.select(F.rand(1)).limit(3).collect()]


def test_a_sort_brings_all_rows_into_one_partition(spark):
    assert drawn(spark.range(0, 40, 1, 3).orderBy(F.desc("id"))) == [0.636379, 0.599385, 0.134843]
    d = spark.createDataFrame([(3,), (1,), (2,)], "id long")
    assert drawn(d.orderBy("id")) == [0.636379, 0.599385, 0.134843]


def test_a_sort_that_spark_leaves_away_is_not_guessed(spark):
    # The rows of range() are in partitions by their order already, and each of those draws from its own start.
    d = spark.range(0, 40, 1, 3)
    for sorted_again in (d.orderBy("id"), d.withColumnRenamed("id", "z").orderBy("z"), d.distinct().orderBy("id")):
        with pytest.raises(Exception, match="depends on the partitions"): sorted_again.select(F.rand(1)).collect()
