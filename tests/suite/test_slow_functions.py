"""Slow Python functions over many rows are worked out by several processes. The answers have to be those of one process for a
partition, which is what Spark has, also when a function remembers what it saw. That there are several is for tests/together.py to see.
"""
import os
import sys

import pandas as pd
import pytest
from pyspark import cloudpickle
from pyspark.sql import functions as F

# The processes cannot import this file.
cloudpickle.register_pickle_by_value(sys.modules[__name__])
ROWS = 60000


def slow(): sum(range(12000000))


@pytest.fixture(scope="module")
def one(spark): return spark.range(ROWS).repartition(1)


def totals(d): return tuple(d.agg(F.min("a"), F.max("a"), F.sum("a"), F.count("a"), F.countDistinct("a")).collect()[0])


def test_a_function_of_the_rows_alone(one):
    def minus(x): slow(); return -x
    want = (1 - ROWS, 0, -ROWS * (ROWS - 1) // 2, ROWS, ROWS)
    for _ in range(2): assert totals(one.select(F.pandas_udf(minus, "bigint")("id").alias("a"))) == want

    def frames(it):
        for b in it: slow(); yield b.assign(a=-b.id)[["a"]]
    assert totals(one.mapInPandas(frames, "a bigint")) == want

    def row(v): sum(range(1000)); return -v
    assert totals(one.select(F.udf(row, "bigint")("id").alias("a"))) == want


def test_a_function_that_remembers(one):
    seen = [0]

    def count(x): slow(); seen[0] += len(x); return x * 0 + seen[0]
    for _ in range(2): assert totals(one.select(F.pandas_udf(count, "bigint")("id").alias("a"))) == (10000, ROWS, 10000 * 10000 * 21, ROWS, 6)

    def row(v): sum(range(1000)); seen[0] += 1; return seen[0]
    assert totals(one.select(F.udf(row, "bigint")("id").alias("a"))) == (1, ROWS, ROWS * (ROWS + 1) // 2, ROWS, ROWS)

    def last(it):
        n = 0
        for b in it: slow(); n += len(b)
        yield pd.DataFrame({"a": [n]})
    assert totals(one.mapInPandas(last, "a bigint")) == (ROWS, ROWS, ROWS, 1, 1)


def test_groups(spark):
    def of(p): slow(); return pd.DataFrame({"g": [p.g.iloc[0]], "a": [p.id.sum()]})
    d = spark.range(ROWS).withColumn("g", F.col("id") % 40).groupBy("g").applyInPandas(of, "g bigint, a bigint")
    assert [tuple(r) for r in d.orderBy("g").collect()] == [(g, sum(range(g, ROWS, 40))) for g in range(40)]


def test_what_a_function_raises_and_prints(one):
    def bad(x):
        slow(); print("not an answer", flush=True)
        if (x == ROWS - 1).any(): raise ValueError("the last row")
        return x
    with pytest.raises(Exception, match="ValueError: the last row"): one.select(F.pandas_udf(bad, "bigint")("id").alias("a")).collect()

    def gone(x):
        slow()
        if (x == ROWS - 1).any(): os._exit(3)
        return x
    with pytest.raises(Exception, match="ended its process"): one.select(F.pandas_udf(gone, "bigint")("id").alias("a")).collect()
    # The next function has a new process.
    assert totals(one.select(F.pandas_udf(lambda x: x, "bigint")("id").alias("a")))[3] == ROWS
