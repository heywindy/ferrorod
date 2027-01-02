"""Python functions where some partitions have no rows left, as after `explode` of empty arrays. Spark calls nothing for those."""
from functools import reduce
from typing import Iterator

import pandas as pd
import pytest
from pyspark.sql.functions import pandas_udf, udf


def functions():
    # Made in here, so that they travel whole and not by the name of this file.
    def upper(x):
        return x.upper() if isinstance(x, str) else None

    def in_turns(parts: Iterator[pd.Series]) -> Iterator[pd.Series]:
        for p in parts:
            yield p.map(upper)

    return {
        "rows": udf(upper, "string"),
        "arrow": udf(upper, "string", useArrow=True),
        "series": pandas_udf(lambda c: c.map(upper), "string"),
        "batches": pandas_udf(in_turns, "string"),
    }


FUNCTIONS = ["rows", "arrow", "series", "batches"]
PARTS = {
    "the last": [['["a","b"]'], ["[]"]],
    "the last is null": [['["a","b"]'], [None]],
    "the first": [[None], ['["a","b"]']],
    "between": [['["a"]'], ["[]"], ['["b"]']],
    "most": [[None]] * 4 + [['["a","b"]']] + [[None], ["[]"]] * 3,
}


def exploded(spark, function, parts):
    # Each part of a UNION has partitions of its own.
    tables = [spark.createDataFrame([(j,) for j in p], "j string") for p in parts]
    reduce(lambda a, b: a.unionAll(b), tables).createOrReplaceTempView("texts")
    spark.udf.register("up", functions()[function])
    return "SELECT up(e) AS x FROM (SELECT explode(from_json(j, 'array<string>')) AS e FROM texts)"


@pytest.mark.parametrize("function", FUNCTIONS)
@pytest.mark.parametrize("empty", PARTS)
def test_after_explode(spark, function, empty):
    assert [r.x for r in spark.sql(exploded(spark, function, PARTS[empty])).collect()] == ["A", "B"]


@pytest.mark.parametrize("function", FUNCTIONS)
def test_no_rows_at_all(spark, function):
    assert spark.sql(exploded(spark, function, [["[]"], [None]])).collect() == []


@pytest.mark.parametrize("function", FUNCTIONS)
def test_many_rows_before_the_empty_ones(spark, function):
    query = exploded(spark, function, [['["a%d","b"]' % i for i in range(3000)], ["[]"] * 3000, [None]])
    assert tuple(spark.sql(f"SELECT count(*), count(DISTINCT x), max(x) FROM ({query})").collect()[0]) == (6000, 3001, "B")
