"""From 8,192 rows on an expression is worked out on several cores. The answers and the first error are those of one."""
import re

import pytest
from pyspark.errors import PySparkException

ROWS = 20_000


@pytest.fixture
def names(spark):
    spark.range(ROWS).selectExpr("id", "if(id % 7 = 0, null, concat('Name ', id, ' (Ltd)  x', id % 13)) s").createOrReplaceTempView("names")
    return [None if i % 7 == 0 else f"Name {i} (Ltd)  x{i % 13}" for i in range(ROWS)]


def column(spark, what):
    return [r[0] for r in spark.sql(f"select {what} from names order by id").collect()]


def test_two_patterns_in_one_expression(spark, names):
    got = column(spark, r"regexp_replace(regexp_replace(s, '\\(.*?\\)', ''), '\\s+', ' ')")
    assert got == [s and re.sub(r"\s+", " ", re.sub(r"\(.*?\)", "", s)) for s in names]


def test_split_and_a_list_of_texts(spark, names):
    assert column(spark, r"split(s, '\\s+')[3] in ('x1', 'x12', '')") == [s and s.split()[3] in ("x1", "x12") for s in names]
    assert column(spark, "substr(s, 1, 6) in ('Name 1', null)") == [True if s and s[:6] == "Name 1" else None for s in names]
    assert column(spark, "s not in ('Name 1 (Ltd)  x1')") == [None if s is None else s != names[1] for s in names]


def test_the_first_row_that_fails_is_told(spark, names):
    with pytest.raises(PySparkException, match="'Name 15002 "):
        spark.sql("select cast(if(id > 15000, s, '1') as int) + length(regexp_replace(s, 'x', 'y')) from names order by id").collect()


def test_more_patterns_than_are_kept(spark):
    rows = spark.sql(f"select id, regexp_replace(concat('a', id % 50, 'b'), concat('a', id % 50), '-') r from range({ROWS})").collect()
    assert {r.r for r in rows} == {"-b"}
