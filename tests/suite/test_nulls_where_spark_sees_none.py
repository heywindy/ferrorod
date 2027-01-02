"""Spark says of `array(1, 2)[v]` that it is never NULL, also where `v` is. It then reads what happens to stand there: the value of another row, or an index of -1.
Here it is NULL under the schema of Spark, and the report of FERROROD_TIES tells it."""
import os
import re

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
COLUMNS = ["i", "s", "d", "dt", "ts", "b", "y", "a", "m", "c", "l"]
SOURCE = """SELECT * FROM VALUES (1, CAST(NULL AS INT), CAST(NULL AS STRING), CAST(NULL AS DOUBLE), CAST(NULL AS DATE), CAST(NULL AS TIMESTAMP), CAST(NULL AS BOOLEAN),
 CAST(NULL AS BINARY), CAST(NULL AS ARRAY<INT>), CAST(NULL AS MAP<STRING, INT>), CAST(NULL AS DECIMAL(5, 2)), CAST(NULL AS BIGINT)) AS (k, i, s, d, dt, ts, b, y, a, m, c, l)"""


@pytest.mark.parametrize("what", ["element_at(array(1, 2), v)", "array(1, 2)[v]", "element_at(array('a', 'b'), v)"])
def test_an_index_that_is_null_gives_null(spark, what):
    d = spark.sql(f"SELECT {what} r FROM VALUES (1, CAST(NULL AS INT)), (2, 1) AS (k, v) ORDER BY k")
    assert not d.schema["r"].nullable
    first, second = d.collect()
    assert first.r is None and second.r is not None
    assert d.filter("r IS NULL").count() == 1


def test_inside_of_other_values(spark):
    d = spark.sql("SELECT array(element_at(array(1, 2), v)) a, named_struct('x', array(3, 4)[v]) b, map('k', array(5, 6)[v]) m FROM VALUES (CAST(NULL AS INT)) AS (v)")
    assert d.collect() == [([None], (None,), {"k": None})]


@pytest.mark.parametrize("what", ["grouping(i)", "grouping_id(i)", "grouping_id()"])
def test_grouping_without_sets(spark, what):
    with pytest.raises(Exception, match="UNSUPPORTED_GROUPING_EXPRESSION"):
        spark.sql(f"SELECT {what} FROM ({SOURCE})").collect()


def test_no_function_fails_inside_for_a_null(spark):
    """Every function with one argument and with two, of which one is NULL: an error of the question is fine, one of the engine is not."""
    spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW nulls_of_all AS {SOURCE}")
    with open(os.path.join(HERE, "..", "function_names.txt")) as f: listed = f.read().split()
    names = [n for n in listed if re.fullmatch(r"[a-z_0-9]+", n)]
    assert len(names) > 300
    wrong, answered = [], 0
    for f in names:
        if f in ("java_method", "reflect", "sleep"): continue
        for args in COLUMNS + [f"{x}, 1" for x in COLUMNS] + [f"array(1, 2), {x}" for x in COLUMNS]:
            try: spark.sql(f"SELECT {f}({args}) r FROM nulls_of_all").collect(); answered += 1
            except Exception as e:
                if "Arrow: " in str(e): wrong.append(f"{f}({args})")
    assert not wrong
    assert answered > 1000
