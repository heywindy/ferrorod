"""`raise_error` as a guard in an aggregation: whether it stops the program, read or not, below views, joins and LIMIT. Answers of Spark 4.0.1."""
import json
import pathlib

import pytest
from pyspark.errors import PySparkException

KEPT = json.loads((pathlib.Path(__file__).parent / "guards.json").read_text())
ONE = "select case when count(*) < 100 then raise_error('too few') else max(id) end c, count(*) n from t"


def answer(spark, sql):
    try:
        return str([tuple(map(str, r)) for r in spark.sql(sql).collect()])
    except PySparkException as e:
        assert "USER_RAISED_EXCEPTION" in str(e)
        return "STOPS"


def differing(spark, rows, cut=None):
    out = []
    for _, sql, want in rows:
        got = answer(spark, sql)
        if got != "STOPS" and cut:
            got = str(eval(got)[:cut])
        if got != want:
            out.append((sql, want, got))
    return out


@pytest.fixture
def tables(spark):
    spark.sql("select id, id % 5 g, if(id % 7 = 0, null, id) v, cast(null as bigint) z from range(40)").localCheckpoint().createOrReplaceTempView("t")
    spark.sql("select * from t where id < 0").createOrReplaceTempView("none")
    return spark


@pytest.mark.parametrize("name", sorted({r[0] for r in KEPT["guards"]}))
def test_a_guard_below_views(tables, name):
    rows = [r for r in KEPT["guards"] if r[0] == name]
    tables.sql(rows[0][1]).createOrReplaceTempView("v1")
    tables.sql("select c, n, m + 1 m from v1").createOrReplaceTempView("v2")
    tables.sql("select n, c from v2 where n > 0").createOrReplaceTempView("v3")
    assert differing(tables, rows) == []


def test_a_guard_beside_joins(tables):
    tables.sql("select id, g from t").localCheckpoint().createOrReplaceTempView("t")
    tables.sql("select * from t where id < 0").localCheckpoint().createOrReplaceTempView("none")
    tables.sql("select 40L n, 7L k union all select 41L, 8L").localCheckpoint().createOrReplaceTempView("two")
    tables.sql(ONE).createOrReplaceTempView("one")
    tables.sql("select g, case when g = 3 then raise_error('too bad') else g end c, count(*) n from t group by g").createOrReplaceTempView("some")
    tables.sql("select id, case when id = 39 then raise_error('too bad') else id end c from t").createOrReplaceTempView("rows")
    assert differing(tables, KEPT["joins"], 3) == []


def test_a_guard_and_a_checkpoint(tables):
    kept = tables.sql(ONE)
    with pytest.raises(PySparkException, match="USER_RAISED_EXCEPTION"):
        kept.localCheckpoint()
    assert kept.select("n").localCheckpoint().collect() == [(40,)]


def test_a_guard_in_a_subquery_a_window_and_a_join(spark):
    keep = lambda name, sql: spark.sql(sql).localCheckpoint().createOrReplaceTempView(name)
    keep("s", "select id, date_add(date'2024-01-01', cast(id % 4 as int)) d, id % 5 g, id % 3 = 0 f, id % 2 = 0 e, cast(null as boolean) u from range(40)")
    keep("s0", "select * from s where id < 0")
    keep("good", "select d, '2024-01-01 00:00:00' t from s")
    keep("bad", "select d, if(d = date'2024-01-04', 'x', '2024-01-01 00:00:00') t from s")
    keep("empty", "select * from good where d is null")
    assert differing(spark, KEPT["guards3"], 3) == []


def test_a_guard_that_is_read_under_a_condition(spark):
    """Aggregates and sorts need the column of every row, also where the expression passes it by."""
    spark.sql("select id, id % 5 g, id % 3 = 0 f, id % 2 = 0 e from range(40)").localCheckpoint().createOrReplaceTempView("s")
    spark.sql("select * from s where id < 0").createOrReplaceTempView("s0")
    made = {
        "one": "select case when count(*) < 100 then raise_error('too few') else max(id) end c, count(*) k from s",
        "grp": "select g k, case when g = 3 then raise_error('too odd') else max(id) end c from s group by g",
        "win": "select id k, case when g = 3 and count_if(f) over (partition by g) > 0 then raise_error('too many') else id end c from s",
        "row": "select id k, case when g = 3 then raise_error('too bad') else id end c from s",
    }
    for name, sql in made.items():
        spark.sql(sql).createOrReplaceTempView(name)
        spark.sql(f"select k, c from {name}").createOrReplaceTempView(name + "2")
    assert differing(spark, KEPT["guards4"], 3) == []
