"""A DataFrame asked for its rows again after its table changed. With a JVM it reads what the table held when it was first asked. Each answer here is that of Spark 4.0.1 with Delta 4.0."""
import time
import pytest
from pyspark.sql import functions as F

OLD, NEW = [(1, 1), (2, 2)], [(1, 1), (2, 2), (3, 3)]
rows = lambda d: sorted(map(tuple, d.collect()))
MADE = {
    "table": lambda s, t: s.table(t), "sql": lambda s, t: s.sql(f"select k, v from {t}"), "filter": lambda s, t: s.table(t).filter("v > 0"), "order": lambda s, t: s.table(t).orderBy("k"),
    "group": lambda s, t: s.table(t).groupBy("k").agg(F.sum("v").alias("v")), "view": lambda s, t: (s.table(t).createOrReplaceTempView("again_v"), s.table("again_v"))[1],
    "text view": lambda s, t: (s.sql(f"create or replace temp view again_w as select * from {t}"), s.table("again_w"))[1]}


@pytest.fixture(params=["parquet", "delta"])
def table(spark, request):
    t = f"again_{request.param}"
    spark.sql(f"drop table if exists {t}")
    spark.createDataFrame(OLD, "k int, v int").coalesce(1).write.format(request.param).saveAsTable(t)
    yield t, request.param
    spark.sql(f"drop table if exists {t}")


def add(spark, t): spark.sql(f"insert into {t} values (3, 3)")


@pytest.mark.parametrize("made", MADE)
def test_rows_that_were_added_since(spark, table, made):
    d = MADE[made](spark, table[0])
    assert rows(d) == OLD
    add(spark, table[0])
    assert rows(d) == OLD and sorted(map(tuple, d.tail(5))) == OLD
    # These make a way of their own.
    assert d.count() == 3 and sorted(map(tuple, d.take(5))) == NEW and rows(d.select("k", "v")) == NEW and rows(MADE[made](spark, table[0])) == NEW
    assert rows(d) == OLD


@pytest.mark.parametrize("first", [lambda d: d.count(), lambda d: d.schema, lambda d: d.take(5), lambda d: d.select("k").collect()])
def test_who_was_not_asked_itself(spark, table, first):
    d = spark.table(table[0])
    first(d)
    add(spark, table[0])
    assert rows(d) == NEW


def test_one_above_and_one_below(spark, table):
    d = spark.table(table[0])
    e = d.filter("v > 0")
    e.collect()
    add(spark, table[0])
    assert rows(d) == NEW and rows(e) == OLD and rows(d.filter("v > 0")) == NEW


def test_rows_that_are_gone(spark, table):
    d = spark.table(table[0])
    d.collect()
    spark.createDataFrame([(9, 9)], "k int, v int").write.format(table[1]).mode("overwrite").saveAsTable(table[0])
    if table[1] == "delta": assert rows(d) == OLD
    else:
        # Spark says FAILED_READ_FILE.FILE_NOT_EXIST, unless a step on the way kept the rows.
        with pytest.raises(Exception): d.collect()
    assert rows(spark.table(table[0])) == [(9, 9)]


def test_rows_of_delta_that_changed(spark, table):
    if table[1] != "delta": pytest.skip("only Delta changes rows")
    for change in ("delete from {} where k = 1", "update {} set v = 5 where k = 2", "merge into {0} using (select 2 k, 8 v) x on {0}.k = x.k when matched then update set v = x.v"):
        d = spark.table(table[0])
        before = rows(d)
        spark.sql(change.format(table[0])).collect()
        assert rows(d) == before and rows(spark.table(table[0])) != before


# `spark.sql` works out the columns of a text, and who then asks for its rows gets what the text meant at that time.
TEXT = "select id, case when id > 1 then 'x' else 'y' end as k from again_t"


def test_a_text_keeps_the_views_that_it_was_made_over(spark):
    spark.range(3).createOrReplaceTempView("again_t")
    d = spark.sql(TEXT)
    spark.range(2).selectExpr("id * 10 as id").createOrReplaceTempView("again_t")
    assert rows(d) == [(0, "y"), (1, "y"), (2, "x")] and rows(spark.sql(TEXT)) == [(0, "y"), (10, "x")]
    d = spark.sql("select * from again_t")
    spark.range(2).selectExpr("'a' as other").createOrReplaceTempView("again_t")
    assert d.columns == ["id"] and rows(d) == [(0,), (10,)]
    spark.catalog.dropTempView("again_t")
    assert rows(d) == [(0,), (10,)]


def test_a_text_asked_under_other_settings(spark):
    text = "select hour(timestamp'2024-01-01 12:00:00Z') as h"
    zone = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        assert rows(spark.sql(text)) == [(12,)]
        d = spark.sql(text)
        spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
        assert rows(d) == [(21,)] and rows(spark.sql(text)) == [(21,)]
    finally: spark.conf.set("spark.sql.session.timeZone", zone)


def test_a_text_with_other_values_and_functions(spark):
    assert [rows(spark.sql("select :a + 1 as x", args={"a": a})) for a in (4, 5, 4)] == [[(5,)], [(6,)], [(5,)]]
    spark.udf.register("again_f", lambda x: x + 1, "int")
    assert rows(spark.sql("select again_f(1) as a")) == [(2,)]
    spark.udf.register("again_f", lambda x: x + 100, "int")
    assert rows(spark.sql("select again_f(1) as a")) == [(101,)]


def test_a_text_that_asks_for_the_time(spark):
    d = spark.sql("select current_timestamp() as a")
    first = rows(d)
    time.sleep(0.01)
    assert rows(d) > first


def test_an_item_that_names_some_of_those_before_it(spark):
    spark.sql("select 1 a, 2 b").createOrReplaceTempView("beside_it")
    assert spark.sql("select a + 1 x, b + 1 b, x + b y, y * x z, 7 w from beside_it").collect() == [(2, 3, 4, 8, 7)]
    assert spark.sql("select a + 1 x, x + 1 from beside_it").collect() == [(2, 3)]
    with pytest.raises(Exception, match="AMBIGUOUS_LATERAL_COLUMN_ALIAS"): spark.sql("select 5 x, 6 x, x + 1 y from beside_it").collect()
    # Arguments that are nearly the same stay different aggregates.
    assert spark.sql("select sum(a), sum(a + 0), sum(a + 1), sum(b), sum(a), max('p'), max('q') from beside_it").collect() == [(1, 1, 2, 2, 1, "p", "q")]
