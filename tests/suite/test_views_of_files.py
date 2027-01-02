"""A view of files while somebody writes elsewhere. In Spark 4.0.1 each of these views has the same rows after the write as before.
Also where it is the same place, in another spelling or above or below it: a view keeps the files that it found."""
import os

import pytest
from pyspark.sql import functions as F


@pytest.fixture
def at(spark, tmp_path):
    spark.range(3).write.parquet(f"{tmp_path}/Own")
    spark.range(7).write.parquet(f"{tmp_path}/p/k=1")
    spark.range(3).write.parquet(f"{tmp_path}/h\u00e0ng")
    os.symlink(f"{tmp_path}/Own", f"{tmp_path}/link")
    os.symlink(tmp_path, f"{tmp_path}-up")
    spark.read.parquet(f"{tmp_path}/Own").createOrReplaceTempView("base")
    yield str(tmp_path)
    os.remove(f"{tmp_path}-up")


def seen(spark, view, to, mode="append"):
    view.createOrReplaceTempView("seen")
    before = spark.table("seen").count()
    spark.range(10).write.mode(mode).parquet(to)
    assert spark.table("seen").count() == before


@pytest.mark.parametrize("read, to", [
    ("{at}/Own", "{at}/other"), ("{at}/Own", "{at}/Own2"), ("{at}/p/k=1", "{at}/p/k=2"), ("{at}-up/Own", "{at}/new"), ("file:{at}/Own", "file://{at}/x"), ("{at}/p/k=*", "{at}/new"),
    ("{at}/Own", "{at}/\u0111\u01a1n"), ("{at}/h\u00e0ng", "{at}/\u0111\u01a1n"), ("{at}/link", "{at}/other")])
def test_another_place(spark, at, read, to): seen(spark, spark.read.parquet(read.format(at=at)), to.format(at=at))


@pytest.mark.parametrize("read, to", [
    ("{at}/Own", "{at}/Own"), ("{at}/p", "{at}/p/k=2"), ("{at}/p/k=1", "{at}/p"), ("{at}/Own", "{at}/link"), ("{at}/link", "{at}/Own"), ("{at}-up/Own", "{at}/Own"), ("file://{at}/Own", "{at}/Own"),
    ("{at}//Own/", "{at}/./Own"), ("{at}/p/../Own", "{at}/Own"), ("{at}/O*", "{at}/Own"), ("{at}/h\u00e0ng", "{at}/h\u00e0ng")])
def test_the_same_place(spark, at, read, to): seen(spark, spark.read.parquet(read.format(at=at)), to.format(at=at))


def test_what_the_disk_takes_for_the_same(spark, at):
    for read, to in (("Own", "own"), ("h\u00e0ng", "ha\u0300ng")):
        seen(spark, spark.read.parquet(f"{at}/{read}"), f"{at}/{to}")


def test_a_relative_path(spark, at):
    for to in ("z", "Own"): seen(spark, spark.read.parquet(os.path.relpath(f"{at}/Own")), f"{at}/{to}")


def test_two_places(spark, at):
    read = lambda: spark.read.parquet(f"{at}/Own", f"{at}/p/k=1")
    seen(spark, read(), f"{at}/z")
    seen(spark, read(), f"{at}/p/k=1")


def test_what_reads_other_views(spark, at):
    made = [lambda: spark.sql("select * from base"), lambda: spark.table("base").where("id > 0"), lambda: spark.table("base").join(spark.read.parquet(f"{at}/p/k=1"), "id"),
            lambda: spark.sql(f"select id / 2 as half from parquet.`{at}/Own`"), lambda: spark.sql("with w as (select id from base) select * from w union all select * from w")]
    for m in made: seen(spark, m(), f"{at}/z")
    for m in made: seen(spark, m(), f"{at}/Own"); spark.read.parquet(f"{at}/Own").createOrReplaceTempView("base")


def test_a_query_in_an_expression(spark, at):
    seen(spark, spark.range(2).where(F.expr(f"id in (select id from parquet.`{at}/Own`)")), f"{at}/z")


def test_files_behind_links(spark, at):
    os.makedirs(f"{at}/links")
    for f in os.listdir(f"{at}/Own"):
        if f.endswith(".parquet"): os.symlink(f"{at}/Own/{f}", f"{at}/links/{f}")
    assert spark.read.parquet(f"{at}/links").count() == spark.read.parquet(f"{at}/link").count() == 3
