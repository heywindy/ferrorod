"""What a DataFrame knows of the files that it reads. The answers are those of Spark 4.0.1 with a JVM."""
import os
import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F


@pytest.fixture
def folder(tmp_path):
    (tmp_path / "a.json").write_text('{"a":1,"b":"x"}\n{"a":2,"b":"y"}\n')
    (tmp_path / "b b.json").write_text('{"a":3,"b":"z"}\n')
    return str(tmp_path)


def rows(df):
    return sorted(tuple(r) for r in df.collect())


def test_the_hidden_column(spark, folder):
    df, NAME = spark.read.json(folder), F.col("_metadata.file_name")
    assert df.columns == ["a", "b"]
    assert rows(df.select("a", NAME)) == [(1, "a.json"), (2, "a.json"), (3, "b%20b.json")]
    assert rows(df.withColumn("f", NAME).where("a > 1").select("f")) == [("a.json",), ("b%20b.json",)]
    assert rows(df.where(NAME == "a.json")) == [(1, "x"), (2, "y")]
    assert rows(df.groupBy(NAME.alias("f")).agg(F.max("a"))) == [("a.json", 2), ("b%20b.json", 3)]
    assert rows(df.select("*", NAME))[2] == (3, "z", "b%20b.json")
    assert rows(df.select("a").select("_metadata.file_size")) == [(16,), (32,), (32,)]
    assert df.select("_metadata.*").columns == ["file_path", "file_name", "file_size", "file_block_start", "file_block_length", "file_modification_time"]
    assert df.select("_metadata.file_modification_time").collect()[0][0].timestamp() > 0


def test_it_is_not_there_after_a_union(spark, folder):
    df = spark.read.json(folder)
    with pytest.raises(AnalysisException, match="_metadata"):
        df.union(df).select("_metadata.file_name").collect()


def test_names_of_files(spark, folder):
    df = spark.read.json(folder)
    root = "file://" + folder
    assert sorted(df.inputFiles()) == [root + "/a.json", root + "/b%20b.json"]
    assert spark.createDataFrame([(1,)], "a int").inputFiles() == []
    assert rows(df.select("a", F.input_file_name().alias("f")))[0] == (1, root + "/a.json")
    assert df.select(F.input_file_name()).columns == ["input_file_name()"]


def test_overwriting_what_is_read(spark, tmp_path):
    # Spark fails too, but only after it has deleted the files.
    p = str(tmp_path / "w")
    spark.range(3).write.parquet(p)
    with pytest.raises(Exception):
        spark.read.parquet(p).write.mode("overwrite").parquet(p)


def test_fields_that_are_always_null(spark, tmp_path):
    p = str(tmp_path / "n.json")
    with open(p, "w") as f: f.write('{"a":1,"b":null,"c":[],"d":{"x":null}}\n')
    assert spark.read.json(p).columns == ["a", "b", "c", "d"]
    assert spark.read.option("dropFieldIfAllNull", True).json(p).columns == ["a"]


def test_rows_with_their_number(spark):
    df = spark.createDataFrame([("a",), ("b",)], "v string")
    assert df.rdd.zipWithIndex().map(lambda x: (x[0].v, x[1])).collect() == [("a", 0), ("b", 1)]
