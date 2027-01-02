"""`DeltaTable` of the package delta-spark, and the properties of a table. The answers are those of Spark 4.0.1 with Delta 4.0.0."""
import pytest
from pyspark.sql import functions as F

tables = pytest.importorskip("delta.tables", reason="delta-spark is not installed: pip install --no-deps delta-spark==4.0.0")

# PySpark itself asks pandas in an old way for the answer of such a command.
pytestmark = pytest.mark.filterwarnings("ignore:The copy keyword is deprecated")


@pytest.fixture
def items(spark):
    spark.sql("DROP TABLE IF EXISTS items")
    spark.sql("CREATE TABLE items (id INT, v STRING) USING delta")
    spark.sql("INSERT INTO items VALUES (1, 'a'), (2, 'b')")
    yield tables.DeltaTable.forName(spark, "items")
    spark.sql("DROP TABLE IF EXISTS items")


def rows(df):
    return sorted(tuple(r) for r in df.collect())


def test_merge(spark, items):
    news = spark.createDataFrame([(2, "B"), (3, "c")], "id int, v string")
    (items.alias("t").merge(news.alias("s"), "t.id = s.id")
     .whenMatchedUpdate(set={"v": F.concat("t.v", "s.v")}).whenNotMatchedInsertAll().execute())
    assert rows(spark.table("items")) == [(1, "a"), (2, "bB"), (3, "c")]
    items.alias("t").merge(news.alias("s"), "t.id = s.id").whenMatchedDelete("s.v = 'B'").whenNotMatchedBySourceUpdate(set={"v": "'old'"}).execute()
    assert rows(spark.table("items")) == [(1, "old"), (3, "c")]


def test_delete_update_and_history(spark, items):
    items.update("id = 1", {"v": F.lit("x")})
    items.delete(F.col("id") == 2)
    assert rows(spark.table("items")) == [(1, "x")]
    assert [r.operation for r in items.history().collect()] == ["DELETE", "UPDATE", "WRITE", "CREATE TABLE"]
    assert items.history(1).count() == 1
    d = items.detail().first()
    assert (d.format, d.minReaderVersion, d.minWriterVersion) == ("delta", 1, 2)


def test_builder(spark):
    spark.sql("DROP TABLE IF EXISTS made")
    make = lambda: tables.DeltaTable.createIfNotExists(spark).tableName("made").addColumn("id", "INT", nullable=False).addColumn("v", "STRING", comment="c").property("k", "x")
    make().execute()
    made = make().execute()
    assert [(f.name, f.nullable) for f in made.toDF().schema] == [("id", False), ("v", True)]
    assert dict(rows(spark.sql("SHOW TBLPROPERTIES made")))["k"] == "x"
    spark.sql("DROP TABLE made")


def test_only_appends(spark):
    spark.sql("DROP TABLE IF EXISTS log")
    spark.sql("CREATE TABLE log (id INT) USING delta TBLPROPERTIES ('delta.appendOnly' = 'true')")
    spark.sql("INSERT INTO log VALUES (1)")
    with pytest.raises(Exception, match="DELTA_CANNOT_MODIFY_APPEND_ONLY"):
        spark.sql("DELETE FROM log WHERE id = 1").collect()
    assert rows(spark.table("log")) == [(1,)]
    spark.sql("DROP TABLE log")


def test_properties_and_features(spark):
    shown = lambda: dict(rows(spark.sql("SHOW TBLPROPERTIES p")))
    spark.sql("DROP TABLE IF EXISTS p")
    spark.sql("CREATE TABLE p (id INT, v STRING) USING delta TBLPROPERTIES ('delta.dataSkippingStatsColumns' = 'id')")
    assert shown() == {"delta.dataSkippingStatsColumns": "id", "delta.minReaderVersion": "1", "delta.minWriterVersion": "2"}
    spark.sql("ALTER TABLE p SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
    assert shown() == {"delta.dataSkippingStatsColumns": "id", "delta.enableChangeDataFeed": "true", "delta.minReaderVersion": "1", "delta.minWriterVersion": "7",
                       **{"delta.feature." + f: "supported" for f in ("appendOnly", "invariants", "changeDataFeed")}}
    spark.sql("DROP TABLE p")
