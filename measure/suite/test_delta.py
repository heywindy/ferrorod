import pytest

@pytest.fixture
def table(spark):
    spark.sql("DROP TABLE IF EXISTS items")
    spark.sql("CREATE TABLE items (id INT, name STRING) USING delta")
    spark.sql("INSERT INTO items VALUES (1, 'one'), (2, 'two')")
    yield "items"
    spark.sql("DROP TABLE items")

def rows(spark, q): return [tuple(r) for r in spark.sql(q).collect()]

def test_merge(spark, table):
    spark.createDataFrame([(2, "TWO"), (3, "three")], "id int, name string").createOrReplaceTempView("news")
    spark.sql("MERGE INTO items t USING news s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    assert rows(spark, "SELECT * FROM items ORDER BY id") == [(1, "one"), (2, "TWO"), (3, "three")]
    assert rows(spark, "SELECT count(*) FROM items VERSION AS OF 1") == [(2,)]

def test_update_delete(spark, table):
    spark.sql("UPDATE items SET name = 'x' WHERE id = 1"); spark.sql("DELETE FROM items WHERE id = 2")
    assert rows(spark, "SELECT * FROM items") == [(1, "x")]

def test_folder(spark, tmp_path):
    p = str(tmp_path / "t")
    spark.range(3).write.format("delta").save(p); spark.range(3, 5).write.format("delta").mode("append").save(p)
    assert spark.read.format("delta").load(p).count() == 5
    assert spark.read.format("delta").option("versionAsOf", 0).load(p).count() == 3
