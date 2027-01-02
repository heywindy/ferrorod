"""What a table of Delta refuses: CHECK, NOT NULL and the place that a write says it replaces."""
import pytest


@pytest.fixture
def goods(spark):
    spark.sql("DROP TABLE IF EXISTS goods")
    spark.sql("CREATE TABLE goods (id INT NOT NULL, st STRING) USING delta")
    spark.sql("INSERT INTO goods VALUES (1, 'a')")
    spark.sql("ALTER TABLE goods ADD CONSTRAINT known CHECK (st IN ('a', 'b'))")
    yield "goods"
    spark.sql("DROP TABLE IF EXISTS goods")


def rows(df):
    return sorted(tuple(r) for r in df.collect())


def refused(spark, sql, says):
    with pytest.raises(Exception, match=says):
        spark.sql(sql).collect()


def test_a_row_that_breaks_a_check(spark, goods):
    refused(spark, "INSERT INTO goods VALUES (2, 'z')", r"CHECK constraint known \(st IN \('a', 'b'\)\) violated by row with values:\n - st : z")
    refused(spark, "INSERT INTO goods VALUES (2, NULL)", "CHECK constraint known")
    refused(spark, "UPDATE goods SET st = 'z'", "CHECK constraint known")
    refused(spark, "MERGE INTO goods t USING (SELECT 1 AS id, 'z' AS st) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *", "CHECK constraint known")
    with pytest.raises(Exception, match="CHECK constraint known"):
        spark.createDataFrame([(3, "z")], "id int, st string").write.mode("append").format("delta").saveAsTable(goods)
    spark.sql("INSERT INTO goods VALUES (2, 'b')")
    assert rows(spark.table(goods)) == [(1, "a"), (2, "b")]


def test_adding_and_dropping(spark, goods):
    refused(spark, "ALTER TABLE goods ADD CONSTRAINT known CHECK (id > 0)", "DELTA_CONSTRAINT_ALREADY_EXISTS")
    refused(spark, "ALTER TABLE goods ADD CONSTRAINT big CHECK (id > 5)", "DELTA_NEW_CHECK_CONSTRAINT_VIOLATION")
    refused(spark, "ALTER TABLE goods DROP CONSTRAINT nope", "DELTA_CONSTRAINT_DOES_NOT_EXIST")
    assert dict(rows(spark.sql("SHOW TBLPROPERTIES goods")))["delta.constraints.known"] == "st IN ( 'a' , 'b' )"
    spark.sql("ALTER TABLE goods DROP CONSTRAINT known")
    spark.sql("ALTER TABLE goods ALTER COLUMN id DROP NOT NULL")
    spark.sql("INSERT INTO goods VALUES (NULL, 'z')")
    assert spark.table(goods).count() == 2


def test_replace_where(spark):
    spark.sql("DROP TABLE IF EXISTS places")
    spark.sql("CREATE TABLE places (id INT, k STRING) USING delta")
    spark.sql("INSERT INTO places VALUES (1, 'a'), (2, 'b')")
    write = lambda data: (spark.createDataFrame(data, "id int, k string").write.format("delta").mode("overwrite")
                          .option("replaceWhere", "k = 'a'").saveAsTable("places"))
    write([(7, "a")])
    assert rows(spark.table("places")) == [(2, "b"), (7, "a")]
    with pytest.raises(Exception, match="DELTA_REPLACE_WHERE_MISMATCH"):
        write([(8, "c")])
    assert rows(spark.table("places")) == [(2, "b"), (7, "a")]
    spark.sql("DROP TABLE places")


def test_vacuum_keeps_the_rows(spark, goods):
    assert spark.sql("VACUUM goods").first()[0].endswith("/goods")
    assert spark.table(goods).count() == 1
