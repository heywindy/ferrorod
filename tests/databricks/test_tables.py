"""Catalogs and temporary tables, after the manual of Databricks. Run with FERROROD_CATALOGS=dev."""
import pytest


def rows(spark, query): return [tuple(r) for r in spark.sql(query).collect()]


def refused(spark, query, start):
    with pytest.raises(Exception) as e: spark.sql(query).collect()
    assert str(e.value).startswith(start), str(e.value)


def test_a_table_in_another_catalog(spark):
    for s in ["CREATE SCHEMA dev.sales", "CREATE SCHEMA sales", "CREATE TABLE dev.sales.t AS SELECT 1 a, 'x' b", "CREATE TABLE sales.t AS SELECT 9 a", "INSERT INTO dev.sales.t VALUES (2, 'y')"]: spark.sql(s)
    assert rows(spark, "SELECT * FROM dev.sales.t ORDER BY a") == [(1, "x"), (2, "y")]
    # Only the catalog tells these two apart.
    assert rows(spark, "SELECT dev.sales.t.a, spark_catalog.sales.t.a FROM dev.sales.t CROSS JOIN spark_catalog.sales.t ORDER BY 1") == [(1, 9), (2, 9)]
    assert rows(spark, "SELECT sales.t.b FROM dev.sales.t ORDER BY 1") == [("x",), ("y",)]
    spark.sql("USE CATALOG dev")
    assert rows(spark, "SELECT current_catalog(), current_schema()") == [("dev", "default")]
    assert rows(spark, "SELECT count(*) FROM sales.t") == [(2,)] and rows(spark, "SELECT * FROM spark_catalog.sales.t") == [(9,)]
    spark.sql("CREATE VIEW sales.v AS SELECT a FROM sales.t")
    spark.sql("USE spark_catalog.default")
    assert rows(spark, "SELECT * FROM dev.sales.v ORDER BY a") == [(1,), (2,)]
    refused(spark, "CREATE TABLE dev.sales.t (a INT)", "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view `dev`.`sales`.`t`")
    refused(spark, "SELECT * FROM nobody.s.t", "[TABLE_OR_VIEW_NOT_FOUND] The table or view `nobody`.`s`.`t` cannot be found.")
    refused(spark, "CREATE SCHEMA nobody.s", "[NO_SUCH_CATALOG_EXCEPTION]")


def test_the_writer_and_the_catalog_of_a_session(spark):
    spark.sql("CREATE SCHEMA dev.w")
    spark.range(3).write.saveAsTable("dev.w.r")
    spark.range(2).write.insertInto("dev.w.r")
    assert spark.table("dev.w.r").count() == 5
    assert spark.catalog.tableExists("dev.w.r") and not spark.catalog.tableExists("dev.w.no")
    assert [(t.catalog, t.namespace, t.name) for t in spark.catalog.listTables("dev.w")] == [("dev", ["w"], "r")]


def test_a_temporary_table_goes_before_one_that_stays(spark):
    spark.sql("CREATE TABLE same AS SELECT 100 a")
    spark.sql("CREATE OR REPLACE TEMPORARY TABLE same AS SELECT 1 a")
    spark.sql("CREATE OR REPLACE TEMP TABLE same AS SELECT a + 1 a FROM same")
    assert rows(spark, "SELECT * FROM same") == [(2,)] and rows(spark, "SELECT * FROM default.same") == [(100,)]
    spark.sql("INSERT INTO same VALUES (3)")
    refused(spark, "DROP TABLE same", "[UNSUPPORTED_FEATURE]")
    spark.sql("DROP TEMP TABLE same")
    assert rows(spark, "SELECT * FROM same") == [(100,)]
    refused(spark, "DROP TEMP TABLE same", "[TABLE_OR_VIEW_NOT_FOUND]")


def test_a_temporary_table_can_be_changed(spark):
    spark.sql("CREATE TEMP TABLE n (id INT, name STRING)")
    for s in ["INSERT INTO n VALUES (1, 'x'), (2, 'y')", "UPDATE n SET name = 'z' WHERE id = 2", "DELETE FROM n WHERE id = 1",
              "MERGE INTO n USING (SELECT 2 id, 'm' name UNION ALL SELECT 3, 'k') s ON n.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"]: spark.sql(s)
    assert rows(spark, "SELECT * FROM n ORDER BY id") == [(2, "m"), (3, "k")]
    refused(spark, "CREATE TEMP VIEW n AS SELECT 1 a", "[TEMP_TABLE_OR_VIEW_ALREADY_EXISTS]")
    refused(spark, "ALTER TABLE n ADD COLUMN c INT", "[UNSUPPORTED_FEATURE]")
    refused(spark, "SELECT * FROM n VERSION AS OF 0", "[UNSUPPORTED_FEATURE]")
    spark.sql("DROP TEMP TABLE n")
