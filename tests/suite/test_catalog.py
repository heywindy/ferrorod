"""Schemas and tables with the name of the catalog, and what is said about them. The answers are those of Spark 4.0.1."""
import json

import pytest


def rows(spark, text):
    return [tuple(r) for r in spark.sql(text).collect()]


@pytest.fixture
def schema(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS spark_catalog.x1")
    yield "spark_catalog.x1"
    spark.sql("USE spark_catalog.default")
    spark.sql("DROP SCHEMA IF EXISTS spark_catalog.x1 CASCADE")


def test_the_catalog_before_a_schema(spark, schema):
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")
    spark.sql(f"CREATE TABLE {schema}.t(a int) USING parquet")
    spark.sql(f"INSERT INTO {schema}.t VALUES (1)")
    assert rows(spark, f"SELECT * FROM {schema}.t") == [(1,)]
    assert ("x1", "t", False) in rows(spark, f"SHOW TABLES IN {schema}")
    assert rows(spark, "SHOW SCHEMAS IN spark_catalog LIKE 'x*'") == [("x1",)]
    assert rows(spark, f"DESCRIBE SCHEMA {schema}")[:4] == [
        ("Catalog Name", "spark_catalog"), ("Namespace Name", "x1"), ("Comment", ""), ("Location", "file:/tmp/ferrorod-suite/x1.db")]


def test_where_the_session_is(spark, schema):
    spark.sql("CREATE OR REPLACE TEMP VIEW here AS SELECT current_schema() c")
    assert rows(spark, "SELECT * FROM here") == [("default",)]
    spark.sql(f"USE {schema}")
    assert rows(spark, "SELECT current_schema(), current_database(), current_catalog()") == [("x1", "x1", "spark_catalog")]
    assert rows(spark, "SELECT * FROM here") == [("x1",)]


def test_a_schema_that_was_never_there(spark):
    assert rows(spark, "DROP SCHEMA IF EXISTS spark_catalog.nobody CASCADE") == []
    with pytest.raises(Exception, match="SCHEMA_NOT_FOUND"):
        spark.sql("DROP SCHEMA nobody")


def test_comments_in_a_struct(spark, schema):
    spark.sql(f"CREATE TABLE {schema}.c (b STRUCT<c: INT COMMENT 'in', d: ARRAY<STRUCT<e: STRING COMMENT 'deep'>>> COMMENT 'out') USING parquet")
    assert rows(spark, f"DESCRIBE {schema}.c") == [("b", "struct<c:int,d:array<struct<e:string>>>", "out")]
    assert "b STRUCT<c: INT COMMENT 'in', d: ARRAY<STRUCT<e: STRING COMMENT 'deep'>>> COMMENT 'out'" in rows(spark, f"SHOW CREATE TABLE {schema}.c")[0][0]
    field = json.loads(spark.table(f"{schema}.c").schema.json())["fields"][0]
    assert field["type"]["fields"][0]["metadata"] == {"comment": "in"}


PLAIN = [("delta.minReaderVersion", "1"), ("delta.minWriterVersion", "2")]


def test_properties_of_a_delta_table(spark, schema):
    spark.sql(f"CREATE TABLE {schema}.d(a int) USING delta TBLPROPERTIES('delta.checkpoint.writeStatsAsStruct'='true', 'k'='v')")
    assert rows(spark, f"SHOW TBLPROPERTIES {schema}.d") == [("delta.checkpoint.writeStatsAsStruct", "true"), *PLAIN, ("k", "v")]
    assert rows(spark, f"SHOW TBLPROPERTIES {schema}.d('nix')") == [("nix", "Table spark_catalog.x1.d does not have property: nix")]


def test_deletion_vectors_for_new_tables(spark, schema):
    name = "spark.databricks.delta.properties.defaults.enableDeletionVectors"
    spark.conf.set(name, "true")
    try:
        spark.sql(f"CREATE TABLE {schema}.v(a int) USING delta")
    finally:
        spark.conf.unset(name)
    assert rows(spark, f"SHOW TBLPROPERTIES {schema}.v") == [
        ("delta.enableDeletionVectors", "true"), *((f"delta.feature.{f}", "supported") for f in ("appendOnly", "deletionVectors", "invariants")),
        ("delta.minReaderVersion", "3"), ("delta.minWriterVersion", "7")]


def test_a_delta_table_written_over_from_itself(spark, schema):
    spark.sql("SELECT 1 a UNION ALL SELECT 2").write.format("delta").saveAsTable("x1.o")
    spark.table("x1.o").where("a > 1").write.format("delta").mode("overwrite").saveAsTable("x1.o")
    assert rows(spark, "SELECT * FROM x1.o") == [(2,)]
