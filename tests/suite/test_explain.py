"""EXPLAIN checks a statement and runs nothing. Where Spark shows its plan, ferrorod says that it shows none."""
import pytest


def plan(spark, statement):
    rows = spark.sql("EXPLAIN " + statement)
    assert rows.columns == ["plan"]
    return [r[0] for r in rows.collect()]


@pytest.fixture
def few(spark):
    spark.sql("SELECT 1 AS a, 2 AS b").createOrReplaceTempView("few")


@pytest.mark.parametrize("statement", ["SELECT a FROM few", "EXTENDED SELECT a FROM few", "FORMATTED SELECT a FROM few", "WITH x AS (SELECT 1) SELECT * FROM x", "CREATE TABLE never_made (a INT) USING parquet", "SHOW TABLES"])
def test_what_is_well_formed(spark, few, statement):
    assert plan(spark, statement)[0].startswith("== Physical Plan ==\n")
    assert not spark.catalog.tableExists("never_made")


MERGE = "MERGE INTO missing x USING few ON x.a = few.a WHEN MATCHED THEN UPDATE SET b = few.b WHEN NOT MATCHED THEN INSERT *"


@pytest.mark.parametrize("statement", ["SELECT * FROM missing", MERGE, "INSERT INTO missing SELECT 1", "DELETE FROM missing WHERE a = 1", "UPDATE missing SET a = 1"])
def test_a_table_that_is_not_there(spark, few, statement):
    lines = plan(spark, statement)
    assert lines[0] == "Error occurred during query planning: "
    assert lines[1].startswith("[TABLE_OR_VIEW_NOT_FOUND] The table or view `missing` cannot be found.")
    assert "SQLSTATE: 42P01" in lines[3]


def test_a_column_that_is_not_there(spark, few):
    assert plan(spark, "SELECT nope FROM few")[1].startswith("[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `nope` cannot be resolved.")


@pytest.mark.parametrize("statement", ["SELEC a", "SELECT a FROM few WHERE a = 'x' +", "", MERGE.replace("SET b", "b")])
def test_what_is_not_well_formed(spark, few, statement):
    with pytest.raises(Exception, match="PARSE_SYNTAX_ERROR"):
        plan(spark, statement)


def test_explain_of_a_dataframe(spark, few, capsys):
    spark.table("few").where("a = 1").explain()
    assert capsys.readouterr().out.startswith("== Physical Plan ==")
    with pytest.raises(Exception, match="UNRESOLVED_COLUMN"):
        spark.table("few").where("nope = 1").explain()
