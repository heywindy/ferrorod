"""A command about one table leaves the others alone. What is expected is what Delta 4.0 did."""
import pytest

LOGGING = "spark.databricks.delta.vacuum.logging.enabled"


@pytest.fixture
def two(spark):
    for name, what in [("first_one", "1 x"), ("second_one", "'mine' y")]:
        spark.sql(f"DROP TABLE IF EXISTS {name}")
        spark.sql(f"CREATE TABLE {name} USING delta AS SELECT {what}")
    yield
    spark.conf.unset(LOGGING)
    for name in ("first_one", "second_one"): spark.sql(f"DROP TABLE IF EXISTS {name}")


def deeds(spark, name): return [r.operation for r in spark.sql(f"DESCRIBE HISTORY {name}").collect()]


def test_vacuum_is_told_in_the_history_of_its_own_table(spark, two):
    spark.sql("VACUUM first_one")
    assert deeds(spark, "first_one") == ["VACUUM END", "VACUUM START", "CREATE TABLE AS SELECT"]
    assert deeds(spark, "second_one") == ["CREATE TABLE AS SELECT"]
    assert [r.y for r in spark.table("second_one").collect()] == ["mine"]


def test_vacuum_without_logging_leaves_no_trace(spark, two):
    spark.conf.set(LOGGING, "false")
    spark.sql("VACUUM first_one")
    assert deeds(spark, "first_one") == ["CREATE TABLE AS SELECT"]
    spark.conf.set(LOGGING, "true")
    spark.sql("VACUUM first_one")
    assert deeds(spark, "first_one")[:2] == ["VACUUM END", "VACUUM START"]


def test_a_delta_table_is_a_delta_table(spark, two):
    tables = pytest.importorskip("delta.tables")
    assert isinstance(tables.DeltaTable.forName(spark, "first_one"), tables.DeltaTable)


def test_a_refusal_names_the_command_but_not_its_texts(spark, two):
    with pytest.raises(Exception, match="this command, ALTER TABLE first_one, with SET LOCATION '…'") as e:
        spark.sql("ALTER TABLE first_one SET LOCATION '/a/secret'")
    assert "secret" not in str(e.value)
