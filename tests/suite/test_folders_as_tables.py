"""Commands about a folder of Delta, by its path and through a table with that LOCATION. What is expected is what Delta 4.0 did."""
import glob
import json
import pathlib

import pytest
from delta.tables import DeltaTable
from pyspark.errors import AnalysisException

GROWS = "spark.databricks.delta.schema.autoMerge.enabled"


@pytest.fixture
def place(spark, tmp_path):
    path = str(tmp_path / "t")
    spark.sql("SELECT 1 id, 'a' v UNION ALL SELECT 2, 'b'").write.format("delta").save(path)
    yield path
    spark.conf.unset(GROWS)


def rows(spark, path): return sorted(tuple(r) for r in spark.read.format("delta").load(path).collect())
def last(spark, what): return spark.sql(f"DESCRIBE HISTORY {what} LIMIT 1").collect()[0]
def refused(what):
    with pytest.raises(AnalysisException) as e: what()
    return str(e.value).split("]")[0] + "]"


def test_sql_changes_a_folder(spark, place):
    t = f"delta.`{place}`"
    assert spark.sql(f"UPDATE {t} SET v = 'x' WHERE id = 1").collect()[0][0] == 1
    assert spark.sql(f"DELETE FROM {t} WHERE id = 2").collect()[0][0] == 1
    spark.sql(f"INSERT INTO {t} VALUES (3, 'c')")
    spark.sql(f"MERGE INTO {t} t USING (SELECT 3 id, 'm' v UNION ALL SELECT 4, 'n') s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    assert rows(spark, place) == [(1, "x"), (3, "m"), (4, "n")]
    assert [r.operation for r in spark.sql(f"DESCRIBE HISTORY {t}").collect()] == ["MERGE", "WRITE", "DELETE", "UPDATE", "WRITE"]
    assert len(glob.glob(place + "/_delta_log/*.json")) == 5
    assert spark.read.format("delta").option("versionAsOf", 0).load(place).count() == 2


def test_a_change_of_nothing_makes_no_version(spark, place):
    t = f"delta.`{place}`"
    spark.sql(f"DELETE FROM {t} WHERE id = 99")
    spark.sql(f"INSERT INTO {t} SELECT 1, 'x' WHERE false")
    assert last(spark, t).version == 0


def test_an_append_leaves_the_files_that_are_there(spark, place):
    before = set(glob.glob(place + "/*.parquet"))
    spark.sql("SELECT 3 id, 'c' v").write.format("delta").mode("append").save(place)
    assert before < set(glob.glob(place + "/*.parquet"))
    lines = [json.loads(x) for x in pathlib.Path(sorted(glob.glob(place + "/_delta_log/*.json"))[-1]).read_text().splitlines()]
    assert [k for x in lines for k in x] == ["commitInfo", "add"]


def test_a_table_with_a_location_is_the_folder(spark, place):
    spark.sql("DROP TABLE IF EXISTS placed")
    spark.sql(f"CREATE TABLE placed USING delta LOCATION '{place}'")
    try:
        spark.sql("INSERT INTO placed VALUES (3, 'c')")
        spark.sql(f"DELETE FROM delta.`{place}` WHERE id = 1")
        assert sorted(tuple(r) for r in spark.table("placed").collect()) == rows(spark, place) == [(2, "b"), (3, "c")]
        assert refused(lambda: spark.sql(f"CREATE TABLE placed_too (id INT) USING delta LOCATION '{place}'")) == "[DELTA_CREATE_TABLE_SCHEME_MISMATCH]"
        assert refused(lambda: spark.sql(f"CREATE TABLE placed_too USING delta LOCATION '{place}' AS SELECT 1 a")) == "[DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION]"
    finally: spark.sql("DROP TABLE placed")
    assert len(rows(spark, place)) == 2


def test_alter_a_folder(spark, place):
    t = f"delta.`{place}`"
    spark.sql(f"ALTER TABLE {t} ADD COLUMNS (n INT)")
    spark.sql(f"ALTER TABLE {t} SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')")
    spark.sql(f"ALTER TABLE {t} RENAME COLUMN v TO w")
    spark.sql(f"ALTER TABLE {t} ADD CONSTRAINT small CHECK (id < 100)")
    spark.sql(f"INSERT INTO {t} VALUES (3, 'c', 7)")
    assert spark.read.format("delta").load(place).columns == ["id", "w", "n"]
    assert rows(spark, place)[2] == (3, "c", 7)
    with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"): spark.sql(f"INSERT INTO {t} VALUES (100, 'c', 7)")
    assert "Cannot change nullable column to non-nullable: id." in str(pytest.raises(AnalysisException, spark.sql, f"ALTER TABLE {t} ALTER COLUMN id SET NOT NULL").value)


@pytest.mark.filterwarnings("ignore::DeprecationWarning")  # of the package delta-spark with a new pandas
def test_delta_table_for_a_path(spark, place):
    t = DeltaTable.forPath(spark, place)
    t.update("id = 1", {"v": "'z'"})
    t.delete("id = 2")
    assert rows(spark, place) == [(1, "z")]
    assert DeltaTable.isDeltaTable(spark, place) is True and DeltaTable.isDeltaTable(spark, place + "_no") is False
    assert refused(lambda: DeltaTable.forPath(spark, place + "_no")) == "[DELTA_MISSING_DELTA_TABLE]"


def test_nothing_is_there(spark, tmp_path):
    t = f"delta.`{tmp_path}/no`"
    for q in (f"SELECT * FROM {t}", f"DELETE FROM {t}", f"UPDATE {t} SET a = 1", f"INSERT INTO {t} VALUES (1)"):
        assert refused(lambda: spark.sql(q)) == "[PATH_NOT_FOUND]"
    assert refused(lambda: spark.sql(f"DESCRIBE DETAIL {t}")) == "[DELTA_MISSING_DELTA_TABLE]"
    assert refused(lambda: spark.sql(f"DESCRIBE HISTORY {t}")) == "[DELTA_TABLE_ONLY_OPERATION]"


def test_new_columns_only_when_they_are_wanted(spark, place):
    more = spark.sql("SELECT 3 id, 'c' v, 7 n")
    assert refused(lambda: more.write.format("delta").mode("append").save(place)) == "[_LEGACY_ERROR_TEMP_DELTA_0007]"
    spark.conf.set(GROWS, "true")
    more.write.format("delta").mode("append").save(place)
    spark.sql(f"MERGE INTO delta.`{place}` t USING (SELECT 1 id, 5 m) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    assert spark.read.format("delta").load(place).columns == ["id", "v", "n", "m"]
    assert rows(spark, place)[0] == (1, "a", None, 5)


def test_sql_with_schema_evolution_adds_nothing(spark, place):
    spark.sql(f"MERGE WITH SCHEMA EVOLUTION INTO delta.`{place}` t USING (SELECT 1 id, 'k' v, 5 m) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *")
    assert rows(spark, place) == [(1, "k"), (2, "b")]


def test_structs_and_whole_numbers_become_wider(spark, tmp_path):
    p = str(tmp_path / "w")
    spark.sql("SELECT CAST(1 AS SMALLINT) c, array(named_struct('a', 1)) l").write.format("delta").save(p)
    wide = spark.sql("SELECT 70000 c, array(named_struct('b', 2, 'a', 3)) l").write.format("delta").mode("append")
    assert refused(lambda: wide.save(p)) == "[_LEGACY_ERROR_TEMP_DELTA_0007]"
    wide.option("mergeSchema", "true").save(p)
    t = spark.read.format("delta").load(p)
    assert t.dtypes == [("c", "int"), ("l", "array<struct<a:int,b:int>>")]
    assert [(r.c, tuple(r.l[0])) for r in t.orderBy("c").collect()] == [(1, (1, None)), (70000, (3, 2))]
    assert refused(lambda: spark.sql("SELECT 1L c").write.format("delta").mode("append").save(p)) == "[DELTA_FAILED_TO_MERGE_FIELDS]"


def test_a_struct_with_other_fields_is_not_taken_by_its_places(spark, tmp_path):
    p = str(tmp_path / "s")
    spark.sql("SELECT named_struct('a', 1) s").write.format("delta").save(p)
    assert refused(lambda: spark.sql("SELECT named_struct('z', 2) s").write.format("delta").mode("append").save(p)) == "[_LEGACY_ERROR_TEMP_DELTA_0007]"


def test_insert_by_name(spark, place):
    t = f"delta.`{place}`"
    spark.sql(f"INSERT INTO {t} BY NAME SELECT 'K' V, 3 ID")
    spark.sql(f"INSERT INTO {t} BY NAME SELECT 4 id")
    assert rows(spark, place)[2:] == [(3, "K"), (4, None)]
    assert refused(lambda: spark.sql(f"INSERT INTO {t} BY NAME SELECT 4 id, 1 zz")) == "[_LEGACY_ERROR_TEMP_DELTA_0007]"
    spark.sql("DROP TABLE IF EXISTS by_name")
    spark.sql("CREATE TABLE by_name (a INT, b STRING) USING parquet")
    spark.sql("INSERT INTO by_name BY NAME SELECT 'x' b, 1 a")
    assert [tuple(r) for r in spark.table("by_name").collect()] == [(1, "x")]
    assert refused(lambda: spark.sql("INSERT INTO by_name BY NAME SELECT 2 a, 'k' c")) == "[INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS]"
    spark.sql("DROP TABLE by_name")


def test_insert_replace_where(spark, place):
    t = f"delta.`{place}`"
    spark.sql(f"INSERT INTO {t} REPLACE WHERE id = 2 SELECT 2, 'q'")
    assert rows(spark, place) == [(1, "a"), (2, "q")]
    assert last(spark, t).operationParameters == {"mode": "Overwrite", "partitionBy": "[]", "predicate": "(id = 2)"}
    spark.sql("SELECT 1 id, 'n' v").write.format("delta").mode("overwrite").option("replaceWhere", "id=1").save(place)
    assert last(spark, t).operationParameters["predicate"] == "id=1"
    assert refused(lambda: spark.sql(f"INSERT INTO {t} REPLACE WHERE id = 2 SELECT 5, 'q'")) == "[DELTA_REPLACE_WHERE_MISMATCH]"


def test_whether_an_append_read_its_own_table(spark, place):
    t = f"delta.`{place}`"
    spark.sql(f"INSERT INTO {t} VALUES (3, 'c')")
    assert last(spark, t).isBlindAppend is True
    spark.sql(f"INSERT INTO {t} SELECT id + 10, v FROM {t}")
    assert last(spark, t).isBlindAppend is False


def test_dropping_a_folder_leaves_its_files(spark, place):
    spark.sql(f"DROP TABLE delta.`{place}`")
    assert len(rows(spark, place)) == 2


def test_a_view_of_a_folder_shows_new_rows_and_old_columns(spark, place):
    spark.read.format("delta").load(place).createOrReplaceTempView("seen")
    spark.sql(f"ALTER TABLE delta.`{place}` ADD COLUMNS (n INT)")
    spark.sql(f"INSERT INTO delta.`{place}` VALUES (3, 'c', 7)")
    assert sorted(tuple(r) for r in spark.table("seen").collect()) == [(1, "a"), (2, "b"), (3, "c")]
    spark.catalog.dropTempView("seen")
