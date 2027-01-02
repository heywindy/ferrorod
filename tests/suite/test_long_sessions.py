"""Names in a session that holds much: what is not read rests, and has to be found again when somebody means it."""
import pytest


@pytest.fixture
def held(spark):
    """Takes away what a test made."""
    yield spark
    for v in spark.catalog.listTables():
        if v.isTemporary and v.name.startswith("ls_"): spark.catalog.dropTempView(v.name)
    for t in ("ls_low", "ls_t", "ls_u", "x"): spark.sql(f"DROP TABLE IF EXISTS {t}")
    spark.sql("DROP TEMPORARY FUNCTION IF EXISTS f")


def rows(d): return sorted(map(tuple, d.collect()))


def test_a_dataframe_stays_with_its_table_when_a_view_takes_the_name(held):
    held.createDataFrame([(1, 2)], "k int, v int").write.saveAsTable("ls_low")
    d = held.sql("SELECT * FROM ls_low")
    for k in (7, 9):
        held.sql(f"SELECT {k} k, 8 v").createOrReplaceTempView("ls_low")
        assert rows(d) == [(1, 2)]
        assert rows(held.table("ls_low")) == [(k, 8)]
    held.catalog.dropTempView("ls_low")
    assert rows(d) == [(1, 2)]


def test_a_dataframe_stays_with_its_table_in_another_database(held):
    held.sql("CREATE SCHEMA IF NOT EXISTS ls_one")
    try:
        held.createDataFrame([(1,)], "k int").write.saveAsTable("ls_low")
        made = [held.table("ls_low"), held.sql("SELECT k FROM ls_low")]
        held.sql("USE ls_one")
        for d in made: assert rows(d) == [(1,)]
        held.createDataFrame([(2,)], "k int").write.saveAsTable("ls_low")
        for d in made: assert rows(d) == [(1,)] and rows(d.filter("k > 0")) == [(1,)]
        assert rows(held.table("ls_low")) == [(2,)]
        held.sql("SELECT 7 k").createOrReplaceTempView("ls_low")
        for d in made: assert rows(d) == [(1,)]
    finally:
        held.sql("USE default")
        held.sql("DROP SCHEMA IF EXISTS ls_one CASCADE")


def test_a_setting_that_changes_after_a_view_was_read_counts_for_it(held):
    """Spark gives the field with NULL then. Here it is refused, and what was worked out before is not given."""
    held.sql("CREATE OR REPLACE TEMP VIEW ls_text AS SELECT to_json(struct(1 a, CAST(NULL AS INT) b)) j")
    assert rows(held.table("ls_text")) == [('{"a":1}',)]
    held.conf.set("spark.sql.jsonGenerator.ignoreNullFields", "false")
    try:
        with pytest.raises(Exception, match="a field that is NUL"): held.table("ls_text").collect()
    finally: held.conf.unset("spark.sql.jsonGenerator.ignoreNullFields")
    assert rows(held.table("ls_text")) == [('{"a":1}',)]


def test_a_view_of_rows_reads_no_view_whatever_it_holds(held):
    """The bytes of its rows say `ls_a`, and that is no name."""
    held.sql("SELECT 1 k").createOrReplaceTempView("ls_a")
    held.createDataFrame([("ls_a",)], "x string").createOrReplaceTempView("ls_plain")
    for k in (2, 3):
        held.sql(f"SELECT {k} k").createOrReplaceTempView("ls_a")
        held.conf.set("spark.sql.crossJoin.enabled", "false")
        try: assert rows(held.table("ls_plain")) == [("ls_a",)]
        finally: held.conf.unset("spark.sql.crossJoin.enabled")


def test_a_view_of_an_old_version_outlives_what_comes_after(held):
    held.createDataFrame([(1,)], "k int").write.format("delta").saveAsTable("ls_t")
    held.sql("CREATE OR REPLACE TEMP VIEW ls_old AS SELECT * FROM ls_t VERSION AS OF 0")
    held.sql("CREATE OR REPLACE TEMP VIEW ls_over AS SELECT k + 1 k FROM ls_old")
    for i in range(2, 6):
        held.createDataFrame([(i,)], "k int").write.format("delta").mode("append").saveAsTable("ls_t")
        held.createDataFrame([(i,)], "k int").createOrReplaceTempView("ls_beside")
        assert rows(held.table("ls_old")) == [(1,)]
        assert rows(held.table("ls_over")) == [(2,)]
    for i in range(5): assert held.sql(f"SELECT * FROM ls_t VERSION AS OF {i}").count() == i + 1
    held.sql("DELETE FROM ls_t WHERE k < 3")
    assert rows(held.sql("SELECT * FROM ls_t VERSION AS OF 2")) == [(1,), (2,), (3,)]
    assert rows(held.table("ls_t")) == [(3,), (4,), (5,)]


def test_another_session_has_the_old_versions_too(held):
    held.createDataFrame([(1,)], "k int").write.format("delta").saveAsTable("ls_t")
    other = held.newSession()
    for i in range(2, 5): held.createDataFrame([(i,)], "k int").write.format("delta").mode("append").saveAsTable("ls_t")
    assert other.sql("DESCRIBE HISTORY ls_t").count() == 4
    other.sql("INSERT INTO ls_t VALUES (9)")
    assert rows(held.sql("SELECT * FROM ls_t VERSION AS OF 1")) == [(1,), (2,)]
    assert held.sql("DESCRIBE HISTORY ls_t").count() == 5
    other.sql("ALTER TABLE ls_t RENAME TO ls_u")
    assert rows(held.sql("SELECT * FROM ls_u VERSION AS OF 3")) == [(1,), (2,), (3,), (4,)]


def test_short_names_and_names_in_other_letters(held):
    for name in ("x", "ls_a", "LS_Öl", "ls_Kelvin", "ls_b c"): held.sql(f"CREATE OR REPLACE TEMP VIEW `{name}` AS SELECT {len(name)} k")
    assert rows(held.sql("SELECT x.k FROM X JOIN ls_a ON x.k < ls_a.k")) == [(1,)]
    assert rows(held.sql("SELECT k FROM `ls_öl`")) == [(5,)]
    assert rows(held.sql("SELECT k FROM `LS_\u212aELVIN`")) == [(9,)]
    assert rows(held.sql("SELECT k FROM `LS_b C`")) == [(6,)]
    held.catalog.dropTempView("x")


def test_a_kept_view_may_have_a_letter_that_is_also_a_function(held):
    held.createDataFrame([(1, 2)], "f int, v int").write.saveAsTable("ls_t")
    held.udf.register("f", lambda x: x, "int")
    held.sql("CREATE OR REPLACE VIEW ls_kept AS SELECT f, v FROM ls_t")
    assert rows(held.table("ls_kept")) == [(1, 2)]
    with pytest.raises(Exception, match="INVALID_TEMP_OBJ_REFERENCE"): held.sql("CREATE OR REPLACE VIEW ls_kept AS SELECT f(v) v FROM ls_t")
    held.sql("DROP VIEW ls_kept")


def test_a_view_over_a_replaced_view_after_a_setting(held):
    held.createDataFrame([(1, 2)], "k int, v int").createOrReplaceTempView("ls_top")
    held.table("ls_top").filter("v > 1").createOrReplaceTempView("ls_low")
    assert rows(held.table("ls_low")) == [(1, 2)]
    held.createDataFrame([(5, 6)], "k int, v int").createOrReplaceTempView("ls_top")
    held.conf.set("spark.sql.crossJoin.enabled", "false")
    try: assert rows(held.table("ls_low")) == [(1, 2)]
    finally: held.conf.unset("spark.sql.crossJoin.enabled")
    assert rows(held.table("ls_top")) == [(5, 6)]


def test_a_view_that_was_made_from_itself_many_times_after_a_setting(held):
    held.createDataFrame([(0,)], "k int").createOrReplaceTempView("ls_low")
    for i in range(60): held.table("ls_low").selectExpr("k + 1 k").createOrReplaceTempView("ls_low")
    assert rows(held.table("ls_low")) == [(60,)]
    held.conf.set("spark.sql.crossJoin.enabled", "false")
    try: assert rows(held.table("ls_low")) == [(60,)]
    finally: held.conf.unset("spark.sql.crossJoin.enabled")


@pytest.mark.parametrize("how", ["frame", "view", "name"])
@pytest.mark.parametrize("mode, now", [("append", 5), ("overwrite", 2)])
def test_what_is_made_from_one_dataframe_shares_its_files(held, tmp_path, how, mode, now):
    """A write makes Spark list again what cache() keeps, and all that was made from the same DataFrame sees it."""
    path = str(tmp_path / "files")
    held.range(3).coalesce(1).write.parquet(path)
    d = held.read.parquet(path); d.createOrReplaceTempView("ls_low"); e = held.table("ls_low")
    other = held.read.parquet(path); over = other.where("id >= 0")
    if how == "frame": d.cache().count()
    elif how == "view": held.table("ls_low").cache().count()
    else: held.catalog.cacheTable("ls_low")
    held.range(10, 12).coalesce(1).write.mode(mode).parquet(path)
    assert [x.count() for x in (held.table("ls_low"), held.sql("SELECT * FROM ls_low"), e, d, other, over)] == [now] * 6
    held.catalog.clearCache()


def test_settings_that_are_set_and_taken_back_together(spark):
    """tests/settings.py does it this way, so what it says of the questions after that depends on it."""
    from pyspark.sql.connect.proto import ConfigRequest
    names = ["spark.sql.legacy.sizeOfNull", "spark.sql.ansi.enabled", "spark.sql.session.timeZone"]
    before = [spark.conf.get(n) for n in names]
    spark.conf._set_all(dict(zip(names, ["false", "false", "Asia/Tokyo"])), False)
    assert [spark.conf.get(n) for n in names] == ["false", "false", "Asia/Tokyo"]
    assert spark.sql("SELECT 1 / 0").first()[0] is None
    spark.client.config(ConfigRequest.Operation(unset=ConfigRequest.Unset(keys=names)))
    assert [spark.conf.get(n) for n in names[:2]] == ["true", "true"] and spark.conf.get(names[2]) != "Asia/Tokyo"
    spark.conf.set(names[2], before[2])
    assert [spark.conf.get(n) for n in names] == before
