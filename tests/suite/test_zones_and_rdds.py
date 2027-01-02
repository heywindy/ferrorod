"""The time zone of the machine, names of columns in the zone of the session, and DataFrames from an RDD."""
import datetime
import zoneinfo

import apart
import pytest
from pyspark.sql import Row, types as T

SHOW_ZONE = """
from pyspark.sql import SparkSession
s = SparkSession.builder.master('local[1]').config('spark.ui.enabled', 'false').getOrCreate()
print('zone', s.conf.get('spark.sql.session.timeZone'), s.sql("SELECT CAST(timestamp'2026-01-01 00:00:00+00:00' AS STRING)").first()[0])
"""


@pytest.mark.parametrize("zone, seen", [("Asia/Tokyo", "Asia/Tokyo 2026-01-01 09:00:00"), ("UTC", "UTC 2026-01-01 00:00:00"),
                                        ("America/New_York", "America/New_York 2025-12-31 19:00:00")])
def test_the_zone_of_the_machine(zone, seen):
    out = apart.run(SHOW_ZONE, TZ=zone)
    assert "zone " + seen in out.stdout, out.stderr[-2000:]


def test_names_show_times_in_the_zone_of_the_session(spark):
    before = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
        assert spark.sql("SELECT timestamp'2026-12-31 15:00:00+00:00'").columns == ["TIMESTAMP '2027-01-01 00:00:00'"]
        inner = "WITH c AS (SELECT timestamp'2026-12-31 15:00:00+00:00' a) SELECT (SELECT count_if(a < timestamp'2026-12-31 15:00:00+00:00') FROM c) AS e"
        assert spark.sql(inner).first().e == 0
    finally:
        spark.conf.set("spark.sql.session.timeZone", before)


def test_a_numbered_dataframe(spark):
    df = spark.createDataFrame([(1, "a"), (2, None)], "id int, k string")
    kind = T.StructType([*df.schema.fields, T.StructField("i", T.LongType(), False)])
    made = spark.createDataFrame(df.rdd.zipWithIndex().map(lambda p: (*p[0], p[1])), schema=kind)
    assert made.schema == kind
    assert [tuple(r) for r in made.collect()] == [(1, "a", 0), (2, None, 1)]


def test_types_of_an_rdd(spark):
    sc = spark.sparkContext
    assert spark.createDataFrame(sc.parallelize([(None, 1), ("x", 2)]), ["a", "b"]).dtypes == [("a", "string"), ("b", "bigint")]
    assert sc.parallelize([Row(b=1, a="x")]).toDF().columns == ["b", "a"]
    # The first row says the types, and what is of another one is NULL.
    assert spark.createDataFrame(sc.parallelize([(1,), (2.5,)]), ["a"]).collect() == [Row(a=1), Row(a=None)]
    assert spark.createDataFrame(sc.emptyRDD(), "a int").collect() == []
    with pytest.raises(Exception, match="can not accept object"):
        spark.createDataFrame(sc.parallelize([("x",)]), "a int").collect()


def test_a_zone_that_a_session_met_is_not_taken_for_another(spark):
    """The rules of a zone are kept for the questions after it."""
    at = datetime.datetime(2026, 7, 1, 12)
    for name in ["Asia/Tokyo", "Asia/Dhaka", "Asia/Kabul", "Nowhere/At", "Asia/Dubai", "Asia/Tokyo", "Asia/Seoul", "Europe/Rome", "Europe/Kyiv", "Nowhere/At"]:
        q = spark.sql(f"SELECT from_utc_timestamp(timestamp_ntz'{at}', '{name}')")
        if name == "Nowhere/At":
            with pytest.raises(Exception, match="(?i)zone"): q.collect()
            continue
        away = at.replace(tzinfo=zoneinfo.ZoneInfo("UTC")).astimezone(zoneinfo.ZoneInfo(name)).replace(tzinfo=None)
        assert q.first()[0] == away, name
