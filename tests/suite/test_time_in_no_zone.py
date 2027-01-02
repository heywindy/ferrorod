"""TIMESTAMP_NTZ in files of Parquet, which pandas and pyarrow write for every datetime without a zone. What is expected is what Spark 4.0 gave."""
import datetime as d

import pytest

pa = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq

# In New York nobody's clock showed the first one.
TIMES = [d.datetime(2024, 3, 10, 2, 30, 1, 123456), None, d.datetime(1960, 1, 1, 0, 0, 0, 1000)]


@pytest.fixture(params=["UTC", "America/New_York"])
def zone(spark, request):
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", request.param)
    yield request.param
    spark.conf.set("spark.sql.session.timeZone", before)


def file_of(folder, unit, version="2.6"):
    pq.write_table(pa.table({"i": [1, 2, 3], "t": pa.array(TIMES, pa.timestamp("us")).cast(pa.timestamp(unit), safe=False),
                             "l": pa.array([[x] for x in TIMES], pa.list_(pa.timestamp("us")))}), str(folder / "a.parquet"), version=version)
    return str(folder)


@pytest.mark.parametrize("unit, version, digits", [("ms", "2.4", "123"), ("ms", "2.6", "123"), ("us", "2.4", "123456"), ("us", "2.6", "123456"), ("ns", "2.4", "123456")])
def test_what_pyarrow_wrote(spark, zone, tmp_path, unit, version, digits):
    df = spark.read.parquet(file_of(tmp_path, unit, version))
    assert df.schema.simpleString() == "struct<i:bigint,t:timestamp_ntz,l:array<timestamp_ntz>>"
    rows = df.selectExpr("i", "cast(t as string) s", "l[0] l", "t > timestamp'2024-01-01 00:00:00' late").orderBy("i").collect()
    assert [r.s for r in rows] == ["2024-03-10 02:30:01." + digits, None, "1960-01-01 00:00:00.001"]
    assert [r.l for r in rows] == TIMES
    assert [r.late for r in rows] == [True, None, False]


def test_nanoseconds_are_refused_as_spark_does(spark, tmp_path):
    with pytest.raises(Exception, match=r"\[PARQUET_TYPE_ILLEGAL\] Illegal Parquet type: INT64 \(TIMESTAMP\(NANOS,false\)\)\. SQLSTATE: 42846"):
        spark.read.parquet(file_of(tmp_path, "ns")).collect()


def test_as_a_timestamp_the_numbers_are_taken_as_they_are(spark, zone, tmp_path):
    folder = file_of(tmp_path, "us")
    seconds = [r.n for r in spark.read.schema("i bigint, t timestamp").parquet(folder).selectExpr("i", "unix_micros(t) n").orderBy("i").collect()]
    assert seconds == [t and (t - d.datetime(1970, 1, 1)) // d.timedelta(microseconds=1) for t in TIMES]


def test_there_and_back(spark, zone, tmp_path):
    place = str(tmp_path / "w")
    spark.sql("SELECT 1 i, timestamp_ntz'2024-03-10 02:30:00' t, array(timestamp_ntz'2024-03-10 02:30:00', NULL) l").write.parquet(place)
    back = spark.read.parquet(place)
    assert back.schema.simpleString() == "struct<i:int,t:timestamp_ntz,l:array<timestamp_ntz>>"
    assert tuple(back.first()) == (1, d.datetime(2024, 3, 10, 2, 30), [d.datetime(2024, 3, 10, 2, 30), None])
    assert pq.read_table(place).schema.field("t").type == pa.timestamp("us")
