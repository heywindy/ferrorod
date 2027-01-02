"""Files of Parquet above a megabyte stay where they are: a question reads the columns that it names and the rows that its conditions leave.
What comes out is worked out here once more in plain Python."""
import datetime
import decimal
import re

import pytest

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

ROWS = 260_000
WORDS = ["", "red", "green apple", "ünïcode", "a%b", "a_b", "x" * 40, "googlé"]
D = decimal.Decimal


def row(i):
    """One row: some columns have few values, some many, some are NULL now and then and one always."""
    return {
        "id": i, "k": None if i % 11 == 0 else i * 7919 % 5000, "few": i % 7, "word": None if i % 13 == 0 else WORDS[i * 31 % 8],
        "text": f"row {i * 7919 % 100003} of ünï", "raw": WORDS[i % 8].encode(), "m": None if i % 17 == 0 else D(i * 37 % 90001) / 100,
        "d": i * 0.25 - 100, "day": datetime.date(2020, 1, 1) + datetime.timedelta(days=i % 900), "nothing": None, "u8": i % 256, "u16": i % 60000, "flag": i % 3 == 0,
    }


@pytest.fixture(scope="module")
def data():
    return [row(i) for i in range(ROWS)]


KINDS = [("id", pa.int64()), ("k", pa.int32()), ("few", pa.int16()), ("word", pa.string()), ("text", pa.string()), ("raw", pa.binary()), ("m", pa.decimal128(9, 2)),
         ("d", pa.float64()), ("day", pa.date32()), ("nothing", pa.string()), ("u8", pa.uint8()), ("u16", pa.uint16()), ("flag", pa.bool_())]


@pytest.fixture(scope="module", params=["snappy", "plain", "zstd and pages of version 2"])
def large(request, spark, data, tmp_path_factory):
    how = {"snappy": dict(compression="snappy"), "plain": dict(compression="none", use_dictionary=False), "zstd and pages of version 2": dict(compression="zstd", data_page_version="2.0")}
    path = tmp_path_factory.mktemp("large") / "t.parquet"
    table = pa.table({n: pa.array([r[n] for r in data], t) for n, t in KINDS})
    pq.write_table(table, path, row_group_size=70_000, **how[request.param])
    assert path.stat().st_size > 1_000_000
    spark.read.parquet(str(path)).createOrReplaceTempView("large")
    return spark


# What SQL says, and the same in Python. NULL makes a condition unknown, which is not true.
def known(f): return lambda r: (lambda x: x is not None and bool(x))(f(r))


CONDITIONS = [
    ("few = 3", lambda r: r["few"] == 3),
    ("k between 100 and 200", lambda r: r["k"] is not None and 100 <= r["k"] <= 200),
    ("not (k between 100 and 4900)", lambda r: r["k"] is not None and not 100 <= r["k"] <= 4900),
    ("k is null and few in (1, 2)", lambda r: r["k"] is None and r["few"] in (1, 2)),
    ("word = 'red' or m > 899.5", lambda r: r["word"] == "red" or r["m"] is not None and r["m"] > D("899.5")),
    ("(word = 'red' and few = 1) or (word = 'a_b' and few = 2)", lambda r: (r["word"], r["few"]) in (("red", 1), ("a_b", 2))),
    ("word like '%app%'", lambda r: r["word"] is not None and "app" in r["word"]),
    ("word not like '%app%'", lambda r: r["word"] is not None and "app" not in r["word"]),
    (r"word like 'a\\_b'", lambda r: r["word"] == "a_b"),
    ("word like 'a_b'", lambda r: r["word"] in ("a_b", "a%b")),
    ("text like 'row 1%7 of%'", lambda r: bool(re.fullmatch("row 1.*7 of.*", r["text"]))),
    ("cast(raw as string) like 'goo%'", lambda r: r["raw"].startswith(b"goo")),
    ("m * (1 - 0.5) >= 440.00 and d < 1000", lambda r: r["m"] is not None and r["m"] / 2 >= 440 and r["d"] < 1000),
    ("day >= date '2022-05-01' and day < date '2022-05-01' + interval '10 days'", lambda r: datetime.date(2022, 5, 1) <= r["day"] < datetime.date(2022, 5, 11)),
    ("year(day) = 2021 and month(day) = 2 and flag", lambda r: r["day"].year == 2021 and r["day"].month == 2 and r["flag"]),
    ("nothing is not null or u16 = 59999", lambda r: r["u16"] == 59999),
    ("nothing = 'a'", lambda r: False),
    ("u8 = 255 and u16 > 50000", lambda r: r["u8"] == 255 and r["u16"] > 50000),
    ("length(word) = 6 and substr(word, 2, 2) = 'oo'", lambda r: r["word"] == "googlé"),
    ("few <> 0 and 100 / few > 40", lambda r: r["few"] != 0 and 100 / r["few"] > 40),
]


@pytest.mark.parametrize("sql,plain", CONDITIONS, ids=[c[0] for c in CONDITIONS])
def test_conditions(large, data, sql, plain):
    want = [(r["id"], r["word"], r["m"], None if r["raw"] is None else bytes(r["raw"]), r["nothing"]) for r in data if plain(r)]
    got = [(r[0], r[1], r[2], None if r[3] is None else bytes(r[3]), r[4]) for r in large.sql(f"select id, word, m, raw, nothing from large where {sql} order by id").collect()]
    assert len(got) == len(want) and got == want
    assert large.sql(f"select count(*) from large where {sql}").collect()[0][0] == len(want)


def test_groups_and_sums(large, data):
    want = {}
    for r in data:
        s = want.setdefault((r["word"], r["nothing"], r["few"]), [0, None, 0.0])
        s[0] += 1; s[2] += r["d"]
        if r["m"] is not None: s[1] = (s[1] or D(0)) + r["m"]
    got = large.sql("select word, nothing, few, count(*), sum(m), sum(d) from large group by all").collect()
    assert {tuple(r[:3]): [r[3], r[4], r[5]] for r in got} == want
    # Halves of cents: Spark rounds away from zero.
    assert large.sql("select sum((m + 1) / 2) from large").collect()[0][0] == sum((r["m"] + 1) / 2 for r in data if r["m"] is not None)


def test_a_row_that_fails_counts_only_when_it_is_asked(large):
    with pytest.raises(Exception, match="DIVIDE_BY_ZERO"):
        large.sql("select count(*) from large where 100 / few > 40").collect()


def test_a_file_that_is_written_anew(spark, tmp_path):
    path = str(tmp_path / "t.parquet")
    pq.write_table(pa.table({"a": list(range(400_000)), "b": [str(i * 7) for i in range(400_000)]}), path)
    spark.read.parquet(path).createOrReplaceTempView("anew")
    assert spark.sql("select max(a) from anew").collect()[0][0] == 399_999
    pq.write_table(pa.table({"a": list(range(500_000)), "b": [str(i * 3) for i in range(500_000)]}), path)
    # All of it is from one of the two files, and never a column from each.
    assert tuple(spark.sql("select max(a), max(cast(b as bigint)) from anew").collect()[0]) == (499_999, 1_499_997)


def test_the_name_of_the_file(spark, tmp_path):
    from pyspark.sql import functions as F
    path = str(tmp_path / "large.parquet")
    pq.write_table(pa.table({"a": pa.array(range(300_000), pa.int64())}), path)
    asked = spark.read.parquet(path).where("a > 299997").select("a", F.input_file_name().alias("f")).orderBy("a").collect()
    assert [r.a for r in asked] == [299998, 299999] and all(r.f.endswith("/large.parquet") for r in asked)
