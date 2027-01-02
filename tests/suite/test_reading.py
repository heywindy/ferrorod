"""Files of CSV that are checked against their schema, and JSON from an RDD. The answers are those of Spark 4.0.1."""
import pytest


@pytest.fixture
def read(spark, tmp_path):
    file = tmp_path / "x.csv"
    file.write_text("a,b\n1,x\n")
    return lambda schema: spark.read.options(header="true", enforceSchema="false").schema(schema).csv(str(file))


@pytest.mark.parametrize("schema", ["a int, b string", "A int, B string"])
def test_a_header_that_fits(read, schema):
    assert [tuple(r) for r in read(schema).collect()] == [(1, "x")]


@pytest.mark.parametrize("schema", ["a int, z string", "a int", "a int, b string, c int"])
def test_a_header_that_does_not_fit(read, schema):
    df = read(schema)
    assert df.columns
    with pytest.raises(Exception, match="FAILED_READ_FILE"):
        df.collect()


def test_json_from_an_rdd(spark):
    texts = spark.sql("""SELECT '{"a":1,"b":"x"}' j UNION ALL SELECT '{"a":2}'""")
    assert [tuple(r) for r in spark.read.json(texts.rdd.map(lambda r: r[0])).collect()] == [(1, "x"), (2, None)]
    made = spark.sparkContext.parallelize(['{\n"a": 1}', {"a": 3}, ""])
    assert [tuple(r) for r in spark.read.schema("a int").json(made).collect()] == [(1,), (3,)]


@pytest.mark.parametrize("pattern, want", [(r"[a-z&&[^b]]+", "_b12 X"), (r"[\\p{Cc}&&[^\\t]]", "ab12 X"), (r"x|[a-z&&[b-f]]{1,2}", "a_12 X")])
def test_two_classes_in_one(spark, pattern, want):
    assert spark.sql(f"SELECT regexp_replace('ab12 X', '{pattern}', '_')").first()[0] == want
