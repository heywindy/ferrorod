"""A large collect_set whose order nobody can know is kept by a checkpoint, and refused only where the order is read."""
import pytest

SETS = "SELECT k, collect_set(n) AS vals FROM numbers GROUP BY k"
ASKED = [(0, True, 30), (1, False, 30), (2, False, 30)]


@pytest.fixture
def numbers(spark, tmp_path):
    # Files after repartition(), so that nothing says how the rows were spread.
    spark.sql("SELECT id % 3 AS k, id AS n FROM range(90)").repartition(4).write.parquet(str(tmp_path / "numbers"))
    spark.read.parquet(str(tmp_path / "numbers")).createOrReplaceTempView("numbers")


def asked(spark, df):
    df.createOrReplaceTempView("kept")
    return [tuple(r) for r in spark.sql("SELECT k, exists(vals, x -> x = 3), size(vals) FROM kept ORDER BY k").collect()]


@pytest.mark.parametrize("eager", [True, False])
def test_a_checkpoint_keeps_the_set(spark, numbers, eager):
    kept = spark.sql(SETS).localCheckpoint(eager=eager)
    assert kept.columns == ["k", "vals"]
    assert kept.count() == 3
    assert asked(spark, kept) == ASKED


def test_a_checkpoint_after_a_join(spark, numbers):
    joined = spark.sql(f"SELECT t.k, vals FROM (SELECT DISTINCT k FROM numbers) t LEFT JOIN ({SETS}) s ON t.k = s.k")
    assert asked(spark, joined.localCheckpoint()) == ASKED
    assert asked(spark, joined.localCheckpoint().localCheckpoint()) == ASKED


def test_what_reads_the_order_is_refused(spark, numbers):
    kept = spark.sql(SETS).localCheckpoint()
    for question in (kept, kept.selectExpr("vals[0]"), kept.selectExpr("to_json(vals)")):
        with pytest.raises(Exception, match="sort_array"):
            question.collect()
    assert [r[0] for r in kept.selectExpr("k", "sort_array(vals) AS v").orderBy("k").selectExpr("v[1]").collect()] == [3, 4, 5]


def test_an_error_in_a_row_ends_the_checkpoint(spark):
    with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
        spark.sql("SELECT CAST(concat('x', id) AS INT) AS n FROM range(3)").localCheckpoint()


JOINED = f"SELECT t.*, w.vals FROM numbers t LEFT JOIN ({SETS}) w ON w.k = t.k"


@pytest.mark.parametrize("question", [
    "SELECT *, total(array(n)) AS x FROM ({})",
    "SELECT *, CASE WHEN exists(vals, x -> x = 3) THEN total(array(n)) ELSE n END AS x FROM ({})",
    "SELECT *, total(array(n)) AS x FROM ({}) WHERE total(array(n)) >= 0",
    "SELECT *, total(array(n)) AS x FROM ({}) WHERE n >= 0 AND total(array(k)) < 5",
    "SELECT *, total(array(sum(n) OVER (PARTITION BY n))) AS x FROM ({})".replace("*, ", "k, n, vals, "),
])
def test_a_python_function_beside_the_set(spark, numbers, question):
    spark.udf.register("total", lambda a: None if a is None else sum(a), "bigint")
    kept = spark.sql(question.format(JOINED)).localCheckpoint()
    assert sorted(tuple(r) for r in kept.select("n", "x").collect()) == [(n, n) for n in range(90)]
    assert kept.selectExpr("size(vals) AS s").distinct().collect()[0][0] == 30
    with pytest.raises(Exception, match="sort_array"):
        kept.collect()


def test_a_python_function_of_groups_beside_the_set(spark, numbers):
    spark.udf.register("total", lambda a: None if a is None else sum(a), "bigint")
    kept = spark.sql("SELECT k, collect_set(n) AS vals, total(array(count(*))) AS x FROM numbers GROUP BY k").localCheckpoint()
    assert sorted(tuple(r) for r in kept.selectExpr("k", "size(vals)", "x").collect()) == [(k, 30, 30) for k in range(3)]


def test_a_python_function_of_the_set_is_refused(spark, numbers):
    spark.udf.register("total", lambda a: None if a is None else sum(a), "bigint")
    with pytest.raises(Exception, match="sort_array"):
        spark.sql(f"SELECT k, total(vals) FROM ({JOINED})").localCheckpoint()
    assert spark.sql(f"SELECT total(sort_array(vals)) FROM ({SETS}) ORDER BY 1").collect()[0][0] == sum(range(0, 90, 3))


PACKED = f"SELECT k, n, to_json(struct(n % 2 = 0 AS p, n, CAST(NULL AS INT) AS gone, vals, CAST(n AS DECIMAL(9,2)) AS d)) AS dt FROM ({JOINED})"


@pytest.mark.parametrize("path, want", [
    ("$.p", lambda n: "true" if n % 2 == 0 else "false"),
    ("$.n", str),
    ("$.gone", lambda n: None),
    ("$.d", lambda n: f"{n}.0"),
    ("$.vals[99]", lambda n: None),
])
def test_a_field_of_json_beside_the_set(spark, numbers, path, want):
    spark.sql(PACKED).createOrReplaceTempView("packed")
    rows = spark.sql(f"SELECT n, get_json_object(dt, '{path}') FROM packed ORDER BY n").collect()
    assert [tuple(r) for r in rows] == [(n, want(n)) for n in range(90)]


def test_a_filter_by_a_field_of_json(spark, numbers):
    spark.sql(PACKED).createOrReplaceTempView("packed")
    kept = spark.sql("SELECT k, n FROM packed WHERE get_json_object(dt, '$.p') = 'true'").localCheckpoint()
    assert sorted(r.n for r in kept.collect()) == list(range(0, 90, 2))
    again = spark.sql("SELECT * FROM packed").localCheckpoint()
    assert again.where("get_json_object(dt, '$.p') = 'true'").count() == 45


@pytest.mark.parametrize("what", ["dt", "length(dt)", "get_json_object(dt, '$')", "get_json_object(dt, '$.vals')", "get_json_object(dt, '$.vals[0]')", "get_json_object(dt, '$.vals[*]')", "get_json_object(concat(dt, ''), '$.p')"])
def test_json_that_shows_the_set_is_refused(spark, numbers, what):
    spark.sql(PACKED).createOrReplaceTempView("packed")
    with pytest.raises(Exception, match="sort_array"):
        spark.sql(f"SELECT {what} AS x FROM packed").collect()


STRUCTS = "SELECT t.k, t.n, n % 2 = 0 AS picked, w.vals FROM numbers t LEFT JOIN (SELECT k, collect_set({}) AS vals FROM numbers GROUP BY k) w ON w.k = t.k"


@pytest.mark.parametrize("item", ["n", "named_struct('ym', CAST(n AS STRING), 'amount', CAST(n AS DECIMAL(38,0)))", "array(n)"])
def test_a_field_of_json_beside_a_set_of_anything(spark, numbers, item):
    spark.sql(STRUCTS.format(item)).localCheckpoint().createOrReplaceTempView("kept")
    spark.sql("SELECT k, n, to_json(struct(vals, picked)) AS dt FROM kept").createOrReplaceTempView("packed")
    want = list(range(0, 90, 2))
    assert sorted(r.n for r in spark.sql("SELECT n FROM packed WHERE get_json_object(dt, '$.picked') = 'true'").collect()) == want
    assert sorted(r.n for r in spark.sql("SELECT n FROM kept WHERE get_json_object(to_json(struct(vals, picked)), '$.picked') = 'true'").collect()) == want
    for path in ("$.vals", "$.vals[0]", "$.vals[0].ym", "$.vals[*].amount", "$.vals[0][0]"):
        for question in (f"SELECT get_json_object(dt, '{path}') FROM packed", f"SELECT get_json_object(to_json(struct(vals, picked)), '{path}') FROM kept"):
            with pytest.raises(Exception, match="UNSUPPORTED_FEATURE"):
                spark.sql(question).collect()


def test_the_order_of_a_small_set_is_known_everywhere(spark):
    """Up to 11 values, whichever way the tables go: answers of Spark 4.0.1."""
    rows = spark.sql("select id % 7 g, collect_set(id * 31 % 11) s from range(3000) group by g order by g").collect()
    assert rows[0].s == [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
