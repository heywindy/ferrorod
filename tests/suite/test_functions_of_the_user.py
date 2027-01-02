"""Functions of the user at every place of a query. The answers are those of Spark 4.0."""
import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType

ASKED = [
    ('SELECT a, up(a) x FROM (SELECT a, sum(a) OVER (PARTITION BY b) z FROM t) ORDER BY a',
     [(0, 1), (1, 2), (2, 3), (3, 4), (4, 5), (5, 6), (6, 7), (7, 8), (8, 9), (9, 10), (10, 11), (11, 12)]),
    ('SELECT a, neg(x) y FROM (SELECT a, up(a) x FROM (SELECT a, max(a) OVER (PARTITION BY b) m FROM t)) ORDER BY a',
     [(0, -1), (1, -2), (2, -3), (3, -4), (4, -5), (5, -6), (6, -7), (7, -8), (8, -9), (9, -10), (10, -11), (11, -12)]),
    ('SELECT l.a, l.x, r.x rx FROM (SELECT a, up(a) x FROM (SELECT DISTINCT a FROM t)) l JOIN (SELECT a, neg(a) x FROM (SELECT DISTINCT a FROM t)) r ON l.a=r.a ORDER BY 1',
     [(0, 1, 0), (1, 2, -1), (2, 3, -2), (3, 4, -3), (4, 5, -4), (5, 6, -5), (6, 7, -6), (7, 8, -7), (8, 9, -8), (9, 10, -9), (10, 11, -10), (11, 12, -11)]),
    ('WITH c AS (SELECT a, b, count(*) OVER (PARTITION BY b) n FROM t), d AS (SELECT a, up(n) u FROM c) SELECT c.a, d.u, say(c.a) FROM c JOIN d ON c.a=d.a ORDER BY 1',
     [(0, 5, '<0>'), (1, 5, '<1>'), (2, 5, '<2>'), (3, 5, '<3>'), (4, 5, '<4>'), (5, 5, '<5>'), (6, 5, '<6>'), (7, 5, '<7>'), (8, 5, '<8>'), (9, 5, '<9>'), (10, 5, '<10>'), (11, 5, '<11>')]),
    ('SELECT x.v v1, y.v v2 FROM (WITH c AS (SELECT 1 k) SELECT up(k) v FROM (SELECT * FROM c)) x CROSS JOIN (WITH c AS (SELECT 100 k) SELECT up(k) v FROM (SELECT * FROM c)) y',
     [(2, 101)]),
    ('WITH c AS (SELECT 1 k), d AS (SELECT * FROM c) SELECT (SELECT max(up(k)) FROM (SELECT * FROM d)) p, q.v FROM (WITH c AS (SELECT 5 k), d AS (SELECT * FROM c) SELECT up(k) v FROM (SELECT * FROM d)) q',
     [(2, 6)]),
    ('SELECT up(a) x FROM (SELECT a FROM t WHERE a > 3) WHERE neg(a) < -5 ORDER BY 1',
     [(7,), (8,), (9,), (10,), (11,), (12,)]),
    ('SELECT b, sum(up(a)) x, up(cast(sum(a) AS INT)) y FROM (SELECT a, b FROM t WHERE a <> 2) GROUP BY b HAVING neg(b) <= 0 ORDER BY b',
     [(0, 22, 19), (1, 26, 23), (2, 27, 25)]),
    ('SELECT a, row_number() OVER (PARTITION BY up(b) ORDER BY neg(a)) r FROM (SELECT * FROM t) ORDER BY a',
     [(0, 4), (1, 4), (2, 4), (3, 3), (4, 3), (5, 3), (6, 2), (7, 2), (8, 2), (9, 1), (10, 1), (11, 1)]),
    ('SELECT a FROM (SELECT * FROM t) WHERE up(a) IN (SELECT up(b) FROM (SELECT * FROM t)) ORDER BY a',
     [(0,), (1,), (2,)]),
    ('SELECT up(a) x FROM (SELECT * FROM t WHERE a < 3) UNION ALL SELECT neg(a) FROM (SELECT * FROM t WHERE a < 3) ORDER BY 1',
     [(-2,), (-1,), (0,), (1,), (2,), (3,)]),
    ('SELECT o.a, (SELECT max(up(i.a)) FROM (SELECT * FROM t) i WHERE i.b = o.b) m FROM t o ORDER BY 1',
     [(0, 10), (1, 11), (2, 12), (3, 10), (4, 11), (5, 12), (6, 10), (7, 11), (8, 12), (9, 10), (10, 11), (11, 12)]),
    ('SELECT a FROM (SELECT a, up(a) x, neg(a) y FROM (SELECT * FROM t)) WHERE x > 5 ORDER BY neg(a) LIMIT 3',
     [(11,), (10,), (9,)]),
]


@pytest.fixture
def numbers(spark):
    spark.udf.register("up", lambda x: None if x is None else x + 1, IntegerType())
    spark.udf.register("neg", lambda x: None if x is None else -x, IntegerType())
    spark.udf.register("say", lambda x: "<%s>" % x, StringType())
    spark.sql("SELECT cast(id AS INT) a, cast(id % 3 AS INT) b FROM range(12)").createOrReplaceTempView("t")
    yield spark
    spark.catalog.dropTempView("t")


@pytest.mark.parametrize("query, rows", ASKED)
def test_a_function_in_a_query(numbers, query, rows):
    assert [tuple(r) for r in numbers.sql(query).collect()] == rows


def test_a_function_runs_once_for_a_row(numbers, tmp_path):
    seen = tmp_path / "seen"
    path = str(seen)

    def noted(x):
        with open(path, "a") as f:
            f.write("%d\n" % x)
        return x * 2

    numbers.udf.register("noted", noted, LongType())
    made = numbers.sql("SELECT noted(z) w FROM (SELECT a, sum(a) OVER (PARTITION BY b) z FROM t) WHERE a < 6")
    assert sorted(r.w for r in made.collect()) == [36, 36, 44, 44, 52, 52]
    assert len(seen.read_text().split()) == 6


def test_a_view_with_a_function_keeps_its_rows_after_a_question_for_its_columns(numbers):
    numbers.sql("SELECT a, up(a) x FROM t").createOrReplaceTempView("made")
    made = numbers.sql("SELECT x FROM made WHERE a = 4")
    assert made.columns == ["x"]
    assert made.collect()[0].x == 5
    assert numbers.table("made").agg(F.sum("x")).collect()[0][0] == 78
    numbers.catalog.dropTempView("made")
