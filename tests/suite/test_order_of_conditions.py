"""Spark asks what WHERE says before it joins, so a row that is sent away anyway cannot make the condition of the join fail."""
import pytest

GOOD = "o.cn RLIKE '^[0-9]+$'"
JOIN = "a ON a.cn = CAST(o.cn AS BIGINT)"


@pytest.fixture(autouse=True)
def tables(spark):
    spark.sql("SELECT * FROM VALUES ('12', 'm'), ('T-1', 'm') v(cn, e)").createOrReplaceTempView("o")
    spark.sql("SELECT * FROM VALUES (12L, 'm') v(cn, e)").createOrReplaceTempView("a")


@pytest.mark.parametrize("text, want", [(f"SELECT o.cn FROM o {kind} JOIN {JOIN} WHERE {GOOD}", want) for kind, want in {
    "LEFT": [("12",)], "INNER": [("12",)], "RIGHT": [("12",)], "FULL": [("12",)], "LEFT SEMI": [("12",)], "LEFT ANTI": []}.items()] + [
    (f"SELECT o.cn FROM o LEFT JOIN {JOIN} LEFT JOIN a b ON b.cn = CAST(o.cn AS BIGINT) WHERE {GOOD}", [("12",)]),
    (f"SELECT cn FROM (SELECT o.cn, a.e FROM o LEFT JOIN {JOIN}) WHERE cn RLIKE '^[0-9]+$'", [("12",)]),
    (f"SELECT o.cn FROM o INNER JOIN {JOIN} AND {GOOD}", [("12",)]),
    (f"WITH x AS (SELECT o.cn, a.e FROM o LEFT JOIN {JOIN}) SELECT cn FROM x WHERE cn RLIKE '^[0-9]+$'", [("12",)]),
    (f"WITH x AS (SELECT o.cn, a.e FROM o LEFT JOIN {JOIN}) SELECT p.cn FROM o p JOIN x q ON p.cn = q.cn WHERE p.cn RLIKE '^[0-9]+$'", [("12",)]),
    (f"WITH x AS (SELECT o.cn, a.e FROM o LEFT JOIN {JOIN}) SELECT p.cn FROM x q JOIN o p ON p.cn = q.cn WHERE p.cn RLIKE '^[0-9]+$'", [("12",)]),
    (f"WITH x AS (SELECT o.cn, a.e FROM o LEFT JOIN {JOIN}) SELECT p.cn FROM o p JOIN x q USING (cn) WHERE p.cn RLIKE '^[0-9]+$'", [("12",)]),
    (f"WITH x AS (SELECT o.cn, a.e FROM o LEFT JOIN {JOIN}) SELECT p.cn FROM o p LEFT SEMI JOIN x q ON p.cn = q.cn WHERE p.cn RLIKE '^[0-9]+$'", [("12",)]),
    (f"WITH x AS (SELECT o.cn, a.e FROM o LEFT JOIN {JOIN}) SELECT p.cn FROM o p FULL JOIN x q ON p.cn = q.cn WHERE p.cn RLIKE '^[0-9]+$'", [("12",)]),
    (f"WITH x AS (SELECT o.cn, a.e FROM o LEFT JOIN {JOIN}) SELECT p.cn FROM x q FULL JOIN o p ON p.cn = q.cn WHERE p.cn RLIKE '^[0-9]+$'", [("12",)]),
    (f"WITH x AS (SELECT o.cn, a.e FROM o LEFT JOIN {JOIN}) SELECT p.cn FROM o p, x q WHERE p.cn = q.cn AND p.cn RLIKE '^[0-9]+$'", [("12",)]),
    (f"WITH x AS (SELECT o.cn, a.e FROM o LEFT JOIN {JOIN}), y AS (SELECT cn c FROM x) SELECT c FROM y WHERE c RLIKE '^[0-9]+$'", [("12",)]),
    (f"SELECT o.cn FROM o WHERE {GOOD} AND NOT EXISTS (SELECT 1 FROM a WHERE a.cn = CAST(o.cn AS BIGINT) + 1)", [("12",)]),
    ("SELECT k, x FROM (SELECT cn k, max(CAST(cn AS BIGINT)) x FROM o GROUP BY cn) WHERE k RLIKE '^[0-9]+$'", [("12", 12)]),
])
def test_where_comes_first(spark, text, want):
    assert [tuple(r) for r in spark.sql(text).collect()] == want


@pytest.mark.parametrize("text", [
    f"SELECT o.cn FROM o LEFT JOIN {JOIN} AND {GOOD}",
    f"WITH x AS (SELECT o.cn, a.e FROM o LEFT JOIN {JOIN}) SELECT cn FROM x",
    "SELECT k, x FROM (SELECT e k, max(CAST(cn AS BIGINT)) x FROM o GROUP BY e) WHERE k = 'm'",
])
def test_a_row_that_stays_still_fails(spark, text):
    with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
        spark.sql(text).collect()


# For each kind of join and both orders of its sides what Spark 4.0 gives for the five conditions: `+` both good rows, `0` none, `!` CAST_INVALID_INPUT.
OUTER = {("LEFT", "p q"): "++++0", ("LEFT", "q p"): "+!++!", ("RIGHT", "p q"): "+!++!", ("RIGHT", "q p"): "++++0", ("FULL", "p q"): "+!++0", ("FULL", "q p"): "+!++0"}


@pytest.mark.parametrize("kind, sides", OUTER)
def test_an_outer_join_that_is_none(spark, kind, sides):
    """The side `q` holds a row that cannot be read. It is gone if WHERE sends every row away in which one side is missing."""
    spark.sql("SELECT * FROM VALUES ('12', 'm'), ('T-1', 'm'), ('012', 'm') v(cn, e)").createOrReplaceTempView("o")
    source = {"p": "o p", "q": "x q"}
    left, right = sides.split()
    said = ""
    for where in ("p.cn RLIKE '^[0-9]+$'", "(p.cn RLIKE '^[0-9]+$' OR p.cn IS NULL)", "q.cn RLIKE '^[0-9]+$'", "p.e IS NOT NULL AND q.cn RLIKE '^[0-9]+$'", "p.cn RLIKE '^[0-9]+$' AND q.n IS NULL"):
        text = f"WITH x AS (SELECT o.cn, CAST(o.cn AS BIGINT) n FROM o LEFT JOIN {JOIN}) SELECT p.cn a, q.cn b FROM {source[left]} {kind} JOIN {source[right]} ON p.cn = q.cn WHERE {where}"
        try:
            rows = sorted(tuple(r) for r in spark.sql(text).collect())
            assert rows in ([], [("012", "012"), ("12", "12")])
            said += "+" if rows else "0"
        except AssertionError:
            raise
        except Exception as e:
            assert "CAST_INVALID_INPUT" in str(e)
            said += "!"
    assert said == OUTER[kind, sides]
