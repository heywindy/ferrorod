"""Large tables go another way than small ones: in pieces, on all cores. A table that is there many times has to give each time what it gives once."""
import json
import pathlib

import pytest

# What Spark 4.0 gives for one copy.
RECORDED = json.loads(pathlib.Path(__file__).with_name("large_nested.json").read_text())
COPIES = 6000
ROWS = """
SELECT * FROM VALUES
 (1, 1, DATE'2024-01-05', 10, 'n1', 1.5D, true, 1.10BD), (1, 1, DATE'2024-01-05', 10, 'n1', -0.0D, false, 1.10BD),
 (1, 2, DATE'2024-02-01', 20, 'n2', 0.0D, NULL, 2.20BD), (1, 2, NULL, 30, 'é', double('NaN'), true, NULL),
 (2, 1, DATE'2024-03-01', NULL, NULL, NULL, false, 0.00BD), (2, 1, DATE'2024-03-02', 5, '', -1e300D, false, -7.77BD),
 (3, 1, NULL, NULL, NULL, NULL, NULL, NULL),
 (4, 3, DATE'1969-12-31', -1, 'a longer name than eight', 2D, true, 9.99BD), (4, 3, DATE'1969-12-30', -2, 'z', 3D, true, 9.98BD),
 (4, 3, DATE'2030-01-01', 7, 'n1', 2D, true, 9.99BD), (4, 4, DATE'2030-01-02', 8, 'n2', 1D, false, 1.00BD), (4, 4, DATE'2030-01-02', 8, 'n2', 1D, false, 1.00BD)
 AS v(k, a, d, s, n, x, f, m)"""
RECORD = "named_struct('d', d, 'n', n, 'x', x)"
ITEMS = f"CASE WHEN s > 5 THEN {RECORD} END"
OVER = "OVER (PARTITION BY c, k)"

QUESTIONS = {
    "sets of structs": f"SELECT c, k, s, collect_set({ITEMS}) {OVER} v FROM t",
    "lists of structs": f"SELECT c, k, s, sort_array(collect_list(named_struct('d', d, 'n', n)) {OVER}) v FROM t",
    "sets of text": f"SELECT c, k, s, collect_set(n) {OVER} v, collect_set(s) {OVER} w, collect_set(m) {OVER} u FROM t",
    "other aggregates": f"SELECT c, k, s, min(n) {OVER} v1, max(n) {OVER} v2, min(x) {OVER} v3, max(x) {OVER} v4, bool_or(f) {OVER} v5, "
                        f"bool_and(f) {OVER} v6, max(f) {OVER} v7, sum(s) {OVER} v8, avg(s) {OVER} v9, count(n) {OVER} v10, min(d) {OVER} v11, sum(m) {OVER} v12, max({RECORD}) {OVER} v13 FROM t",
    "conditions over sets": f"SELECT c, k, s, exists(w, y -> y.n <> n AND y.d > d) v1, forall(w, y -> y.x >= x) v2, filter(w, y -> y.d >= d) v3, "
                            f"transform(w, (y, i) -> named_struct('i', i, 'l', length(y.n), 'k', k)) v4, size(w) v5, get(w, 0).n v6, w.d v7 FROM (SELECT *, collect_set({ITEMS}) {OVER} w FROM t)",
    "sets of sets": f"SELECT c, k, s, collect_set(array(s, a)) {OVER} v1, collect_set(w) {OVER} v2 FROM (SELECT *, collect_set(s) OVER (PARTITION BY c, k, a) w FROM t)",
    "windows in each other": f"SELECT c, k, s, max(size(w)) OVER (PARTITION BY c, k, a) v1, rank() OVER (PARTITION BY c, k ORDER BY s, n) v2, max(v) {OVER} v3 FROM "
                             f"(SELECT *, exists(w, y -> y.n = 'n1') v FROM (SELECT *, collect_set({ITEMS}) {OVER} w FROM t))",
    "lists that are NULL": f"SELECT c, k, s, exists(w, y -> y > s) v1, transform(w, y -> y + s) v2, size(w) v3, filter(w, (y, i) -> i > 0) v4 FROM (SELECT *, IF(s > 7, array(s, 1, NULL, a), IF(s IS NULL, NULL, array())) w FROM t)",
    "CASE": "SELECT c, k, s, CASE WHEN s < 0 THEN n WHEN s IS NULL THEN 'none' WHEN s > 9 THEN concat(n, '!') END v1, CASE WHEN s <> 0 THEN 100 / s ELSE 0 END v2, "
            "CASE WHEN f THEN x WHEN NOT f THEN -x END v3, CASE WHEN s > 100 THEN 1 END v4, IF(s < 0, sqrt(-s), NULL) v5, CASE WHEN s > 5 THEN m ELSE 0.00BD END v6 FROM t",
    "structs": f"SELECT c, k, s, r, r.n v1, r.d v2, r IS NULL v3, r = lag_r v4, coalesce(r, {RECORD}) v5 FROM (SELECT *, {ITEMS} r, IF(s > 8, {RECORD}, NULL) lag_r FROM t)",
    "groups": f"SELECT c, k, max(f) v1, min(f) v2, max(n) v3, min(n) v4, max(x) v5, bool_or(s > 9) v6, every(s > -5) v7, count(*) v8, max(size(w)) v9, sort_array(collect_set({RECORD})) v10 "
              f"FROM (SELECT *, collect_set(n) {OVER} w FROM t) GROUP BY c, k",
    "groups by structs": f"SELECT c, r, l, count(*) v FROM (SELECT c, named_struct('n', n, 'x', x) r, array(s, a) l FROM t) GROUP BY c, r, l",
    "a join and a union": f"SELECT l.c, l.k, l.s, l.w v1, r.w v2 FROM (SELECT *, collect_set(n) {OVER} w FROM t) l LEFT JOIN (SELECT c, k, sort_array(array_agg(a)) w FROM t WHERE k < 3 GROUP BY c, k) r ON l.c = r.c AND l.k = r.k "
                          f"UNION ALL SELECT c, k, s, array(n), array(a) FROM t",
}


def answers(spark, copies, question):
    # The copies stand mixed, so that a window has something to put in order.
    spark.sql(f"SELECT id AS c, v.* FROM ({ROWS}) v CROSS JOIN range({copies})").createOrReplaceTempView("t")
    out = {}
    for row in spark.sql(question).collect():
        out.setdefault(row[0], []).append(repr(tuple(row)[1:]))
    return {c: sorted(rows) for c, rows in out.items()}


@pytest.fixture(autouse=True)
def tidy(spark):
    yield
    spark.catalog.dropTempView("t")


@pytest.mark.parametrize("name", QUESTIONS)
def test_each_copy_gives_what_one_gives(spark, name):
    once = answers(spark, 1, QUESTIONS[name])[0]
    many = answers(spark, COPIES, QUESTIONS[name])
    assert len(many) == COPIES
    assert once == RECORDED[name]
    wrong = {c: rows for c, rows in many.items() if rows != once}
    assert not wrong, (len(wrong), once, next(iter(wrong.items())))


@pytest.mark.parametrize("ansi", ["true", "false"])
def test_the_first_error_of_many_rows(spark, ansi):
    before = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", ansi)
    try:
        asked = spark.sql("SELECT max(CASE WHEN id <> 150000 THEN 7 DIV (id - 150000) ELSE 0 END) FROM range(200000)")
        assert asked.collect()[0][0] == 7
        wrong = spark.sql("SELECT sum(CAST(IF(id = 190000, 'x', IF(id = 140000, 'first', '1')) AS INT)) FROM range(200000)")
        if ansi == "false":
            assert wrong.collect()[0][0] == 199998
        else:
            with pytest.raises(Exception, match="CAST_INVALID_INPUT"):
                wrong.collect()
    finally:
        spark.conf.set("spark.sql.ansi.enabled", before)

