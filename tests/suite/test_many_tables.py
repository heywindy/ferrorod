"""Joins of many tables, each large enough that they are put in a good order, and queries inside of queries over them. Worked out here once more in plain Python."""
import pytest

FACTS, PARTS, SHOPS = 150_000, 3_000, 40


@pytest.fixture(scope="module")
def tables(spark):
    spark.range(FACTS).selectExpr("id", "if(id % 9 = 0, null, id * 7 % 4000) part", "if(id % 23 = 0, null, id % 50) shop", "id % 100 n").createOrReplaceTempView("facts")
    spark.range(PARTS).selectExpr("if(id % 101 = 0, null, id) part", "id % 5 size", "concat('p', id % 10) name").createOrReplaceTempView("parts")
    spark.range(SHOPS).selectExpr("id shop", "id % 4 town").createOrReplaceTempView("shops")
    facts = [(i, None if i % 9 == 0 else i * 7 % 4000, None if i % 23 == 0 else i % 50, i % 100) for i in range(FACTS)]
    parts = [(None if i % 101 == 0 else i, i % 5, f"p{i % 10}") for i in range(PARTS)]
    return spark, facts, {p[0]: p for p in parts if p[0] is not None}, {i: i % 4 for i in range(SHOPS)}


def test_three_tables_by_where(tables):
    spark, facts, parts, shops = tables
    want = {}
    for i, p, s, n in facts:
        if p in parts and s in shops and shops[s] == 2 and parts[p][1] < 3:
            k = (parts[p][2], s); a, b = want.get(k, (0, 0)); want[k] = (a + 1, b + n)
    got = spark.sql("""select name, s.shop, count(*), sum(n) from parts p, facts f, shops s
                       where f.part = p.part and s.shop = f.shop and town = 2 and size < 3 group by name, s.shop""").collect()
    assert {(r[0], r[1]): (r[2], r[3]) for r in got} == want


def test_the_equality_stands_in_every_branch_of_an_or(tables):
    spark, facts, parts, shops = tables
    want = sum(1 for i, p, s, n in facts if p in parts and (parts[p][1] == 1 and n < 10 or parts[p][1] == 2 and n > 95))
    assert spark.sql("""select count(*) from facts f, parts p where (f.part = p.part and size = 1 and n < 10) or (f.part = p.part and size = 2 and n > 95)""").collect()[0][0] == want


def test_a_table_without_a_condition(tables):
    spark, facts, parts, shops = tables
    want = sum(1 for i, p, s, n in facts if n == 5 and p in parts) * 3
    assert spark.sql("select count(*) from facts f, parts p, (select shop from shops where shop < 3) s where f.part = p.part and n = 5").collect()[0][0] == want


def test_counts_for_each_row(tables):
    spark, facts, parts, shops = tables
    seen = {}
    for i, p, s, n in facts: seen[p, n < 50] = seen.get((p, n < 50), 0) + 1
    got = spark.sql("""select part, (select count(*) from facts f where f.part = p.part) c, (select count(*) from facts f where (f.part = p.part and n < 50) or (f.part = p.part and n > 98)) d
                       from parts p where size = 1 order by 1""").collect()
    late = {}
    for i, p, s, n in facts:
        if n < 50 or n > 98: late[p] = late.get(p, 0) + 1
    # NULL is equal to nothing, so nothing is counted for it.
    want = sorted(((q, seen.get((q, True), 0) + seen.get((q, False), 0), late.get(q, 0)) for q in parts if parts[q][1] == 1))
    none = sum(1 for i in range(PARTS) if i % 101 == 0 and i % 5 == 1)
    assert [tuple(r) for r in got] == [(None, 0, 0)] * none + want
    assert spark.sql("select count(*) from parts p where exists (select * from facts f where f.part = p.part and f.n = 7)").collect()[0][0] == len({p for i, p, s, n in facts if n == 7 and p in parts})
    assert spark.sql("select count(*) from facts where part in (select f.part from facts f, facts g where f.id = g.id)").collect()[0][0] == sum(1 for f in facts if f[1] is not None)


def test_order_by_the_place_of_a_key(spark):
    rows = "(values ('x', 'p', 1.5, 1), ('x', 'q', 2.5, 2), ('y', 'p', 3.5, 3), ('z', 'p', 0.5, 4)) t(a, c, b, n)"
    # The items stand in another order than the columns: the place is one of the items.
    assert [tuple(r) for r in spark.sql(f"select c, a from {rows} group by a, c order by 1, 2").collect()] == [("p", "x"), ("p", "y"), ("p", "z"), ("q", "x")]
    assert [tuple(r) for r in spark.sql(f"select n, c from {rows} group by c, n order by 1 desc").collect()] == [(4, "p"), (3, "p"), (2, "q"), (1, "p")]
    assert [tuple(r)[:1] for r in spark.sql(f"select a, sum(sum(b)) over (partition by a) from {rows} group by a, c order by 2 desc, 1").collect()] == [("x",), ("x",), ("y",), ("z",)]
