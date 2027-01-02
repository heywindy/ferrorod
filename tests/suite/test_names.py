"""Names that Spark makes up for columns. The answers are those of Spark 4.0.1."""
import pytest

NAMES = {
    "a AND b AND c": "((a AND b) AND c)",
    "a OR b OR c OR d": "((a OR b) OR (c OR d))",
    "a AND b AND c AND d AND e": "(((a AND b) AND c) AND (d AND e))",
    "a OR b OR c OR d OR e OR f OR g": "(((a OR b) OR (c OR d)) OR ((e OR f) OR g))",
    "a AND b AND c AND d OR e AND f OR g OR a OR b": "(((((a AND b) AND (c AND d)) OR (e AND f)) OR g) OR (a OR b))",
    "(a AND b) AND c AND d AND e": "(((a AND b) AND c) AND (d AND e))",
    "a AND b AND (c AND d) AND NOT e AND f": "(((a AND b) AND (c AND d)) AND ((NOT e) AND f))",
    "NOT (a AND b AND c AND d)": "(NOT ((a AND b) AND (c AND d)))",
}


@pytest.fixture
def flags(spark):
    return spark.sql("SELECT true a, false b, true c, false d, true e, false f, true g")


@pytest.mark.parametrize("text", NAMES)
def test_a_chain_is_read_as_a_balanced_tree(flags, text):
    assert flags.selectExpr(text).columns == [NAMES[text]]


def test_a_chain_of_columns_stays_as_it_was_built(flags):
    f = flags
    assert f.select(f.a & f.b & f.c & f.d & f.e).columns == ["((((a AND b) AND c) AND d) AND e)"]


# What Spark 4.0 calls the fields of a struct whose parts are groups, aggregates, windows, queries or drawn.
FIELDS = [
    ('select struct(first(id), 1) x from r', 'struct<col1:bigint,col2:int>'),
    ('select struct(g, max(id)) x from r group by g', 'struct<g:bigint,col2:bigint>'),
    ('select g, struct(g, sum(id), count(*)) x from r group by g', 'struct<g:bigint,col2:bigint,col3:bigint>'),
    ('select struct(g + 1, max(id)) x from r group by g + 1', 'struct<col1:bigint,col2:bigint>'),
    ('select struct(g k, max(id) m) x from r group by g', 'struct<k:bigint,m:bigint>'),
    ('select struct(st.p, max(id)) x from r group by st.p', 'struct<p:bigint,col2:bigint>'),
    ('select struct(r.g, min(t)) x from r group by r.g', 'struct<g:bigint,col2:string>'),
    ('select struct(row_number() over (order by id), id) x from r', 'struct<col1:int,id:bigint>'),
    ('select struct(g, sum(max(id)) over (order by g)) x from r group by g', 'struct<g:bigint,col2:bigint>'),
    ('select struct((select max(id) from r), 2) x', 'struct<col1:bigint,col2:int>'),
    ('select struct(id, (select max(id) from r), id + 1) x from r', 'struct<id:bigint,col2:bigint,col3:bigint>'),
    ('select struct(id in (select g from r), id) x from r', 'struct<col1:boolean,id:bigint>'),
    ('select array(struct(max(id), g)) x from r group by g', 'array<struct<col1:bigint,g:bigint>>'),
    ('select struct(upper(t), max(id)) x from r group by upper(t)', 'struct<col1:string,col2:bigint>'),
    ('select struct(*) x from (select g, max(id) m from r group by g)', 'struct<g:bigint,m:bigint>'),
    ('select struct(g, max(id)) x from r group by g order by struct(g, max(id)).g', 'struct<g:bigint,col2:bigint>'),
    ('select struct(g, t, grouping(g)) x from r group by cube(g, t)', 'struct<g:bigint,t:string,col3:tinyint>'),
    ("select named_struct('a', g, 'b', max(id)) x from r group by g", 'struct<a:bigint,b:bigint>'),
    ('select struct(monotonically_increasing_id(), id) x from r', 'struct<col1:bigint,id:bigint>'),
    ('select struct(uuid(), id) x from r', 'struct<col1:string,id:bigint>'),
]


@pytest.mark.parametrize("sql, kind", FIELDS)
def test_a_struct_keeps_the_names_of_what_it_is_made_of(spark, sql, kind):
    spark.sql("select id, id % 3 g, concat('t', id) t, named_struct('p', id, 'q', 1) st, array(id, 2) xs from range(9)").createOrReplaceTempView("r")
    d = spark.sql(sql)
    assert d.schema["x"].dataType.simpleString() == kind
    d.collect()


def test_the_names_of_fields_stand_in_json(spark):
    assert spark.sql("select to_json(struct(g, max(id), count(*) n)) x from values (1, 2) t(g, id) group by g").first().x == '{"g":1,"col2":2,"n":1}'
