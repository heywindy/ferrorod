"""What Databricks answered, on a serverless SQL warehouse: ferrorod with FERROROD_DIALECT=databricks gives the same."""
import pytest

# A query, and its rows as text, or `!` and how the error begins.
ANSWERS = [
    ("SELECT try_to_date('2026-12-31')", '2026-12-31'),
    ("SELECT try_to_date('20261231','yyyyMMdd')", '2026-12-31'),
    ("SELECT try_to_date('x')", 'None'),
    ("SELECT try_to_date('')", 'None'),
    ('SELECT try_to_date(NULL)', 'None'),
    ("SELECT try_to_date('2026-02-30')", 'None'),
    ("SELECT try_to_date('2026-13-01')", 'None'),
    ("SELECT try_to_date('20261231')", 'None'),
    ("SELECT try_to_date('2026-12-31 10:00:00')", '2026-12-31'),
    ("SELECT try_to_date(' 2026-12-31')", '2026-12-31'),
    ("SELECT try_to_date('2026/1/5','yyyy/M/d')", '2026-01-05'),
    ("SELECT try_to_date('31/12/2026','dd/MM/yyyy')", '2026-12-31'),
    ("SELECT try_to_date('2026-12','yyyy-MM')", '2026-12-01'),
    ("SELECT try_to_date('26-1-5','yy-M-d')", '2026-01-05'),
    ("SELECT try_to_date('2026年1月5日','yyyy年M月d日')", '2026-01-05'),
    ("SELECT try_to_date('2026-12-31','yyyyMMdd')", 'None'),
    ("SELECT try_to_date(TIMESTAMP'2026-12-31 23:00:00')", '2026-12-31'),
    ('SELECT j:a.b::int FROM (SELECT \'{"a":{"b":7},"c":[1,"q"],"d e":true,"s":null}\' j)', '7'),
    ('SELECT j:A.b FROM (SELECT \'{"a":{"b":7},"c":[1,"q"],"d e":true,"s":null}\' j)', '7'),
    ('SELECT j:`a`.b FROM (SELECT \'{"a":{"b":7},"c":[1,"q"],"d e":true,"s":null}\' j)', '7'),
    ('SELECT j:[\'d e\'] FROM (SELECT \'{"a":{"b":7},"c":[1,"q"],"d e":true,"s":null}\' j)', 'true'),
    ('SELECT j:khong_co FROM (SELECT \'{"a":{"b":7},"c":[1,"q"],"d e":true,"s":null}\' j)', 'None'),
    ('SELECT j:s FROM (SELECT \'{"a":{"b":7},"c":[1,"q"],"d e":true,"s":null}\' j)', 'None'),
    ('SELECT j:c[*].k AS x FROM (SELECT \'{"c":[{"k":1},{"k":"b"}]}\' j)', '[1,"b"]'),
    ('SELECT j:c[9] AS x FROM (SELECT \'{"c":[{"k":1},{"k":"b"}]}\' j)', 'None'),
    ('SELECT j:c FROM (SELECT \'{"c":[{"k":1},{"k":"b"}]}\' j)', '[{"k":1},{"k":"b"}]'),
    ('SELECT j:c[*].k FROM (SELECT \'{"c":[{"k":1},{"k":"b"}]}\' j)', '[1,"b"]'),
    ('SELECT j:o FROM (SELECT \'{"o":{ "k" : 1 }}\' j)', '{"k":1}'),
    ("SELECT j:a FROM (SELECT 'abc' j)", 'None'),
    ('SELECT j:A FROM (SELECT \'{"a":{"b":7},"A":1,"d e":true}\' j)', '! [MULTIPLE_MATCHING_FIELDS_FOR_PATH] Found multiple fields ([a, A]) for the path $.A. Quote'),
    ('SELECT j:`A` FROM (SELECT \'{"a":{"b":7},"A":1,"d e":true}\' j)', '! [MULTIPLE_MATCHING_FIELDS_FOR_PATH] Found multiple fields ([a, A]) for the path $.A'),
    ('SELECT j:a FROM (SELECT \'{"a":{"b":7},"A":1,"d e":true}\' j)', '! [MULTIPLE_MATCHING_FIELDS_FOR_PATH] Found multiple fields ([a, A]) for the path $.a'),
    ('SELECT j:a:b FROM (SELECT \'{"a":{"b":7},"A":1,"d e":true}\' j)', '! [MULTIPLE_MATCHING_FIELDS_FOR_PATH] Found multiple fields ([a, A]) for the path $.a'),
    ('SELECT j:[\'A\'] FROM (SELECT \'{"a":{"b":7},"A":1,"d e":true}\' j)', '1'),
    ('SELECT j:a.b FROM (SELECT \'{"a":{"b":7},"A":1,"d e":true}\' j)', '7'),
    ('SELECT j:[\'a\'].b FROM (SELECT \'{"a":{"b":7},"A":1,"d e":true}\' j)', '7'),
    ('SELECT j:[\'a\'][\'b\'] FROM (SELECT \'{"a":{"b":7},"A":1,"d e":true}\' j)', '7'),
    ('SELECT typeof(j:a) AS x FROM (SELECT \'{"a":{"b":7},"A":1,"d e":true}\' j)', 'string'),
    ('SELECT v:A.B FROM (SELECT parse_json(\'{"a":{"b":7},"A":1,"d e":true}\') v)', 'None'),
    ('SELECT v:a.B FROM (SELECT parse_json(\'{"a":{"b":7},"A":1,"d e":true}\') v)', 'None'),
    ('SELECT v:a.b FROM (SELECT parse_json(\'{"a":{"b":7},"A":1,"d e":true}\') v)', '7'),
    ('SELECT v:[\'a\'].b FROM (SELECT parse_json(\'{"a":{"b":7},"A":1,"d e":true}\') v)', '7'),
    ('SELECT v:A FROM (SELECT parse_json(\'{"a":{"b":7},"A":1,"d e":true}\') v)', '1'),
    ('SELECT v:a.b::int FROM (SELECT parse_json(\'{"a":{"b":7},"A":1,"d e":true}\') v)', '7'),
    ('SELECT typeof(v:a) AS x FROM (SELECT parse_json(\'{"a":{"b":7},"A":1,"d e":true}\') v)', 'variant'),
    ('SELECT j:c[*].k FROM (SELECT \'{"c":[{"k":1}]}\' j)', '[1]'),
    ('SELECT j:c[*].k FROM (SELECT \'{"c":[]}\' j)', '[]'),
    ('SELECT j:c[*].k FROM (SELECT \'{"c":[{"k":null},{"k":2}]}\' j)', '[null,2]'),
    ('SELECT j:c[-1] FROM (SELECT \'{"c":[{"k":1}]}\' j)', '! [INVALID_EXTRACT_BASE_FIELD_TYPE]'),
    ('SELECT k, count(*) c FROM VALUES (1),(1),(2) t(k) GROUP BY k QUALIFY row_number() OVER (ORDER BY c DESC)=1', '1,2'),
    ('SELECT k, count(*) c FROM VALUES (1),(1),(2) t(k) GROUP BY k QUALIFY row_number() OVER (ORDER BY count(*) DESC)=1', '! [MISSING_GROUP_BY] The query does not include'),
    ('SELECT k FROM VALUES (1),(1),(2) t(k) QUALIFY k=1', '! QUALIFY must be used with at least one window function in SELECT or in the qualify condition.'),
    ('SELECT k, count(*) k2 FROM VALUES (1),(1),(2) t(k) GROUP BY k QUALIFY row_number() OVER (ORDER BY k2 DESC)=1 AND count(*)>1', '! Aggregate functions are not supported in QUALIFY'),
    ('SELECT k AS x, 10-k AS k FROM VALUES (1),(2) t(k) QUALIFY row_number() OVER (ORDER BY k)=1', '1,9'),
    ('SELECT k, row_number() OVER (ORDER BY k) n FROM VALUES (1),(1),(2) t(k) QUALIFY n=3', '2,3'),
    ("SELECT charindex('b','abc')", '2'),
    ("SELECT charindex('b','abcb',3)", '4'),
    ("SELECT charindex('z','abc')", '0'),
    ("SELECT charindex(NULL,'a')", 'None'),
    ("SELECT charindex('b','abc',0)", '0'),
    ("SELECT charindex('','abc')", '1'),
    ("SELECT charindex('b','abc',NULL)", '0'),
    ('SELECT j:c[1]::string AS x FROM (SELECT \'{"c":[1,"q"]}\' j)', 'q'),
]


@pytest.mark.parametrize("query,answer", ANSWERS)
def test_answer(spark, query, answer):
    if answer.startswith("! "):
        with pytest.raises(Exception) as e: spark.sql(query).collect()
        assert str(e.value).startswith(answer[2:])
    else:
        assert ";".join(",".join(map(str, r)) for r in spark.sql(query).collect()) == answer


def test_names_of_columns(spark):
    j = "SELECT %s FROM (SELECT '{\"a\":{\"b\":7},\"d e\":true}' j)"
    for item, name in [("j:a.b", "b"), ("j:['d e']", "d e"), ("j:a.b::int", "b"), ("charindex('b','abc')", "charindex(b, abc, 1)"), ("try_to_date('2026-12-31')", "try_to_date(2026-12-31)")]:
        assert spark.sql(j % item).columns == [name]
