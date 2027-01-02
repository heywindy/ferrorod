"""A list or a set of a GROUP BY with many groups, what stands beside it, and when nobody can know its order. Answers of Spark 4.0.1, without the order of the rows.
tests/tasks.py asks about random tables; here are other aggregates, queries around them, settings, and DECIMAL that comes near its bound."""
import contextlib
import hashlib
import json
import os
import pathlib

import pytest

KEPT = pathlib.Path(__file__).parent / "tasks.json"
LIMIT, MAP, PARTS, ADAPTIVE = "spark.sql.objectHashAggregate.sortBased.fallbackThreshold", "spark.sql.execution.useObjectHashAggregateExec", "spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled"
APART = "spark.sql.adaptive.coalescePartitions.enabled"
ROWS = """select id, (id * 7919) % 997 % {0} k, (id * 31) % 40 v, cast((id * 17) % 9 as string) t, ((id * 37) % 101) / 7D x, cast((id * 53) % 1000 as decimal(30,2)) w, if(id % 13 = 0, null, (id * 7919) % 997 % {0}) n,
    cast(if((id * 71) % 1009 % 2 = 0, 1, -1) * 4e37 as decimal(38,0)) b from range(0, {1}, 1, {2})"""
BESIDE = {
    "lists": "collect_list(v), array_agg(t)", "set": "collect_set(v), first(id)", "percentile": "percentile(v, 0.5), first(id), sum(x)", "median": "median(v), stddev(x), last(id)",
    "approx": "approx_percentile(v, 0.5), first(id), sum(x)", "pairs": "collect_list(v), corr(x, v), regr_slope(x, v), skewness(x), avg(x), sum(w), avg(w)", "text": "max(t), first(id), last(id), sum(x), max_by(id, t)",
    "texts": "first(t), sum(x), avg(x)", "listagg": "listagg(t, '-'), listagg(t, '-') within group (order by t), sum(x)", "min_by": "min_by(id, v % 3), collect_list(t), bit_xor(v)",
    "counts": "collect_list(v), count(*), sum(v), max(x), min(t)", "filter": "collect_list(v) filter (where v > 7), sum(x) filter (where v % 2 = 0)", "wide": "collect_list(v), sum(b)"}
AROUND = {
    "having": "select k, collect_list(v) l from v group by k having count(*) > 7", "keys asked later": "select k, l from (select k, collect_list(v) l, sum(x) s from v group by k) where k % 3 = 0",
    "not read": "select k, s from (select k, collect_list(v) l, sum(x) s from v group by k)", "sorted": "select k, collect_list(id) from (select * from v order by v, id) group by k",
    "groups of groups": "select k % 150, collect_list(c) from (select k, v, count(*) c from v group by k, v) group by k % 150", "a constant": "select k, 1 o, collect_list(id) from v group by k, 1 + 1",
    "a key twice": "select k, n, collect_list(id) from v group by k, n, k", "union": "select k, collect_list(id) from (select * from v union all select * from v) group by k",
    "window": "select k, collect_list(r) from (select k, row_number() over (partition by v order by id) r from v) group by k", "few": "select k % 20, collect_list(id) from v group by k % 20"}
SETTINGS = [{ADAPTIVE: "false"}, {PARTS: "1"}, {LIMIT: "5"}, {LIMIT: "1"}, {MAP: "false"}, {ADAPTIVE: "false", LIMIT: "3", PARTS: "3"},
            {APART: "false"}]


def questions():
    for table in [(200, 1500, 3), (140, 400, 1), (100, 900, 4), (300, 2400, 5)]:
        for key in "kn":
            for name, what in BESIDE.items():
                yield f"{table} {key} {name}", table, {}, f"select {key}, {what} from v group by {key}"
    for name, q in AROUND.items():
        yield name, (200, 1500, 3), {}, q
    for some in SETTINGS:
        for name in ("lists", "set", "pairs", "text", "wide"):
            yield f"{' '.join(('apart' if k == APART else k.split('.')[-1]) + '=' + v for k, v in some.items())} {name}", (200, 1500, 3), some, f"select n, {BESIDE[name]} from v group by n"


@contextlib.contextmanager
def set_to(spark, settings):
    before = {k: spark.conf.get(k, None) for k in settings}
    try:
        for k, v in settings.items():
            spark.conf.set(k, v)
        yield
    finally:
        for k, v in before.items():
            spark.conf.unset(k) if v is None else spark.conf.set(k, v)


USUAL = {"spark.sql.ansi.enabled": "false", ADAPTIVE: "true", PARTS: "200"}


def answers(spark):
    out, made = {}, None
    with set_to(spark, USUAL):
        for name, table, settings, q in questions():
            if table != made:
                spark.sql(ROWS.format(*table)).createOrReplaceTempView("v")
                made = table
            with set_to(spark, settings):
                rows = sorted(map(repr, spark.sql(q).collect()))
            out[name] = f"{len(rows)} {hashlib.md5(chr(10).join(rows).encode()).hexdigest()[:12]}"
    spark.catalog.dropTempView("v")
    return out


def test_what_stands_beside_a_list(spark):
    want = json.loads(KEPT.read_text())
    # As large, the order of the groups below is forgotten on purpose, and then the list over them is refused.
    if os.environ.get("FERROROD_PATHS") == "large":
        del AROUND["groups of groups"], want["groups of groups"]
    got = answers(spark)
    assert {k: (got.get(k), v) for k, v in want.items() if got.get(k) != v} == {}


OPEN = {
    "grouping sets": "select k, v, collect_list(id) l from v group by rollup(k, v)",
    "distinct beside it": "select k, count(distinct v), collect_list(id) l from v group by k",
    "a file": "select k, collect_list(id) l from files group by k",
    "a digit beside it": "select k, sum(x) s, sort_array(collect_list(id)) l from files group by k",
}


def test_lists_over_a_join_of_which_both_sides_are_known(spark):
    spark.sql(ROWS.format(200, 1500, 3)).createOrReplaceTempView("v")
    with set_to(spark, USUAL):
        rows = sorted(map(str, spark.sql("select v.k, collect_list(w.id) l from v join v w on v.id = w.id group by v.k").collect()))
    # Spark gave the same three times.
    assert rows[0] == "Row(k=0, l=[0, 913, 934, 955, 976, 997])" and hashlib.md5(str(rows).encode()).hexdigest()[:10] == "4748d230c9"
    spark.catalog.dropTempView("v")


def test_an_open_order_is_refused_only_where_it_is_read(spark, tmp_path):
    spark.sql(ROWS.format(200, 1500, 3)).createOrReplaceTempView("v")
    spark.table("v").write.parquet(str(tmp_path / "t"))
    spark.read.parquet(str(tmp_path / "t")).createOrReplaceTempView("files")
    with set_to(spark, USUAL):
        for name, q in OPEN.items():
            with pytest.raises(Exception, match="sort_array|without that aggregate|their order is open"):
                spark.sql(q).collect()
            # Its length, its items in order and the counts beside it are known.
            rows = spark.sql(f"select sum(size(l)) n, min(sort_array(l)) least, count(*) c from ({q})").collect()
            assert rows[0].n == (3 * 1500 if name == "grouping sets" else 1500) and rows[0].least[0] == 0, name
        # All rows of a group have the same key, whatever their order. But 0.0 and -0.0 are one key and two values.
        got = spark.sql("select k, first(k) f, last(k) l, sort_array(collect_list(id)) s from files group by k").collect()
        assert len(got) == 200 and all(r.f == r.k and r.l == r.k for r in got)
        zero = "select d, first(d) f, sort_array(collect_list(id)) s from (select if(id % 2 = 0, 0D, -0D) d, k, id from files) group by d, k"
        with pytest.raises(Exception, match="their order is open: the rows are in several files of `files`"):
            spark.sql(zero).collect()
    spark.catalog.dropTempView("files")
    spark.catalog.dropTempView("v")
