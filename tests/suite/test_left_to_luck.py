"""FERROROD_TIES_LUCK: what the question leaves open is told, also where the order of Spark is known, and nothing is told of what it fixes."""
import json
import os

import pytest

from apart import run

pytestmark = pytest.mark.skipif("SPARK_REMOTE" in os.environ, reason="starts programs of its own")

START = """
from pyspark.sql import SparkSession, functions as F
s = SparkSession.builder.getOrCreate()
s.sql("select * from values (1, 1, 'a'), (1, 1, 'b'), (2, 0, 'c') t(k, v, x)").createOrReplaceTempView("t")
"""


def told(tmp_path, body, luck="1", **more):
    """The level of each line with the step that left it open, and what the program wrote."""
    ties = tmp_path / "ties.jsonl"
    done = run(START + body, FERROROD_TIES=str(ties), FERROROD_TIES_LUCK=luck, **more)
    assert done.returncode == 0, done.stderr[-2000:]
    lines = [json.loads(line) for line in ties.read_text().splitlines()] if ties.exists() else []
    return [(line["level"].removeprefix("luck-"), line["step"]) for line in lines if line["level"].startswith("luck-")], done.stdout


def others(tmp_path, question, way):
    """What each line says that another order gives."""
    told(tmp_path, sql(question), FERROROD_PATHS=way)
    lines = [json.loads(line) for line in (tmp_path / "ties.jsonl").read_text().splitlines()]
    return [line["other"] for line in lines if line["level"].startswith("luck-")]


def sql(question):
    return f"try: s.sql({question!r}).collect()\nexcept Exception as e: assert 'DIVIDE_BY_ZERO' in str(e)\n"


@pytest.mark.parametrize("question", [
    "select k, count(*) n, sum(v) v from t group by k order by k",
    "select distinct k from t order by k",
    "select x from t order by v, x limit 2",
    "select k, sort_array(collect_list(x)) l from t group by k order by k",
    "select * from (select *, row_number() over (partition by k order by x) r from t) where r = 1 order by k",
    "select sum(d) from values (0.5D), (0.25D) u(d)",
    "select x from t where k = 1 and 10 / k > 1 order by x",
    "select count(*) from t a join t b on a.k = b.k",
    # Equal rows that are the same: this data shows no order, and it is looked at.
    "select v from t where k = 1 order by v limit 1",
    # Only rows that are the best can take each other's place, and two values have one sum.
    "select k, max_by(x, v) m from (select * from t union all select 1, 5, 'z') group by k order by k",
    "select k, sum(d) s from values (1, 0.1D), (1, 0.2D), (2, 0.3D) u(k, d) group by k order by k",
    "select x, sum(v / 10D) over (partition by k order by v, x) s from (select * from t union all select 1, 3, 'z') order by x",
    "select k, first(m) f from (select k, map('a', v) m from t) group by k order by k",
    # A column of a struct, beside another condition.
    "select k from (select k, named_struct('a', v) z from t) where k > 1 and z.a < 1",
    # An order is told of the rows that are left.
    "select x from t where k > 1",
    "select x from (select * from t order by k) where k > 1",
    # It fails whatever is asked first.
    "select k from t where 1 / v > 0 and k = 2",
    "select a.k from t a join t b on a.k = b.k and 1 / a.v > 0",
])
def test_what_is_fixed_is_not_told(tmp_path, question):
    assert told(tmp_path, sql(question))[0] == []


@pytest.mark.parametrize("question, level, step", [
    ("select k, first(x) f from t group by k order by k", "rows", "first(x) in the groups of k"),
    ("select x from t order by k limit 1", "rows", "LIMIT over ORDER BY k"),
    ("select x from t order by k", "order", "ORDER BY k"),
    ("select sum(d) from values (0.1D), (0.2D), (0.3D) u(d)", "digits", "sum over DOUBLE"),
    ("select x from t where k = 1 and 10 / v > 1 order by x", "error", "(10 / v) > 1 in a condition"),
])
def test_what_is_open_is_told_with_the_step(tmp_path, question, level, step):
    lines, _ = told(tmp_path, sql(question))
    assert (level, step) in lines and {one for one, _ in lines} == {level}


@pytest.mark.parametrize("way", ["small", "large"])
@pytest.mark.parametrize("question, other", [
    ("select k, first(x) f from t group by k order by k", "x is 'a' or 'b' where k = 1"),
    ("select x from t order by k limit 1", "x is 'a' or 'b' in row 1"),
    ("select k, v, x from t order by k, v", "x is 'a' or 'b' where k = 1 and v = 1"),
    ("select sum(d) from values (0.1D), (0.2D), (0.3D) u(d)", "it is 0.6000000000000001 or 0.6"),
    ("select sum(d) from values (0.1D), (0.1D), (0.1D) u(d)", "no other digits in the orders that were tried, but rounding can reach them"),
    ("select x from t where k = 1 and 10 / v > 1 order by x", "it fails for the row with v = 0"),
    ("select v, row_number() over (order by v) r from values (0.0D), (-0.0D) u(v) order by r", "v is 0.0 or -0.0 where v = 0.0"),
])
def test_one_cell_that_another_order_changes(tmp_path, question, other, way):
    assert others(tmp_path, question, way) == [other]


def test_which_of_two_errors_comes_first(tmp_path):
    body = "try: s.sql('select cast(x as int) n from t where 1 / v > 0').collect()\nexcept Exception: pass\n"
    assert {level for level, _ in told(tmp_path, body)[0]} == {"error"}


def test_steps_of_a_dataframe(tmp_path):
    lines, _ = told(tmp_path, 's.table("t").dropDuplicates(["k"]).orderBy("k").collect()\ns.table("t").groupBy("k").count().orderBy("k").collect()\n')
    assert lines == [("rows", "dropDuplicates(k)")]


@pytest.mark.parametrize("way", ["small", "large"])
def test_a_join_of_files_is_looked_at_by_its_places(tmp_path, way):
    # Each side has the columns 0 to 2, and ON reads the fourth of both together.
    files = f's.table("t").write.parquet({str(tmp_path / "p")!r})\ns.read.parquet({str(tmp_path / "p")!r}).createOrReplaceTempView("p")\n'
    body = files + sql("select distinct k from (select a.* from t a join p b on b.k = a.k and b.k < 3)")
    lines, _ = told(tmp_path, body, FERROROD_PATHS=way)
    assert {level for level, _ in lines} == {"order"}


def test_order_alone_can_be_left_out(tmp_path):
    body = sql("select x from t order by k") + sql("select k, first(x) f from t group by k")
    assert {level for level, _ in told(tmp_path, body)[0]} == {"order", "rows"}
    (tmp_path / "ties.jsonl").unlink()
    assert {level for level, _ in told(tmp_path, body, "rows,digits,error,unknown")[0]} == {"rows"}


def test_answers_stay_and_nothing_is_refused_for_it(tmp_path):
    body = 'print(s.sql("select k, first(x) f from t group by k order by k").collect())\n'
    lines, out = told(tmp_path, body, FERROROD_TIES_FAIL="1")
    assert lines and out == run(START + body).stdout and "f='a'" in out


def test_words_that_are_not_understood():
    done = run(START, FERROROD_TIES="-", FERROROD_TIES_LUCK="luck")
    assert done.returncode != 0 and "FERROROD_TIES_LUCK must be 1, or some of rows, order, digits, error and unknown" in done.stderr
    done = run(START, FERROROD_TIES_LUCK="1")
    assert done.returncode != 0 and "FERROROD_TIES_LUCK tells in the file that FERROROD_TIES names" in done.stderr
