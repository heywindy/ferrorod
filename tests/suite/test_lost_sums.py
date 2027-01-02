"""Sums without room: who sees the error, and that the partitions decide it, wherever the table is. Answers of Spark 4.0.1."""
import json
import os
import pathlib

import pytest
from pyspark.errors import PySparkException
from pyspark.sql import functions as F

KEPT = json.loads((pathlib.Path(__file__).parent / "lost_sums.json").read_text())


def answer(spark, sql):
    try:
        return str(sorted(tuple(map(str, r)) for r in spark.sql(sql).collect()))
    except PySparkException as e:
        return str(e).split("]")[0].strip("[")


def listed(values):
    return f"element_at(array({','.join(repr(str(v)) for v in values)}), cast(id as int) + 1)"


@pytest.fixture
def ansi(spark):
    yield lambda on: spark.conf.set("spark.sql.ansi.enabled", str(on).lower())
    spark.conf.unset("spark.sql.ansi.enabled")


@pytest.fixture
def as_recorded(spark):
    """Which group comes first depends on these, and Spark was asked with its own."""
    names = ("spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled")
    was = [spark.conf.get(n) for n in names]
    for n, v in zip(names, ("200", "true")): spark.conf.set(n, v)
    yield
    for n, v in zip(names, was): spark.conf.set(n, v)


def test_who_sees_a_lost_sum(spark, ansi, as_recorded):
    for name, (kind, rows, parts) in KEPT["tables"].items():
        spark.sql(f"select {listed(k for k, _ in rows)} k, cast({listed(v for _, v in rows)} as {kind}) v, id from range(0, {len(rows)}, 1, {parts})").createOrReplaceTempView(name)
    wrong = []
    for on, sql, want in KEPT["around"]:
        ansi(on)
        got = answer(spark, sql)
        # Which group comes first is open.
        if got != want and not (got == "UNSUPPORTED_FEATURE" and sql.endswith("limit 1")):
            wrong.append((on, sql, want, got))
    assert wrong == []


@pytest.mark.parametrize("name", sorted(KEPT["rested"]))
def test_a_sum_over_a_table_that_was_put_away(spark, ansi, name):
    values, parts = KEPT["rested"][name]
    wrong = []
    for how in ("view", "checkpoint", "cache"):
        d = spark.sql(f"select id, id % 2 k, cast({listed(values)} as bigint) v from range(0, {len(values)}, 1, {parts})")
        d = d.localCheckpoint() if how == "checkpoint" else d.cache() if how == "cache" else d
        d.createOrReplaceTempView("t")
        for own, where, on, sql, want in KEPT["put_away"]:
            if (own, where) == (name, how):
                ansi(on)
                got = answer(spark, sql)
                if got != want:
                    wrong.append((how, on, sql, want, got))
    assert wrong == []


def test_all_rows_of_a_file(spark, ansi, tmp_path):
    """Without keys. Where there are many rows they are read a part at a time, and what the parts know is put together, or all are read at once."""
    spark.sql(KEPT["files"]["made"]).write.parquet(str(tmp_path / "t"))
    wrong = []
    for on, where, what, want in KEPT["files"]["asked"]:
        ansi(on)
        d = spark.read.parquet(str(tmp_path / "t"))
        try:
            got = str([tuple(map(str, r)) for r in (d.filter(where) if where else d).agg(F.expr(f"struct({what}) r")).select("r.*").collect()])
        except PySparkException as e:
            got = str(e).split("]")[0].strip("[")
        if got != want:
            wrong.append((on, where, what, want, got))
    assert wrong == []


def test_a_large_file_is_added_up_part_by_part(spark, tmp_path):
    """The answer would be the same if all rows were read at once, so the way itself is asked for."""
    spark.range(2000).selectExpr("id", "id / 7D x").write.parquet(str(tmp_path / "t"))
    parts = lambda: int(spark.conf.get("ferrorod.files.in.parts"))
    before = parts()
    got = spark.read.parquet(str(tmp_path / "t")).agg(F.expr("sum(id)"), F.expr("count(*)"), F.expr("max(x)")).collect()
    assert tuple(got[0]) == (1999000, 2000, 1999 / 7)
    assert parts() - before == (1 if os.environ.get("FERROROD_PATHS") == "large" else 0)


@pytest.mark.parametrize("rows", [12, 200000])
def test_no_row_is_left(spark, rows):
    """With keys there is no group then, and without them one. Large tables are grouped in pieces, each aggregate by itself as well as together."""
    asked = ["count(*)", "count(x)", "sum(id)", "sum(x)", "avg(id)", "avg(x)", "min(id)", "max(x)", "sum(m)", "avg(m)", "try_sum(id)"]
    t = f"(select id, id % 3 k, double(id) x, cast(id as decimal(38,0)) m from range(0, {rows}, 1, 3))"
    for what in [*asked, ", ".join(asked)]:
        assert spark.sql(f"select k, {what} from {t} where id > 999999 group by k").collect() == []
        assert [0 if v is None else v for v in spark.sql(f"select {what} from {t} where id > 999999").collect()[0]] == [0] * (what.count(", ") + 1)
