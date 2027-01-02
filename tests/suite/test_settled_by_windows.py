"""A window leaves each of its groups in the order of its ORDER BY, whatever lay below: several files, or a join. So a list, first() and a window above it are known, where the rows
themselves come in an open order (spec/Inside.lean). And a window that nobody reads is left out, so what is above it sees the rows as they stood before.
Asked of Spark 4.0.1 with two cores: then a small table is in several files."""
import ast
import os

import apart
import pytest

PROGRAM = r"""
import tempfile
from pyspark.sql import SparkSession
s = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "4").config("spark.sql.warehouse.dir", tempfile.mkdtemp()).getOrCreate()
def ask(x, keyed=True):
    rows = [tuple(r) for r in s.sql(x).collect()]
    print("ANSWER", sorted(rows, key=str) if keyed else rows)
for tie in (False, True):
    a, b = f"a_{tie}", f"b_{tie}"
    rows = [(f"g{i % 3}", i % 2, i % 2, f"v{i}", i // 3 if tie else i * 7 % 40) for i in range(40)]
    s.createDataFrame(rows, "k1 string, k2 int, k3 int, a string, o int").repartition(3, "o").write.format("parquet").saveAsTable(a)
    s.createDataFrame([(f"g{i}", j, f"v{i + j}") for i in range(3) for j in range(2)], "k1 string, k2 int, b string").write.format("parquet").saveAsTable(b)
    for hint in ("", "/*+ MERGE(y) */"):
        w = f"select {hint} x.k1, x.k2, k3, a, b, row_number() over (partition by x.k1, x.k2, k3 order by o) n from {a} x join {b} y on x.k1 = y.k1 and x.k2 = y.k2"
        ask(f"select k1, k2, k3, collect_list(case when a <> b and n < 6 then a end) l from ({w}) group by k1, k2, k3")
        ask(f"select k1, k2, k3, first(a) f, last(a) g from ({w}) where n < 9 group by k1, k2, k3")
s.createDataFrame([(f"k{i % 4}", f"s{i % 3}", i % 5, i) for i in range(24)], "k string, s string, d int, v int").repartition(3, "v").write.format("parquet").saveAsTable("a")
s.createDataFrame([(f"k{i}", f"x{i}") for i in range(3)], "k string, x string").write.format("parquet").saveAsTable("b")
s.createDataFrame([("k9",)], "k string").write.format("parquet").saveAsTable("c")
LEFT = "select a.*, b.x from a left join b on a.k = b.k"
for below in ("select * from a", LEFT, "select a.* from a left anti join c on a.k = c.k", LEFT + " left anti join c on a.k = c.k"):
    s.sql(below).createOrReplaceTempView("u0")
    s.sql("select c.*, min(s) over (partition by k) m from u0 c").createOrReplaceTempView("u1")
    s.sql("select c.*, rank() over (partition by k, s order by d desc) r from u1 c").createOrReplaceTempView("u2")
    s.sql("select c.*, size(collect_set(case when r = 1 then struct(v) end) over (partition by k)) z from u2 c").createOrReplaceTempView("u3")
    for order in ("z desc, v", "z desc"):
        d = s.sql(f"select * from (select c.*, row_number() over (partition by k order by {order}) = 1 f from u3 c) where f").localCheckpoint()
        print("ANSWER", sorted(map(tuple, d.collect()), key=str))
    ask("select k, collect_list(v) l from u3 where r < 9 and m < 'z' group by k")
s.createDataFrame([("k", 1, i, f"v{i}") for i in range(5)], "k string, c int, o int, a string").coalesce(1).createOrReplaceTempView("t")
s.sql("select *, row_number() over (partition by k order by o desc) r0 from t").createOrReplaceTempView("w")
s.sql("select *, row_number() over (partition by k order by c) rn from w").createOrReplaceTempView("v")
for x in ("select a, rn from v", "select * from v", "select a, rn from v", "select a, rn, r0 from v", "select a from v where rn < 3",
          "select x.*, row_number() over (partition by k order by c) n from w x", "select k, collect_list(a) l from w group by k",
          "select k, collect_list(case when r0 > 0 then a end) l from w group by k"): ask(x, False)
"""

SPARK = """
[('g0', 0, 0, ['v6', 'v12', 'v18', 'v24']), ('g0', 1, 1, ['v3', 'v9', 'v15', 'v21', 'v27']), ('g1', 0, 0, ['v4', 'v10', 'v16', 'v22', 'v28']), ('g1', 1, 1, ['v1', 'v7', 'v13', 'v19', 'v25']), ('g2', 0, 0, ['v8', 'v14', 'v20', 'v26']), ('g2', 1, 1, ['v23', 'v29', 'v35', 'v5', 'v11'])]
[('g0', 0, 0, 'v0', 'v36'), ('g0', 1, 1, 'v3', 'v39'), ('g1', 0, 0, 'v4', 'v34'), ('g1', 1, 1, 'v1', 'v37'), ('g2', 0, 0, 'v2', 'v38'), ('g2', 1, 1, 'v23', 'v17')]
[('g0', 0, 0, ['v6', 'v12', 'v18', 'v24']), ('g0', 1, 1, ['v3', 'v9', 'v15', 'v21', 'v27']), ('g1', 0, 0, ['v4', 'v10', 'v16', 'v22', 'v28']), ('g1', 1, 1, ['v1', 'v7', 'v13', 'v19', 'v25']), ('g2', 0, 0, ['v8', 'v14', 'v20', 'v26']), ('g2', 1, 1, ['v23', 'v29', 'v35', 'v5', 'v11'])]
[('g0', 0, 0, 'v0', 'v36'), ('g0', 1, 1, 'v3', 'v39'), ('g1', 0, 0, 'v4', 'v34'), ('g1', 1, 1, 'v1', 'v37'), ('g2', 0, 0, 'v2', 'v38'), ('g2', 1, 1, 'v23', 'v17')]
[('g0', 0, 0, ['v6', 'v12', 'v18', 'v24']), ('g0', 1, 1, ['v3', 'v9', 'v15', 'v21', 'v27']), ('g1', 0, 0, ['v4', 'v10', 'v16', 'v22', 'v28']), ('g1', 1, 1, ['v1', 'v7', 'v13', 'v19', 'v25']), ('g2', 0, 0, ['v8', 'v14', 'v20', 'v26']), ('g2', 1, 1, ['v5', 'v11', 'v17', 'v23', 'v29'])]
[('g0', 0, 0, 'v0', 'v36'), ('g0', 1, 1, 'v3', 'v39'), ('g1', 0, 0, 'v4', 'v34'), ('g1', 1, 1, 'v1', 'v37'), ('g2', 0, 0, 'v2', 'v38'), ('g2', 1, 1, 'v5', 'v35')]
[('g0', 0, 0, ['v6', 'v12', 'v18', 'v24']), ('g0', 1, 1, ['v3', 'v9', 'v15', 'v21', 'v27']), ('g1', 0, 0, ['v4', 'v10', 'v16', 'v22', 'v28']), ('g1', 1, 1, ['v1', 'v7', 'v13', 'v19', 'v25']), ('g2', 0, 0, ['v8', 'v14', 'v20', 'v26']), ('g2', 1, 1, ['v5', 'v11', 'v17', 'v23', 'v29'])]
[('g0', 0, 0, 'v0', 'v36'), ('g0', 1, 1, 'v3', 'v39'), ('g1', 0, 0, 'v4', 'v34'), ('g1', 1, 1, 'v1', 'v37'), ('g2', 0, 0, 'v2', 'v38'), ('g2', 1, 1, 'v5', 'v35')]
[('k0', 's0', 0, 0, 's0', 2, 3, True), ('k1', 's1', 1, 1, 's0', 2, 3, True), ('k2', 's2', 2, 2, 's0', 2, 3, True), ('k3', 's0', 3, 3, 's0', 1, 3, True)]
[('k0', 's0', 2, 12, 's0', 1, 3, True), ('k1', 's0', 4, 9, 's0', 1, 3, True), ('k2', 's0', 3, 18, 's0', 1, 3, True), ('k3', 's0', 3, 3, 's0', 1, 3, True)]
[('k0', [12, 0, 4, 16, 8, 20]), ('k1', [9, 21, 13, 1, 17, 5]), ('k2', [18, 6, 22, 10, 14, 2]), ('k3', [3, 15, 19, 7, 23, 11])]
[('k0', 's0', 0, 0, 'x0', 's0', 2, 3, True), ('k1', 's1', 1, 1, 'x1', 's0', 2, 3, True), ('k2', 's2', 2, 2, 'x2', 's0', 2, 3, True), ('k3', 's0', 3, 3, None, 's0', 1, 3, True)]
[('k0', 's0', 2, 12, 'x0', 's0', 1, 3, True), ('k1', 's0', 4, 9, 'x1', 's0', 1, 3, True), ('k2', 's0', 3, 18, 'x2', 's0', 1, 3, True), ('k3', 's0', 3, 3, None, 's0', 1, 3, True)]
[('k0', [12, 0, 4, 16, 8, 20]), ('k1', [9, 21, 13, 1, 17, 5]), ('k2', [18, 6, 22, 10, 14, 2]), ('k3', [3, 15, 19, 7, 23, 11])]
[('k0', 's0', 0, 0, 's0', 2, 3, True), ('k1', 's1', 1, 1, 's0', 2, 3, True), ('k2', 's2', 2, 2, 's0', 2, 3, True), ('k3', 's0', 3, 3, 's0', 1, 3, True)]
[('k0', 's0', 2, 12, 's0', 1, 3, True), ('k1', 's0', 4, 9, 's0', 1, 3, True), ('k2', 's0', 3, 18, 's0', 1, 3, True), ('k3', 's0', 3, 3, 's0', 1, 3, True)]
[('k0', [12, 0, 4, 16, 8, 20]), ('k1', [9, 21, 13, 1, 17, 5]), ('k2', [18, 6, 22, 10, 14, 2]), ('k3', [3, 15, 19, 7, 23, 11])]
[('k0', 's0', 0, 0, 'x0', 's0', 2, 3, True), ('k1', 's1', 1, 1, 'x1', 's0', 2, 3, True), ('k2', 's2', 2, 2, 'x2', 's0', 2, 3, True), ('k3', 's0', 3, 3, None, 's0', 1, 3, True)]
[('k0', 's0', 2, 12, 'x0', 's0', 1, 3, True), ('k1', 's0', 4, 9, 'x1', 's0', 1, 3, True), ('k2', 's0', 3, 18, 'x2', 's0', 1, 3, True), ('k3', 's0', 3, 3, None, 's0', 1, 3, True)]
[('k0', [12, 0, 4, 16, 8, 20]), ('k1', [9, 21, 13, 1, 17, 5]), ('k2', [18, 6, 22, 10, 14, 2]), ('k3', [3, 15, 19, 7, 23, 11])]
[('v0', 1), ('v1', 2), ('v2', 3), ('v3', 4), ('v4', 5)]
[('k', 1, 4, 'v4', 1, 1), ('k', 1, 3, 'v3', 2, 2), ('k', 1, 2, 'v2', 3, 3), ('k', 1, 1, 'v1', 4, 4), ('k', 1, 0, 'v0', 5, 5)]
[('v0', 1), ('v1', 2), ('v2', 3), ('v3', 4), ('v4', 5)]
[('v4', 1, 1), ('v3', 2, 2), ('v2', 3, 3), ('v1', 4, 4), ('v0', 5, 5)]
[('v0',), ('v1',)]
[('k', 1, 4, 'v4', 1, 1), ('k', 1, 3, 'v3', 2, 2), ('k', 1, 2, 'v2', 3, 3), ('k', 1, 1, 'v1', 4, 4), ('k', 1, 0, 'v0', 5, 5)]
[('k', ['v0', 'v1', 'v2', 'v3', 'v4'])]
[('k', ['v4', 'v3', 'v2', 'v1', 'v0'])]
"""


@pytest.mark.skipif(bool(os.environ.get("SPARK_REMOTE")), reason="a client of Connect does not choose the cores")
def test_a_window_settles_the_order_inside_its_groups(tmp_path):
    r = apart.run(PROGRAM, tmp_path)
    found = [ast.literal_eval(l[7:]) for l in r.stdout.splitlines() if l.startswith("ANSWER ")]
    assert found == [ast.literal_eval(l) for l in SPARK.strip().splitlines()], r.stderr[-2000:]


def test_a_stack_of_windows_goes_as_one(spark):
    """Each of them gives one column anew from the one before. Who does not read it sees the rows as they stood below all of them."""
    spark.createDataFrame([(i, 7 - i % 4, i * 1.5) for i in range(12)], "id int, k int, v double").createOrReplaceTempView("stack_below")
    for deep in (1, 2, 9, 40):
        levels = "".join(f", c{i} as (select id, k, sum(v) over (partition by k order by id) as v from c{i - 1})" for i in range(1, deep + 1))
        text = f"with c0 as (select * from stack_below){levels} select %s from c{deep}"
        assert [r.id for r in spark.sql(text % "id").collect()] == list(range(12))
        assert [r.id for r in spark.sql(text % "id, v").collect()] == [3, 7, 11, 2, 6, 10, 1, 5, 9, 0, 4, 8]
