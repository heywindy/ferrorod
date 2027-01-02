"""A query of WITH that draws something and is read more than once: Spark makes its rows once and deals them out to all partitions of a shuffle. The answers of Spark 4.0.1 are in `drawn_bodies.json`."""
import json
import os

import apart
import pytest

pytestmark = pytest.mark.skipif("SPARK_REMOTE" in os.environ, reason="it starts programs with a master")
HERE = os.path.dirname(os.path.abspath(__file__))

PROGRAM = r"""
import json, tempfile
from pyspark.sql import SparkSession, functions as F
out = {}
def note(n, make):
    try: out[n] = str(sorted(map(str, map(tuple, make().collect()))))
    except Exception as e: out[n] = "FAILED " + " ".join(str(e).split())[:200]
for parts in (1, 4):
    s = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", str(parts)).config("spark.sql.warehouse.dir", tempfile.mkdtemp()).getOrCreate()
    s.createDataFrame([(f"g{i % 3}", f"v{i}", i * 7 % 5, i % 9) for i in range(20)], "k string, a string, o int, b int").coalesce(1).write.saveAsTable("one")
    R = "select k, a, o, cast(rand(5) * 4 as int) x from one"
    s.sql(R).createOrReplaceTempView("seen"); s.sql("select k, a, o from seen").createOrReplaceTempView("seen_twice"); s.table("one").withColumn("x", F.rand(5)).createOrReplaceTempView("frame")
    s.udf.register("loud", F.udf(lambda v: v.upper()).asNondeterministic()); s.udf.register("calm", F.udf(lambda v: v.upper()))
    def over(f): return f"select k, b, {f} a from one group by k, b"
    B = {
     "rand": R, "plain": "select k, a from one", "group max": over("max(a)"), "group first": over("first(a)"), "group last": over("last(a, true)"), "group any": over("any_value(a)"), "group list": over("array_join(collect_list(a), '')"), "group set": over("array_join(array_sort(collect_set(a)), '')"),
     "group sorted list": over("array_join(array_sort(collect_list(a)), '')"), "group max_by": over("max_by(a, o)"), "group listagg": over("listagg(a, ',') within group (order by a)"), "group median": over("cast(median(o) as string)"), "group sum": over("cast(sum(o) as string)"),
     "window first": "select k, first(a) over (partition by k order by o, a) a from one", "window last": "select k, last(a) over (partition by k order by o, a) a from one", "window lag": "select k, lag(a) over (partition by k order by o, a) a from one", "window number": "select k, a, row_number() over (partition by k order by o, a) n from one", "window list": "select k, array_join(collect_list(a) over (partition by k order by o, a), '') a from one", "window nth": "select k, nth_value(a, 2) over (partition by k order by o, a) a from one",
     "view": "select k, a from seen", "view of view": "select k, a from seen_twice", "view of frame": "select k, a from frame", "loud": "select k, loud(a) a from one", "calm": "select k, calm(a) a from one", "inner": f"with v as ({R}) select k, a from v", "subquery": f"select k, a from ({R})", "exists": f"select k, a from one where exists (select 1 from ({R}) where x < 9)",
     "pair": "select k, a from one where rand(1) >= 0 order by k", "distinct": f"select distinct k, a, o, x from ({R})", "now": "select k, a, now() u from one", "shuffle": "select k, a, shuffle(array(1, 2)) u from one", "deep": f"select k, max(a) a, b from (select k, b, first(a) a from one group by k, b) group by k, b", "one row": "select first(k) k, first(a) a from one", "limit": "select k, a from one limit 9",
    }
    for n, q in B.items():
        note(f"{parts}, {n}, once", lambda: s.sql(f"with w as ({q}) select k, collect_list(a) l from w group by k"))
        note(f"{parts}, {n}, twice", lambda: s.sql(f"with w as ({q}) select k, collect_list(a) l from w group by k union all select k, null from w where k > 'z'"))
    note(f"{parts}, chain", lambda: s.sql(f"with v as (select k, b, first(a) a from one group by k, b), w as (select k, a from v) select k, collect_list(a) l from w group by k union all select k, null from w where k > 'z'"))
    note(f"{parts}, chain twice below", lambda: s.sql(f"with v as (select k, b, first(a) a from one group by k, b), w as (select k, a from v) select k, collect_list(a) l from w group by k union all select k, null from v where k > 'z'"))
    note(f"{parts}, rows", lambda: s.sql(f"with w as ({R}) select k, a from w limit 5"))
    note(f"{parts}, rows twice", lambda: s.sql(f"with w as ({R}) (select k, a from w limit 5) union all select k, a from w where k > 'z'"))
    note(f"{parts}, join", lambda: s.sql(f"with w as ({R}) select l.k, collect_list(l.a) from w l join (select distinct k from w) r on l.k = r.k group by l.k"))
    s.stop()
print("OUT " + json.dumps(out))
"""
# Those that draw, in themselves or below. The names are those of the recording.
DRAW = {"rand", "view", "view of view", "view of frame", "loud", "inner", "subquery", "exists", "pair", "distinct", "shuffle"}


def test_what_is_dealt_out_is_not_answered_in_another_order():
    done = apart.run(PROGRAM)
    assert done.returncode == 0, done.stderr[-3000:]
    got = json.loads(next(line for line in done.stdout.split("\n") if line.startswith("OUT "))[4:])
    with open(os.path.join(HERE, "drawn_bodies.json")) as f: right = {n: answer for answer, names in json.load(f) for n in names}
    assert set(right) == set(got)
    refused = {n for n in right if "[UNSUPPORTED_FEATURE]" in got[n]}
    assert {n: (got[n], right[n]) for n in right if got[n] != right[n] and n not in refused} == {}
    assert refused == {f"4, {n}, twice" for n in DRAW} | {"4, rows twice", "4, join"}
