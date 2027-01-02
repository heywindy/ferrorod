"""A view over windows is worked out again for who reads only some of its columns, or where its order would be refused otherwise: then all that its plan reads has to be there again, as it was
when the view was made. Each way to begin such a plan, each thing that is asked, and through none, one and two views. Every window has an order without ties, so the answers are plain."""
import os

import apart
import pytest

PROGRAM = r"""
import sys, tempfile
from pyspark.sql import SparkSession
s = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "4").config("spark.sql.warehouse.dir", tempfile.mkdtemp()).getOrCreate()
try: s.sparkContext.setCheckpointDir(tempfile.mkdtemp())
except Exception: pass  # Only Spark needs one.
rows = [(f"g{i % 3}", f"v{i:02}", i * 7 % 40, i % 4) for i in range(20)]
made = s.createDataFrame(rows, "k string, a string, o int, x int")
made.repartition(3, "o").write.saveAsTable("t")
t = s.table("t")
t.createOrReplaceTempView("other")
W = "over (partition by k order by o)"
groups = {k: sorted((r for r in rows if r[0] == k), key=lambda r: r[2]) for k in ("g0", "g1", "g2")}
ASKED = {
    "first of what a window put in order": ("select k, first(a) from {v} where n > 0 group by k", [(k, g[0][1]) for k, g in groups.items()]),
    "last of a flag of the upper window": ("select k, last(f) from {v} group by k", [(k, True) for k in groups]),
    "first of a flag": ("select k, first(f, true) from {v} group by k", [(k, len(g) == 1) for k, g in groups.items()]),
    "a list of the lower one": ("select k, collect_list(n) from {v} group by k", [(k, list(range(1, len(g) + 1))) for k, g in groups.items()]),
    "the rows, and no window": ("select k, a from {v}", [(r[0], r[1]) for r in rows]),
    "only the upper window": ("select a, f from {v}", [(r[1], i == len(g) - 1) for g in groups.values() for i, r in enumerate(g)]),
    "a window above": ("select a, row_number() over (partition by k order by n desc) from {v}", [(r[1], len(g) - i) for g in groups.values() for i, r in enumerate(g)]),
    "a window above that sees the order": ("select a, lag(a) over (partition by k order by o) from {v}", [(r[1], g[i - 1][1] if i else None) for g in groups.values() for i, r in enumerate(g)]),
}

def asked_of(name, leaf):
    leaf.createOrReplaceTempView("leaf")
    below = s.sql(f"select k, a, o, x, row_number() {W} n from leaf")
    below.createOrReplaceTempView("below")
    # The upper window has rows with equal keys in the order of a group, so what it gives hangs on the lower one.
    above = s.sql(f"select k, a, o, x, n, count(*) over (partition by k) = row_number() {W} f from below")
    above.createOrReplaceTempView("above")
    s.sql("select * from above").createOrReplaceTempView("again")
    s.sql("select k, a, o, n, f from again where o >= 0").createOrReplaceTempView("twice")
    for what, (text, right) in ASKED.items():
        for v in ("above", "again", "twice"):
            try: got = sorted((tuple(list(c) if isinstance(c, list) else c for c in r) for r in s.sql(text.format(v=v)).collect()), key=str)
            except Exception as e: got = "FAILED " + " ".join(str(e).split())[:300]
            right = sorted(right, key=str)
            print("RIGHT" if got == right else "WRONG", "|", name, "|", what, "|", v, "|", "" if got == right else f"{got} and not {right}")
    for v in ("above", "again", "twice", "below", "leaf"): s.catalog.dropTempView(v)

leaves = {
    "localCheckpoint": lambda: t.localCheckpoint(), "a late localCheckpoint": lambda: t.localCheckpoint(False),
    "checkpoint": lambda: t.checkpoint(), "a late checkpoint": lambda: t.checkpoint(False),
    "cache": lambda: t.filter("o >= 0").cache(), "persist and unpersist": lambda: t.filter("o > -1").persist().unpersist(),
    "createDataFrame": lambda: made, "a table": lambda: t, "another view": lambda: s.table("other"), "text": lambda: s.sql("select * from t where o > -2"),
    "a checkpoint of a window": lambda: s.sql("select *, rank() over (partition by k order by o desc) q from t").localCheckpoint(),
    "a cache of a window": lambda: s.sql("select *, rank() over (partition by k order by o desc) q from t").cache(),
}
for name, leaf in leaves.items(): asked_of(name, leaf())
"""


@pytest.mark.skipif(bool(os.environ.get("SPARK_REMOTE")), reason="a client of Connect does not choose the cores")
def test_every_plan_has_what_it_reads(tmp_path):
    r = apart.run(PROGRAM, tmp_path)
    answers = [line.split(" | ") for line in r.stdout.splitlines() if line.startswith(("RIGHT", "WRONG"))]
    assert len(answers) == 12 * 8 * 3, r.stderr[-2000:]
    assert [a[1:] for a in answers if a[0] != "RIGHT"] == []
