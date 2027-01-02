"""Nobody reads the other side of an outer join, and nobody counts its rows: Spark leaves the join out. A row with several matches is there once then, for whatever comes next.
Asked of Spark 4.0.1. The rows have to lie in several partitions, so the questions are asked with ten cores, in a program of their own."""
import ast
import os

import apart
import pytest

PROGRAM = """
from pyspark.sql import SparkSession
s = SparkSession.builder.master("local[10]").getOrCreate()
s.sql("CREATE OR REPLACE TEMPORARY VIEW a AS SELECT * FROM VALUES (1), (2), (2), (3), (7), (NULL) t(k)")
s.sql("CREATE OR REPLACE TEMPORARY VIEW b AS SELECT * FROM VALUES (2), (2), (2), (3), (3), (9) t(g)")
for join in ("a LEFT JOIN b ON a.k = b.g", "b RIGHT JOIN a ON a.k = b.g", "a LEFT JOIN b ON a.k = b.g LEFT JOIN b c ON a.k = c.g"):
    for q in ("min(a.k), max(a.k) FROM {} WHERE a.k NOT IN (1, 5)", "DISTINCT a.k FROM {} WHERE a.k > 1", "a.k, max(a.k) FROM {} WHERE a.k > 2 GROUP BY a.k", "count(*) FROM {} WHERE a.k > 2"):
        print("ANSWER", sorted(map(tuple, s.sql("SELECT " + q.format(join)).collect())))
"""


@pytest.mark.skipif(bool(os.environ.get("SPARK_REMOTE")), reason="a client of Connect does not choose the cores")
def test_a_condition_after_it_finds_all_rows():
    r = apart.run(PROGRAM)
    found = [ast.literal_eval(l[7:]) for l in r.stdout.splitlines() if l.startswith("ANSWER ")]
    seen = [[(2, 7)], [(2,), (3,), (7,)], [(3, 3), (7, 7)]]
    assert found == [*seen, [(3,)], *seen, [(3,)], *seen, [(5,)]], r.stderr[-2000:]
