"""Aggregates over every kind of frame, and queries that use the row around them. The answers are those of Spark 4.0, as sums of their text.

What is wrong here was slow before: some took the square of the rows, so the last tests watch the time.
"""
import hashlib
import json
import pathlib
import time

import pytest

ASKED = json.loads((pathlib.Path(__file__).parent / "frames_and_subqueries.json").read_text())


def answer(spark, name, question):
    try:
        d = spark.sql(question)
        got = [tuple(r) for r in d.collect()]
    except Exception as e:
        return "! " + (e.getCondition() if hasattr(e, "getCondition") else type(e).__name__)
    if name == "frames": return str(got)
    if name == "subqueries": return f"{d.dtypes} {[c.nullable for c in d.schema]} {got}"
    return f"{d.columns[1]} {d.dtypes[1][1]} {d.schema[1].nullable} {[r[1] for r in got]}"


@pytest.mark.parametrize("name", ASKED)
def test_the_same_as_spark(spark, name):
    for view, text in ASKED[name]["views"].items(): spark.sql(text).createOrReplaceTempView(view)
    wrong = []
    for question, want in ASKED[name]["asked"].items():
        got = answer(spark, name, question)
        if want == "refused":
            if got.split()[1] not in ("UNSUPPORTED_FEATURE", "INTERNAL_ERROR"): wrong.append(question)
        elif hashlib.md5(got.encode()).hexdigest()[:10] != want: wrong.append(question + "\n    " + got[:200])
    assert not wrong, "\n".join(wrong[:10])


SLOW = {
    "group by two keys with NULL": "SELECT k, v, count(*) FROM many GROUP BY k, v",
    "distinct with NULL": "SELECT DISTINCT k, v FROM many",
    "count distinct": "SELECT k, count(DISTINCT v) FROM many GROUP BY k",
    "join by a key with NULL": "SELECT a.id FROM many a JOIN many b ON a.k = b.k AND a.v <=> b.v",
    "a frame to the end": "SELECT first_value(v) IGNORE NULLS OVER (PARTITION BY g ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM many",
    "a wide frame": "SELECT max(x) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 2000 PRECEDING AND CURRENT ROW) FROM many",
    "a range": "SELECT count(*) OVER (PARTITION BY g ORDER BY x RANGE BETWEEN 50 PRECEDING AND CURRENT ROW) FROM many",
    "exists": "SELECT * FROM many a WHERE EXISTS (SELECT 1 FROM many b WHERE b.k = a.k AND b.id <> a.id)",
    "a value for each row": "SELECT id, (SELECT max(x) FROM many b WHERE b.k = a.k) m FROM many a",
}


@pytest.mark.parametrize("what", SLOW)
def test_time_grows_with_the_rows(spark, what):
    n = 60000
    spark.sql(f"SELECT id, concat('k', id * 7919 % {n // 3}) k, CASE WHEN id % 3 = 0 THEN concat('v', id % 997) END v, id % 5 g, id * 31 % 1000 x FROM range({n})").localCheckpoint().createOrReplaceTempView("many")
    # It takes less than a tenth of a second. With the square of the rows it was 4 to 60. Other programs can only make it look slower,
    # so one time below the limit is enough.
    took = []
    while not took or took[-1] >= 2 and len(took) < 3:
        began = time.time()
        spark.sql(SLOW[what]).localCheckpoint()
        took.append(time.time() - began)
    assert min(took) < 2
