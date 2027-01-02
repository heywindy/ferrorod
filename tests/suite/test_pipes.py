"""A program that `ferrorod run` starts talks with it through pipes, and not with gRPC."""
import gc
import threading

import pytest


def test_garbage_in_the_middle_of_an_answer_stops_nothing(spark):
    # With gRPC, a result that nobody reads to its end and that the garbage collector finds while another thread works held both.
    before = gc.get_threshold()
    gc.set_threshold(50)
    try:
        for i in range(200):
            rows = spark.range(3).selectExpr(f"id + {i} AS x").toLocalIterator()
            assert next(rows).x == i
            ring = [rows]
            ring.append(ring)
            del rows, ring
        assert spark.range(3).count() == 3
    finally:
        gc.set_threshold(*before)


def test_threads_ask_at_the_same_time(spark):
    found = {}

    def work(k):
        found[k] = [spark.range(k * 100 + i).selectExpr("sum(id) AS s").first().s for i in range(1, 30)]

    threads = [threading.Thread(target=work, args=(k,)) for k in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert found == {k: [sum(range(k * 100 + i)) for i in range(1, 30)] for k in range(6)}


def test_an_error_has_its_class_and_state(spark):
    from pyspark.errors import AnalysisException, ArithmeticException
    with pytest.raises(AnalysisException) as e:
        spark.range(3).select("nowhere")
    assert e.value.getCondition() == "UNRESOLVED_COLUMN.WITH_SUGGESTION" and e.value.getSqlState() == "42703"
    with pytest.raises(ArithmeticException, match="DIVIDE_BY_ZERO"):
        spark.sql("SELECT 1 / 0").collect()
    assert spark.range(3).count() == 3


def test_a_big_answer_and_a_big_question(spark):
    text = "x" * 3_000_000
    assert spark.createDataFrame([(text,)], "t string").first().t == text
    assert sum(spark.range(300_000).toArrow()["id"].to_pylist()) == 300_000 * 299_999 // 2
