"""`.outer()` in a program with a master, and a name that `dropDuplicates` does not find. Asked of Spark 4.0.1."""
import os

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

pytestmark = pytest.mark.skipif(bool(os.environ.get("SPARK_REMOTE")), reason="a client of Connect looks at no DataFrame before it is asked")


@pytest.fixture
def c(spark): return spark.createDataFrame([(1, "ann"), (2, "bob"), (3, "cid")], "id INT, name STRING").alias("c")


@pytest.fixture
def o(spark): return spark.createDataFrame([(1, 1, 5.0), (2, 1, 7.5), (3, 2, 1.0)], "oid INT, id INT, amount DOUBLE").alias("o")


def below(o): return o.where(F.col("o.id") == F.col("c.id").outer())


def rows(d): return sorted(map(tuple, d.collect()))


def test_it_is_closed_in_a_subquery(c, o):
    assert rows(c.where(below(o).exists())) == [(1, "ann"), (2, "bob")]
    assert rows(c.select("name", below(o).select(F.sum("amount")).scalar().alias("t"))) == [("ann", 12.5), ("bob", 1.0), ("cid", None)]


def test_it_is_closed_in_a_lateral_join(c, o):
    assert rows(c.lateralJoin(below(o).select("oid", "amount"))) == [(1, "ann", 1, 5.0), (1, "ann", 2, 7.5), (2, "bob", 3, 1.0)]
    assert rows(c.lateralJoin(below(o).select("oid").limit(1).alias("q"), how="left")) == [(1, "ann", 1), (2, "bob", 3), (3, "cid", None)]


def test_alone_it_fails_only_when_it_is_asked(o):
    d = below(o).select("nobody")
    with pytest.raises(AnalysisException, match="UNRESOLVED_COLUMN"): d.collect()


def test_what_has_closed_it_is_looked_at_again(c, o):
    d = c.where(below(o).exists())
    with pytest.raises(AnalysisException, match="UNRESOLVED_COLUMN"): d.select("nobody")


def test_a_name_that_is_not_there(c):
    with pytest.raises(AnalysisException, match=r'Cannot resolve column name "nobody" among \(id, name\)'): c.dropDuplicates(["id", "nobody"])
