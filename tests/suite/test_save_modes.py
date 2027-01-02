"""The words that `mode` of a writer knows. What is expected is what Spark 4.0 did with a JVM."""
import pytest
from pyspark.errors import AnalysisException


@pytest.mark.parametrize("word", ["errorifexists", "ErrorIfExists", "default", "error"])
def test_a_place_that_is_there_fails(spark, tmp_path, word):
    path = str(tmp_path / "t")
    spark.range(3).write.mode(word).parquet(path)
    with pytest.raises(AnalysisException) as e: spark.range(3).write.mode(word).parquet(path)
    assert "PATH_ALREADY_EXISTS" in str(e.value)


def test_as_an_argument(spark, tmp_path):
    path = str(tmp_path / "t")
    spark.range(3).write.save(path, format="parquet", mode="errorifexists")
    assert spark.read.parquet(path).count() == 3


@pytest.mark.parametrize("word", ["nonsense", ""])
def test_another_word_fails_at_once(spark, word):
    with pytest.raises(AnalysisException) as e: spark.range(3).write.mode(word)
    assert e.value.getCondition() == "INVALID_SAVE_MODE" and e.value.getSqlState() == "42000"
    assert str(e.value).startswith(f'[INVALID_SAVE_MODE] The specified save mode "{word}" is invalid.')
