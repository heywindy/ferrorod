"""Text outside of ASCII in queries and in regular expressions. The answers are those of Spark 4.0.1 with a JVM on Java 17."""
import random
import pytest
from pyspark.errors import PySparkException


def one(spark, q):
    return spark.sql(q).first()[0]


def test_a_letter_right_behind_a_number(spark):
    spark.sql("-- 第1.7版\nCREATE OR REPLACE TEMP VIEW v5 AS SELECT 1 a")
    assert one(spark, "SELECT a /* 第２版 3月 1e5円 */ FROM v5 -- 1版") == 1


def test_no_text_ends_the_server(spark):
    r = random.Random(7)
    for _ in range(400):
        q = "SELECT " + "".join(r.choice(["1", "2.", ".5", "1e", "版", "é", "😀", "'", '"', "`", "r'", "x'", "-", "+", " ", "$", "\\", "a", "0x", "月", ":", "@", "--", "/*"]) for _ in range(r.randint(1, 8)))
        try: spark.sql(q)
        except PySparkException: pass
    assert one(spark, "SELECT 1") == 1


@pytest.mark.parametrize("what,left", [
    ("IsHan", "aB1 é、ひカ\u200b_한ж٣Ⅷ"), ("IsKatakana", "aB1 é漢、ひ\u200b_한ж٣Ⅷ"), ("IsHangul", "aB1 é漢、ひカ\u200b_ж٣Ⅷ"), ("Cf", "aB1 é漢、ひカ_한ж٣Ⅷ"),
    ("IsAlphabetic", "1 、\u200b_٣"), ("IsPunctuation", "aB1 é漢ひカ\u200b한ж٣Ⅷ"), ("IsDigit", "aB é漢、ひカ\u200b_한жⅧ"), ("InCyrillic", "aB1 é漢、ひカ\u200b_한٣Ⅷ"),
    ("sc=Hiragana", "aB1 é漢、カ\u200b_한ж٣Ⅷ"), ("gc=Lu", "a1 é漢、ひカ\u200b_한ж٣Ⅷ"), ("Graph", " é漢、ひカ\u200b한ж٣Ⅷ"), ("LC", "1 漢、ひカ\u200b_한٣Ⅷ"),
])
def test_properties_of_characters(spark, what, left):
    df = spark.createDataFrame([("aB1 é漢、ひカ\u200b_한ж٣Ⅷ",)], "t string")
    assert df.selectExpr(rf"regexp_replace(t, r'\p{{{what}}}', '')").first()[0] == left


def test_a_property_that_is_none(spark):
    with pytest.raises(PySparkException, match="INVALID_PARAMETER_VALUE.PATTERN"):
        spark.sql(r"SELECT regexp_replace('a', r'\p{Nope}', '')").collect()
