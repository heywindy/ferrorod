"""What get_json_object() finds. The answers are those of Spark 4.0.1."""
import pytest

NUMBERS = [("5.00", "5.0"), ("-0.00", "-0.0"), ("1234567.89", "1234567.89"), ("12345678.90", "1.23456789E7"), ("0.0001", "1.0E-4"), ("1e3", "1000.0"),
           ("123456789012345678901234567890", "123456789012345678901234567890"), ("12345678901234567890.12", "1.2345678901234567E19"), ("1e400", '"Infinity"'), ("7", "7")]
STARS = [("$.a[*]", "[1,2]", "[1,2]"), ("$.a[*]", "[]", None), ("$.a[*]", "[1]", "1"), ("$.a[*]", '["a"]', '"a"'), ("$.a[*]", "[null]", "null"), ("$.a[*]", '"s"', None),
         ("$.a[*].x", '[{"x":1},{"x":2}]', "[1,2]"), ("$.a[*].x", '[{"x":"q"},{"y":1}]', '"q"'), ("$.a[*].x", "[1]", None), ("$.a[*].x", '[{"x":[1,2]},{"x":[3]}]', "[[1,2],[3]]")]


def found(spark, text, path):
    return spark.sql("SELECT get_json_object(:text, :path)", args={"text": text, "path": path}).collect()[0][0]


@pytest.mark.parametrize("given, want", NUMBERS)
def test_numbers_are_written_again(spark, given, want):
    assert found(spark, f'{{"a":{given}}}', "$.a") == want
    assert found(spark, f'{{"a":[{given},{given}]}}', "$.a") == f"[{want},{want}]"
    assert found(spark, f'{{"a":{{"x":{given}}}}}', "$.a") == f'{{"x":{want}}}'


@pytest.mark.parametrize("path, given, want", STARS)
def test_a_star_finds_all_items(spark, path, given, want):
    assert found(spark, f'{{"a":{given}}}', path) == want
