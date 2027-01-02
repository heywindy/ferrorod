"""A failed assertDataFrameEqual says why, and fails where it fails in Spark. Each time a suite of its own runs under `ferrorod run`, as users have it."""
import os
import subprocess
import sys

import pytest

pytestmark = pytest.mark.skipif("FERROROD_PROGRAM" not in os.environ, reason="starts ferrorod")

# PySpark 4.0 loads pyspark.pandas for every such assertion, which fails beside pandas 3: so it finds no pandas once there is a session.
START = """
import sys
import pytest
from pyspark.sql import Row, SparkSession
from pyspark.testing import assertDataFrameEqual

@pytest.fixture(scope="session", autouse=True)
def spark():
    s = SparkSession.builder.master("local[1]").getOrCreate()
    sys.modules["pandas"] = None
    return s
"""
# 10.0 and 9.9999999999 are equal within the tolerance, and as text they stand on other sides of 5.0.
CROSSED = """
def test_crossed(spark):
    actual = spark.sql("select * from values (10.0D, 'a'), (5.0D, 'b') t(x, s)")
    assertDataFrameEqual(actual, spark.sql("select * from values (9.9999999999D, 'a'), (5.0D, 'b') t(x, s)"))
"""


def suite(tmp_path, body, **more):
    (tmp_path / "test_it.py").write_text(START + body)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("SPARK_", "PYTEST_", "FERROROD_MATCH", "FERROROD_TIES"))}
    # The program is not to have the files of the run in which these tests are.
    env["PYTHONPATH"] = os.pathsep.join(p for p in env.get("PYTHONPATH", "").split(os.pathsep) if p and not os.path.exists(os.path.join(p, "ferrorod_rows.py")))
    command = [os.environ["FERROROD_PROGRAM"], "run", sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "--rootdir", str(tmp_path), str(tmp_path / "test_it.py")]
    done = subprocess.run(command, capture_output=True, text=True, timeout=120, env={**env, **more}, close_fds=False)
    return done.returncode, "\n".join(line.removeprefix("E").strip() for line in done.stdout.splitlines()), done.stderr


def why(tmp_path, actual, expected, more=""):
    code, out, _ = suite(tmp_path, f"def test_one(): assertDataFrameEqual({actual}, {expected}{more})\n")
    assert code == 1 and "[DIFFERENT_ROWS] Results do not match" in out, out
    return out[out.index("ferrorod: "):].split("\n\n")[0]


def test_equal_tables_fail_as_in_spark_and_the_reason_says_so(tmp_path):
    code, out, err = suite(tmp_path, CROSSED)
    assert code == 1 and "1 failed" in out and "FERROROD_MATCH_ROWS alone" not in err
    assert "ferrorod: the tables are equal within rtol=1e-05 and atol=1e-08" in out
    assert "expected  Row(x=5.0, s='b')\nwith      Row(x=10.0, s='a')\nand not   Row(x=5.0, s='b')" in out
    assert "assertDataFrameEqual(actual.orderBy('s'), expected.orderBy('s'), checkRowOrder=True)" in out


def test_what_is_advised_passes(tmp_path):
    code, out, _ = suite(tmp_path, CROSSED.replace("assertDataFrameEqual(actual, spark", "expected = (spark").rstrip() + """
    assertDataFrameEqual(actual.orderBy('s'), expected.orderBy('s'), checkRowOrder=True)
    from pyspark.sql import functions as F
    assertDataFrameEqual(actual.select(F.round("x", 5)), expected.select(F.round("x", 5)))
""")
    assert code == 0, out


def test_with_the_setting_it_passes_and_is_told(tmp_path):
    wrong = "def test_wrong(): assertDataFrameEqual([Row(x=1.0)], [Row(x=2.0)])\n"
    code, out, err = suite(tmp_path, CROSSED + wrong, FERROROD_MATCH_ROWS="1")
    assert code == 1 and "1 failed, 1 passed" in out
    assert "ferrorod: 1 assertion passed by FERROROD_MATCH_ROWS alone" in err and "test_it.py:15 test_it.py::test_crossed" in err and "test_wrong" not in err


def test_the_setting_is_1_or_nothing(tmp_path):
    code, _, err = suite(tmp_path, CROSSED, FERROROD_MATCH_ROWS="yes")
    assert code == 2 and "FERROROD_MATCH_ROWS must be 1, not yes" in err


def test_the_error_stays_what_it_is_and_nothing_is_loaded_before_one(tmp_path):
    code, out, _ = suite(tmp_path, """
def test_one():
    own = sys.modules["sitecustomize"].Reasons
    assertDataFrameEqual([Row(x=1)], [Row(x=1)])
    assert own.own is None
    with pytest.raises(AssertionError) as e: assertDataFrameEqual([Row(x=1)], [Row(x=2)], includeDiffRows=True)
    assert own.own is not None and e.value.getCondition() == "DIFFERENT_ROWS" and e.value.data == [(Row(x=1), Row(x=2))]
    assert list(e.value.getMessageParameters()) == ["error_msg"] and "ferrorod" not in e.value.getMessageParameters()["error_msg"] and "ferrorod" in str(e.value)
    with pytest.raises(AssertionError) as e: assertDataFrameEqual(1, [Row(x=2)])
    assert "ferrorod" not in str(e.value)
""")
    assert code == 0, out


@pytest.mark.parametrize("actual, expected, said", [
    # A row without a partner, and the nearest one, which is the other one without.
    ("[Row(id=3, x=2.5), Row(id=4, x=2.0)]", "[Row(id=3, x=2.0), Row(id=4, x=2.0)]",
     ["At most 1 of 2 expected rows can be paired, with 2 actual rows to choose from", "1 expected row can be paired with no actual row:\nRow(id=3, x=2.0)\nnearest   Row(id=3, x=2.5)\nx is 2.5, expected 2.0 (0.5 apart, 2e-05 allowed)"]),
    ("[Row(x=1.0), Row(x=1.0000001), Row(x=9.0), Row(x=9.0)]", "[Row(x=1.0), Row(x=1.00000001), Row(x=1.0), Row(x=9.0)]",
     ["These 3 expected rows have only 2 actual rows that they can be paired with:\nRow(x=1.0) (2 times)\nRow(x=1.00000001)\nonly\nRow(x=1.0)\nRow(x=1.0000001)"]),
    ("[Row(k='a')] * 3", "[Row(k='a')] * 2", ["These 3 actual rows have only 2 expected rows that they can be paired with:\nRow(k='a') (3 times)\nonly\nRow(k='a') (2 times)"]),
    ("[Row(n=Row(a=1, l=[1.0, 2.0]), m={'k': 1.0}, v=1)]", "[Row(n=Row(a=1, l=[1.0, 3.0]), m={'k': 2.0}, v='1')]",
     ["n.l[1] is 2.0, expected 3.0", "m['k'] is 1.0, expected 2.0", "v is 1, expected '1' (int and str)"]),
    # NaN is equal to every number for PySpark, so that only the text is wrong here. No exact column, and no digits to round to.
    ("[Row(x=float('nan')), Row(x=2.0)]", "[Row(x=1.0), Row(x=2.0)]", ["the tables are equal", "need a column that is exact"]),
    ("[Row(x=10.0), Row(x=5.0)]", "[Row(x=9.9999999999), Row(x=5.0)]", ["round x to 5 digits in both tables"]),
    ("[]", "[Row(x=1)]", ["At most 0 of 1 expected row can be paired, with 0 actual rows to choose from", "1 expected row can be paired with no actual row"]),
])
def test_reasons(tmp_path, actual, expected, said):
    if "nan" in actual: actual, expected = expected, actual
    told = why(tmp_path, actual, expected)
    for part in said: assert part in told


def test_with_an_order_the_pairs_are_fixed(tmp_path):
    told = why(tmp_path, "[Row(x=1.0, y=2), Row(x=1.5, y=2)]", "[Row(x=1.0, y=2), Row(x=1.6, y=3), Row(x=1.0, y=2)]", ", checkRowOrder=True")
    assert "there are 2 rows, expected 3 rows; 1 of 2 rows differs, in x (1 time), y (1 time)" in told and "the first is row 2: x is 1.5, expected 1.6" in told
