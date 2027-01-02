"""Whether docs/support.md is right about what is refused: every name there is refused, and every function that is refused is there.
Run it with `ferrorod run`. A name that gets into the page needs a line in ASKED; one that works now has to leave both."""
import os, re, sys, tempfile
from pyspark.sql import SparkSession, functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
page = open(os.path.join(HERE, "..", "docs", "support.md")).read()
spark, wrong = SparkSession.builder.master("local[1]").getOrCreate(), 0
spark.sql("CREATE TABLE plain USING parquet AS SELECT 1 AS a")
spark.sql("CREATE TABLE lake USING delta AS SELECT 1 AS a")
new = tempfile.mkdtemp()
d, sql = spark.range(3), lambda q: spark.sql(q).collect()
times = lambda: d.selectExpr("current_timestamp() AS t").withWatermark("t", "1 hour")


class Table:
    def eval(self): yield (1,)


# The rows of the page under "Other things that are missing": every name in it, and a use of it.
ASKED = {
    "DataFrames": {
        "freqItems": lambda: d.freqItems(["id"]).collect(), "sameSemantics": lambda: d.sameSemantics(d), "semanticHash": lambda: d.semanticHash(),
        "writeTo": lambda: d.writeTo("other").create(), "applyInArrow": lambda: d.groupBy("id").applyInArrow(lambda x: x, "id long").collect(),
        "cogroup": lambda: d.groupBy("id").cogroup(d.groupBy("id")).applyInPandas(lambda a, b: a, "id long").collect(), "udtf": lambda: F.udtf(Table, returnType="a int")().collect()},
    "the JVM": {"spark._jvm": lambda: spark._jvm.java.lang.System.nanoTime()},
    "streaming": {"readStream": lambda: spark.readStream.format("rate").load().schema, "withWatermark": lambda: times().collect(), "dropDuplicatesWithinWatermark": lambda: times().dropDuplicatesWithinWatermark(["t"]).collect()},
    "SQL": {
        "BEGIN … END": lambda: sql("BEGIN SELECT 1; END"), "SELECT TRANSFORM": lambda: sql("SELECT TRANSFORM(id) USING 'cat' AS (a) FROM range(2)"), "MAP": lambda: sql("FROM range(2) MAP id USING 'cat' AS a"),
        "REDUCE": lambda: sql("FROM range(2) REDUCE id USING 'cat' AS a"), "FROM … INSERT INTO": lambda: sql("FROM range(2) INSERT INTO plain SELECT cast(id AS INT)"), "CACHE TABLE": lambda: sql("CACHE TABLE plain"),
        "SHOW FUNCTIONS": lambda: sql("SHOW FUNCTIONS"), "DESCRIBE FUNCTION": lambda: sql("DESCRIBE FUNCTION abs"), "TABLESAMPLE": lambda: sql("SELECT * FROM plain TABLESAMPLE (100 PERCENT)"),
        "WITH RECURSIVE": lambda: sql("WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT * FROM t")},
    "files": {"{a,b}": lambda: spark.read.text(new + "/{a,b}").collect(), "[ab]": lambda: spark.read.text(new + "/[ab]").collect(), "CLONE": lambda: sql("CREATE TABLE twin SHALLOW CLONE lake")}}
# What the page says without marking it as code.
MORE = {"orc": lambda: d.write.orc(new + "/orc"), "xml": lambda: d.write.format("xml").option("rowTag", "a").save(new + "/xml"), "avro": lambda: d.write.format("avro").save(new + "/avro"), "jdbc": lambda: spark.read.jdbc("jdbc:none", "t").collect(),
        "the change-data feed": lambda: spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", 0).table("lake").collect(),
        "a single value of more than 64 MB": lambda: sql("SELECT length(repeat('x', 70000000))"), "1,000,000,000 rows": lambda: spark.range(1000000001).collect(), "1,000,000 partitions": lambda: spark.range(0, 5, 1, 1000001).collect()}


def bad(*what):
    global wrong
    wrong += 1
    print("WRONG", *what)


def is_refused(name, ask):
    try: said = str(ask())
    except Exception as e: said = str(e)
    # What a program asks of the JVM itself is refused in the words of PySpark.
    if "UNSUPPORTED_FEATURE" not in said and "ferrorod has no JVM" not in said: bad(name, "is not refused:", said[:200])


def part(title): return re.search(r"## %s\n(.*?)(?=\n## |\Z)" % title, page, re.S)[1]


functions = [n for row in part("Functions that are refused").split("\n") if row.count("|") == 3 for n in re.findall(r"`(\w+)`", row.split("|")[2])]
for n in functions: is_refused(n, lambda: sql("SELECT %s()" % n))
# The other direction: no function is refused in every form that the page does not name.
FORMS = ("%s()", "%s(1)", "%s(1, 1)", "%s(1, 1, 1)", "%s() OVER (ORDER BY a)", "%s(1) OVER (ORDER BY a)")

# These answer, but to none of those forms.
OTHERWISE = {"and", "or", "in", "if", "binary", "date", "grouping", "grouping_id", "nth_value", "window"}


def refused_whole(n):
    named = False
    for f in FORMS:
        try: sql("SELECT %s FROM plain" % f % n)
        except Exception as e: named |= bool(re.search(r"cannot do this yet: (the function %s|%s\(\))," % (re.escape(n), re.escape(n)), str(e), re.I))
        else: return False
    return named


for n in (l.strip() for l in open(os.path.join(HERE, "function_names.txt"))):
    if n not in OTHERWISE and n not in functions and refused_whole(n): bad(n, "is refused and is not in docs/support.md")

missing = part("Other things that are missing")
rows = {c[1].strip(): c[2] for c in (l.split("|") for l in missing.split("\n")) if len(c) == 4 and c[1].strip() and "-" not in c[1][:3]}
for name, uses in ASKED.items():
    # After "beyond" stands what works.
    named = set(re.findall(r"`([^`]+)`", re.sub(r"; `df\.rdd`.*", "", rows.get(name, ""))))
    for n in sorted(named - set(uses)): bad(n, "is in docs/support.md and has no use in tests/support.py")
    for n in sorted(set(uses) - named): bad(n, "is in tests/support.py and not in docs/support.md")
    for n in sorted(named & set(uses)): is_refused(n, uses[n])
for n, use in MORE.items():
    if n.split(" of ")[-1] not in missing: bad(n, "is in tests/support.py and not in docs/support.md")
    is_refused(n, use)
print("support: %d functions and %d other things, %d wrong" % (len(functions), sum(map(len, ASKED.values())) + len(MORE), wrong))
sys.exit(wrong > 0 or not functions)
