"""Whether docs/support.md is right about the functions that are refused. Run it with `ferrorod run`."""
import os, re, sys
from pyspark.sql import SparkSession

page = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "docs", "support.md")).read()
rows = re.search(r"## Functions that are refused\n(.*?)\n\n`tests", page, re.S).group(1)
names = [n for row in rows.split("\n") if row.count("|") == 3 for n in re.findall(r"`(\w+)`", row.split("|")[2])]
spark, wrong = SparkSession.builder.master("local[1]").getOrCreate(), 0
for n in names:
    try: said = str(spark.sql("SELECT %s()" % n).collect())
    except Exception as e: said = str(e)
    if "UNSUPPORTED_FEATURE" not in said: wrong += 1; print("WRONG %s is not refused: %s" % (n, said[:200]))
print("support: %d functions, %d wrong" % (len(names), wrong))
sys.exit(wrong > 0 or not names)
