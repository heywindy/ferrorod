"""What an error says: the class, the SQLSTATE, the parameters and the text up to the SQLSTATE, against real Spark.
usage: errors.py servers.json [--fresh]   (servers.json names `ours`, and `spark` for what is not in spark_errors.json yet)

A line of errors.txt is a query, or an expression with the DataFrames `df` and `other`. Those that begin with `~` have the class and SQLSTATE of Spark and other words. When one gets Spark's words the `~` has to go."""
import json, os, re, sys
from against_spark import free_port, serve
from pyspark.sql import functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
servers = json.load(open(sys.argv[1]))
lines = [l for l in open(os.path.join(HERE, "errors.txt")).read().split("\n") if l and not l.startswith("#")]
book = os.path.join(HERE, "spark_errors.json")
known = json.load(open(book)) if os.path.exists(book) and "--fresh" not in sys.argv else {}


def told(spark, question):
    try: (eval(question, {"df": spark.createDataFrame([(1, "x")], "a int, b string"), "other": spark.createDataFrame([(1, "x")], "a int, c string"), "F": F}) if question.startswith("df") else spark.sql(question)).collect()
    except Exception as e:
        if not hasattr(e, "getSqlState"): return ["no error of Spark", type(e).__name__, {}, ""]
        text = re.match(r"(?s)(.*?SQLSTATE: \w{5}|[^\n]*)", str(e).strip())[1]
        return [e.getErrorClass() if hasattr(e, "getErrorClass") else e.getCondition(), e.getSqlState(), dict(e.getMessageParameters() or {}), text]
    return ["no error", "", {}, ""]


missing = [l for l in lines if l.lstrip("~ ") not in known]
if missing:
    p, spark, _ = serve(servers["spark"], free_port())
    for l in missing: known[l.lstrip("~ ")] = told(spark, l.lstrip("~ "))
    p.terminate()
    json.dump(known, open(book, "w"), indent=0, sort_keys=True)
p, spark, _ = serve(servers["ours"], free_port())
bad = same = refused = 0
for l in lines:
    question, open_ = l.lstrip("~ "), l.startswith("~")
    want, got = known[question], told(spark, question)
    if got[0] == "UNSUPPORTED_FEATURE" and want[0] != got[0]: refused += 1; continue
    whole = got == want
    same += whole
    if got[:2] != want[:2] or whole == open_: bad += 1; print("WRONG", l, "\n   spark", want, "\n   ours ", got)
p.terminate()
print("errors: %d questions, %d in the words of Spark, %d refused, %d wrong" % (len(lines), same, refused, bad))
sys.stdout.flush(); os._exit(1 if bad else 0)  # The client would go on calling servers that are gone.
