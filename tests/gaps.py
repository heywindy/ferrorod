"""What Spark can do and ferrorod cannot yet, from Spark's own manual: every function with every example in it.

    python tests/gaps.py ours-url spark-url [out.json]

Both servers must be running. Prints the examples with another answer first, then what is missing, by kind."""
import collections, json, re, sys, threading
from pyspark.sql import SparkSession

# Another answer each time, or one that depends on the computer.
OPEN = re.compile(r"\b(rand|randn|random|uuid|shuffle|now|curdate|current_\w+|localtimestamp|input_file\w*|version|spark_partition_id|monotonically_increasing_id|java_method|reflect|try_reflect|unix_timestamp\(\)|session_user|user|randstr|uniform|try_aes_encrypt|aes_encrypt)\b", re.I)


def connect(url):
    return SparkSession.builder.remote(url).create()


def examples(spark):
    out = []
    for (name,) in spark.sql("SHOW FUNCTIONS").collect():
        try:
            text = "\n".join(r[0] for r in spark.sql(f"DESCRIBE FUNCTION EXTENDED `{name}`").collect())
        except Exception:
            continue
        for sql in re.findall(r"^\s*> (.*?);\s*$", text, re.M | re.S):
            out.append((name, sql))
    return out


def ask(spark, sql):
    try:
        rows = spark.sql(sql)
        return ("rows", rows.columns, [str(f.dataType) for f in rows.schema.fields], repr(rows.collect()))
    except Exception as e:
        text = str(e)
        found = re.search(r"\[([A-Z_0-9.]+)\]\s*(.*)", text)
        return ("error", found.group(1) if found else type(e).__name__, (found.group(2) if found else text)[:160])


def main():
    ours, spark = connect(sys.argv[1]), connect(sys.argv[2])
    todo = examples(spark)
    answers = {}
    def run(side, session):
        for name, sql in todo:
            answers[side, sql] = ask(session, sql)
    threads = [threading.Thread(target=run, args=a) for a in (("ours", ours), ("spark", spark))]
    [t.start() for t in threads]
    [t.join() for t in threads]
    same, wrong, missing, open_ones = 0, [], collections.defaultdict(list), 0
    for name, sql in todo:
        a, b = answers["ours", sql], answers["spark", sql]
        if a == b or (a[0] == b[0] == "error" and a[1].split(".")[0] == b[1].split(".")[0]):
            same += 1
        elif OPEN.search(sql):
            open_ones += 1
        elif a[0] == "error" and a[1] == "UNSUPPORTED_FEATURE":
            missing[re.sub(r"ferrorod cannot do this yet: |, and there is no recording.*", "", a[2])].append((name, sql))
        elif a[0] == "error" and b[0] == "rows":
            missing[f"{a[1]}: {a[2][:70]}"].append((name, sql))
        else:
            wrong.append((name, sql, a, b))
    for name, sql, a, b in wrong:
        print(f"OTHER {name}: {sql}\n   ours  {a}\n   spark {b}")
    for what, where in sorted(missing.items(), key=lambda x: -len(x[1])):
        print(f"{len(where):4} {what}   [{', '.join(sorted({n for n, _ in where}))[:90]}]")
    print(f"gaps: {len(todo)} examples: {same} the same, {len(wrong)} another answer, {sum(map(len, missing.values()))} missing, {open_ones} open")
    if len(sys.argv) > 3:
        json.dump({k: v for k, v in missing.items()}, open(sys.argv[3], "w"), indent=1)


main()
