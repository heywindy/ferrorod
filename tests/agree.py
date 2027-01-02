"""Aggregates beside one that collects, where nobody knows in which order a group gets its rows: what shows the order is refused only if the rows of a group differ in
what is read (spec/Open.lean, `agreeing_is_settled`). Never by the form of the query. Against what Spark 4.0.1 answered, in tests/agree.txt.

usage: agree.py ours        in a program of ferrorod with ten cores
       agree.py --record    in a program of a real Spark with ten cores: writes tests/agree.txt
A question with ! may be refused, since its rows differ. It may not get another answer.
"""
import hashlib, os, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
KEPT = os.path.join(HERE, "agree.txt")
AGREE = {
    "one struct": "count(*) n, max(v) m, first(CASE WHEN c THEN struct(v, t) END, true) p",
    "nested": "last(CASE WHEN c THEN named_struct('a', array(v), 'b', map(t, v)) END, true) p",
    "other names": "any_value(CASE WHEN c THEN v END) IGNORE NULLS p, first_value(CASE WHEN c THEN t END, true) q, last_value(CASE WHEN c THEN v END, true) r",
    "all the same": "first(k + 1) p, last(cast(k AS string)) q",
    "only NULL": "first(CASE WHEN c THEN NULL END) p, last(CASE WHEN c THEN NULL END, true) q",
    "best": "max_by(k * 2, v) p, min_by(array(k), 1) q",
    "lists": "collect_list(k * 2) p, collect_set(k + 1) q, listagg(cast(k AS string), ',') r",
    "doubles": "first(if(c, 0.0D, NULL), true) p, first(cast('NaN' AS double)) q",
}
# The zeros come from a product: Spark takes the two branches of an IF for one when they are 0.0 and -0.0.
DIFFER = {
    "two values": "first(CASE WHEN id % 6 < 2 OR c THEN v END, true) p",
    "NULL is a value": "first(CASE WHEN c THEN v END) p",
    "zeros": "cast(first(0.0D * (1 - 2 * (id % 2))) AS string) p",
    "zeros inside": "cast(last(array(0.0D * (1 - 2 * (id % 2)))) AS string) p",
    "best": "max_by(id, 1) p",
    "best zeros": "cast(max_by(0.0D * (1 - 2 * (id % 2)), 1) AS string) p",
    "list": "collect_list(id) p",
    "text": "listagg(t) p",
}


def questions(s, folder):
    for n in (1, 127, 128, 1000):
        s.sql(f"SELECT id, id % {n} k, (id * 7) % 11 v, cast(id % 3 AS string) t FROM range({n * 6})").createOrReplaceTempView("numbers")
        s.sql("SELECT * FROM numbers").coalesce(1).write.parquet(f"{folder}/{n}")
        s.read.parquet(f"{folder}/{n}").createOrReplaceTempView("file")
        s.sql(f"SELECT r.*, x.w FROM numbers r JOIN (SELECT id j, id * 2 w FROM range({n})) x ON r.k = x.j").createOrReplaceTempView("joined")
        for of in ("numbers", "file", "joined"):
            beside, rows = "sort_array(collect_list(v)) l", f"(SELECT *, row_number() OVER (PARTITION BY k ORDER BY id) = 1 c FROM {of})"
            for mark, all in (("", AGREE), ("!", DIFFER)):
                for name, what in all.items(): yield f"{mark}{name}, {n} of {of}", f"SELECT k, {what}, {beside} FROM {rows} GROUP BY k"
            yield (f"an error, {n} of {of}",
                   f"SELECT k, first(if(c, v, if(id = {n * 5}, cast(raise_error('at last') AS bigint), NULL)), true) p, {beside} FROM {rows} GROUP BY k")
            yield (f"sets, {n} of {of}", f"SELECT k, t, first(CASE WHEN c THEN v END, true) p, {beside} FROM (SELECT *, id < {n} c FROM {of}) "
                                         "GROUP BY GROUPING SETS ((k), (k, t))")
            # A LIMIT takes some of the rows, and here it is the same whichever.
            yield f"limit, {n} of {of}", f"SELECT k - k z, 'x' y FROM {of} LIMIT 3"
            yield f"!limit, {n} of {of}", f"SELECT 0.0D * (1 - 2 * cast(id = {n * 6 - 1} AS int)) z FROM {of} LIMIT 3"


def answers():
    from pyspark.sql import SparkSession
    s = SparkSession.builder.master("local[10]").getOrCreate()
    with tempfile.TemporaryDirectory() as folder:
        for name, sql in questions(s, folder):
            try: said = hashlib.sha256(repr(sorted(repr(tuple(r)) for r in s.sql(sql).collect())).encode()).hexdigest()[:16]
            except Exception as e: said = "at last" if "at last" in str(e) else "ERROR " + " ".join(str(e).split())[:200]
            yield name, said


def main():
    if "--record" in sys.argv:
        with open(KEPT, "w") as f: f.writelines(f"{name} = {said}\n" for name, said in answers())
        return 0
    from refusal import is_refusal
    want, wrong, refused, asked = dict(l.rstrip("\n").split(" = ") for l in open(KEPT)), 0, 0, 0
    for name, said in answers():
        asked += 1
        if said == want.get(name): continue
        if name[0] == "!" and is_refusal(said): refused += 1; continue
        wrong += 1; print(f"WRONG {name}\n  Spark {want.get(name)}\n  ours  {said}")
    if asked != len(want): wrong += 1; print(f"WRONG {asked} questions, and {len(want)} answers")
    print(f"agree: ours against Spark: {asked} answers, {refused} refused since the rows differ, {wrong} wrong")
    return 1 if wrong else 0


if __name__ == "__main__": sys.exit(main())
