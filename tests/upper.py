"""What looks as if nobody read it, and somebody above does: a side of a join, an item without a name, the number of rows. Each place where a join, a side or a step is left
out (spec/Taken.lean) has questions here in which it must not be.

usage: upper.py ours     `ferrorod run python upper.py ours` holds the answers against upper.json
       upper.py spark    with a real Spark 4.0: writes its answers there

The same question is asked over VALUES and over Parquet. An entry is a question and the answer of Spark."""
import json, os, re, sys, tempfile
from pyspark.sql import SparkSession

BOOK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "upper.json")
ROWS = {"a": [(1, 1), (2, 2), (3, 3), (3, 4)], "b": [(1, 1), (1, 2), (2, 5), (4, 4)], "c": [(1, 7), (2, 8)], "d": [(1, 1), (7, 2), (8, 3)]}
GROUPED = {"g": "SELECT k, count(*) n, max(v) m FROM {b} GROUP BY k", "u": "SELECT DISTINCT k, k + 0 n, k m FROM {b}", "p": "SELECT k, v n, v m FROM {b}",
           "w": "SELECT k, n, m FROM (SELECT k, 2 n, v m, row_number() OVER (PARTITION BY k ORDER BY v) r FROM {b}) WHERE r = 1"}
TOPS = ["SELECT a.k FROM {}", "SELECT * FROM {}", "SELECT k FROM (SELECT a.* FROM {})", "SELECT max(k) FROM (SELECT a.* FROM {})", "SELECT DISTINCT k FROM (SELECT a.* FROM {})", "SELECT count(*) FROM (SELECT a.* FROM {})",
        "SELECT k FROM (SELECT x.* FROM (SELECT a.* FROM {}) x)", "SELECT max(v) FROM (SELECT a.v, a.k w FROM {})",
        "WITH j AS (SELECT a.* FROM {}) SELECT k FROM j UNION ALL SELECT k FROM j"]
BELOW = ["{a} a LEFT JOIN {s} s ON s.k = a.k", "{s} s RIGHT JOIN {a} a ON s.k = a.k", "{a} a FULL JOIN {s} s ON s.k = a.k"]
ABOVE = ["JOIN {c} c ON s.n = c.k", "LEFT JOIN {c} c ON s.n = c.k", "LEFT SEMI JOIN {c} c ON s.n = c.k", "LEFT ANTI JOIN {c} c ON s.n = c.k", "RIGHT JOIN {c} c ON s.n = c.k", "FULL JOIN {c} c ON s.n = c.k", "JOIN {c} c ON c.k = a.k AND s.n < 3",
         "LEFT JOIN {c} c ON s.n = c.k JOIN {d} d ON c.v = d.k", "JOIN {c} c ON c.k = a.k JOIN {d} d ON s.n = d.v", "JOIN {c} c ON c.k = a.k AND EXISTS (SELECT 1 FROM {d} d WHERE d.v = s.n)", "JOIN {c} c ON n = c.k", "WHERE s.n = 1",
         "JOIN {c} c ON c.k = a.k WHERE s.m > 1", "JOIN ({c} c JOIN {d} d ON c.v = d.k) ON s.n = c.k", "LEFT JOIN {c} c ON c.k = a.k",
         "WHERE EXISTS (SELECT 1 FROM {c} c WHERE c.k = s.n)", "WHERE s.n IN (SELECT k FROM {c})", "WHERE NOT EXISTS (SELECT 1 FROM {c} c WHERE c.k = s.n)", "WHERE a.k < (SELECT max(v) FROM {c} c WHERE c.k = s.n)",
         "LEFT JOIN {c} c ON c.k = a.k JOIN {c} d ON d.k = s.n", "JOIN {c} c ON c.k = a.k WHERE s.n < 3"]
# An item without a name that nobody asks for still makes rows, or one of all; a step that counts still counts; a side without rows takes only what needs it.
ALONE = ["SELECT k FROM (SELECT k, explode(array(1, 2)) FROM {a})", "SELECT max(k) FROM (SELECT k, explode(array(v, 9)) FROM {a})", "SELECT count(*) FROM (SELECT k, explode(array(1, 2)) FROM {a})", "SELECT k FROM (SELECT k, stack(2, 1, 2) FROM {a})",
         "SELECT x FROM (SELECT 1 x, max(v) FROM {a})", "SELECT x FROM (SELECT 1 x, count(*) FROM {a})", "SELECT x FROM (SELECT 1 x, count(*) FROM {a} HAVING count(*) > 9)", "SELECT x FROM (SELECT 1 x, max(v) FROM {a} WHERE k > 9)",
         "SELECT k FROM (SELECT k, count(*) FROM {b} GROUP BY k)", "SELECT k FROM (SELECT k, count(*) FROM {b} GROUP BY k HAVING count(*) > 1)", "SELECT `max(v)` FROM (SELECT k, max(v) FROM {b} GROUP BY k)", "SELECT `(k + 1)` FROM (SELECT k, k + 1 FROM {a})",
         "SELECT k FROM (SELECT DISTINCT k, v + 1 FROM {b})", "SELECT k FROM (SELECT k, v FROM {a} UNION ALL SELECT v, k + 1 FROM {b})", "SELECT v FROM (SELECT k, v FROM {a} UNION SELECT v, k + 1 FROM {b})", "SELECT v FROM (SELECT k, v FROM {a} UNION ALL SELECT v, max(k) FROM {b} GROUP BY v)",
         "SELECT k FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY v) FROM {b} QUALIFY row_number() OVER (PARTITION BY k ORDER BY v) = 1)", "SELECT k FROM (SELECT k, v + 1 FROM {b} ORDER BY v DESC LIMIT 2)", "SELECT y.k FROM (SELECT k, v + 1 FROM {b}) y JOIN {c} c ON c.k = y.`(v + 1)`",
         "SELECT x FROM (SELECT 1 x, count(*) FROM {a} a LEFT JOIN {b} b ON b.k = a.k HAVING count(*) > 4)", "SELECT 1 x FROM {a} a LEFT JOIN {b} b ON b.k = a.k HAVING count(*) > 4", "SELECT x FROM (SELECT 1 x, count(*) c FROM {a} a LEFT JOIN {b} b ON b.k = a.k HAVING c > 4)",
         "SELECT count(*) FROM {a} a LEFT JOIN {b} b ON b.k = a.k", "SELECT sum(a.k) FROM {a} a LEFT JOIN {b} b ON b.k = a.k", "SELECT a.k, count(*) FROM {a} a LEFT JOIN {b} b ON b.k = a.k GROUP BY a.k", "SELECT max(a.k), count(a.v) FROM {a} a LEFT JOIN {b} b ON b.k = a.k",
         "SELECT max(a.k) FROM {a} a LEFT JOIN {b} b ON b.k = a.k HAVING count(*) > 5", "SELECT max(a.k) FROM {a} a LEFT JOIN {b} b ON b.k = a.k WHERE b.v IS NULL", "SELECT DISTINCT a.k FROM {a} a LEFT JOIN {b} b ON b.k = a.k WHERE b.v > 1", "SELECT DISTINCT a.k, b.v FROM {a} a LEFT JOIN {b} b ON b.k = a.k",
         "SELECT max(k) FROM (SELECT a.k, row_number() OVER (ORDER BY b.v) r FROM {a} a LEFT JOIN {b} b ON b.k = a.k) WHERE r = 1", "SELECT max(k) FROM (SELECT a.k FROM {a} a LEFT JOIN {b} b ON b.k = a.k ORDER BY b.v DESC LIMIT 1)", "SELECT max(a.k + g.n) FROM {a} a LEFT JOIN {g} g ON g.k = a.k",
         "SELECT a.k FROM {a} a LEFT JOIN {b} b ON b.k = a.k AND false", "SELECT b.k FROM {a} a RIGHT JOIN {b} b ON b.k = a.k AND false", "SELECT a.k FROM {a} a LEFT ANTI JOIN {b} b ON b.k = a.k AND false", "SELECT a.k, b.k FROM {a} a FULL JOIN {b} b ON b.k = a.k AND false", "SELECT a.k FROM {a} a JOIN {b} b ON false"]
ALONE += ["SELECT a.k, b.v FROM %s a %s JOIN %s b ON b.k = a.k AND 10 / b.v > 1" % (*(("{a}", x) if left else (x, "{a}"))[:1], kind, (x if left else "{a}")) for x in ("(SELECT * FROM {b} WHERE false)", "(SELECT * FROM {b} LIMIT 0)", "(SELECT * FROM {b} WHERE k > 99)")
          for kind in ("", "LEFT", "RIGHT", "FULL") for left in (True, False)]
ALONE += ["SELECT a.k FROM %s a LEFT %s JOIN %s b ON b.k = a.k AND 10 / b.v > 1" % (*(("{a}", kind, x) if left else (x, kind, "{a}")),) for x in ("(SELECT * FROM {b} WHERE false)", "(SELECT * FROM {b} WHERE k > 99)") for kind in ("SEMI", "ANTI") for left in (True, False)]
ALONE += ["SELECT a.k, b.v FROM {a} a %s JOIN (SELECT * FROM {b} WHERE k > 2) b ON b.k = a.k AND 10 / b.v > 1" % kind for kind in ("", "LEFT", "RIGHT", "FULL")]


def questions():
    yield from ALONE
    for side in GROUPED:
        for below in BELOW:
            for above in ABOVE:
                for top in TOPS: yield top.format(f"{below} {above}").replace("{s}", "{" + side + "}")
    for side in GROUPED:
        for above in ("JOIN {c} c USING (n)", "LEFT SEMI JOIN {c} c USING (n)"):
            for top in TOPS[2:]: yield top.format("{a} a LEFT JOIN {%s} s USING (k) %s" % (side, above.replace("{c}", "(SELECT k n, v w FROM {c})")))


def answer(s, q, end):
    try: return str(sorted(map(str, map(tuple, s.sql(q.format(**{n: n + end for n in (*ROWS, *GROUPED)})).collect()))))
    except Exception as e: return (re.search(r"[A-Z][A-Z_]{5,}[A-Z.]*", str(e)) or [str(e)[:80]])[0]


if __name__ == "__main__":
    folder = tempfile.mkdtemp()
    s = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false").getOrCreate()
    for name, rows in ROWS.items():
        s.sql(f"CREATE OR REPLACE TEMPORARY VIEW {name} AS SELECT * FROM VALUES {', '.join(map(str, rows))} t(k, v)")
        s.table(name).coalesce(1).write.parquet(f"{folder}/{name}")
        s.read.parquet(f"{folder}/{name}").createOrReplaceTempView(name + "_f")
    for name, q in GROUPED.items():
        for end in ("", "_f"): s.sql(f"CREATE OR REPLACE TEMPORARY VIEW {name}{end} AS {q.format(b='b' + end)}")
    if sys.argv[1] == "spark":
        book = [[q, answer(s, q, "")] for q in questions()]
        for q, want in book: assert answer(s, q, "_f") == want, q
        with open(BOOK, "w") as f: f.write("[\n" + ",\n".join(map(json.dumps, book)) + "\n]\n")
        sys.exit()
    book, bad = json.load(open(BOOK)), 0
    assert [q for q, _ in book] == list(questions()), "upper.json is of other questions"
    for q, want in book:
        for end in ("", "_f"):
            got = answer(s, q, end)
            if got != want: bad += 1; print("WRONG  ", q, end, "\n    spark:   ", want, "\n    ferrorod:", got)
    print(f"{len(book)} questions where somebody reads what looks unread, over VALUES and over files, {bad} wrong")
    sys.exit(1 if bad else 0)
