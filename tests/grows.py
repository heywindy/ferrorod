"""How the time of a question grows with its length. A question that is four times as long may take four times as long, not sixteen: a step that goes through everything again for each part
of a question is not seen in short ones, and a comparison of two tables with many columns is long.
usage: ferrorod run python tests/grows.py

A line through the origin gives 4 and a square 16; the limit is 8, as far from one as from the other. The time of the shortest question is taken off first, and the least of some tries counts."""
import sys, time
from pyspark.sql import SparkSession

SHORT, LONG, WIDE = 40, 160, 160
LIMIT = (4 * 16) ** 0.5
TRIES = 5


def some(part, n, between=", "): return between.join(part(i) for i in range(n))


QUESTIONS = {
    "a join with many conditions after it": lambda n: "SELECT p.k FROM v p JOIN v k ON k.k = p.k WHERE " + some(lambda i: "NOT (CASE WHEN coalesce(k.x >= p.x, true) THEN k.s ELSE p.s END <=> p.s)", n, " OR "),
    "the same with AND": lambda n: "SELECT p.k FROM v p JOIN v k ON k.k = p.k WHERE " + some(lambda i: "NOT (least(k.s, p.s) <=> k.s)", n, " AND "),
    "a join with many conditions in it": lambda n: "SELECT p.k FROM v p LEFT JOIN v k ON k.k = p.k AND (" + some(lambda i: "NOT (k.s <=> p.s)", n, " OR ") + ")",
    "two wide tables compared": lambda n: "SELECT p.k FROM w p JOIN w k ON k.k = p.k WHERE " + some(lambda i: f"NOT (k.c{i} <=> p.c{i})", n, " OR "),
    "two wide tables in one": lambda n: "SELECT " + some(lambda i: f"coalesce(k.c{i}, p.c{i}) c{i}", n) + " FROM w p LEFT JOIN w k ON k.k = p.k",
    "many conditions": lambda n: "SELECT k FROM v WHERE " + some(lambda i: f"s <> 'a{i}' AND t = 'z'", n, " OR "),
    "many columns": lambda n: "SELECT " + some(lambda i: f"concat(s, '{i}') a{i}", n) + " FROM v",
    "many groups": lambda n: "SELECT " + some(lambda i: f"c{i}", n) + ", count(*) FROM w GROUP BY " + some(lambda i: f"c{i}", n),
    "many aggregates": lambda n: "SELECT " + some(lambda i: f"max(c{i}) a{i}", n) + " FROM w GROUP BY g",
    "HAVING": lambda n: "SELECT g FROM w GROUP BY g HAVING " + some(lambda i: f"max(c{i}) = 'z'", n, " OR "),
    "many windows": lambda n: "SELECT " + some(lambda i: f"max(c{i}) OVER (PARTITION BY g) a{i}", n) + " FROM w",
    "many branches": lambda n: "SELECT CASE " + some(lambda i: f"WHEN s = 'q{i}' THEN {i}", 10 * n, " ") + " END FROM v",
    "a long list": lambda n: "SELECT k FROM v WHERE s IN (" + some(lambda i: f"'{i}'", 10 * n) + ")",
}


def main():
    s = SparkSession.builder.master("local[1]").getOrCreate()
    s.createDataFrame([tuple([i, i % 3] + [f"v{i}{j}" for j in range(WIDE)]) for i in range(3)], "k int, g int, " + some(lambda j: f"c{j} string", WIDE)).createOrReplaceTempView("w")
    s.createDataFrame([(1, 1, "a", "b")], "k int, x int, s string, t string").createOrReplaceTempView("v")
    said = [0]

    def least(text):
        out = []
        for _ in range(TRIES):
            said[0] += 1  # a question of its own, so that no answer is kept
            d = s.sql(f"{text} -- {said[0]}")
            at = time.perf_counter(); d.collect(); out.append((time.perf_counter() - at) * 1e3)
        return min(out)

    wrong, nothing = 0, min(least("SELECT k FROM v") for _ in range(3))
    for name, ask in QUESTIONS.items():
        short, long = least(ask(SHORT)) - nothing, least(ask(LONG)) - nothing
        # What takes less than a question takes at all says nothing about how it grows.
        bad = long > LIMIT * max(short, nothing / 4)
        wrong += bad
        print(f"{'WRONG ' if bad else ''}{name}: {short:.2f} ms with {SHORT}, {long:.2f} with {LONG}, x{long / max(short, 1e-3):.1f}")
    print(f"{len(QUESTIONS)} kinds of questions, {wrong} grow faster than they get longer")
    return wrong > 0


if __name__ == "__main__": sys.exit(main())
