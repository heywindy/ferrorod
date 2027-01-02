"""Lists whose order is open, through functions: which ones give the same for every order, which hand the open order on, and which read it (spec/OpenLists.lean; the table is
`with_open` in src/functions/sets.blood). Alone, two and three in each other, in a lambda over another list, and through a query inside another one. Against what Spark 4.0.1
answered, in tests/marks.txt.

usage: marks.py ours        in a program of ferrorod with ten cores
       marks.py --record    in a program of a real Spark with ten cores: writes tests/marks.txt
A question with ! reads the order and may be refused. It may not get another answer.
"""
import hashlib, os, re, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
KEPT = os.path.join(HERE, "marks.txt")
# `_` is the list, and `n` a number: 5, or the item of another list.
CLEARS = ["size(_)", "cardinality(_)", "array_contains(_, n)", "exists(_, a -> a > n)", "forall(_, a -> a < n)", "array_max(_)", "array_min(_)", "sort_array(_)", "sort_array(_, false)", "array_sort(_)",
          "arrays_overlap(_, array(n, 40L))", "_ IS NULL", "exists(_, a -> 10 / (a + 1) > n)", "sort_array(cast(_ AS array<string>))",
          "aggregate(_, 0L, (a, x) -> a + x)", "aggregate(_, n, (a, x) -> x * 2 + a, a -> a % 7)"]
KEEPS = ["_", "filter(_, a -> a % 2 = 0)", "transform(_, a -> a + n)", "concat(_, array(7L))", "coalesce(_, array(7L))", "array_compact(_)", "array_distinct(_)", "array_union(_, array(1L, 20L))",
         "array_intersect(_, array(n, 1L, 2L))", "array_except(_, array(n, 1L))", "array_remove(_, n)", "array_append(_, n)", "array_prepend(_, n)", "reverse(_)", "flatten(array(_, array(3L)))",
         "flatten(transform(array(1L, 2L), m -> filter(_, a -> a > m)))", "if(k % 2 = 0, _, array(1L))", "concat(reverse(_), transform(_, a -> a * 3))"]
READS = ["_", "_[0]", "element_at(_, 2)", "slice(_, 1, 2)", "array_join(cast(_ AS array<string>), ',')", "to_json(named_struct('l', _))", "array_position(_, n)", "aggregate(_, 0L, (a, x) -> a * 3 + x)", "aggregate(_, 0L, (a, x) -> a + x * a + 1)", "aggregate(_, 0L, (a, x) -> x + n)",
         "_ = array(n, 1L)", "transform(_, (a, i) -> a * i)", "filter(_, (a, i) -> i < 2)", "cast(_ AS string)", "zip_with(_, _, (a, b) -> a)", "get(_, 1)", "hash(_)", "array_insert(_, 1, n)",
         "sort_array(transform(_, (a, i) -> a * i))", "exists(transform(_, (a, i) -> a * i), a -> a > 30)", "size(filter(_, (a, i) -> a = i))"]
OTHER = {
    "texts": "filter(array('r1', 'r2', 'r9'), m -> array_contains(flatten(collect_list(x)), m)) e, sort_array(flatten(collect_list(x))) f, size(flatten(collect_list(x))) g, "
             "slice(array_sort(collect_set(CASE WHEN v % 2 = 1 THEN struct(v) END)), 1, 5) h",
    "sorted inside": "sort_array(transform(collect_list(x), a -> size(a))) e, exists(collect_list(x), a -> array_contains(a, 'r1')) f, transform(array('r1', 'q'), m -> size(filter(collect_list(x), a -> array_contains(a, m)))) g",
    "map": "map_from_entries(collect_list(struct(id, v)))[k] e, element_at(map_from_entries(collect_list(struct(id, v))), k + 200) f, size(map_from_entries(collect_list(struct(id, v)))) g, "
           "map_contains_key(map_from_entries(collect_list(struct(id, v))), k) h, sort_array(map_keys(map_from_entries(collect_list(struct(id, v))))) i, sort_array(map_values(map_from_entries(collect_list(struct(id, v))))) j",
    "doubles": "sort_array(array_distinct(collect_list(0.0D * (1 - 2 * (id % 2))))) = array(0.0D, 0.0D) z, sort_array(collect_list(v / 4D)) e, array_max(collect_list(v / 4D)) f, array_contains(collect_list(0.0D * (1 - 2 * (id % 2))), 0.0D) g, sort_array(collect_list(struct(v / 4D, t))) h, sort_array(array_distinct(collect_list(v / 4D))) i",
    "sets": "array_contains(collect_set(v), 5L) e, forall(array(1L, 5L), m -> exists(collect_set(v), a -> a > m)) f, sort_array(concat(collect_set(v), collect_list(v))) g, size(collect_set(t)) h",
    "other lists in a lambda": "aggregate(array(1L, 2L), 0L, (a, m) -> a + m * size(collect_list(v))) e, zip_with(array(1L), array(2L), (a, b) -> a + b + array_max(transform(collect_list(v), c -> c * 2))) f",
    "a comparison that tells them apart": "array_sort(collect_list(id), (a, b) -> cast(b - a AS int)) e, array_sort(collect_list(struct(v, id)), (a, b) -> CASE WHEN a.id < b.id THEN -1 WHEN a.id > b.id THEN 1 ELSE 0 END) f",
    "a comparison in a lambda": "transform(array(1L, -1L), m -> array_sort(collect_list(id), (a, b) -> cast(m * (b - a) AS int))) e",
}
SHOWS = {
    "zeros": "cast(sort_array(collect_list(0.0D * (1 - 2 * (id div 200 % 2)))) AS string) e",
    "zeros inside": "cast(sort_array(collect_list(struct(0.0D * (1 - 2 * (id div 200 % 2)) z))) AS string) e",
    "one of the zeros": "cast(array_max(collect_list(0.0D * (1 - 2 * (id div 200 % 2)))) AS string) e",
    "zeros once": "cast(array_distinct(collect_list(0.0D * (1 - 2 * (id div 200 % 2)))) AS string) e",
    "zeros in a lambda": "transform(array(1), m -> cast(array_min(collect_list(0.0D * (1 - 2 * (id div 200 % 2)))) AS string)) e",
    "an error": "exists(collect_list(v), a -> if(a = 3, cast(raise_error('at last') AS boolean), a > 2)) e",
    "an error in a lambda": "filter(array(1L, 2L), m -> exists(collect_list(v), a -> if(a = 3, cast(raise_error('at last') AS boolean), a > m))) e",
    "a comparison": "array_sort(collect_list(v), (a, b) -> cast(a % 3 - b % 3 AS int)) e",
    "a comparison with two zeros": "array_sort(collect_list(v), (a, b) -> CASE WHEN a < b THEN -1 ELSE 0 END) e",
    "a sum without room in some orders": "aggregate(transform(collect_list(v), a -> if(a % 2 = 0, a, -2 * a)), 9223372036854775800L, (a, x) -> a + x) e",
    "a map": "map_from_entries(collect_list(struct(id, v))) e",
    "lists in turn": "collect_list(x) e",
    "inside and outside": "array_contains(array(collect_list(v)), array(1L, 2L)) e",
}


def put(f, x):
    """`x` in the place of the list. The names of functions have a _ too."""
    out, at = "", 0
    for i, c in enumerate(f):
        beside = f[i - 1:i] + f[i + 1:i + 2]
        if c == "_" and not any(b.isalnum() or b == "_" for b in beside): out += f[at:i] + x; at = i + 1
    return out + f[at:]


def questions(s, folder):
    number = lambda e, n: re.sub(r"\bn\b", n, e)
    s.sql("SELECT id, id % 200 k, (id * 7) % 11 v, cast(id % 3 AS string) t, array(concat('r', id % 5), concat('q', id % 3)) x FROM range(1200)").createOrReplaceTempView("numbers")
    for i in range(3): s.sql(f"SELECT * FROM numbers WHERE id % 3 = {i}").coalesce(1).write.mode("append").parquet(f"{folder}/files")
    s.read.parquet(f"{folder}/files").createOrReplaceTempView("files")
    s.sql("SELECT r.*, y.w FROM numbers r JOIN (SELECT id j, id * 2 w FROM range(200)) y ON r.k = y.j").createOrReplaceTempView("joined")
    asked = lambda all, of: "SELECT k, " + ", ".join(f"{e} e{i}" for i, e in enumerate(all)) + f" FROM {of} GROUP BY k"
    inner = lambda all, of: "SELECT k, " + ", ".join(f"{e} e{i}" for i, e in enumerate(all)) + f" FROM (SELECT k, _ l FROM {of} GROUP BY k)"
    for of in ("numbers", "files", "joined"):
        for keep in KEEPS:
            list_ = put(keep, "collect_list(v)")
            all = [put(c, list_) for c in CLEARS]
            yield f"{keep}, {of}", asked([number(e, "5L") for e in all], of)
            yield f"{keep} in a lambda, {of}", asked([f"transform(array(1L, 5L, 9L), m0 -> {number(e, 'm0')})" for e in all], of)
            yield f"{keep} of a query, {of}", put(inner([number(put(c, "l"), "5L") for c in CLEARS], of), number(list_, "5L"))
        for read in READS:
            for keep in KEEPS[:3] + KEEPS[14:15]:
                e = put(read, put(keep, "collect_list(v)"))
                yield f"!{read} of {keep}, {of}", asked([number(e, "5L")], of)
            e = put(read, "collect_list(v)")
            yield f"!{read} in a lambda, {of}", asked([f"transform(array(1L, 5L, 9L), m0 -> {number(e, 'm0')})"], of)
        for mark, all in (("", OTHER), ("!", SHOWS)):
            for name, what in all.items(): yield f"{mark}{name}, {of}", f"SELECT k, {what} FROM {of} GROUP BY k"


def answers():
    from pyspark.sql import SparkSession
    s = SparkSession.builder.master("local[10]").getOrCreate()
    with tempfile.TemporaryDirectory() as folder:
        for name, sql in questions(s, folder):
            try: said = hashlib.sha256(repr(sorted(repr(tuple(r)) for r in s.sql(sql).collect())).encode()).hexdigest()[:16]
            except Exception as e: said = "at last" if "at last" in str(e) else "ERROR " + " ".join(str(e).split(" == SQL")[0].split("\n== SQL")[0].split())[:200]
            if os.environ.get("MARKS_SHOW") == name: print(sql)
            yield name, said


def main():
    if "--record" in sys.argv:
        with open(KEPT, "w") as f: f.writelines(f"{name} => {said}\n" for name, said in answers())
        return 0
    from refusal import is_refusal
    want, wrong, refused, asked = dict(l.rstrip("\n").split(" => ") for l in open(KEPT)), 0, 0, 0
    for name, said in answers():
        asked += 1
        if said == want.get(name): continue
        if name[0] == "!" and is_refusal(said): refused += 1; continue
        wrong += 1; print(f"WRONG {name}\n  Spark {want.get(name)}\n  ours  {said}")
    if asked != len(want): wrong += 1; print(f"WRONG {asked} questions, and {len(want)} answers")
    print(f"marks: ours against Spark: {asked} answers, {refused} refused since they read the order, {wrong} wrong")
    return 1 if wrong else 0


if __name__ == "__main__": sys.exit(main())
