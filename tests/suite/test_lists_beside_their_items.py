"""What stands beside the items of a list, where the list itself is read above or not, and lambdas over the row they stand in."""
import pytest

ROWS = [(1, "a", {"x": 1, "y": 2}, [3, 4]), (2, "b", {}, []), (3, "c", None, None), (4, "d", {"y": None}, [5])]


@pytest.fixture(scope="module", autouse=True)
def lists(spark): spark.createDataFrame(ROWS, "id int, s string, m map<string, int>, a array<int>").createOrReplaceTempView("lists")


@pytest.mark.parametrize("query, want", [
    ("SELECT explode(m) FROM lists", [("x", 1), ("y", 2), ("y", None)]),
    ("SELECT id, explode(a) FROM lists", [(1, 3), (1, 4), (4, 5)]),
    ("SELECT a, explode(a) FROM lists", [([3, 4], 3), ([3, 4], 4), ([5], 5)]),
    ("SELECT size(m) n, explode(a) c FROM lists ORDER BY s DESC, c", [(1, 5), (2, 3), (2, 4)]),
    ("SELECT explode_outer(a) c FROM lists ORDER BY id, c DESC", [(4,), (3,), (None,), (None,), (5,)]),
    ("SELECT s, k FROM lists LATERAL VIEW explode(m) AS k, v WHERE size(m) = 2", [("a", "x"), ("a", "y")]),
    ("SELECT c, d FROM lists LATERAL VIEW explode(a) AS c LATERAL VIEW explode(a) AS d WHERE c < d", [(3, 4)]),
    ("SELECT * FROM lists LATERAL VIEW explode(a) AS c WHERE id = 4", [(4, "d", {"y": None}, [5], 5)]),
    ("SELECT c, (SELECT max(size(l.m)) FROM lists l WHERE l.id = lists.id) n FROM lists LATERAL VIEW explode(a) AS c", [(3, 2), (4, 2), (5, 1)]),
    ("SELECT m['y'], m['z'], element_at(m, 'x') FROM lists", [(2, None, 1), (None, None, None), (None, None, None), (None, None, None)]),
    ("SELECT map_filter(m, (k, v) -> v > id) FROM lists", [({"y": 2},), ({},), (None,), ({},)]),
    ("SELECT transform(a, x -> aggregate(a, x, (p, q) -> p + q, p -> p * id)) FROM lists", [([10, 11],), ([],), (None,), ([40],)]),
    ("SELECT array_sort(a, (x, y) -> y - x), zip_with(a, map_values(m), (x, y) -> x * y) FROM lists WHERE id < 3", [([4, 3], [3, 8]), ([], [])]),
])
def test_items(spark, query, want): assert [tuple(r) for r in spark.sql(query).collect()] == want
