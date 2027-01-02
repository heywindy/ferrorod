"""Questions whose answer Spark leaves open: LIMIT with equal rows or without an order, the order of groups and of sorted rows, and lists of many groups.
Where it is no chance what Spark does, ferrorod has to give the same rows in the same order, or refuse.

usage: ties.py servers.json [--fresh] [-v]   (--fresh: ask "spark" in servers.json again)
"""
import hashlib, json, os, random, socket, subprocess, sys
from ports import free_port
from pyspark.sql import functions as F
from rounds import connected

HERE = os.path.dirname(os.path.abspath(__file__))
ORDERS = ["g", "g desc", "t", "b, g", "d", "d desc nulls last", "b", "g % 2", "t desc, b"]
AGGREGATES = ["count(*) c", "sum(id) s, max(d) x", "avg(d) a", "min(id) i, count(d) c", "max(t) x", "collect_list(id) l", "count(distinct g) n", "first(id) f", "min(b) m", "count(distinct t, b) n", "sum(distinct g) n, count(*) c",
    "count(distinct d) n, max(id) m", "count(distinct g) n, max(t) m", "collect_list(id) l, max(t) x", "collect_list(d) l, first(id) f, last(id) z", "avg(distinct d) n, min(t) q", "collect_list(id) l, count(*) c, sum(d) s"]
KEYS = ["g", "t", "g, b", "t, g", "b", "g % 3", "d", "upper(t), b", "t, b", "id % 150", "id % 129", "id % 128", "concat(t, b)"]
SORTS = ["select id from V order by %s" % k for k in ["g", "g desc", "t", "d", "d desc nulls first", "g nulls last", "g, t", "cast(g as decimal(10,2))", "g > 1", "d desc"]] \
    + ["select id, row_number() over (partition by g order by %s) n from V" % k for k in ["t", "d", "id % 2", "d desc"]] + ["select id, row_number() over (order by %s) n from V" % k for k in ["g", "g desc", "t", "d"]] \
    + ["select g, first(id) over (partition by g) f, id from V", "select t, max(id) over (partition by t) f, id from V", "select id from (select id, g from V order by g) order by id % 3"]
LISTS = [("id % 500", 2000, 4), ("id % 500 / 8.0D", 2000, 4), ("concat('k', id % 500)", 2000, 4), ("(id * 7919) % 1009", 2000, 3), ("if(id % 11 = 0, null, id * 71 % 1009 / 8.0D)", 2000, 3), ("id % 140 / 8.0D", 560, 4), ("id % 200", 400, 2)]

# Windows with equal keys, over rows that were moved before. What stands in each partition is asked, not in which order the partitions come.
OVER = {"rows": "select id, g, t, d from r3", "client": "select id, g, t, d from l", "join": "select id, g, t, d, n from r3 join dim on g = k", "join of many": "select r3.id * 100 + o.id id, r3.g, r3.t, r3.d from r3 join r1 o on r3.g = o.g and o.id < 20", "full join": "select coalesce(r3.id, o.id) id, r3.g, o.t, o.d from r3 full join l o on r3.id = o.id + 3",
    "union": "select id, g, t, d from r3 union all select id + 60, g, t, d from l", "groups": "select min(id) id, g, t, max(d) d from r3 group by g, t, id % 4", "distinct": "select distinct id % 30 id, g, t, d from r3", "window": "select id, g, t, row_number() over (partition by t order by g) / 2 d from r3",
    "200 groups": "select min(id) id, k % 5 g, concat('k', k % 3) t, k % 4 / 2D d from (select id, id * 7 % 200 k from range(0, 1400, 1, 4)) group by k", "200 lists": "select explode(l) id, k % 5 g, concat('k', k % 3) t, k % 4 / 2D d from (select k, collect_list(id) l from (select id, id * 7 % 200 k from range(0, 1400, 1, 4)) group by k)",
    "sorted": "select id, g, t, d from r3 order by d", "repartition": "select /*+ repartition(3, g) */ id, g, t, d from r3"}
WINDOWS = ["partition by g order by d", "partition by t order by g desc", "partition by g, t order by d nulls last", "order by t"]
NUMBERS = ["row_number()", "rank()", "dense_rank()", "first_value(id)", "last_value(id)", "lag(id)", "lead(id)", "collect_list(id)"]
LARGE = ["select id from (select id, row_number() over (partition by m order by d) n from big) where n = 1 order by id", "select id from (select id, row_number() over (partition by gn order by t desc) n from big) where n = 1 order by id",
    "select id, rank() over w r, dense_rank() over w d, lag(id) over w a, lead(id) over w b, last_value(id) over w z from big where id % 4 = 1 window w as (partition by m order by t) order by id",
    "select id, collect_list(id) over (partition by m order by b) l, collect_list(id) over (partition by m order by b rows between 2 preceding and current row) r from big where m < 200 order by id",
    "select id from (select id, row_number() over (partition by m order by n) k from big join dim on gn = k) where k = 1 order by id", "select m, id from (select m, min(id) id, row_number() over (partition by m % 9 order by count(*)) n from big group by m) where n = 1 order by m"]

# Which rows a join gives first, and what comes after it.
JOINS = ["select a.id, b.id y from r3 a join r1 b on a.g = b.g and b.id < 20", "select a.id, b.id y from r3 a left join r1 b on a.g = b.g and b.id < 20", "select a.id, b.id y from r1 a right join r3 b on a.g = b.g and a.id < 20",
    "select a.id, b.id y from r3 a full join r1 b on a.g = b.g and b.id < 20", "select a.id from r3 a left semi join r1 b on a.g = b.g and b.id < 20", "select a.id from r3 a left anti join r1 b on a.g = b.g and b.id < 2", "select a.id, b.id y from r3 a join r1 b on a.g < b.g and b.id < 9",
    "select a.id, n from r3 a cross join dim", "select a.id, b.id y from l a join l b on a.g = b.g and b.id < 20", "select a.id, b.id y from l a left join l b on a.g = b.g and b.id < 20", "select id, n, t from r3 join dim on g = k", "select id, y from (select a.id, a.g, b.id y from r3 a join r1 b on a.t = b.t and b.id < 9) join dim on g = k",
    "select a.id, b.id y, c.id z from r3 a join r1 b on a.g = b.g and b.id < 20 join r1 c on a.t = c.t and c.id < 9", "select a.id, b.id y from r3 a join r1 b on a.g = b.g and a.t = b.t", "select a.id, b.f from r3 a join (select g, t, first(id) f from r3 group by g, t) b on a.g = b.g"]
AFTER = ["select id from (select *, row_number() over (order by g) n from V) where n <= 7", "select id from (select *, row_number() over (order by g desc) n from V) where n <= 7", "select id, n from (select *, rank() over (order by d) n from V) where n <= 3",
    "select id, n from (select *, row_number() over (partition by t order by g) n from V) where n <= 2", "select id, n, first(id) over (partition by g) f from (select *, row_number() over (partition by g order by d) n from V)",
    "select id, n, first(id) over (partition by g) f from (select *, row_number() over (partition by g order by d) n from V) where n > 1", "select id, n, row_number() over (partition by g order by d) f from (select *, row_number() over (partition by g, t order by d) n from V)",
    "select id, n, row_number() over (partition by g order by d) f from (select *, row_number() over (partition by g, t order by d) n from V) where n = 1", "select id, n, row_number() over (partition by g order by n) f from (select *, row_number() over (partition by g, t order by d) n from V)",
    "select g, max(t) x, first(id) f, last(id) z from V group by g", "select g, max(t) x, first(id) f, collect_list(id) l from V group by g", "select g, c, row_number() over (order by c) n from (select g, t, count(*) c from V group by g, t)"]
SET = {"one part": {"shuffle.partitions": 1}, "not adaptive": {"adaptive.enabled": "false"}, "not together": {"adaptive.coalescePartitions.enabled": "false", "shuffle.partitions": 7}, "up to 64 MB": {"adaptive.coalescePartitions.parallelismFirst": "false"}}
SET_ASKS = ["select m, count(*) c from V group by m", "select m, max(t) c from V group by m limit 50", "select distinct m from V limit 20", "select id from V order by gn", "select id from (select id, gn from V order by gn) limit 30", "select m, collect_list(id) l from V group by m", "select m, count(distinct b) c from V group by m",
    "select id, row_number() over (partition by gn order by t) n from V", "select id, first(id) over (partition by gn) n from V", "select id, row_number() over (partition by gn order by b) n, row_number() over (partition by t order by b) k from V"]

# Lists of windows as programs write them: named in a subquery, and read by the query around it. Each has to be answered, over each source, with a few rows and with 3,000.
SHOWN = {"sorted": "select k, p, sort_array(filter(l, o -> o.p <> p)) r from (select *, collect_list(named_struct('p', p, 'c', a)) over (partition by k) l from V)", "exists": "select k, p, exists(l, v -> v.s <> s and v.a > 0) r from (select *, collect_list(named_struct('s', s, 'a', a)) over (partition by k) l from V)",
    "flat": "select k, p, array_contains(l, 'b3') r from (select *, flatten(collect_list(xs) over (partition by k)) l from V)", "raw": "select k, p, collect_list(p) over (partition by k) r from V", "raw below": "select k, p, l r from (select *, collect_list(p) over (partition by k) l from V)",
    "compared": "select k, p, array_sort(l, (x, y) -> case when x.c < y.c then -1 when x.c > y.c then 1 else 0 end) r from (select *, collect_list(named_struct('p', p, 'c', a)) over (partition by k) l from V)", "numbers": "select k, a, s, rn r from (select *, row_number() over (partition by k order by a, s) rn from V)",
    "numbers seen": "select k, p, row_number() over (partition by k order by a, s) r from V", "first of all": "select k, a, s from (select *, row_number() over (partition by k order by a, s) rn from V) where rn = 1", "first seen": "select k, p from (select *, row_number() over (partition by k order by a) rn from V) where rn = 1",
    "size": "select k, p, size(l) n, aggregate(l, 0, (x, y) -> x + y) r from (select *, collect_list(a) over (partition by k) l from V)", "beside": "select k, p, lag(p) over (partition by k order by a) r, first(p) over (partition by k) f, last(p) over (partition by k order by a) z from V", "udf": "select k, p, in_python(l) r from (select *, collect_list(p) over (partition by k) l from V)"}
SOURCES = {"values": "select * from base", "rows of the client": "select * from given", "join": "select d.* from base d join (select distinct k from base) e on d.k = e.k", "left join": "select d.*, e.n from base d left join (select k, count(*) n from base group by k) e on d.k = e.k", "hint": "select /*+ broadcast(e) */ d.* from base d join (select distinct k from base) e on d.k = e.k",
    "plain join": "select d.*, e.n from given d join (select id k, concat('n', id) n from range(50)) e on d.k = e.k", "join of small": "select d.*, e.n from base d join (select * from values (0, 'x'), (1, 'y'), (2, 'z'), (3, 'z') as t(k, n)) e on d.k = e.k", "right join": "select d.* from (select distinct k from base) e right join base d on d.k = e.k",
    "join of itself": "select d.* from base d join base e on d.k = e.k and d.p = e.p", "two joins": "select d.*, e.n, f.m from base d join (select k, count(*) n from base group by k) e on d.k = e.k join (select a, max(p) m from base group by a) f on d.a = f.a",
    "groups": "select k, p, max(a) a, first(xs) xs, max(s) s from base group by k, p", "groups of numbers": "select k, a, max(p) p, first(xs) xs, max(s) s from base group by k, a", "union": "select * from base union all select k, concat(p, 'u'), a, xs, s from base", "distinct": "select distinct * from base", "window": "select *, row_number() over (partition by a order by p) w from base",
    "same window": "select *, row_number() over (partition by k order by p) w from base", "view on view": "select * from (select *, upper(p) q from given) where a >= 0", "kept table": "select * from kept", "filter": "select * from given where a > 0"}
# What an expression makes is longer than all that it reads, and that is what is sent. TEXT is a text that cannot be made shorter on the way.
MADE = ["select k, md5(to_json(collect_list(TEXT))) l from m group by k", "select k, md5(to_json(collect_set(TEXT))) l from m group by k", "select k, md5(to_json(collect_list(array_repeat(TEXT, 1)))) l from m group by k", "select k, md5(first(TEXT)) f, collect_list(id) l from m group by k", "select k, length(max_by(TEXT, id)) f, collect_list(id) l from m group by k",
    "select k, collect_list(struct(id, TEXT)).id l from m group by k", "select k, count(distinct TEXT) c from m group by k", "select k, collect_list(id) l, count(distinct TEXT) c from m group by k", "select md5(TEXT) x, max(id) y from m group by TEXT", "select distinct TEXT from m", "select k, max(TEXT) f from m group by k",
    "select id, first(id) over (partition by k) n from (select id, k, TEXT x from m)", "select id, length(TEXT) n, collect_list(id) over (partition by k) l from m", "select id, md5(TEXT), collect_list(id) over (partition by k) l from m", "select id, TEXT, first(id) over (partition by k) l from m", "select id, md5(lag(TEXT) over (partition by k order by id)) n from m",
    "select id, first(id) over (partition by k order by TEXT) n from m", "select id, first(id) over (partition by TEXT) n from m", "select id, first(id) over (partition by j) f, lag(TEXT) over (partition by k order by id) n from m", "select k, approx_count_distinct(id) a, collect_list(id) l from m group by k", "select k, percentile(id, 0.5) a, collect_list(id) l from m group by k",
    "select distinct x from (select k, max(TEXT) x from m group by k, id)", "select k, collect_list(id) l from m group by k, TEXT", "select id from m order by k, TEXT limit 9", "select id, TEXT from m order by k"]
TEXT = "array_join(transform(sequence(1, %d), i -> sha2(concat(id, '_', i), 512)), '')"


# The rows are right, and equal ones may come in another order than in Spark, which nobody can know here: which side of a join goes depends on a size that is
# not known, and the ranges of a sort on rows that Spark draws. A LIMIT over them is refused. In "large" the groups of a table in files have no order.
OPEN = {"join " + JOINS[i] for i in (3, 12)} | {"%s: select id from V order by gn" % n for n in ("not together, some", "up to 64 MB, big")}
OPEN_LARGE = {"402 step 3, 10 rows", "805 step 3, 5 rows", "961 step 3, 3 rows"} | {"join " + JOINS[14]}

def rows_of(s, R):
    """A table of up to 2,000 rows with keys that come again, in one partition, in several, or from the client."""
    n, m, mul, k = R.choice([1, 2, 5, 9, 11, 30, 100, 317, 2000]), R.choice([2, 3, 7, 40, 500]), R.randrange(1, 99991), R.randrange(5)
    if k < 2:
        return s.createDataFrame([(i, (i * mul % 100003) % m, "k%d" % ((i * mul % 100003) % (m + 3)), None if (i * mul) % 11 == 0 else (i * mul % 1009) / 8, (i * mul) % 3 == 0) for i in range(n)],
                                 "id long, g long, t string, d double, b boolean"), k
    d = s.range(n) if k == 2 else s.range(0, n, 1, {3: 3, 4: 1}[k])
    return d.selectExpr("id", "id * %d %% 100003 %% %d g" % (mul, m), "concat('k', id * %d %% 100003 %% %d) t" % (mul, m + 3), "if(id * %d %% 11 = 0, null, id * %d %% 1009 / 8.0D) d" % (mul, mul), "id * %d %% 3 = 0 b" % mul), k


def questions(s):
    """What to ask, and how. A question comes right before it is asked: it makes the view that it reads."""
    for seed in range(1000):
        R = random.Random(seed); s.conf.set("spark.sql.shuffle.partitions", [200, 200, 7, 1][seed // 5 % 4])
        d, k = rows_of(s, R)
        if R.random() < .35: d = d.where(R.choice(["g > 1", "id % 3 <> 0", "d is not null", "t <> 'k1'"]))
        d.createOrReplaceTempView("v")
        n, o, a, g, by = R.choice([1, 2, 3, 5, 10, 25, 100]), R.choice(ORDERS), R.choice(AGGREGATES), R.choice(KEYS), F.col(R.choice(["g", "b", "t", "d"]))
        texts = ["select * from v order by %s limit %d" % (o, n), "select id, t from v order by %s limit %d offset %d" % (o, n, R.randrange(4)), "select * from (select * from v order by %s) limit %d" % (o, n),
            "select %s, %s from v group by %s limit %d" % (g, a, g, n), "select %s, %s from v group by %s order by 3 limit %d" % (g, a, g, n), "select %s, %s from v group by %s" % (g, a, g), "select distinct %s from v limit %d" % (g, n),
            "select %s, %s from v group by %s having count(*) > 1 limit %d" % (g, a, g, n), "select g, c + 1 from (select g, t, count(*) c from v group by g, t) where c > 0 limit %d" % n,
            "select id from (select id, d, g from v order by g) order by %s limit %d" % (R.choice(["d", "g % 2"]), n), "select %s, %s from v group by %s" % (g, a, g), "select %s, %s from v group by %s limit %d" % (g, a, g, n)]
        steps = [lambda: d.orderBy(by).limit(n).collect(), lambda: d.orderBy(by).limit(100).limit(n).collect(), lambda: d.orderBy(by).select("id", "g").head(n), lambda: d.groupBy("t").agg(F.sum("id").alias("s")).orderBy(F.col("s") % 5).limit(n).collect(),
            lambda: d.orderBy(by).offset(2).limit(n).collect(), lambda: d.orderBy("t").orderBy(by).limit(n).collect(), lambda: d.orderBy("g").select("id", "b", "d").orderBy("b").collect(),
            lambda: s.sql("select id, g x from v order by %s limit 30" % o).limit(n).collect(), lambda: s.sql("select id, g x from v order by %s limit 30" % o).select("x").offset(1).limit(n).collect()]
        # show() puts several partitions together as they are done, so there it is a chance.
        if k == 4: steps.append(lambda: [[d.orderBy(by)._show_string(n, 20, False)]])
        q = R.randrange(len(texts) + len(steps))
        yield "%d %s" % (seed, texts[q] if q < len(texts) else "step %d, %d rows" % (q - len(texts), n)), (lambda: s.sql(texts[q]).collect()) if q < len(texts) else steps[q - len(texts)]
    s.conf.set("spark.sql.shuffle.partitions", 200)
    s.createDataFrame([(i, None if i % 5 == 2 else i * 7 % 4, None if i % 7 == 1 else "k%d" % (i * 5 % 3), None if i % 6 == 4 else i % 3 / 2) for i in range(60)], "id long, g long, t string, d double").createOrReplaceTempView("l")
    for parts in (1, 3): s.range(0, 60, 1, parts).selectExpr("id", "if(id % 5 = 2, null, id * 7 % 4) g", "if(id % 7 = 1, null, concat('k', id * 5 % 3)) t", "if(id % 6 = 4, null, id % 3 / 2D) d").createOrReplaceTempView("r%d" % parts)
    for v in ("l", "r1", "r3"):
        for q in SORTS: yield v + " " + q, lambda: s.sql(q.replace("V", v)).collect()
    top = s.sql("select t, g x from l order by g limit 9")
    yield "a limit that is used twice", lambda: sorted(top.exceptAll(top.limit(4)).collect(), key=str) + top.limit(4).collect() + top.union(top.limit(2)).collect()
    for of, n, parts in LISTS:
        s.range(0, n, 1, parts).selectExpr("id", of + " k").createOrReplaceTempView("v")
        yield "lists of %d rows by %s" % (n, of), lambda: s.sql("select k, collect_list(id) l, first(id) f from v group by k").collect()
    s.range(4).selectExpr("id k", "concat('n', id % 2) n").createOrReplaceTempView("dim")
    for name, rows in OVER.items():
        for w in WINDOWS:
            every = ", ".join("%s over (%s) x%d" % (n, w, i) for i, n in enumerate(NUMBERS))
            yield "windows over %s: %s" % (name, w), lambda: sorted(s.sql("select *, %s, collect_list(id) over (%s rows between 1 preceding and 1 following) y from (%s)" % (every, w, rows)).collect(), key=str)
            yield "the first over %s: %s" % (name, w), lambda: sorted(s.sql("select * from (select *, row_number() over (%s) nr from (%s)) where nr = 1" % (w, rows)).collect(), key=str)
        yield "the partition alone over %s" % name, lambda: sorted(s.sql("select id, g, first(id) over (partition by g) f, last(id) over (partition by g) z, collect_list(id) over (partition by t) l from (%s)" % rows).collect(), key=str)
    s.range(0, 200000, 1, 10).selectExpr("id", "id * 7919 % 100003 % 3000 m", "if(id % 11 = 5, null, id * 7919 % 100003 % 40) gn", "if(id % 7 = 3, null, id * 7919 % 100003 % 13 / 8D) d", "concat('k', id * 7919 % 100003 % 43) t", "id % 3 = 0 b").createOrReplaceTempView("big")
    for q in LARGE: yield "large " + q, lambda: s.sql(q).collect()
    for q in JOINS:
        yield "join " + q, lambda: s.sql(q).collect()
        yield "the first of join " + q, lambda: s.sql(q + " limit 7").collect()
    for v in ("l", "r1", "r3"):
        for q in AFTER: yield v + " " + q, lambda: s.sql(q.replace("V", v)).collect()
    s.table("big").where("id < 3000").createOrReplaceTempView("some")
    for name, told in SET.items():
        for k, x in told.items(): s.conf.set("spark.sql." + k, x)
        for v in ("some", "big"):
            for q in SET_ASKS if v == "some" or name != "not adaptive" else SET_ASKS[:6]: yield "%s, %s: %s" % (name, v, q), lambda: s.sql(q.replace("V", v)).collect()
        for k in told: s.conf.unset("spark.sql." + k)
    for q in JOINS: yield "the rows of join " + q, lambda: sorted(s.sql(q).collect(), key=str)
    s.udf.register("in_python", lambda l: ",".join(l), "string")
    # With FERROROD_PATHS 3,000 rows go the way of 24: `large_hides_size` and `small_hides_size` in spec/Checks.lean. Lists of 3,000 rows took three quarters of this test.
    for n, many in ((24, 4),) if os.environ.get("FERROROD_PATHS") else ((24, 4), (3000, 40)):
        s.sql("select * from values %s as t(k, p, a, xs, s)" % ",".join("(%d, 'p%d', %d, array('a%d', 'b%d'), 's%d')" % (i % many, i, i % 3, i % 3, i, i % 5) for i in range(n))).createOrReplaceTempView("base")
        s.createDataFrame([(i % many, "p%d" % i, i % 3, ["a%d" % (i % 3), "b%d" % i], "s%d" % (i % 5)) for i in range(n)], "k int, p string, a int, xs array<string>, s string").createOrReplaceTempView("given")
        s.sql("drop table if exists kept"); s.table("given").coalesce(1).write.saveAsTable("kept")
        for of, rows in SOURCES.items():
            s.sql(rows).createOrReplaceTempView("v")
            for what, q in SHOWN.items(): yield "shown, %s of %s, %d" % (what, of, n), lambda: sorted(s.sql(__import__("re").sub(r"\bV\b", "v", q)).collect(), key=str)
    s.sql("drop table kept")
    s.range(0, 2000, 1, 4).selectExpr("id", "id * 7919 % 101 k", "id % 7 j").createOrReplaceTempView("m")
    for n in (1, 3, 12):
        for q in MADE: yield "made, %d: %s" % (n, q), lambda: s.sql("select * from (%s) limit 40" % q.replace("TEXT", TEXT % n)).collect()



REFUSED = {"default": 52, "large": 41, "small": 34}


def answers(s, times):
    out = {}
    for name, ask in questions(s):
        got = []
        for _ in range(times):
            try: got.append(hashlib.md5(json.dumps([[str(c) for c in r] for r in ask()]).encode()).hexdigest()[:10])
            except Exception as e: got.append("refused" if "cannot do this yet" in str(e) else "ERR " + str(e)[:60])
        out[name] = got[0] if len(set(got)) == 1 else "a chance"
    return out


def main():
    fresh = "--fresh" in sys.argv; which = json.load(open(sys.argv[1]))["spark" if fresh else "ours"]; path = os.path.join(HERE, "spark_ties.json"); port, p = which, None
    if not isinstance(which, int):
        port = free_port()
        p = subprocess.Popen(which, env=dict(os.environ, PORT=str(port)), stdout=-3, stderr=-3)
    try: now = answers(connected(port), 2 if fresh else 1)
    finally:
        if p: p.kill(); p.wait()
    if fresh: json.dump(now, open(path, "w"), indent=0); print("ties: asked Spark; run again to compare"); sys.stdout.flush(); os._exit(0)
    known = json.load(open(path))
    if os.environ.get("FERROROD_PATHS"): known = {q: a for q, a in known.items() if not (q.startswith("shown") and q.endswith(", 3000"))}
    assert list(known) == list(now), "ask Spark again: --fresh"
    wrong = [q for q in known if now[q] not in ("refused", known[q]) and known[q] != "a chance" and not (known[q].startswith("ERR") and now[q].startswith("ERR"))]
    # Programs are full of these, and nothing in them is open. array_sort by a lambda of one's own stops at 31 items.
    wrong += [q for q in now if q.startswith("shown") and now[q] == "refused" and not q.startswith("shown, compared of") and q not in wrong]
    accepted = OPEN | (OPEN_LARGE if os.environ.get("FERROROD_PATHS") == "large" else set()); same = [q for q in accepted if q not in wrong and now[q] != "refused"]; wrong = [q for q in wrong if q not in accepted]
    for q in same: print("the same as in Spark now, take it out of OPEN:", q)
    for q in wrong: print("WRONG", q, known[q], now[q])
    # Who refuses more takes answers away, and has to change this number.
    refused, most = sum(a == "refused" for a in now.values()), REFUSED[os.environ.get("FERROROD_PATHS") or "default"]
    if not fresh and refused > most: print("WRONG %d are refused, and %d were" % (refused, most)); wrong.append("refused")
    if "-v" in sys.argv: print(*["refused " + q for q in now if now[q] == "refused"], sep="\n")
    print("ties: %d questions, %d refused, %d a chance in Spark, %d wrong" % (len(known), sum(a == "refused" for a in now.values()), sum(a == "a chance" for a in known.values()), len(wrong))); sys.stdout.flush(); os._exit(bool(wrong))


if __name__ == "__main__": main()
