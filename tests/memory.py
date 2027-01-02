"""How much memory and time a UNION of many parts takes, and what happens when there is no more memory.
usage: memory.py path/to/ferrorod

Each question has a server of its own, so that the most it ever held can be read when it ends. Time is that of the processor: another
program beside this one does not change it much."""
import multiprocessing, os, re, signal, socket, subprocess, sys, time

from ports import free_port
from pyspark.sql.connect.session import SparkSession
import tasks
from refusal import answered

SERVER, ROWS = sys.argv[1], 480_000
bad = 0


def check(name, good, said):
    global bad
    bad += not good
    print(f"{'ok' if good else 'WRONG'} {name}: {said}", flush=True)


def serve(ask, **env):
    """The same as `served`, in a process of its own: a client with several sessions can wait for itself for ever while it cleans up."""
    # A copy of this process, which has no session.
    ways = multiprocessing.get_context("fork")
    mine, its = ways.Pipe(False)
    client = ways.Process(target=lambda: (its.send(served(ask, env)), os._exit(0)))
    client.start()
    its.close()
    try:
        got = mine.recv()
    except EOFError:
        return "the client failed", 0, 0
    finally:
        client.join()
    answered(got[0])
    return got


def served(ask, env):
    """What `ask` returns, the most the server held in bytes, and its seconds of the processor."""
    port = free_port()
    server = subprocess.Popen([SERVER, str(port)], env=os.environ | env, stderr=subprocess.DEVNULL)
    for _ in range(200):
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            break
        except OSError:
            time.sleep(0.05)
    spark = SparkSession.builder.remote(f"sc://localhost:{port}").create()
    try:
        got = ask(spark)
    except Exception as e:
        got = str(e)
    finally:
        server.send_signal(signal.SIGKILL)
        _, _, used = os.wait4(server.pid, 0)
        server.returncode = 0
    return got, used.ru_maxrss * (1 if sys.platform == "darwin" else 1024), used.ru_utime + used.ru_stime


def union(parts, windows=True):
    """Rows of numbers and texts in so many parts. The same rows, however many parts there are."""
    texts = "".join(f", concat('the text of column {j} ', (id * {j + 3}) % 9973) AS t{j}" for j in range(6))
    size = ROWS // parts
    one = "SELECT (id * 7919) % 175000 AS k, id AS seq, (id * 3) % 100003 AS n, id % 7 AS m" + texts + " FROM range({}, {})"
    all_ = " UNION ALL ".join(one.format(i * size, (i + 1) * size) for i in range(parts))
    wide = "".join(f", max_by(t{j}, seq) AS b{j}" for j in range(6))
    return f"SELECT count(*), sum(hash(*)) FROM (SELECT k, count(*) c, sum(n) s, first(k) f{wide}, sort_array(collect_set(m)) e FROM ({all_}) GROUP BY k)"


def rows(text):
    return lambda spark: [tuple(r) for r in spark.sql(text).collect()]


few, held_few, time_few = serve(rows(union(4)))
many, held_many, time_many = serve(rows(union(60)))
check("the same answer from 4 and from 60 parts", few == many, f"{few} {many}")
# About 3,000 bytes a row before the parts were put together once, and about 750 since. A row itself takes about 300.
check("memory of 60 parts", held_many < 1000 * ROWS, f"{held_many / ROWS:.0f} bytes a row at the most")
check("memory grows with the rows and not with the parts", held_many < 1.6 * held_few, f"{held_few / 2**20:.0f} MB for 4 parts, {held_many / 2**20:.0f} MB for 60")
# It was with the square of the parts.
check("time grows with the rows and not with the parts", time_many < 2 * time_few + 0.5, f"{time_few:.2f} s for 4 parts, {time_many:.2f} s for 60")


def twice(spark):
    """Aggregates of a large table against those of the same groups a few at a time, which go another way."""
    rows_of = """SELECT id, id % 500 AS k, CASE WHEN id % 11 = 0 THEN NULL ELSE (id * 31) % 97 END AS n, CASE WHEN id % 5 = 0 THEN NULL ELSE concat('t', (id * 13) % 53) END AS t,
        CAST(id % 1000 AS DECIMAL(10,2)) / 4 AS m, id % 3 = 0 AS b, array(id % 4, id % 6) AS a, named_struct('x', id % 9, 'y', concat('s', id % 5)) AS s FROM range(40000)"""
    asked = ["count(n)", "sum(n)", "sum(m)", "avg(m)", "min(t)", "max(s)", "min(a)", "first(t)", "last(s)", "first(n, true)", "last(t, true)", "max_by(t, id)", "min_by(s, n + id)", "max_by(a, struct(b, id))", "max_by(5, id)",
             "collect_list(t)", "collect_list(s)", "collect_set(b)", "collect_set(a)", "sort_array(collect_set(n))", "count(DISTINCT t)", "sum(DISTINCT n)", "count(DISTINCT n, t)", "median(n)", "percentile_approx(n, 0.3)",
             "approx_count_distinct(t)", "bit_xor(n)", "every(b)", "string_agg(t, ',')", "count_if(b)", "sum(n) FILTER (WHERE b)", "max_by(t, id) FILTER (WHERE n > 50)", "max(r)", "sum(size(x))", "max_by(y, id)"]
    # At Spark's own 128 no part has to answer as the whole: beside a list the order of the rows of a group depends on how many other groups there
    # are. So the limit is above all of them here, and what the whole answers at 128 is asked below. DISTINCT makes more groups of them.
    spark.conf.set("spark.sql.objectHashAggregate.sortBased.fallbackThreshold", 100000)
    given = f"SELECT *, row_number() OVER (PARTITION BY k ORDER BY id) r, lag(a) OVER (PARTITION BY k ORDER BY id) x, lead(t, 2) OVER (PARTITION BY k ORDER BY id) y FROM ({rows_of}) WHERE k"
    items = ", ".join(asked)
    whole = {r[0]: tuple(r) for r in spark.sql(f"SELECT k, {items} FROM ({given} >= 0) GROUP BY k").collect()}
    apart = {}
    for i in range(0, 500, 50):
        apart.update({r[0]: tuple(r) for r in spark.sql(f"SELECT k, {items} FROM ({given} BETWEEN {i} AND {i + 49}) GROUP BY k").collect()})
    return [asked[i] for i in range(len(asked)) if any(whole[k][i + 1] != apart[k][i + 1] for k in range(500))]


wrong, _, _ = serve(twice)
check("a large table answers as its parts do", wrong == [], wrong)
known = tasks.recorded("large")
got, _, _ = serve(lambda s: tasks.answers(s, [tasks.Large()]))
check("a large table answers as Spark does at its own limit of 128 groups", got == known, [k for k in known if got.get(k) != known[k]] if isinstance(got, dict) else got)


def filtered(spark):
    """Every part reads a small piece of one large table."""
    texts = "".join(f", concat('the text of column {j} ', (id * {j + 3}) % 9973) AS t{j}" for j in range(6))
    spark.sql(f"CREATE TABLE base AS SELECT id % 60 AS p, id AS seq{texts} FROM range({ROWS})").collect()
    parts = " UNION ALL ".join(f"SELECT * FROM base WHERE p = {i}" for i in range(60))
    return rows(f"SELECT count(*), sum(hash(*)) FROM ({parts})")(spark)


_, held, _ = serve(filtered)
check("60 pieces of one table", held < 1400 * ROWS, f"{held / ROWS:.0f} bytes a row at the most")


def kept(spark):
    """A checkpoint of about 40 MB, ten times, each of which nobody can reach any more once the next one is there."""
    d = spark.range(ROWS).selectExpr("id", "id % 100 AS g", "concat('a text that takes some room ', id) AS t")
    for i in range(10):
        d = d.selectExpr("id", "g", "t", f"sum(id) OVER (PARTITION BY g) AS s{i}").select("id", "g", "t").localCheckpoint()
    return d.count()


got, _, _ = serve(kept, FERROROD_MEMORY="0.3")
check("checkpoints that nobody can reach let go of their rows", got == ROWS, got)


def too_much(spark):
    said = []
    for text in ["SELECT count(a.t) FROM (SELECT concat('text ', id) t, id % 3 k FROM range(6000)) a JOIN (SELECT id % 3 k FROM range(6000)) b ON a.k = b.k"]:
        try:
            said.append(str(rows(text)(spark)))
        except Exception as e:
            said.append(str(e))
    return said + [spark.sql("SELECT 1 + 1").collect()[0][0]]


def too_long(spark):
    try: return str(rows(union(60))(spark))
    except Exception as e: return str(e)


# Much less than the rows take by themselves. Near to it, the answer hangs on how many of the parts are there at once.
first, held_first, _ = serve(too_long, FERROROD_MEMORY="0.04")
(second, after), held, _ = serve(too_much, FERROROD_MEMORY="0.1")
check("a UNION that is too large fails and says so", "UNABLE_TO_ACQUIRE_MEMORY" in first and re.search(r"memory for (UNION|GROUP BY|what was read)", first), first.split("\n")[0][:160])
check("a JOIN that is too large fails and says so", "UNABLE_TO_ACQUIRE_MEMORY" in second and "memory for JOIN" in second, second.split("\n")[0][:160])
check("the server goes on", after == 2, after)
check("it held not much more than the limit", max(held, held_first) < 400 * 2**20, f"{held_first / 2**20:.0f} MB with a limit of 41 MB, and {held / 2**20:.0f} with 102")
refused = subprocess.run([SERVER, "0"], env=os.environ | {"FERROROD_MEMORY": "much"}, capture_output=True, text=True, timeout=10)
check("a limit that is no number is refused", refused.returncode == 2 and "FERROROD_MEMORY" in refused.stderr, refused.stderr.strip())
print(f"memory: {held_many / ROWS:.0f} bytes a row, {bad} wrong")
sys.exit(bad > 0)
