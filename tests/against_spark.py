"""Asks several Spark Connect servers the same questions with the same client, and takes real Spark for right.
usage: against_spark.py servers.json [questions.json...]   (each server must listen on the port in $PORT)"""
import json, math, os, re, signal, socket, statistics, subprocess, sys, time
from pyspark.sql import SparkSession

# The servers run the functions of the user in this Python.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

T = [(1, "a", 10, 1.5, True, None), (2, "a", 30, -0.0, False, "x-1"), (3, "b", 20, float("nan"), None, "Y-22"), (4, "b", None, 2.5, True, ""), (5, None, 20, None, False, " pad ")]
SCHEMA = "id long, grp string, amount int, score double, ok boolean, note string"
VALUES = "VALUES (1,'a',10,1.5D,true,NULL),(2,'a',30,-0.0D,false,'x-1'),(3,'b',20,double('NaN'),NULL,'Y-22'),(4,'b',NULL,2.5D,true,''),(5,NULL,20,NULL,false,' pad ') AS v(id,grp,amount,score,ok,note)"
FROM_SQL = f"SELECT cast(id AS bigint) id, grp, amount, cast(score AS double) score, ok, note FROM {VALUES}".replace("double('NaN')", "cast('NaN' AS double)")
QUESTIONS = """
SELECT 1
SELECT 1 AS a, 2L AS b, 1.5D AS c, 'x' AS d, true AS e, NULL AS f
SELECT * FROM t ORDER BY id
SELECT id, amount + 1 AS n, amount * 2L AS m, amount / 4 AS q, -amount AS neg, amount % 7 AS r FROM t ORDER BY id
SELECT id FROM t WHERE amount > 10 AND ok ORDER BY id
SELECT id FROM t WHERE NOT ok OR amount IS NULL ORDER BY id
SELECT id FROM t WHERE grp IN ('a', 'z') ORDER BY id DESC
SELECT id FROM t WHERE grp NOT IN ('a', NULL) ORDER BY id
SELECT id FROM t WHERE amount BETWEEN 15 AND 25 ORDER BY id
SELECT id FROM t WHERE note LIKE '%-_' ORDER BY id
SELECT id FROM t WHERE grp <=> NULL
SELECT id, CASE WHEN amount > 15 THEN 'big' WHEN amount IS NULL THEN 'none' ELSE 'small' END AS size FROM t ORDER BY id
SELECT id, coalesce(note, grp, 'z') AS c FROM t ORDER BY id
SELECT id, score = score AS same, score > 1 AS more FROM t ORDER BY id
SELECT id FROM t ORDER BY score, id
SELECT id FROM t ORDER BY score DESC NULLS LAST, id
SELECT id FROM t ORDER BY grp NULLS LAST, amount DESC
SELECT DISTINCT grp FROM t ORDER BY grp
SELECT upper(note), lower(note), trim(note), length(note) FROM t ORDER BY id
SELECT concat(grp, '-', id) AS k FROM t ORDER BY id
SELECT grp || note AS k FROM t ORDER BY id
SELECT cast(id AS string) AS s, cast(amount AS double) AS d, cast(score AS int) AS i FROM t ORDER BY id
SELECT cast('12' AS int) AS a, try_cast('x' AS int) AS b
SELECT cast('x' AS int)
SELECT 1 / 0
SELECT 2147483647 + 1
SELECT nope FROM t
SELECT * FROM missing
SELECT nope(1)
SELEC 1
SELECT count(*) AS n, count(amount) AS a, sum(amount) AS s, min(amount) AS lo, max(amount) AS hi, avg(amount) AS m FROM t
SELECT grp, count(*) AS n, sum(amount) AS s FROM t GROUP BY grp ORDER BY grp
SELECT grp, max(amount) AS hi FROM t GROUP BY grp HAVING count(*) > 1 ORDER BY hi
SELECT count(DISTINCT amount) AS n FROM t
SELECT sum(amount) AS s FROM t WHERE id > 100
SELECT id, row_number() OVER (PARTITION BY grp ORDER BY amount DESC, id) AS rn FROM t ORDER BY id
SELECT id, rank() OVER (ORDER BY amount) AS r, dense_rank() OVER (ORDER BY amount) AS d FROM t ORDER BY id
SELECT id, sum(amount) OVER (PARTITION BY grp ORDER BY id) AS run FROM t ORDER BY id
SELECT id, lag(amount) OVER (ORDER BY id) AS p, lead(amount) OVER (ORDER BY id) AS n FROM t ORDER BY id
SELECT id, grp FROM t QUALIFY row_number() OVER (PARTITION BY grp ORDER BY id DESC) = 1 ORDER BY id
SELECT a.id, b.id AS other FROM t a JOIN t b ON a.grp = b.grp AND a.id < b.id ORDER BY 1, 2
SELECT a.id, b.note FROM t a LEFT JOIN t b ON a.id = b.id + 1 ORDER BY a.id
WITH x AS (SELECT id, amount FROM t WHERE amount > 10) SELECT count(*) AS n FROM x
SELECT id FROM (SELECT id, amount FROM t) s WHERE s.amount = 20 ORDER BY id LIMIT 1
SELECT id FROM t WHERE id = 1 UNION ALL SELECT id FROM t WHERE id > 4
SELECT regexp_replace('1234567', '(?<=[0-9])(?=([0-9]{3})+$)', ',') AS x
SELECT regexp_replace(note, '([a-zA-Z])-([0-9])', '$2$1') AS x FROM t ORDER BY id
SELECT regexp_extract('ab12', '([a-z]+)([0-9]+)', 2) AS x
SELECT substring('hello', 2, 3) AS a, substr('hello', -3) AS b
SELECT if(1 < 2, 'y', 'n') AS a, nullif(1, 1) AS b, greatest(1, 3, NULL) AS c, least(1, 3) AS d
SELECT abs(-3) AS a, round(2.5D) AS b, floor(-1.5D) AS c, ceil(1.2D) AS d
SELECT split('a,b', ',') AS x
SELECT array(1, 2) AS x
SELECT struct(1 AS a, 'x' AS b) AS x
SELECT collect_list(id) AS x FROM t
SELECT to_json(struct(1 AS a)) AS x
SELECT date'2024-02-29' AS d
SELECT cast(1.10 AS decimal(5,2)) AS d
""".strip().split("\n")


def rivals(path):
    """The servers that are all asked the same: `delta` and `classic` in servers.json are for other tests."""
    return {n: c for n, c in json.load(open(path)).items() if n not in ("delta", "classic")}


def free_port():
    """So that two checks at the same time never speak to the server of the other."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def serve(command, port, tries=3):
    """A server that has answered once, and how long that took. Now and then Sail fails its very first request; then it is started again."""
    with socket.socket() as s:
        if s.connect_ex(("127.0.0.1", port)) == 0: raise SystemExit(f"port {port} is in use: is another check running?")
    started = time.time()
    p = subprocess.Popen(command, env=dict(os.environ, PORT=str(port)), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    while time.time() - started < 60:
        try:
            socket.create_connection(("localhost", port), 1).close()
            break
        except OSError:
            time.sleep(0.005)
    try:
        spark = SparkSession.builder.remote(f"sc://localhost:{port}").create()
        spark.sql("SELECT 1").collect()
    except Exception:
        # Nothing may stay behind on the port.
        os.killpg(p.pid, signal.SIGKILL); p.wait()
        if tries < 2: raise
        return serve(command, port, tries - 1)
    return p, spark, time.time() - started


def footprint(p):
    """Megabytes of memory. Only macOS counts them this way."""
    if sys.platform != "darwin": return float("nan")
    pids = subprocess.run(["pgrep", "-g", str(p.pid)], capture_output=True, text=True).stdout.split()
    out = subprocess.run(["footprint", *pids], capture_output=True, text=True).stdout
    for line in out.splitlines():
        if "Footprint:" in line:
            n, unit = line.split("Footprint:")[1].split()[:2]
            return float(n) * {"KB": 1 / 1024, "MB": 1, "GB": 1024}[unit]


def plain(v):
    if isinstance(v, float): return "nan" if math.isnan(v) else repr(v)
    if isinstance(v, (list, tuple)): return [plain(x) for x in v]
    return repr(v)


def schema(df):
    """Names, types, which of them may be NULL, and what is noted about them: tests compare all of it."""
    return [(f.name, f.dataType.simpleString(), re.findall("(?:nullable|containsNull|valueContainsNull)\": (true|false)", json.dumps(f.jsonValue())), *([f.metadata] if f.metadata else [])) for f in df.schema.fields]


def answer(spark, q):
    try:
        df = spark.sql(q)
        rows = df.collect()
        return "rows", schema(df), [plain(list(r)) for r in rows]
    except Exception as e:
        text = str(e)
        at = text.find("[")
        return "error", type(e).__name__, text[at + 1:text.find("]", at)].split(".")[0] if at >= 0 else text[:60]


def ordered(q):
    """Whether the query itself asks for an order. One inside of brackets says nothing about the rows that come out."""
    while re.search(r"\([^()]*\)", q): q = re.sub(r"\([^()]*\)", " ", q)
    return "order by" in q.lower()


def main():
    """The servers are in servers.json: name -> command. The first is ours, and "spark" is right by definition."""
    servers = rivals(sys.argv[1])
    asked = [["basic", q] for q in QUESTIONS] + [x for f in sys.argv[2:] for x in json.load(open(f))]
    # Whoever is first pays for the start of Python's gRPC, so each starts once before it counts.
    for i, c in enumerate(servers.values()): p = serve(c, 15100 + i)[0]; os.killpg(p.pid, signal.SIGKILL); p.wait()
    up = {n: serve(c, 15091 + i) for i, (n, c) in enumerate(servers.items())}
    try:
        answers = {}
        for n, (_, s, _) in up.items():
            # Real Spark 4 fails where older ones gave NULL. All get the same rules and the same time zone.
            for k, v in (("spark.sql.ansi.enabled", "true"), ("spark.sql.session.timeZone", "UTC")):
                try: s.conf.set(k, v)
                except Exception: pass
            # The same statement for all: Sail cannot make a table from the data of this client.
            s.sql(FROM_SQL).createOrReplaceTempView("t")
            answers[n] = [answer(s, q) for _, q in asked]
        # A question that needs tables or settings we do not have says nothing.
        kept = [i for i, (w, _) in enumerate(asked) if w == "basic" or answers["spark"][i][0] == "rows"]
        report, score = [], {n: {"right": 0, "names or types": 0, "refused": 0, "wrong": 0} for n in up if n != "spark"}
        for i in kept:
            real, row = answers["spark"][i], [*asked[i]]
            for n in score:
                got = answers[n][i]
                same = got[2] == real[2] if got[0] == real[0] == "error" else got == real or (got[0] == real[0] == "rows" and got[1] == real[1] and not ordered(asked[i][1]) and sorted(map(str, got[2])) == sorted(map(str, real[2])))
                # An error is honest; rows that differ are not.
                names = got[0] == real[0] == "rows" and [str(x) for x in got[2]] == [str(x) for x in real[2]]
                verdict = "right" if same else "refused" if got[0] == "error" else "names or types" if names else "wrong"
                score[n][verdict] += 1
                row.append([n, verdict, got])
            report.append([*row, ["spark", real]])
        json.dump(report, open("/tmp/against.json", "w"), default=str, ensure_ascii=False)
        print(f"{len(kept)} questions of {len(asked)}")
        for n, v in score.items(): print(f"  {n:8}", v)
        for part, want in (("basic", True), ("from issues of others", False)):
            for n in score:
                c = {}
                for w, _, *vs in report:
                    if (w == "basic") == want: v = next(x[1] for x in vs if x[0] == n); c[v] = c.get(v, 0) + 1
                print(f"  {part}: {n}", c)
        easy = [asked[i][1] for i in kept if answers["spark"][i][0] == "rows" and all(answers[n][i][0] == "rows" for n in score)][:25]
        print(f"{'':8}{'first answer ms':>16}{'query ms':>10}{'memory MB':>11}   ({len(easy)} questions that all can answer, 5 rounds)")
        for n, (p, s, first) in up.items():
            took = []
            for r in range(6):
                for q in easy:
                    t = time.perf_counter(); s.sql(q).collect()
                    if r: took.append(time.perf_counter() - t)
            print(f"{n:8}{first * 1000:16.0f}{statistics.median(took) * 1000:10.2f}{footprint(p):11.1f}")
    finally:
        for p, _, _ in up.values(): os.killpg(p.pid, signal.SIGKILL)


if __name__ == "__main__": main()
