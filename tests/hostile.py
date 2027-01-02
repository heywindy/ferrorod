"""Calls every function of Spark with any number of arguments and with values at the edges. Nothing may end the server.

usage: hostile.py [path-of-ferrorod]   Needs no Spark: only that there is an answer or an error counts."""
import os, random, signal, socket, subprocess, sys, time
from ports import free_port
from pyspark.sql.connect.proto import base_pb2
from pyspark.sql.connect.session import SparkSession

HERE = os.path.dirname(os.path.abspath(__file__))
KEEP = []  # A session that Python lets go of waits for its server, which may be gone.
VALUES = """NULL|''|'a'|'%'|'\\\\'|'('|'2024-02-30'|'99999999999-01-01'|'4294967297'|'é😀'|repeat('x', 3000)|0|1|-1|2|38|64|100000|2147483647|-2147483648|9223372036854775807L|-9223372036854775807L - 1L|127Y|-128Y
0.0D|-0.0D|1e308D|double('NaN')|double('-inf')|float('inf')|0.1BD|99999999999999999999999999999999999999BD|-0.00000000000000000000000000000000000001BD|true|DATE'0001-01-01'|DATE'9999-12-31'|DATE'2024-02-29'
TIMESTAMP'9999-12-31 23:59:59.999999'|TIMESTAMP'0001-01-01 00:00:00'|TIMESTAMP_NTZ'2024-01-01 00:00:00'|INTERVAL '178956970' YEAR|INTERVAL '106751991' DAY|INTERVAL 1 MONTH|make_interval(1, 2, 3)|X''|X'FF00'|array()|array(NULL)|array(1, NULL, 2147483647)|array('a', '')
array(array(1))|map()|map('a', 1)|map(1, NULL)|named_struct('a', 1, 'b', NULL)|parse_json('{"a":[1,null]}')|id|-id|string(id)|array(id)|x -> x|(x, y) -> x + y|(k, v) -> v
date_add(DATE'1970-01-01', 2147483647)|date_add(DATE'1970-01-01', -2147483648)|timestamp_micros(9223372036854775807L)|timestamp_micros(-9223372036854775807L - 1L)|INTERVAL '-106751991 04:00:54.775808' DAY TO SECOND""".replace("\n", "|").split("|")
# What the operators get.
EDGES = """NULL|0|-1|127Y|-128Y|32767S|-32768S|2147483647|-2147483648|9223372036854775807L|(-9223372036854775807L - 1L)|1e308D|-1e308D|double('NaN')|double('inf')|float('-inf')|0.1BD|99999999999999999999999999999999999999BD
-99999999999999999999999999999999999999BD|999999999999999999BD|-999999999999999999BD|0.00000000000000000000000000000000000001BD|DATE'0001-01-01'|DATE'9999-12-31'|date_add(DATE'1970-01-01', 2147483647)|date_add(DATE'1970-01-01', -2147483648)
TIMESTAMP'9999-12-31 23:59:59.999999'|TIMESTAMP'0001-01-01 00:00:00'|timestamp_micros(9223372036854775807L)|timestamp_micros(-9223372036854775807L - 1L)|TIMESTAMP_NTZ'9999-12-31 23:59:59.999999'|INTERVAL '178956970-7' YEAR TO MONTH
INTERVAL '-178956970-8' YEAR TO MONTH|INTERVAL '106751991 04:00:54.775807' DAY TO SECOND|INTERVAL '-106751991 04:00:54.775808' DAY TO SECOND|INTERVAL '-9223372036854.775808' SECOND|make_interval(178956970, 7)|make_interval(-178956970, -8, 0, -2147483648)
make_interval(0, 0, 0, 2147483647, 0, 0, 999999999999.999999)|'9223372036854775807'|'-9223372036854775808'|'x'|''|true""".replace("\n", "|").split("|")
TYPES = """TINYINT|SMALLINT|INT|BIGINT|FLOAT|DOUBLE|DECIMAL(38,0)|DECIMAL(38,38)|DECIMAL(5,2)|DATE|TIMESTAMP|TIMESTAMP_NTZ|STRING|BINARY|BOOLEAN|VARIANT|INTERVAL DAY|INTERVAL DAY TO SECOND|INTERVAL SECOND|INTERVAL HOUR TO MINUTE|INTERVAL YEAR|INTERVAL MONTH|INTERVAL YEAR TO MONTH|INTERVAL""".split("|")


# Where an argument says how much there is to be: `{}` gets each of SIZES.
SIZES = "0|-1|1|2|63|1000000000|2147483647|2147483648|-2147483648|9223372036854775807|0.0D|1.0D|0.9999999999999999D|1e-300D|1e300D|double('NaN')|double('Infinity')|NULL".split("|")
SIZED = """repeat('a', {})|lpad('a', {}, 'b')|rpad('a', {}, 'b')|space({})|array_repeat('a', {})|size(array_repeat(NULL, {}))|sequence(1, {})|sequence({}, 1)|sequence(1, 5, {})|array_insert(array(1), {}, 5)|split('abc', 'b', {})
format_number(1.5, {})|format_string('%{}d', 1)|format_string('%-{}s', 'a')|format_string('%.{}f', 1.0D)|format_string('%{}$d', 1)|round(1.5, {})|round(123, {})|round(1.5D, {})|bround(123, {})|ceil(1.5, {})|shiftleft(1, {})|factorial({})|conv('11', {}, 10)|conv('11', 10, {})
randstr({}, 1)|elt({}, 'a')|slice(array(1), 1, {})|overlay('abc' placing 'x' from 1 for {})|levenshtein('abc', 'xbcd', {})|histogram_numeric(id, {})|count_min_sketch(id, {}, 0.5D, 1)|count_min_sketch(id, 0.5D, {}, 1)|count_min_sketch(id, {}, {}, 1)
percentile_approx(id, 0.5, {})|percentile(id, 0.5, {})|approx_count_distinct(id, {})|width_bucket(1.0, 0.0, 2.0, {})|CAST(1 AS DECIMAL({}, 0))|CAST('a' AS CHAR({}))|make_date({}, 1, 1)|date_add(DATE'2024-01-01', {})|add_months(DATE'2024-01-01', {})
ntile({}) OVER (ORDER BY id)|lag(id, {}) OVER (ORDER BY id)|nth_value(id, {}) OVER (ORDER BY id)|sum(id) OVER (ORDER BY id ROWS BETWEEN {} PRECEDING AND {} FOLLOWING)|sum(id) OVER (ORDER BY id RANGE BETWEEN {} PRECEDING AND CURRENT ROW)""".replace("\n", "|").split("|")
SIZED_ROWS = "range(0, 5, {})|range(0, 5, 1, {})|range({}, 5)|range(3) LIMIT {}|range(3) OFFSET {}|range(3) LIMIT 1 OFFSET {}".split("|")


def sizes():
    for v in SIZES:
        for f in SIZED: yield f"SELECT {f.replace('{}', v)} FROM range(3)"
        for f in SIZED_ROWS: yield f"SELECT * FROM {f.replace('{}', v)}"
        yield f"SELECT stack({v}, 1, 2)"
        if v != "1000000000": yield f"SELECT * FROM range({v})"  # That many rows are allowed, and are 8 GB.


def marks():
    """Names of the server's own hold the character of zero. A program that uses one gets no further than its name."""
    for m in ("\0", "\0as", "\0at", "\0field", "\0sets", "\0plan\0", "\0file", "\0wrong\0", "first\0", "spark_catalog\0default\0t"):
        for a in ("", "1", "1, 2"):
            yield f"SELECT `{m}`({a})"
            yield f"CALL {m} {a}"
        yield f"SELECT * FROM `{m}`"
        yield f"SELECT `{m}` FROM range(1)"
        yield f"VIEW {m}"
        yield f"CREATE TABLE t (a INT) TBLPROPERTIES ('{m}' = '/')"


def ask(s, q):
    """A question in SQL, or one of `marks` that goes in as a plan."""
    if q.startswith("CALL "):
        from pyspark.sql.connect.column import Column
        from pyspark.sql.connect.expressions import LiteralExpression, UnresolvedFunction
        name, args = q[5:].split(" ", 1)
        return s.range(1).select(Column(UnresolvedFunction(name, [LiteralExpression._from_value(int(a)) for a in args.split(",") if a]))).collect()
    if q.startswith("VIEW "): return s.range(1).createOrReplaceTempView(q[5:])
    return s.sql(q).collect()


def names():
    return [n for n in open(os.path.join(HERE, "function_names.txt")).read().split() if n]


def programs(name, r):
    yield f"SELECT {name}()"
    yield f"SELECT {name}() OVER (ORDER BY id) FROM range(3)"
    yield f"SELECT {name}() OVER (ORDER BY id) AS x FROM range(3)"
    for n in range(1, 7):
        for _ in range(8 if n < 4 else 4):
            a = ", ".join(r.choice(VALUES) for _ in range(n))
            yield f"SELECT {name}({a}) FROM range(3)"
            if n < 3: yield f"SELECT id, {name}({a}) OVER (ORDER BY id) FROM range(3)"
            if n < 3: yield f"SELECT * FROM {name}({a})"
    for v in VALUES:
        yield f"SELECT {name}({v}) FROM range(20)"
        yield f"SELECT {name}({v}, {v}) FROM range(0)"


def operators():
    for a in EDGES:
        for o in "+ - * / % div & | ^ < = <=> ||".split():
            for b in EDGES: yield f"SELECT {a} {o} {b}"
        for t in TYPES: yield f"SELECT CAST({a} AS {t}), try_cast({a} AS {t})"
        yield f"SELECT - {a}, ~ {a}"
        yield f"SELECT - {a}"
        yield f"SELECT to_json(struct({a} AS x)), to_csv(struct({a} AS x)), struct({a} AS x), array({a})"
        yield f"SELECT sum(x), avg(x), max(x) - min(x) FROM VALUES ({a}), ({a}) t(x)"
        yield f"SELECT sum(x) OVER (ORDER BY 1 ROWS 1 PRECEDING) FROM VALUES ({a}), ({a}), ({a}) t(x)"
        for d in ("1", "INTERVAL 1 DAY", "INTERVAL 1 MONTH"): yield f"SELECT count(*) OVER (ORDER BY x RANGE BETWEEN {d} PRECEDING AND {d} FOLLOWING) FROM VALUES ({a}), ({a}) t(x)"
        for u in "YEAR QUARTER MONTH WEEK DAY HOUR MINUTE SECOND MILLISECOND MICROSECOND".split():
            yield f"SELECT date_trunc('{u}', {a}), extract({u} FROM {a})"
            for n in ("1", "2147483647", "-2147483648", "9223372036854775807L"): yield f"SELECT timestampadd({u}, {n}, {a})"
            for b in EDGES[22:31]: yield f"SELECT timestampdiff({u}, {a}, {b})"


def free():
    return free_port()


class Server:
    """A server of its own port with the client of PySpark: gRPC, rows of Python, and plans."""
    def __init__(self, path):
        self.path, self.p = path, None

    def __enter__(self):
        port = free()
        self.p = subprocess.Popen([self.path, str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        for _ in range(100):
            try: socket.create_connection(("localhost", port), 1).close(); break
            except OSError: time.sleep(0.02)
        self.s = SparkSession.builder.remote(f"sc://localhost:{port}/;user_id=x").create()
        self.s.client._retry_policies = []
        KEEP.append(self.s)
        return self

    def set(self, k, v): self.s.conf.set(k, v)

    def ask(self, q): ask(self.s, q)

    def __exit__(self, *_):
        self.p.kill(); self.p.wait()


class Pipe:
    """The server behind `ferrorod run`, asked through its pipes: the same two calls for a question that the client makes, a command that looks at the text and then the
    plan that asks for its rows. The client takes eight times as long for them as the server, and nothing that it does with an answer can end a server."""
    SESSION = "00112233-4455-6677-8899-aabbccddeeff"

    def __init__(self, path): self.path, self.p = path, None

    def __enter__(self):
        self.p = subprocess.Popen([self.path, "beside"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.p.stdout.readline()
        return self

    def call(self, number, request):
        """None, or what is wrong. See `Server.ask` in python/beside.py."""
        request.session_id, request.user_context.user_id = self.SESSION, "x"
        m = request.SerializeToString()
        self.p.stdin.write((len(m) + 1).to_bytes(4, "little") + bytes([number]) + m); self.p.stdin.flush()
        size = self.p.stdout.read(8); whole = self.p.stdout.read(int.from_bytes(size, "little"))
        if len(size) < 8 or len(whole) < int.from_bytes(size, "little"): raise EOFError("the server ended")
        return whole[5:5 + int.from_bytes(whole[1:5], "little")].decode(errors="replace") if whole[0] else None

    def set(self, k, v):
        r = base_pb2.ConfigRequest(); r.operation.set.pairs.add(key=k, value=v)
        why = self.call(2, r); assert why is None, why

    def ask(self, q):
        r = base_pb2.ExecutePlanRequest(); r.plan.command.sql_command.input.sql.query = q
        why = self.call(1, r)
        if why is None: r = base_pb2.ExecutePlanRequest(); r.plan.root.sql.query = q; why = self.call(1, r)
        if why is not None: raise RuntimeError(why)

    def __exit__(self, *_):
        self.p.kill(); self.p.wait()


def attack(path, some, seed, settings=(), way=Pipe):
    bad, asked, todo = [], 0, list(some) if settings else [q for n in some for q in programs(n, random.Random(f"{seed}{n}"))]
    while todo:
        with way(path) as v:
            for k in settings or (): v.set(*k)
            while todo:
                q = todo.pop(); asked += 1; t = time.time()
                # An alarm and not a thread: a thread for each question takes longer than the question. It takes the place of the one in tools/parts.py.
                signal.signal(signal.SIGALRM, lambda *_: v.p.kill()); signal.setitimer(signal.ITIMER_REAL, 5)
                try: v.ask(q); said = "an answer"
                except Exception as e: said = str(e)
                if "\0" in q and "UNSUPPORTED_FEATURE" not in said: bad.append((repr(q), "a name of the server's own was taken: " + said))
                signal.setitimer(signal.ITIMER_REAL, 0)
                if time.time() - t > 4.9: bad.append((q, "took more than 5 s")); break
                # A pipe that broke tells of the end before the process is gone.
                if said == "the server ended" or "Broken pipe" in said: v.p.wait()
                if v.p.poll() is not None:
                    err = v.p.stderr.read()
                    why = [l for l in (err if isinstance(err, str) else err.decode(errors="replace")).split("\n") if "trap" in l] or ["the server ended"]
                    bad.append((q, why[0])); break
    return asked, bad


if __name__ == "__main__":
    path = os.path.abspath(sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "..", "build", "ferrorod"))
    seed = sys.argv[2] if len(sys.argv) > 2 else "1"
    all_names = names(); asked = wrong = 0
    ops = list(operators())
    timed = [q for q in ops if any(w in q for w in ("DATE", "TIMESTAMP", "timestamp_", "date_"))][::2]
    # Over gRPC too: sizes, names and plans, and an error about each function whose text has letters that a header has to write in another way.
    far = list(sizes()) + list(marks()) + [f"SELECT {n}('\u00e9\U0001f600')" for n in all_names]
    zone = "spark.sql.session.timeZone"
    jobs = [(all_names, [], Pipe)] + [(ops, [("spark.sql.ansi.enabled", x)], Pipe) for x in ("true", "false")] + [(timed, [(zone, x)], Pipe) for x in ("Asia/Tokyo", "America/Los_Angeles")] + [(far, [(zone, "UTC")], Server)]
    # One after the other: a server works at one question at a time, and tools/check.sh has other parts for the other cores.
    for some, settings, way in jobs:
        n, bad = attack(path, some, seed, settings, way); asked += n; wrong += len(bad)
        for q, why in bad: print("WRONG  ", q[:300], "\n   ", why[:250], flush=True)
    print(f"hostile: {asked} questions, {wrong} ended the server or took too long", flush=True)
    os._exit(1 if wrong else 0)
