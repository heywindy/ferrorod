"""Calls every function of Spark with any number of arguments and with values at the edges. Nothing may end the server.

usage: hostile.py [path-of-ferrorod]   Needs no Spark: only that there is an answer or an error counts."""
import os, random, socket, subprocess, sys, threading, time
from concurrent.futures import ProcessPoolExecutor
from pyspark.sql.connect.session import SparkSession

HERE = os.path.dirname(os.path.abspath(__file__))
KEEP = []  # A session that Python lets go of waits for its server, which may be gone.
VALUES = """NULL|''|'a'|'%'|'\\\\'|'('|'2024-02-30'|'99999999999-01-01'|'4294967297'|'é😀'|repeat('x', 3000)|0|1|-1|2|38|64|100000|2147483647|-2147483648|9223372036854775807L|-9223372036854775807L - 1L|127Y|-128Y
0.0D|-0.0D|1e308D|double('NaN')|double('-inf')|float('inf')|0.1BD|99999999999999999999999999999999999999BD|-0.00000000000000000000000000000000000001BD|true|DATE'0001-01-01'|DATE'9999-12-31'|DATE'2024-02-29'
TIMESTAMP'9999-12-31 23:59:59.999999'|TIMESTAMP'0001-01-01 00:00:00'|TIMESTAMP_NTZ'2024-01-01 00:00:00'|INTERVAL '178956970' YEAR|INTERVAL '106751991' DAY|INTERVAL 1 MONTH|make_interval(1, 2, 3)|X''|X'FF00'|array()|array(NULL)|array(1, NULL, 2147483647)|array('a', '')
array(array(1))|map()|map('a', 1)|map(1, NULL)|named_struct('a', 1, 'b', NULL)|parse_json('{"a":[1,null]}')|id|-id|string(id)|array(id)|x -> x|(x, y) -> x + y|(k, v) -> v""".replace("\n", "|").split("|")


def names():
    return [n for n in open(os.path.join(HERE, "function_names.txt")).read().split() if n]


def programs(name, r):
    yield f"SELECT {name}()"
    for n in range(1, 7):
        for _ in range(8 if n < 4 else 4):
            a = ", ".join(r.choice(VALUES) for _ in range(n))
            yield f"SELECT {name}({a}) FROM range(3)"
            if n < 3: yield f"SELECT id, {name}({a}) OVER (ORDER BY id) FROM range(3)"
            if n < 3: yield f"SELECT * FROM {name}({a})"
    for v in VALUES:
        yield f"SELECT {name}({v}) FROM range(20)"
        yield f"SELECT {name}({v}, {v}) FROM range(0)"


def free():
    with socket.socket() as s: s.bind(("localhost", 0)); return s.getsockname()[1]


class Server:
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

    def __exit__(self, *_):
        self.p.kill()


def attack(path, some, seed):
    bad, asked, todo = [], 0, [q for n in some for q in programs(n, random.Random(f"{seed}{n}"))]
    while todo:
        with Server(path) as v:
            while todo:
                q = todo.pop(); asked += 1; t = time.time()
                late = threading.Timer(5, v.p.kill); late.start()
                try: v.s.sql(q).collect()
                except Exception: pass
                late.cancel()
                if time.time() - t > 4.9: bad.append((q, "took more than 5 s")); break
                if v.p.poll() is not None:
                    why = [l for l in v.p.stderr.read().split("\n") if "trap" in l] or ["the server ended"]
                    bad.append((q, why[0])); break
    return asked, bad


def one(job):
    return attack(*job)


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "..", "build", "ferrorod")
    seed = sys.argv[2] if len(sys.argv) > 2 else "1"
    all_names = names(); asked = wrong = 0
    with ProcessPoolExecutor(6) as pool:
        for n, bad in pool.map(one, [(path, all_names[i::48], seed) for i in range(48)]):
            asked += n; wrong += len(bad)
            for q, why in bad: print("WRONG  ", q[:300], "\n   ", why[:250], flush=True)
        print(f"hostile: {asked} questions, {wrong} ended the server or took too long", flush=True)
        for c in pool._processes.values(): c.kill()
    os._exit(1 if wrong else 0)
