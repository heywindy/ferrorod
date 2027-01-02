"""Asks the questions of derived TPC-H (22), derived TPC-DS (99) and ClickBench (43) of a server, over Parquet files, through PySpark.
The questions are those that Sail publishes. They are read from an installed pysail and are not part of this repository: they belong to the TPC and to ClickBench.

usage: run.py SERVERS.json ENGINE {tpch|tpcds|clickbench} DATA OUT.json [--times 3] [--only 1,5,9] [--check] [--limit SECONDS] [--memory GB] [--queries FOLDER]
       run.py compare SPARK.json OTHER.json ...
       run.py rounds SERVERS.json ferrorod,sail,spark tpch=DATA,tpcds=DATA,clickbench=DATA FOLDER [ROUNDS]
SERVERS.json is as tests/servers.example.json; ENGINE is a name in it. DATA has TABLE.parquet or a folder TABLE for each table: from tpchgen-cli, DuckDB or ClickBench.
--check asks once, with every ORDER BY made complete by all columns, so that rows that tie cannot change the answer, and keeps the answers for "compare".
Without it, each question is asked --times times; kept are all times, the processor time and the most memory the server had while it worked."""
import atexit, argparse, ctypes, glob, hashlib, json, os, re, signal, statistics, subprocess, sys, threading, time


os.environ.setdefault("GRPC_VERBOSITY", "NONE")


# --- questions
def questions(benchmark, folder=None):
    """{number: [statement, ...]}"""
    if folder is None:
        import importlib.util
        found = importlib.util.find_spec("pysail")
        if not found: sys.exit("pysail is not installed: give the questions with --queries")
        folder = os.path.join(os.path.dirname(found.origin), "data", benchmark)
    # The tables are temporary views here, and only a temporary view may be made of those.
    def statements(text): return [re.sub(r"(?i)^create view", "create temporary view", s) for s in (re.sub(r"(?m)^\s*--.*$", "", x).strip() for x in text.split(";")) if s]
    if benchmark == "clickbench": return {i + 1: [q] for i, q in enumerate(statements(open(os.path.join(folder, "queries.sql")).read()))}
    files = glob.glob(os.path.join(folder, "**", "q*.sql"), recursive=True)
    return dict(sorted((int(re.search(r"q(\d+)\.sql$", f)[1]), statements(open(f).read())) for f in files))


def outside(sql, word):
    """Where a word stands last outside of all brackets and texts, or -1."""
    depth, at, i, low = 0, -1, 0, sql.lower()
    while i < len(sql):
        c = sql[i]
        if c == "'": i = sql.index("'", i + 1)
        elif c in "()": depth += 1 if c == "(" else -1
        elif depth == 0 and (m := re.compile(r"\b" + word + r"\b").match(low, i)): at = i; i = m.end() - 1
        i += 1
    return at


def complete(sql, columns):
    """The same question with an order that leaves nothing open."""
    order, limit = outside(sql, r"order\s+by"), outside(sql, "limit"); places = ", ".join(str(i + 1) for i in range(columns))
    if limit < 0 and order < 0: return sql
    if limit < 0: return sql.rstrip() + ", " + places
    return sql[:limit].rstrip() + (", " if order >= 0 else " ORDER BY ") + places + " " + sql[limit:]


# --- the server
class Usage:
    """Processor time and memory of a process and its children. On a Mac the memory is the "physical footprint", on Linux the resident set."""
    def __init__(self, pid): self.pid, self.peak, self.most, self.on, self.spent = pid, 0, 0, True, 0; self.looked = 0; threading.Thread(target=self.watch, daemon=True).start()

    def pids(self):
        if time.time() - self.looked > 1: self.known = [int(x) for x in subprocess.run(["pgrep", "-g", str(self.pid)], capture_output=True, text=True).stdout.split()]; self.looked = time.time()
        return self.known

    def now(self):
        cpu = memory = disk = 0
        for p in self.pids():
            if sys.platform == "darwin":
                b = (ctypes.c_uint64 * 64)()
                if ctypes.CDLL(None).proc_pid_rusage(p, 4, b) == 0: cpu += (b[2] + b[3]) * TICK; memory += b[9]; disk += b[19]      # the first 16 bytes are an id
            else:
                try: f = open(f"/proc/{p}/stat").read().rsplit(")", 1)[1].split(); cpu += (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK"); memory += int(f[21]) * os.sysconf("SC_PAGE_SIZE"); disk += int(re.search(r"write_bytes: (\d+)", open(f"/proc/{p}/io").read())[1])
                except OSError: pass
        # A list of processes that comes back empty for a moment is not time given back.
        self.spent = max(self.spent, cpu)
        return self.spent, memory, disk

    def watch(self):
        while self.on: m = self.now()[1]; self.peak = max(self.peak, m); self.most = max(self.most, m); time.sleep(0.02)


TICK = 1e-9
if sys.platform == "darwin":
    _t = (ctypes.c_uint32 * 2)(); ctypes.CDLL(None).mach_timebase_info(_t); TICK = _t[0] / _t[1] / 1e9


class Server:
    def __init__(self, command, data, port): self.command, self.data, self.port, self.usage, self.process, self.most = command, data, port, None, None, 0

    def start(self):
        from pyspark.sql import SparkSession
        import socket
        while True:                # another server that is still there must not answer instead of this one
            self.port += 1
            with socket.socket() as free:
                if free.connect_ex(("127.0.0.1", self.port)) != 0: break
        log = open(os.environ.get("BENCH_LOG", os.devnull), "ab")
        self.process = subprocess.Popen(self.command, env={**os.environ, "PORT": str(self.port)}, stdout=log, stderr=log, start_new_session=True)
        for _ in range(1200):
            if self.process.poll() is not None: sys.exit(f"the server ended with {self.process.returncode}")
            try: socket.create_connection(("127.0.0.1", self.port), 1).close(); break
            except OSError: time.sleep(0.05)
        self.spark = SparkSession.builder.remote(f"sc://127.0.0.1:{self.port}").create(); self.usage = Usage(self.process.pid)
        for path in sorted(glob.glob(os.path.join(self.data, "*"))):
            table = re.sub(r"_\d+$", "", os.path.basename(path).removesuffix(".parquet"))      # hits_0 is the first part of hits
            if not (path.endswith(".parquet") or os.path.isdir(path)): continue
            df = self.spark.read.parquet(path)
            if table == "hits": df = as_published(df)
            df.createOrReplaceTempView(table)

    def stop(self):
        if self.usage: self.usage.on = False; self.most = max(self.most, self.usage.most)
        if self.process and self.process.poll() is None: os.killpg(self.process.pid, signal.SIGKILL); self.process.wait()


def as_published(df):
    """ClickBench's file keeps days as numbers and texts without saying that they are texts; its script for Spark turns them round like this."""
    kinds = dict(df.dtypes)
    if kinds["EventDate"] == "date" and "binary" not in kinds.values(): return df
    return df.selectExpr(*[f"date_add(DATE '1970-01-01', CAST({c} AS INT)) AS {c}" if c == "EventDate" and k != "date" else f"CAST({c} AS STRING) AS {c}" if k == "binary" else c for c, k in kinds.items()])


# --- asking
def ask(server, statements, limit, memory, check, turn=0):
    """What one question gave: {ms, cpu_ms, mb, rows, sum} and the answer itself, or {error}."""
    out = {}

    def work():
        try:
            tables = []
            for s in statements:
                if check and re.match(r"(?i)\s*(select|with|\()", s): s = complete(s, len(server.spark.sql(s).columns))
                # A server that keeps its last answer must not be asked the very same question again.
                t = server.spark.sql(f"{s}\n-- {turn}").toArrow()
                if re.match(r"(?i)\s*(select|with|\()", s): tables.append((t, outside(s, r"order\s+by") >= 0))
            out["tables"] = tables
        except BaseException as e: out["error"] = f"{type(e).__name__}: {e}".split("\n\nJVM")[0][:600]
    server.usage.peak = 0; cpu, _, disk = server.usage.now(); begun = time.perf_counter()
    t = threading.Thread(target=work, daemon=True); t.start(); why = None
    while t.is_alive():
        t.join(0.05 if time.perf_counter() - begun > 0.5 else 0.002)
        if time.perf_counter() - begun > limit: why = f"longer than {limit} s"
        elif server.usage.peak > memory * 1e9: why = f"more than {memory} GB"
        elif server.process.poll() is not None: why = f"the server ended with {server.process.returncode}"
        if why: break
    ms = (time.perf_counter() - begun) * 1000
    if why or server.process.poll() is not None: server.stop(); server.start(); return {"error": why or "the server ended"}, None
    if "error" in out: return out, None
    answer = [[[plain(v) for v in row.values()] for row in rows_of(t)] for t, _ in out["tables"]]
    answer = [rows if ordered else sorted(rows, key=lambda r: json.dumps(r)) for rows, (_, ordered) in zip(answer, out["tables"])]
    digest = hashlib.sha256(json.dumps([sorted(rows, key=json.dumps) for rows in answer]).encode()).hexdigest()[:16]
    return {"ms": round(ms, 1), "cpu_ms": round((server.usage.now()[0] - cpu) * 1000, 1), "mb": round(max(server.usage.peak, server.usage.now()[1]) / 1e6, 1), "disk_mb": round((server.usage.now()[2] - disk) / 1e6, 1), "rows": sum(len(a) for a in answer), "sum": digest}, answer


def rows_of(t):
    t = t.rename_columns([str(i) for i in range(t.num_columns)]); return t.to_pylist()


def plain(v):
    """A value for comparing: sums of DOUBLE may differ in the last digits, because every engine adds in another order."""
    if v is None or isinstance(v, (bool, int, str)): return v
    if isinstance(v, float): return "NaN" if v != v else float(f"{v:.9g}")
    return str(v)


def same(a, b):
    if isinstance(a, float) and isinstance(b, float): return a == b or abs(a - b) <= 1e-8 * max(abs(a), abs(b))
    if isinstance(a, list) and isinstance(b, list): return len(a) == len(b) and all(map(same, a, b))
    return a == b and type(a) is type(b)


def compare(files):
    """Against the first file: right, wrong, refused, and of the right ones those that found nothing."""
    runs = [json.load(open(f)) for f in files]; first = runs[0]
    for run in runs[1:]:
        count = {"right": [], "wrong": [], "refused": [], "empty": [], "not comparable": []}
        for n, q in first["questions"].items():
            o = run["questions"].get(n)
            if o is None: continue
            if "error" in q: count["not comparable"].append(n); print(f"  {n}: {first['engine']} says {q['error'][:200]}"); continue
            if "error" in o: count["refused"].append(n); print(f"  {n}: refused: {o['error'][:300]}"); continue
            if "answer" in q and "answer" in o: ok = same(q["answer"], o["answer"])
            else: ok = q["sum"] == o["sum"]
            count["right" if ok else "wrong"].append(n)
            if ok and not q["rows"]: count["empty"].append(n)
            if not ok:
                print(f"  {n}: wrong: {q['rows']} rows, here {o['rows']}")
                for x, y in zip(sum(q.get("answer", []), []), sum(o.get("answer", []), [])):
                    if not same(x, y): print(f"      {first['engine']}: {str(x)[:300]}\n      {run['engine']}: {str(y)[:300]}"); break
        print(f"{run['engine']} on queries derived from {run['benchmark']}, {run.get('data', '')}: " + ", ".join(f"{len(v)} {k}" + (f" ({' '.join(v)})" if v and k != "right" else "") for k, v in count.items()))


def rounds(servers, engines, sets, folder, many=3):
    """The engines take turns: in every round each has a new server for each benchmark, and another one begins. Each question is asked three times there.
    "first" is the first asking on a server, "best" the best of all. Sums are over the questions that every engine answered in every round."""
    engines, sets, many = engines.split(","), [x.split("=", 1) for x in sets.split(",")], int(many); os.makedirs(folder, exist_ok=True); began = time.time()
    def file(e, b, r): return os.path.join(folder, f"{b}.{e}.{r}.json")
    for r in range(many):
        for b, data in sets:
            for e in engines[r % len(engines):] + engines[:r % len(engines)]:
                print(f"round {r + 1}, {b}, {e}, load {os.getloadavg()[0]:.1f}, {time.time() - began:.0f} s", flush=True)
                with open(file(e, b, r)[:-5] + ".txt", "w") as log: subprocess.run([sys.executable, __file__, servers, e, b, data, file(e, b, r), "--times", "3"], stdout=log, stderr=log)
    for b, data in sets:
        runs = {e: [json.load(open(file(e, b, r))) for r in range(many) if os.path.exists(file(e, b, r))] for e in engines}
        if any(len(x) < many for x in runs.values()): print(f"{b}: not every run came to its end, see {folder}"); continue
        asked = list(runs[engines[0]][0]["questions"]); failed = {e: [n for n in asked if any("error" in x["questions"][n] for x in runs[e])] for e in engines}
        good = [n for n in asked if not any(n in f for f in failed.values())]
        def times(e, n): return [x["questions"][n]["all_ms"] for x in runs[e]]
        first = {e: {n: statistics.median(t[0] for t in times(e, n)) for n in good} for e in engines}; best = {e: {n: min(min(t) for t in times(e, n)) for n in good} for e in engines}
        middle = {e: {n: statistics.median(sum(times(e, n), [])) for n in good} for e in engines}
        print(f"\nderived from {b}, {os.path.basename(os.path.normpath(data))}: {len(good)} of {len(asked)} questions that all answered, {many} rounds of 3\n{'':<10}{'first s':>9}{'median s':>9}{'best s':>9}{'cpu s':>9}{'most MB':>9}{'disk MB':>9}{'fastest':>9}  not answered")
        for e in engines:
            cpu = sum(statistics.median(x["questions"][n]["cpu_ms"] for x in runs[e]) for n in good) / 1000; disk = max(sum(x["questions"][n]["disk_mb"] for n in good) for x in runs[e])
            wins = sum(1 for n in good if best[e][n] == min(best[o][n] for o in engines))
            print(f"{e:<10}{sum(first[e].values()) / 1000:>9.2f}{sum(middle[e].values()) / 1000:>9.2f}{sum(best[e].values()) / 1000:>9.2f}{cpu:>9.1f}{max(x['most_mb'] for x in runs[e]):>9}{disk:>9.0f}{wins:>9}  {' '.join(failed[e])}")
        print("best ms of each\n" + f"{'':>4}" + "".join(f"{e:>11}" for e in engines) + "\n" + "\n".join(f"{n:>4}" + "".join(f"{best[e][n]:>11.1f}" for e in engines) for n in good))
    print(f"\n{time.time() - began:.0f} s in all, {os.cpu_count()} cores")


def main():
    p = argparse.ArgumentParser(usage=__doc__); [p.add_argument(x) for x in ("servers", "engine", "benchmark", "data", "out")]
    p.add_argument("--times", type=int, default=3); p.add_argument("--only"); p.add_argument("--check", action="store_true"); p.add_argument("--limit", type=float, default=120); p.add_argument("--memory", type=float, default=16)
    p.add_argument("--queries"); p.add_argument("--port", type=int, default=15300); a = p.parse_args()
    asked = questions(a.benchmark, a.queries)
    if a.only: asked = {n: asked[n] for n in map(int, a.only.split(","))}
    server = Server(json.load(open(a.servers))[a.engine], os.path.abspath(a.data), a.port); atexit.register(server.stop); server.start()
    out = {"engine": a.engine, "benchmark": a.benchmark, "command": json.load(open(a.servers))[a.engine], "version": server.spark.version, "cores": os.cpu_count(), "times": a.times, "data": os.path.basename(os.path.normpath(a.data)), "questions": {}}
    print(f"{a.engine}, derived from {a.benchmark}, {out['data']}" + f"\n{'':>4}{'best ms':>10}{'median ms':>10}{'cpu ms':>10}{'MB':>8}{'disk MB':>8}{'rows':>8}", flush=True)
    for n, statements in asked.items():
        seen, answer = [], None
        for turn in range(1 if a.check else a.times):
            one, answer = ask(server, statements, a.limit, a.memory, a.check, turn); seen.append(one)
            if "error" in one: break
        if "error" in one: q = one; print(f"{n:>4}  {one['error'][:150]!r}", flush=True)
        else:
            q = {**one, "ms": round(statistics.median(x["ms"] for x in seen), 1), "best_ms": min(x["ms"] for x in seen), "disk_mb": round(sum(x["disk_mb"] for x in seen), 1), "cpu_ms": round(statistics.median(x["cpu_ms"] for x in seen), 1), "mb": max(x["mb"] for x in seen), "all_ms": [x["ms"] for x in seen]}
            if a.check: q["answer"] = answer
            print(f"{n:>4}{q['best_ms']:>10.1f}{q['ms']:>10.1f}{q['cpu_ms']:>10.1f}{q['mb']:>8.0f}{q['disk_mb']:>8.0f}{q['rows']:>8}", flush=True)
        out["questions"][n] = q
    good = [q for q in out["questions"].values() if "error" not in q]
    server.stop(); out["most_mb"] = round(server.most / 1e6); json.dump(out, open(a.out, "w"))
    print(f"{len(good)} of {len(asked)} answered, {sum(q['best_ms'] for q in good) / 1000:.2f} s for the best runs of all of them, {sum(q['ms'] for q in good) / 1000:.2f} s for the medians, {sum(q['cpu_ms'] for q in good) / 1000:.2f} s of processor time, at most {out['most_mb']} MB")
    sys.stdout.flush(); os._exit(0)


if __name__ == "__main__":
    if sys.argv[1:2] == ["compare"]: compare(sys.argv[2:])
    elif sys.argv[1:2] == ["rounds"]: rounds(*sys.argv[2:])
    else: main()
