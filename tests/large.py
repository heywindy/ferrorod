"""Larger tables: the same questions to all servers, the fastest of five runs. Every run has another size,
so that no server can answer from what it still knows of the run before. Answers must agree.
usage: large.py servers.json [rows]"""
import json, os, signal, subprocess, sys, time
from against_spark import plain, serve

n = int(sys.argv[2]) if len(sys.argv) > 2 else 200000
servers = json.load(open(sys.argv[1])); os.environ["FERROROD_BOOK"] = "/nonexistent"; os.environ.pop("FERROROD_SPARK", None)
def questions(n): return {
    "filter": f"SELECT count(*) AS n FROM range({n}) WHERE id % 7 = 3 AND id > 100",
    "group": f"SELECT id % 1000 AS k, count(*) AS n, sum(id) AS s, max(id) AS m FROM range({n}) GROUP BY id % 1000 ORDER BY k LIMIT 20",
    "groups": f"SELECT count(*) AS n FROM (SELECT id % 50000 AS k, sum(id) AS s FROM range({n}) GROUP BY id % 50000) x",
    "join": f"SELECT count(*) AS n, sum(a.id) AS s FROM range({n}) a JOIN range({n // 2}) b ON a.id = b.id",
    "sort": f"SELECT id FROM range({n}) ORDER BY id % 1013 DESC, id LIMIT 20",
    "text": f"SELECT upper(concat('k', id % 100)) AS k, count(*) AS n FROM range({n}) GROUP BY upper(concat('k', id % 100)) ORDER BY k LIMIT 20",
    "window": f"SELECT sum(r) AS s FROM (SELECT row_number() OVER (PARTITION BY id % 100 ORDER BY id DESC) AS r FROM range({n})) x",
}
up = {k: serve(c, 15040 + i) for i, (k, c) in enumerate(servers.items())}
print(f"{n} rows, milliseconds"); print(f"{'':8}" + "".join(f"{k:>10}" for k in up))
def cpu(p):
    """Seconds of processor time that a server has used, on all cores together."""
    pids = subprocess.run(["pgrep", "-g", str(p.pid)], capture_output=True, text=True).stdout.split()
    total = 0
    for t in subprocess.run(["ps", "-o", "time=", "-p", ",".join(pids)], capture_output=True, text=True).stdout.split():
        part = 0
        for x in t.split(":"): part = part * 60 + float(x)
        total += part
    return total


RUNS = [questions(n + i) for i in range(5)]
before = {k: cpu(p) for k, (p, _, _) in up.items()}
for name in RUNS[0]:
    line, seen = f"{name:8}", {}
    for k, (_, s, _) in up.items():
        best = 1e9
        for i, run in enumerate(RUNS):
            t = time.perf_counter()
            try: seen.setdefault(i, []).append(plain([list(r) for r in s.sql(run[name]).collect()]))
            except Exception as e: seen.setdefault(i, []).append(str(e)[:80]); break
            best = min(best, time.perf_counter() - t)
        line += f"{best * 1000:10.1f}" if best < 1e9 else f"{'fails':>10}"
    odd = [x for v in seen.values() for x in v if x != v[-1]]
    print(line + (f"   DIFFERENT {str(odd[0])[:80]}" if odd else ""))
asked = len(RUNS) * len(RUNS[0])
print(f"{'CPU':8}" + "".join(f"{(cpu(p) - before[k]) * 1000 / asked:10.1f}" for k, (p, _, _) in up.items()) + "   processor time for one question")
sys.stdout.flush()
for p, _, _ in up.values(): os.killpg(p.pid, signal.SIGKILL)
os._exit(0)
