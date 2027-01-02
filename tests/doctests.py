"""The examples in the documentation of PySpark, which its own authors run as tests: every server gets all of them, and real Spark says what is right.
What ours answers in another way must be in docs/differences.md.
usage: doctests.py servers.json [out.json] [--known answers.json]
--known keeps what the other servers answered, and asks only ours when the file is there."""
import os
os.environ["TZ"] = "UTC"  # for the client and every server, so that a time means the same to all of them
import doctest, importlib, io, json, os, re, signal, subprocess, sys, tempfile, time

MODULES = ["functions.builtin", "dataframe", "column", "group", "window", "readwriter", "session", "catalog", "conf", "tvf"]
# Many methods of the client have their documentation only in the class that they come from.
PARENTS = {"dataframe", "column", "window", "session", "tvf"}


# This client asks for settings that Sail 0.8 does not know, and then cannot send any data to it. A user would set them, so they are set for all, as Spark has them.
ASKED = {"spark.sql.execution.pandas.inferPandasDictAsMap": "false", "spark.sql.pyspark.legacy.inferMapTypeFromFirstPair.enabled": "false",
         "spark.sql.pyspark.legacy.inferArrayTypeFromFirstElement.enabled": "false", "spark.sql.pyspark.inferNestedDictAsStruct.enabled": "false",
         "spark.sql.execution.pandas.convertToArrowArraySafely": "false", "spark.sql.execution.arrow.useLargeVarTypes": "false",
         "spark.sql.session.localRelationCacheThreshold": "67108864", "spark.sql.execution.pandas.structHandlingMode": "legacy"}


class Keep(doctest.DocTestRunner):
    """Remembers what every example printed or raised, right or not."""
    def __init__(self):
        super().__init__(verbose=False, optionflags=doctest.ELLIPSIS | doctest.NORMALIZE_WHITESPACE); self.seen = []
    def report_success(self, out, test, example, got): self.seen.append([example.source, "ok", got])
    def report_failure(self, out, test, example, got): self.seen.append([example.source, "ok", got])
    def report_unexpected_exception(self, out, test, example, e): self.seen.append([example.source, "error", e[0].__name__ + ": " + str(e[1])[:300]])


def ask(port, out):
    """Runs in a process of its own, for one server."""
    from pyspark.sql import SparkSession, Row
    import pyspark.sql.functions as F
    from pyspark.sql.types import StructType
    os.chdir(tempfile.mkdtemp())
    answers, took, alive = {}, 0, []
    class Slow(Exception): pass
    def late(*_): raise Slow()
    signal.signal(signal.SIGALRM, late)
    for name in MODULES:
        tests, had = [], set()
        for where in ["pyspark.sql.connect."] + ["pyspark.sql."] * (name in PARENTS):
            m = importlib.import_module(where + name)
            g = dict(m.__dict__, sf=F, F=F, Row=Row)
            for t in doctest.DocTestFinder(exclude_empty=True).find(m, globs=g):
                short = t.name.split(".")[-1]
                if t.examples and short not in had: tests.append(t)
            had = {t.name.split(".")[-1] for t in tests}
        for test in tests:
            # A session of its own for each, so that what goes wrong in one does not spoil those after it.
            spark = SparkSession.builder.remote(f"sc://localhost:{port}").create()
            # Kept: when Python frees a session while another one stops, this client can wait for itself for ever.
            for k, v in ASKED.items():
                try: spark.conf.set(k, v)
                except Exception: pass
            alive.append(spark); test.globs.update(spark=spark)
            run = Keep(); started = time.perf_counter(); signal.alarm(15)
            try: run.run(test, out=lambda s: None, clear_globs=True)
            except BaseException as e: run.seen.append(["", "error", type(e).__name__])
            signal.alarm(0)
            if time.perf_counter() - started > 5: print("slow:", test.name, file=sys.stderr, flush=True)
            took += time.perf_counter() - started
            answers[f"{name}:{test.name.split('builtin.')[-1]}"] = run.seen
    json.dump({"seconds": took, "answers": answers}, open(out, "w")); os._exit(0)


def plain(text):
    """Of an error that the documentation shows, its kind. Numbers of plans, addresses and paths are different in every run."""
    if text.startswith("Traceback"):
        last = [l for l in text.splitlines() if re.match(r"[A-Za-z_.]+(Error|Exception)(:|$)", l)]
        return "raises " + (re.match(r"[\w.]+", last[0]).group().split(".")[-1] + " " + "".join(re.findall(r"\[[A-Z_.]+\]", last[0])[:1]) if last else "")
    return re.sub(r"0x[0-9a-f]+|#\d+L?|/\S*tmp\S*|plan_id=\d+", "", text)


def main():
    from against_spark import rivals, serve
    servers = rivals(sys.argv[1]); os.environ["FERROROD_BOOK"] = "/nonexistent"; os.environ.pop("FERROROD_SPARK", None)
    here, up, got = os.path.abspath(__file__), {}, {}
    try:
        book = sys.argv[sys.argv.index("--known") + 1] if "--known" in sys.argv else None
        if book and os.path.exists(book): got = json.load(open(book))
        ask_for = [n for n in servers if n not in got]
        for i, n in enumerate(ask_for): up[n] = serve(servers[n], 15120 + i)
        # One after the other, so that nobody is slowed down by somebody else.
        for i, n in enumerate(ask_for):
            f = tempfile.mktemp(".json")
            subprocess.run([sys.executable, here, "--ask", str(15120 + i), f], stdout=subprocess.DEVNULL, stderr=open(f + ".err", "w"), timeout=900)
            got[n] = json.load(open(f))
            for l in open(f + ".err"):
                if l.startswith("slow:"): print("  ", n, l.strip())
    finally:
        for p, _, _ in up.values(): os.killpg(p.pid, signal.SIGKILL)
    if book: json.dump({n: g for n, g in got.items() if n != "ours"}, open(book, "w"), ensure_ascii=False)
    real = got["spark"]["answers"]
    got = {n: got[n] for n in servers}
    report = {}
    print(f"{len(real)} documented things of PySpark")
    for n in got:
        whole = right = refused = wrong = 0; bad = []
        for t, want in real.items():
            mine = got[n]["answers"].get(t, []); fine = len(mine) == len(want)
            for k, w in enumerate(want):
                m = mine[k] if k < len(mine) else [w[0], "error", "stopped"]
                if m[1] == w[1] == "ok" and plain(m[2]) == plain(w[2]): right += 1; continue
                fine = False
                if m[1] == w[1] == "error" and m[2].split(":")[0] == w[2].split(":")[0]: right += 1; continue
                # An example that shows an error is not wrong when ours is a refusal.
                if m[1] == "error" or "UNSUPPORTED_FEATURE" in plain(m[2]): refused += 1; m = [m[0], "error", m[2]]
                else: wrong += 1
                bad.append([t, m[1], w[0], m[2], w[2]])
            whole += fine
        report[n] = bad
        print(f"  {n:6} {whole:5} complete, {right:5} examples right, {refused:4} errors, {wrong:4} different, {got[n]['seconds']:6.1f} s")
    if len(sys.argv) > 2: json.dump(report, open(sys.argv[2], "w"), ensure_ascii=False)
    # What differs has a row and a reason in the page, and what is there still differs.
    page = open(os.path.join(os.path.dirname(here), "..", "docs", "differences.md")).read()
    named = set(re.findall(r"`(\w+\.\w+)`", page.split("\n## Different\n")[1].split("\n## ")[0])) & {".".join(t.split(".")[-2:]) for t in real}
    differ = {".".join(t.split(".")[-2:]) for t, kind, *_ in report["ours"] if kind == "ok"}
    for t in sorted(differ - named): print("WRONG", t, "differs and is not in docs/differences.md")
    for t in sorted(named - differ): print("WRONG", t, "is in docs/differences.md and does not differ")
    return differ != named


if __name__ == "__main__":
    if sys.argv[1] == "--ask": ask(int(sys.argv[2]), sys.argv[3])
    else: sys.exit(main())
