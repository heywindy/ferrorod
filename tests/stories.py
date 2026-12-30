"""Stories: steps that build on each other in one session, such as making a table and reading it. The engine alone against real Spark.
usage: stories.py servers.json [--fresh] [--show] [--old]   (servers.json names `ours`, `spark` and `delta`)"""
import datetime, decimal, glob, json, os, re, signal, sys, tempfile, traceback
import pyarrow as pa, pyarrow.parquet as pq
from concurrent.futures import ThreadPoolExecutor
from pyspark.sql import SparkSession, Row, functions as F, types as Y
from against_spark import plain, schema, serve
from frames import agree

HERE = os.path.dirname(os.path.abspath(__file__))
STARTED, KEEP = [], []
OLD = "--old" in sys.argv


def clean(v):
    """Where a server keeps its tables is its own business, and so is the name of a file."""
    return json.loads(re.sub(r"file:[^\"', ]*", "file:", json.dumps(v)))


def put(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    open(path, "w", encoding="utf-8").write(text)


def look(path):
    """The lines of all files in a folder that was written, whatever the files are called."""
    files = [f for f in glob.glob(path + "/**/*", recursive=True) if os.path.isfile(f) and not os.path.basename(f).startswith(("_", "."))]
    return sorted({os.path.relpath(os.path.dirname(f), path) + ": " + l for f in files for l in open(f, encoding="utf-8").read().split("\n") if l})


def step(s, text, names):
    try:
        try: code = compile(text, "step", "eval")
        except SyntaxError: exec(text, names); return ["done"]
        v = eval(code, names)
        if not hasattr(v, "schema"): return ["value", plain(v) if isinstance(v, (list, tuple)) else repr(v)]
        rows = [plain(list(r)) for r in v.collect()]
        return ["rows", schema(v), rows if "orderBy" in text or "ORDER BY" in text else sorted(rows, key=str)]
    except Exception as e:
        kind = getattr(e, "getErrorClass", lambda: None)() or getattr(e, "getCondition", lambda: None)() or str(e)[:120]
        return ["error", type(e).__name__, kind.split(".")[0]] + ([str(e)[:200]] if "UNSUPPORTED_FEATURE" in kind else [])


def tell(command, port, stories):
    p, s, _ = serve(command, port); STARTED.append(p.pid)
    out = []
    for story in stories:
        # Every story begins in a session of its own, with a folder of its own.
        mine = SparkSession.builder.remote(f"sc://localhost:{port}").create(); KEEP.append(mine)
        mine.conf.set("spark.sql.session.timeZone", "UTC")
        if OLD: mine.conf.set("spark.sql.ansi.enabled", "false")
        names = {"s": mine, "F": F, "Y": Y, "Row": Row, "os": os, "datetime": datetime, "decimal": decimal, "d": tempfile.mkdtemp(), "s2": s, "put": put, "look": look, "pa": pa, "pq": pq}
        out.append([clean(step(mine, line, names)) for line in story])
    return out


def main():
    os.environ["FERROROD_BOOK"] = "/nonexistent"; os.environ.pop("FERROROD_SPARK", None)
    servers = json.load(open(sys.argv[1]))
    read = lambda name: [[l for l in part.split("\n") if l] for part in open(os.path.join(HERE, name)).read().strip().split("\n\n")]
    # The answers to those about Delta come from a Spark that has it: `delta` in servers.json.
    delta = read("delta.txt")
    stories = read("stories.txt") + delta
    book = os.path.join(HERE, "spark_stories_old.json" if OLD else "spark_stories.json")
    known = json.load(open(book)) if os.path.exists(book) and "--fresh" not in sys.argv else {}
    missing = [x for x in stories if "\n".join(x) not in known]
    with ThreadPoolExecutor(3) as pool:
        ours = pool.submit(tell, servers["ours"], 15160 + 20 * OLD, stories)
        asked = [(name, [x for x in missing if (x in delta) == (name == "delta")]) for name in ("spark", "delta")]
        asked = [(part, pool.submit(tell, servers[name], 15161 + 20 * OLD + i, part)) for i, (name, part) in enumerate(asked) if part]
        ours = ours.result()
        for part, answers in asked: known.update(("\n".join(k), v) for k, v in zip(part, answers.result()))
    json.dump({"\n".join(k): known["\n".join(k)] for k in stories}, open(book, "w"), indent=0)
    same = refused = after = wrong = 0
    for story, got in zip(stories, ours):
        lost = False
        for line, a, b in zip(story, got, known["\n".join(story)]):
            if "--show" in sys.argv: print(line, "\n     ", str(b)[:900])
            if a[0] == b[0] == "error" and a[1:3] == b[1:3] or a[0] != "error" and agree(a, b): same += 1
            elif a[0] == "error" and "UNSUPPORTED_FEATURE" in a[2]: refused += 1; lost = True; print("refused", line, "|", a[3][:150])
            # What follows a refused step starts from something else.
            elif lost: after += 1
            else: wrong += 1; print("WRONG  ", line, "\n   spark", str(b)[:700], "\n   ours ", str(a)[:700])
    print(f"stories{' without ANSI' if OLD else ''}: {len(stories)} with {same + refused + after + wrong} steps: {same} the same as Spark, {refused} refused, {after} after a refused one, {wrong} wrong")
    sys.stdout.flush()
    for p in STARTED: os.killpg(p, signal.SIGKILL)
    os._exit(wrong > 0)


if __name__ == "__main__":
    try: main()
    except BaseException:
        traceback.print_exc(); sys.stderr.flush()
        for p in STARTED: os.killpg(p, signal.SIGKILL)
        os._exit(2)
