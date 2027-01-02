"""Every number of README.md, measured by one command, with the version, the computer and the day.

usage: measure.py servers.json [--write | --anyway]    after tools/build.sh build/ferrorod --lto full
       measure.py --check                              whether README.md and STRATEGY.md say what numbers.json says

servers.json names ours, sail, spark and classic, as tests/servers.example.json does. Ours must be build/ferrorod.
Without --write it only prints. With --write it needs a commit without changes and a quiet computer, and puts the numbers into
measure/numbers.json, README.md, STRATEGY.md and docs/run-*.svg. --anyway measures on a busy computer, for trying this out."""
import datetime, json, os, platform, re, shlex, shutil, signal, statistics, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
BOOK = os.path.join(HERE, "numbers.json")
THREE = ("ours", "sail", "spark")
# The checks that compare with recorded answers, as tools/check.sh runs them.
RECORDED = [["frames"], ["frames", "--old"], ["stories"], ["stories", "--old"], ["classic"], ["sets"], ["kinds"], ["errors"]]


def ms(x): return "%.2f ms" % x if x < 5 else "{:,.0f} ms".format(x)
def mb(x): return "%.1f MB" % x if x < 10 else "{:,.0f} MB".format(x)


def lines(book):
    """What the pages have to say: the page, how the line is found, and the line."""
    n = book["numbers"]
    told = "ferrorod %s (commit %s), %s, %s" % (book["version"], book["commit"], book["computer"], book["date"])
    row = lambda name, say, bold: "| %s | %s |" % (name, " | ".join(("**%s**" if bold and i == 0 else "%s") % say(v) for i, v in enumerate(n[name_of[name]][s] for s in THREE)))
    name_of = {"first answer after the start": "first", "first answer": "first", "one small question": "question", "memory of the server": "memory", "memory": "memory"}
    docs = n["documentation"]
    whole = "| %d | %d | %d |" % tuple(docs[s]["complete"] for s in THREE)
    out = [("README.md", r"<sub>Measured with .*</sub>", "<sub>Measured with %s; memory as macOS counts it (`footprint`), after 200 questions.</sub>" % told),
           ("README.md", r'(?<=alt=")\d+ tests in [^"]*', "%d tests in %.1f s with ferrorod, and in %.1f s with Spark 4.0 and its JVM" % (n["suite"]["tests"], n["suite"]["ours"], n["suite"]["spark"])),
           ("README.md", r"\| things in PySpark's documentation .*", "| things in PySpark's documentation whose examples all work, of %d %s" % (docs["of"], whole)),
           ("README.md", r"\| examples in them that print .*", "| examples in them that print something else than Spark | %d | %d | |" % (docs["ours"]["different"], docs["sail"]["different"])),
           ("README.md", r"about [\d,]+ recorded answers", "about {:,} recorded answers".format(round(n["recorded"], -3))),
           ("README.md", r"200,000 rows through pandas take .*? and ferrorod [\d.,]+ ms", "200,000 rows through pandas take it %s and ferrorod %s" % (ms(n["pandas"]["sail"]), ms(n["pandas"]["ours"]))),
           ("STRATEGY.md", r"The numbers without another date are of .*", "The numbers without another date are of %s." % told),
           ("STRATEGY.md", r"\| documented things of PySpark that work completely.*", "| documented things of PySpark that work completely, of %d | **%d** | %d | %d |" % (docs["of"], *(docs[s]["complete"] for s in THREE))),
           ("STRATEGY.md", r"\| examples in them that print .*", "| examples in them that print something else than Spark | %d | %d | |" % (docs["ours"]["different"], docs["sail"]["different"]))]
    for page, bold, names in (("README.md", False, ("first answer after the start", "one small question", "memory of the server")), ("STRATEGY.md", True, ("first answer", "one small question", "memory"))):
        for name in names: out.append((page, r"\| %s \| .*" % name, row(name, mb if name.startswith("memory") else ms, bold)))
    return out


def pages(book, write):
    """How many lines are not as they should be. With `write` they are put right."""
    wrong = 0
    for page, find, want in lines(book):
        path = os.path.join(ROOT, page)
        text = open(path).read()
        found = re.findall(find, text)
        if found == [want]: continue
        if write and len(found) == 1: open(path, "w").write(re.sub(find, lambda _: want, text)); continue
        wrong += 1
        print("WRONG", page, "says", found, "and not", [want])
    return wrong


def check():
    book = json.load(open(BOOK))
    wrong = pages(book, False)
    ours = re.search(r'version: "([\d.]+)"', open(os.path.join(ROOT, "package.blood")).read())[1]
    if book["version"] != ours: print("numbers: README.md has those of %s, and this is %s. Measure again with measure/measure.py before a release." % (book["version"], ours))
    print("numbers: %d lines, %d wrong" % (len(lines(book)), wrong))
    return wrong > 0


def computer():
    """What it is, without its name."""
    if sys.platform == "darwin":
        ask = lambda k: subprocess.run(["sysctl", "-n", k], capture_output=True, text=True).stdout.strip()
        return "%s with %d cores and %d GB, macOS %s" % (ask("machdep.cpu.brand_string"), os.cpu_count(), int(ask("hw.memsize")) >> 30, platform.mac_ver()[0])
    return "%s with %d cores, %s" % (platform.machine(), os.cpu_count(), platform.system())


def stop(p):
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()


def first_answers(command):
    """How long a server takes from its start to its first answer, five times. In a process of its own, because this client goes on calling servers that are gone, and then waits for them."""
    from against_spark import free_port, serve
    signal.signal(signal.SIGALRM, signal.SIG_DFL)
    took, keep = [], []
    # The first one also pays for the start of Python's gRPC, and does not count.
    for _ in range(6):
        signal.alarm(90)
        up = serve(command, free_port())
        keep.append(up)
        took.append(up[2] * 1000)
        stop(up[0])
    print(json.dumps(took[1:]), flush=True)
    os._exit(0)


def servers_asked(servers):
    """First answer, one small question, memory, and pandas over many rows: every server alone."""
    from against_spark import FROM_SQL, QUESTIONS, answer, footprint, free_port, serve
    import pandas as pd
    from pyspark.sql import functions as F, types as T
    first = {n: json.loads(subprocess.run([sys.executable, "-W", "ignore", os.path.abspath(__file__), "--first", json.dumps(servers[n])], stdout=subprocess.PIPE, text=True, check=True).stdout) for n in THREE}
    up = {n: serve(servers[n], free_port())[:2] for n in THREE}
    question, memory, pandas = {}, {}, {}
    try:
        for _, s in up.values(): s.sql(FROM_SQL).createOrReplaceTempView("t")
        easy = [q for q in QUESTIONS if all(answer(s, q)[0] == "rows" for _, s in up.values())][:25]
        for n, (p, s) in up.items():
            took = []
            for r in range(6):
                for q in easy:
                    t = time.perf_counter()
                    s.sql(q).collect()
                    if r: took.append((time.perf_counter() - t) * 1000)
            question[n], memory[n] = statistics.median(took), footprint(p)
        # A type as text would be read by some session, also by one whose server is gone.
        upper = F.pandas_udf(lambda x: x.str.upper(), T.StringType())
        for n, (_, s) in up.items():
            took = []
            for _ in range(8):
                t = time.perf_counter()
                s.range(200000).selectExpr("cast(id as string) x").select(upper("x").alias("a")).agg(F.max("a")).collect()
                took.append((time.perf_counter() - t) * 1000)
            pandas[n] = statistics.median(took[1:])
    finally:
        for p, _ in up.values(): stop(p)
    return {"first": {n: statistics.median(v) for n, v in first.items()}, "question": question, "memory": memory, "pandas": pandas}


def suite(servers, folder):
    """The fixed suite with ferrorod and with Spark's JVM, one after the other, and the picture of it."""
    tests = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", os.path.join(HERE, "suite")]
    # Spark leaves a metastore where it is started.
    inside = "cd %s && " % shlex.quote(folder)
    classic = servers["classic"] if isinstance(servers["classic"], list) else shlex.split(servers["classic"])
    done = subprocess.run([sys.executable, os.path.join(ROOT, "tools", "picture.py"), "--to", folder,
                           "ferrorod run pytest tests", inside + shlex.join([os.path.join(ROOT, "build", "ferrorod"), "run", *tests]),
                           "pytest tests        # the same tests, Spark 4.0 with its JVM", inside + shlex.join(classic + tests[1:])], capture_output=True, text=True)
    if done.returncode: sys.exit("the suite failed:\n" + done.stderr[-3000:])
    took, passed = re.findall(r"([\d.]+) s from start to end", done.stdout), re.findall(r"(\d+) passed", done.stdout)
    if len(took) != 2 or len(set(passed)) != 1: sys.exit("the suite did not say what it did:\n" + done.stdout[-3000:])
    return {"tests": int(passed[0]), "ours": float(took[0]), "spark": float(took[1])}


def said(*command):
    """What a check prints. It must have passed."""
    done = subprocess.run([sys.executable, *command], capture_output=True, text=True, cwd=ROOT)
    if done.returncode: sys.exit("%s failed:\n%s%s" % (" ".join(command), done.stdout[-3000:], done.stderr[-2000:]))
    return done.stdout


def documentation(servers_file):
    text = said("tests/doctests.py", servers_file)
    out = {"of": int(re.search(r"(\d+) documented", text)[1])}
    for n in THREE:
        m = re.search(r"%s +(\d+) complete.*?(\d+) different" % n, text)
        out[n] = {"complete": int(m[1]), "different": int(m[2])}
    return out


def recorded(folder):
    """How many recorded answers of Spark the checks compare. One that differs makes them fail."""
    ours = os.path.join(folder, "ours.json")
    json.dump({"ours": ["sh", "-c", "exec %s/build/ferrorod $PORT" % shlex.quote(ROOT)]}, open(ours, "w"))
    os.environ["FERROROD_CORES"] = "10"  # As the Spark that answered.
    many = 0
    for name, *more in RECORDED:
        last = said("tests/%s.py" % name, ours, *more).strip().split("\n")[-1]
        many += int(re.search(r"(\d+) (?:programs|steps|questions)", last)[1])
    del os.environ["FERROROD_CORES"]
    return many


def main(args):
    if args == ["--check"]: return check()
    if args[:1] == ["--first"]:
        sys.path.insert(0, os.path.join(ROOT, "tests"))
        first_answers(json.loads(args[1]))
    if not args or args[0].startswith("-") or set(args[1:]) - {"--write", "--anyway"} or len(args) > 2: sys.exit(__doc__)
    servers_file, write = os.path.abspath(args[0]), "--write" in args
    servers = json.load(open(servers_file))
    # So that what is stopped from outside also stops its servers.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
    absent = [n for n in (*THREE, "classic") if n not in servers]
    if absent: sys.exit("servers.json does not name " + ", ".join(absent))
    os.chdir(ROOT)
    version, commit = re.match(r"ferrorod (\S+) \(commit ([^,)]+)", subprocess.run(["build/ferrorod", "--version"], capture_output=True, text=True).stdout + " (commit ?").groups()
    head = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout
    if write and (commit.endswith("+") or not head.startswith(commit)): sys.exit("build/ferrorod is of %s and not of the commit here: run tools/build.sh build/ferrorod --lto full" % commit)
    if write and sys.platform != "darwin": sys.exit("only macOS tells the memory in the way that README.md means")
    busy = os.getloadavg()[0]
    if "--anyway" not in args and busy > os.cpu_count() / 5: sys.exit("the computer is busy (load %.1f): close what works, or try it out with --anyway" % busy)
    sys.path.insert(0, os.path.join(ROOT, "tests"))
    os.environ.update(TZ="UTC", FERROROD_BOOK="/nonexistent", PYSPARK_PYTHON=sys.executable)
    os.environ.pop("FERROROD_SPARK", None)
    with tempfile.TemporaryDirectory() as folder:
        numbers = {}
        for what, step in (("the suite", lambda: {"suite": suite(servers, folder)}), ("first answer, questions, memory, pandas", lambda: servers_asked(servers)),
                           ("the documentation", lambda: {"documentation": documentation(servers_file)}), ("the recorded answers", lambda: {"recorded": recorded(folder)})):
            print("measuring", what, file=sys.stderr, flush=True)
            numbers.update(step())
        book = {"version": version, "commit": commit, "date": datetime.date.today().isoformat(), "computer": computer(), "numbers": numbers}
        print(json.dumps(book, indent=1))
        if not write: return 0
        json.dump(book, open(BOOK, "w"), indent=1)
        for f in ("run-light.svg", "run-dark.svg"): shutil.copy(os.path.join(folder, f), os.path.join(ROOT, "docs", f))
    return pages(book, True) > 0


if __name__ == "__main__":
    ended = main(sys.argv[1:])
    sys.stdout.flush()
    os._exit(int(ended))  # The client would go on calling servers that are gone.
