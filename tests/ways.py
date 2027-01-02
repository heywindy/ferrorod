"""Numbers at which another way of computing begins. Each stands in src/engine/ways.blood (or by its name in the Python files), where
FERROROD_PATHS moves it, and in docs/paths.md, where people look for it. A number that goes around this is found here.

usage: ways.py   Fails when a size is compared with a number that is neither moved nor explained in OTHERS.
"""
import glob, os, re, sys

os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
bad = []
read = lambda f: open(f, encoding="utf-8").read()

# The numbers with a name, and their rows in the docs.
docs, ways = read("docs/paths.md"), read("src/engine/ways.blood")
named = {n: int(v) for n, v in re.findall(r"^const ([A-Z_]+): u64 = (\d+)$", ways, re.M) if n != "NEVER"}
for f in ("python/worker.py", "python/beside.py"):
    t = read(f)
    if "FERROROD_PATHS" not in t: bad.append(f"{f} does not look at FERROROD_PATHS")
    for names, values in re.findall(r"^((?:[A-Z_]+, )*[A-Z_]+) = ((?:[\d.]+, )*[\d.]+)$", t, re.M):
        named |= {n: float(v) if "." in v else int(v) for n, v in zip(names.split(", "), values.split(", ")) if n not in ("REST", "PROTOCOL")}
    named |= {n: int(v) for n, v in re.findall(r"^([A-Z_]+) = \{'large'.*, (\d+)\)$", t, re.M)}
ours = "".join(read(f) for f in glob.glob("src/**/*.blood", recursive=True) if not f.endswith("ways.blood"))
for n, v in named.items():
    row = next((l for l in docs.split("\n") if f"`{n}`" in l), None)
    if row is None: bad.append(f"{n} has no row in docs/paths.md")
    elif f"{v:,}" not in row: bad.append(f"docs/paths.md does not say that {n} is {v:,}")
    if f"const {n}:" in ways and not re.search(rf"\b{n}\b", ours): bad.append(f"nobody asks for {n}")

# What is compared with a number and is no other way: a limit, a form in a file, or a rule of Spark. `file: part of the line`, and the reason.
OTHERS = {
    "beside.py: 0 <= n < 2147483648": "the numbers of an INT, a limit of Spark", "beside.py: n > 127": "a form of the protocol",
    "effect.blood: size < 65536 && size < text.len() * 8": "a table for the names of functions in a text",
    "effect.blood: n >= 65": "a letter",
    "ties.blood: t.count <= WEIGHED": "above it the bytes that a partition sends are counted higher, never lower, and that says unknown sooner",
    "plan.blood: part.len < 16": "too short to be a plan",
    "protocol.blood: left >= 128": "a form of the protocol",
    "many.blood: PAIRS_AT_MOST": "a limit",
    "room.blood: left > WORK": "memory, see `Memory.way`",
    "plan.blood: at < 4096": "how far the start of a plan is looked for; without it the plan is written out and compared",
    "catalog.blood: CHANGES_KEPT": "a limit: who has not heard of older changes looks at all tables",
    "session.blood: ERRORS_KEPT": "a limit",
    "roundsplan.blood: n >= 2": "a setting",
    "serve.blood: LARGEST_PLAN": "a limit",
    "shared.blood: LARGEST_PLAN": "a limit",
    "session.blood: len() > 19": "a text",
    "session.blood: len() > 11": "a text",
    "stats.blood: >= 50000": "the buffers of approxQuantile in Spark",
    "stats.blood: > 500": "a limit of Spark",
    "optimize.blood: INDEXED": "columns with statistics in Delta",
    "compact.blood: INDEXED": "columns with statistics in Delta",
    "compact.blood: LARGE": "the size of a file for OPTIMIZE",
    "disk.blood: ONE_BLOCK": "refused",
    "listed.blood: PLANS_KEPT": "a setting of Spark: how many plans its server keeps",
    "disk.blood: 65536": "how much of the end of a file is read first",
    "disk.blood: size <= TO_OPEN": "a rule of Spark: what it counts for opening a file",
    "eval.blood: OLD_DAYS_END": "days that two calendars write in two ways",
    "disk.blood: POUR": "how much of a file is copied at once",
    "files.blood: two_signs": "a digit",
    "files.blood: t.len() > 10": "a text",
    "files.blood: 2147483647": "INT or BIGINT",
    "parquet.blood: n >= 60": "a form in the file", "strips.blood: n >= 60": "a form in the file", "strips.blood: n <= 64": "a form in the file",
    "strips.blood: width > 32": "a form in the file",
    "parquet.blood: n < 12": "a form in the file", "parquet.blood: n < 15": "a form in the file",
    "parquet.blood: precision": "a form in the file",
    "rest.blood: LEAST_LOT": "wide rows; `lot` comes first",
    "rest.blood: SHARES": "how many files are written at once",
    "apart.blood: LEAST": "memory, see `Memory.way`", "parts.blood: LEAST": "memory, see `Memory.way`",
    "apart.blood: AT_ONCE": "memory, see `Memory.way`",
    "parts.blood: MOST_PARTS": "memory, see `Memory.way`",
    "room.blood: SMALL_STEP": "whether the limit of memory is asked", "run.blood: SMALL_STEP": "whether the limit of memory is asked",
    "pile.blood: PARTS_ROOM": "memory, see `Memory.left`",
    "cells.blood: > 256": "part of SAMPLED",
    "eval.blood: PATTERNS": "how many patterns are remembered",
    "eval.blood: 2147483647": "INT", "run.blood: 32768": "a limit of Spark",
    "groups.blood: > 10000": "a limit of Spark",
    "many.blood: met.count < 1024": "the sample for the order of the joins",
    "nested.blood: 4294967296": "text of 4 GB in one column", "aggregate.blood: 2147483648": "the room of a sum in halves", "pieces.blood: 2147483648": "the room of a sum in halves",
    "meet.blood: 4294967295": "a limit",
    "python.blood: FUNCTION": "a text",
    "run.blood: > 1000000000": "a limit",
    "units.blood: precision > 18": "a DECIMAL that is no longer one number",
    "value.blood: 9223372036854775808": "BIGINT",
    "sets.blood: marks.len() <= 16": "two ways to sort, compared in a test beside it",
    "sets.blood: 2147483648": "a hash", "sets.blood: 2147483647": "a hash", "sets.blood: precision > 18": "a form of Spark",
    "folds.blood: > SURE_SET": "the rule of Spark for the table of a set: above it its size depends on the partitions",
    "run.blood: count > LINES": "above it nobody writes down a second order of the rows", "run.blood: r.count > LINES": "the same", "many.blood: met.count > LINES": "the same",
    "stack.blood: LINES": "the same, for windows", "run.blood: input.count <= LINES": "the same",
    "failing.blood: MOST_PAIRS": "a limit: above it `luck-unknown` is told", "looked.blood: MOST_ROWS_AROUND": "a limit: above it `luck-unknown` is told", "looked.blood: SHOWN_LETTERS": "how much of a text a line of the report shows",
    "unfold.blood: MOST_VIEWS": "a limit: views that read one another without an end",
    "ties.blood: MOST_MOVED": "above it Spark may sort in several goes", "ties.blood: k <= NUMBERED": "a setting of Spark, `spark.sql.optimizer.windowGroupLimitThreshold`", "exchange.blood: 8589934592": "a size in the settings that is too large to multiply",
    "ties.blood: precision": "a DECIMAL that is no longer one number",
    "cells.blood: k < FIRST_ROWS": "asked beside `as_large`", "chance.blood: precision <= 18": "what Spark takes a row for",
    "order.blood: f.size * 3 + 65536 > TO_OPEN": "a rule of Spark: what it counts for opening a file",
    "zeros.blood: f.size >= GROUP": "a setting of Spark: a larger file is read in more than one piece",
    "order.blood: name.len() > 28": "the length of the name of a file that we wrote",
    "disk.blood: f.size > NAME_ROOM": "the end of a file of Parquet, where it says who wrote it", "disk.blood: data.len() > NAME_ROOM": "the same", "chance.blood: t.count > SENDERS": "at most so many files of one table",
    "chance.blood: size <= TO_OPEN": "a setting of Spark: a file up to it is read in one piece",
    "chance.blood: n > 1000000": "a limit", "chance.blood: t.at >= 624": "a generator of numbers",
}
size = re.compile(r"(?:\bb - a|\b(?:count|n|k|at|many|rows|size|width|bytes|written|columns|total|more|left|most|others|precision|len)|\.held\(\)|\.len\(\))(?: [-+*/] \w+)* (?:<|>|<=|>=) (?:[0-9]{2,}|[A-Z][A-Z_]{2,})\b")
used = set()
for f in sorted(glob.glob("src/engine/*.blood") + glob.glob("src/files/*.blood") + glob.glob("src/connect/*.blood") + ["src/functions/chance.blood", "src/functions/sets.blood"]):
    name = os.path.basename(f)
    if name in ("ways.blood", "worker.blood", "beside.blood", "errors_of_spark.blood") or name.endswith("tests.blood"): continue
    for i, line in enumerate(read(f).split("\n"), 1):
        if line.strip().startswith(("//", "assert")): continue
        if "Tasks.width()" in line and name not in ("cells.blood", "pieces.blood", "pile.blood"): bad.append(f"{f}:{i} divides rows by the cores: {line.strip()[:120]}")
        if not size.search(line): continue
        why = [k for k in OTHERS if k.split(": ", 1)[0] == name and k.split(": ", 1)[1] in line]
        used |= set(why)
        if not why: bad.append(f"{f}:{i} compares a size with a number: {line.strip()[max(0, size.search(line).start() - 60):][:160]}")
for f in ("python/worker.py", "python/beside.py"):
    for i, line in enumerate(read(f).split("\n"), 1):
        if re.search(r"(?:\bn|num_rows|rows|ByteSize\(\)|\)) (?:<|>|<=|>=) \d{2,}\b", line) and "2**" not in line and "len(PURE)" not in line and "len(THAWED)" not in line and "THAWED" not in line and "len(told)" not in line:
            why = [k for k in OTHERS if k.split(": ", 1)[0] == os.path.basename(f) and k.split(": ", 1)[1] in line]
            used |= set(why)
            if not why: bad.append(f"{f}:{i} compares a size with a number: {line.strip()[:160]}")
bad += [f"no longer needed in OTHERS: {k}" for k in OTHERS if k not in used]

for b in bad: print("WRONG", b)
print(f"ways: {len(named)} numbers that choose a way, {len(OTHERS)} that do not, {len(bad)} wrong")
sys.exit(1 if bad else 0)
