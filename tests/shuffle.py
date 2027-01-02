"""The report of open orders and the shuffle of them, each held against the other: FERROROD_TIES and FERROROD_SHUFFLE, see docs/ties.md.

  python tests/shuffle.py build/ferrorod [-v]       the questions in tests/shuffle.txt
  python tests/shuffle.py build/ferrorod --all      all that were recorded from Spark, which takes ten minutes
  python tests/shuffle.py build/ferrorod --choose   writes tests/shuffle.txt: of each set the first question for each operation and rule that the
                                                    report tells, and 25 by chance of those that it does not tell

Each question is asked once with the report, and then with other orders. The law: an answer that changes was reported. What was not reported is
the same with every seed. And the same seed gives the same answer."""
import collections, hashlib, json, os, subprocess, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE)
CHOSEN = os.path.join(HERE, "shuffle.txt")
# Which questions: the module, and the master with the number of partitions.
SETS = [("nested", "local[1]", 1), ("nested", "local[10]", 200), ("marks", "local[10]", 200), ("ties", "local[10]", 200)]


def questions(s, which, master, folder):
    if which == "nested":
        import nested
        for name, q, _ in nested.questions(s, master == "local[1]"): yield name, lambda: s.sql(q).collect()
    elif which == "marks":
        import marks
        for name, q in marks.questions(s, folder): yield name, lambda: s.sql(q).collect()
    else:
        import ties
        yield from ties.questions(s)


def ask(which, master, parts):
    from pyspark.sql import SparkSession
    from refusal import is_refusal
    s = SparkSession.builder.master(master).config("spark.sql.shuffle.partitions", parts).getOrCreate()
    s.conf.set("spark.sql.shuffle.partitions", str(parts))
    only = json.loads(os.environ["SHUFFLE_ONLY"]) if "SHUFFLE_ONLY" in os.environ else None
    report, at = os.environ.get("FERROROD_TIES"), 0
    with tempfile.TemporaryDirectory() as folder:
        for name, q in questions(s, which, master, folder):
            if only is not None and name not in only: continue
            if report and os.path.exists(report): at = os.path.getsize(report)
            try: said = hashlib.md5(repr([str(r) for r in q()]).encode()).hexdigest()[:10]
            except Exception as e: said = "refused" if is_refusal(str(e)) else "error"
            told = []
            if report and os.path.exists(report):
                with open(report) as f: f.seek(at); told = [json.loads(l) for l in f]
            print(json.dumps([name, said, [[t["level"], t.get("kind", ""), t.get("rule", "")] for t in told]]))


def run(binary, one, **env):
    which, master, parts = one
    clean = {k: v for k, v in os.environ.items() if not k.startswith("FERROROD_TIES") and k != "FERROROD_SHUFFLE"}
    r = subprocess.run([binary, "run", sys.executable, "-W", "ignore", __file__, "--ask", which, master, str(parts)], env={**clean, **env}, capture_output=True, text=True)
    rows = [json.loads(l) for l in r.stdout.splitlines() if l.startswith("[")]
    if r.returncode or not rows: sys.exit(f"WRONG {one} {env}: {r.stderr[-1500:]}")
    names = collections.Counter(n for n, _, _ in rows)
    assert max(names.values()) == 1, f"asked twice: {names.most_common(3)}"
    return {n: (said, told) for n, said, told in rows}


def choose(binary):
    lines = []
    for one in SETS:
        with tempfile.TemporaryDirectory() as d: first = run(binary, one, FERROROD_TIES=os.path.join(d, "told.jsonl"))
        seen, mine = set(), []
        for n, (said, told) in first.items():
            what = {tuple(t) for t in told} | ({("refused",)} if said == "refused" else set())
            if what - seen: seen |= what; mine.append(n)
        silent = sorted((n for n, (said, told) in first.items() if not told and said != "refused"), key=lambda n: hashlib.md5(n.encode()).hexdigest())
        lines += [f"{one[0]} {one[1]} {one[2]}\t{n}\n" for n in mine + silent[:25]]
        print(f"shuffle: {one}: {len(mine)} for {len(seen)} operations and rules, {len(silent[:25])} of {len(silent)} that are not told")
    with open(CHOSEN, "w") as f: f.writelines(lines)


def main():
    if sys.argv[1] == "--ask": return ask(sys.argv[2], sys.argv[3], sys.argv[4])
    binary, wrong, all = os.path.abspath(sys.argv[1]), 0, "--all" in sys.argv
    if "--choose" in sys.argv: return choose(binary)
    seeds = ["1", "2", "3"] if all else ["1", "2"]
    for one in SETS:
        with open(CHOSEN) as f: only = [n for how, n in (l.rstrip("\n").split("\t") for l in f) if how == f"{one[0]} {one[1]} {one[2]}"]
        few = {} if all else {"SHUFFLE_ONLY": json.dumps(only)}
        with tempfile.TemporaryDirectory() as d: first = run(binary, one, FERROROD_TIES=os.path.join(d, "told.jsonl"), **few)
        if not all and set(first) != set(only): wrong += 1; print(f"WRONG {one}: {len(first)} questions of {len(only)} are there")
        runs = [run(binary, one, FERROROD_SHUFFLE=n, **few) for n in seeds]
        # Who is refused was told too, and a seed answers it.
        told = {n for n, (said, t) in first.items() if said == "refused" or any(level != "tie" for level, *_ in t)}
        unknown = {n for n, (_, t) in first.items() if any(level == "not checked" for level, *_ in t)}
        moved = {n for n in first for r in runs if r[n][0] != first[n][0]}
        for n in first:
            if n in moved and n not in told: wrong += 1; print(f"WRONG {one} {n}: changes with a seed and was not reported: {[first[n][0]] + [r[n][0] for r in runs]}")
        if one == SETS[0]:
            again = run(binary, one, FERROROD_SHUFFLE=seeds[0], **few)
            for n in first:
                if runs[0][n][0] != again[n][0]: wrong += 1; print(f"WRONG {one} {n}: one seed, two answers")
        if "-v" in sys.argv: print(*[f"told, and the same with every seed: {n} {first[n]}" for n in first if n in told and n not in moved], sep="\n")
        print(f"shuffle: {one[0]} with {one[1]} and {one[2]}: {len(first)} questions, {len(told)} reported, {len(moved)} changed with {len(seeds)} seeds, {len(unknown)} not checked", flush=True)
    print(f"shuffle: {wrong} wrong"); return 1 if wrong else 0


if __name__ == "__main__": sys.exit(main())
