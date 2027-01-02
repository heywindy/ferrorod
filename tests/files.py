"""In which partitions Spark 4.0.1 reads files, and in which order: the model of spec/Files.lean, run by Lean (spec/FileReferee.lean), against what real
Spark said of its own plan, which is in tests/files.txt.

usage: files.py             the model against Spark
       files.py --record    in a program of a real Spark with ten cores: writes tests/files.txt
Files of one size stand as the folder lists them, which is up to the disk. So there only the sizes are compared, and elsewhere the files as well.
"""
import gzip, os, random, sys, tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
KEPT = os.path.join(HERE, "files.txt")
CORES = 10
SETTINGS = {"most": "maxPartitionBytes", "opening": "openCostInBytes", "least": "minPartitionNum", "limit": "maxPartitionNum"}
USUAL = {"most": 134217728, "opening": 4194304}


def questions():
    """The sizes that are asked for, the settings, and whether the files can be cut."""
    r = random.Random(7)
    yield from (([100], {}, True), ([100] * 3, {}, True), ([10, 20, 30], {}, True), ([0, 5, 0], {}, True), ([100] * 25, {}, True), ([300, 10, 200], {}, False))
    for _ in range(260):
        n, base = r.choice([1, 2, 3, 5, 9, 10, 11, 12, 20, 31, 45]), r.choice([10, 100, 1000, 5000])
        same = r.random() < .3
        sizes = [base if same else r.choice([0, base, r.randrange(base * 2)]) if r.random() < .2 else r.randrange(1, base * 2) for _ in range(n)]
        given = {k: r.choice(of) for k, chance, of in (("opening", .8, [0, 1, 50, 1000, 4000]), ("most", .8, [37, 100, 999, 3000, 20000]), ("least", .3, [1, 2, 7, 30]),
                                                       ("leaf", .25, [1, 3, 20]), ("limit", .25, [1, 2, 5, 13])) if r.random() < chance}
        yield sizes, given, same or r.random() > .15


def planned(frame, names):
    """What the plan of Spark says: for each partition the pieces, as file:begin:length."""
    out = []
    for p in frame._jdf.queryExecution().toRdd().partitions():
        while p.getClass().getSimpleName() != "FilePartition": p = p.inputPartition() if p.getClass().getSimpleName() == "DataSourceRDDPartition" else p.split()
        out.append(",".join(f"{names.index(os.path.basename(f.toPath().toString()))}:{f.start()}:{f.length()}" for f in p.files()))
    return "|".join(out)


def record():
    from pyspark.sql import SparkSession
    s = SparkSession.builder.master(f"local[{CORES}]").getOrCreate()
    for i, (sizes, given, cut) in enumerate(questions()):
        folder = tempfile.mkdtemp()
        names = [f"part-{k:05d}.{'txt' if cut else 'gz'}" for k in range(len(sizes))]
        for name, size in zip(names, sizes):
            with (open if cut else gzip.open)(os.path.join(folder, name), "wb") as f: f.write(b"x" * (size - 1) + b"\n" if size and cut else random.Random(size).randbytes(size).hex().encode() if size else b"")
        real = [os.path.getsize(os.path.join(folder, n)) for n in names]
        named = {"spark.sql.leafNodeDefaultParallelism" if k == "leaf" else f"spark.sql.files.{SETTINGS[k]}": v for k, v in given.items()}
        for k, v in named.items(): s.conf.set(k, str(v))
        try: said = planned(s.read.text(folder), names)
        except Exception as e:
            if "step cannot be 0" not in str(e): raise
            said = "fails"
        for k in named: s.conf.unset(k)
        ways = {**USUAL, **given}
        yield " ".join(map(str, (f"q{i}", ways["most"], ways["opening"], ways.get("least", ways.get("leaf", CORES)), ways.get("limit", "-"), int(not cut), *real))) + " = " + said


def pieces(plan): return [[tuple(map(int, x.split(":"))) for x in p.split(",")] for p in plan.split("|")] if plan else []


def main():
    if "--record" in sys.argv:
        with open(KEPT, "w") as f: f.writelines(l + "\n" for l in record())
        return 0
    import spec
    if not spec.lean(): print("files: SKIPPED, there is no Lean here"); return 0
    asked = dict(l.rstrip("\n").split(" = ") for l in open(KEPT))
    with tempfile.TemporaryDirectory() as own:
        bad = spec.built(own, ["Files"])
        if bad: raise SystemExit("WRONG " + bad[0])
        with open(f"{own}/asked", "w") as f: f.writelines(q + "\n" for q in asked)
        r = spec.run(own, "--run", "FileReferee.lean", f"{own}/asked")
    if r.returncode: raise SystemExit("WRONG " + (r.stdout + r.stderr)[:600])
    said = dict(l.split(" ", 1) for l in r.stdout.splitlines())
    wrong = known = 0
    for q, want in asked.items():
        got = said[q.split(" ")[0]]
        if "fails" in (want, got):
            if want != got: wrong += 1; print(f"WRONG {q}\n  Spark {want}\n  model {got}")
            continue
        want, got = pieces(want), pieces(got)
        sizes = [x[2] for p in want for x in p]
        if len(set(sizes)) == len(sizes): known += 1
        else: want, got = [[x[2] for x in p] for p in want], [[x[2] for x in p] for p in got]
        if want != got: wrong += 1; print(f"WRONG {q}\n  Spark {want}\n  model {got}")
    print(f"files: the model against Spark: {len(asked)} plans, {known} of them without equal sizes, {wrong} wrong")
    return 1 if wrong else 0


if __name__ == "__main__": sys.exit(main())
