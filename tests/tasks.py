"""What a list, a set, and what stands beside them in a GROUP BY depend on besides their own rows: how many other groups a task of Spark meets. The model
in spec/Tasks.lean, about which the laws are proved, is run by Lean (spec/TaskReferee.lean). What real Spark 4.0.1 answered is in tests/tasks.txt.

usage: tasks.py             the model against Spark's answers
       tasks.py ours        in a program of ferrorod: its answers against Spark's, and against the model on tables that Spark was not asked about
       tasks.py --record    in a program of Spark: writes tests/tasks.txt
Without Lean it says what was not looked at. TASKS_SEEDS=2000:2200 takes other tables, TASKS_SHOW=s7 shows what a table answers.
"""
import hashlib, os, sys, tempfile
from referee import bits, dice, dice_sql, told

HERE = os.path.dirname(os.path.abspath(__file__))
KEPT = os.path.join(HERE, "tasks.txt")
ASKED = ["collect_list(v)", "collect_set(v)", "first(v)", "last(v)", "max_by(v, o)", "sum(x)", "stddev(x)", "listagg(cast(v as string), ',')"]
DOUBLES = ["0.1D", "0.2D", "0.3D", "1e16D", "-1e16D", "1D", "-1D", "3e-9D", "7e15D", None]
LIMIT, MAP, PARTS, ADAPTIVE = "spark.sql.objectHashAggregate.sortBased.fallbackThreshold", "spark.sql.execution.useObjectHashAggregateExec", "spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled"
M = (1 << 32) - 1


def mixed(h, w):
    turn = lambda x, n: (x << n | x >> 32 - n) & M
    return (turn(h ^ turn(w * 0xcc9e2d51 & M, 15) * 0x1b873593 & M, 13) * 5 + 0xe6546b64) & M


def hashed(v, h):
    """Spark's hash of a value that goes on from `h`. NULL leaves it as it is."""
    if v is None: return h
    if isinstance(v, str):
        b = v.encode(); n = len(b); words = [int.from_bytes(b[i:i + 4], "little") for i in range(0, n - n % 4, 4)] + [x - 256 & M if x > 127 else x for x in b[n - n % 4:]]
    else:
        b = int(bits(v)) if isinstance(v, float) else v; n = 8; words = [b & M, b >> 32 & M]
    for w in words: h = mixed(h, w)
    h ^= n; h ^= h >> 16; h = h * 0x85ebca6b & M; h ^= h >> 13; h = h * 0xc2b2ae35 & M
    return h ^ h >> 16


class Table:
    """Up to five partitions, each with groups of its own range. `limit`: after how many groups Spark sorts, None for at once."""

    def __init__(self, seed, large=False):
        self.name = f"s{seed}"; self.seed = seed
        at = lambda which, of: of[dice(which, seed, 9) % len(of)]
        self.limit = 128 if large else at(1, [128, 1, 2, 5, 5, 9, None])
        self.kind = at(2, ["long", "long", "text", "double", "two"])
        self.nulls = at(3, [0, 5, 11])
        self.shuffle, self.adaptive = at(4, [(200, True), (1, True), (7, True), (1, False), (5, False), (200, False)])
        groups = at(5, [126, 127, 128, 129, 140, 200] if large else [3, 5, 6, 9, 30])
        self.parts = []
        for p in range(at(6, [1, 2, 3, 4, 5])):
            own = 1 + dice(10 + p, seed, 9) % groups
            if large and p == 0: own = groups
            self.parts.append((dice(20 + p, seed, 9) % (groups - own + 1), own, at(30 + p, [0, 5, 128, 129, 300, 600] if large else [0, 1, 5, 20, 60])))

    def setup(self): return {LIMIT: self.limit or 128, MAP: str(self.limit is not None).lower(), PARTS: self.shuffle, ADAPTIVE: str(self.adaptive).lower()}

    def sql(self):
        one = []
        for p, (base, own, rows) in enumerate(self.parts):
            d = lambda w: dice_sql(self.seed * 10 + p, w)
            one.append(f"""select if({self.nulls} > 0 and {d(1)} % {self.nulls or 1} = 0, null, {base} + {d(0)} % {own}) g, {d(2)} % 3 o,
                if({d(3)} % 9 = 0, null, if({d(3)} % 4 = 0, ({d(4)} % 3 - 1) * 4294967296 + {d(5)} % 40, {d(5)} % 3000)) v, element_at(array({','.join(x or 'null' for x in DOUBLES)}), cast({d(6)} % {len(DOUBLES)} as int) + 1) x from range(0, {rows}, 1, 1)""")
        return " union all ".join(one)

    def keys(self): return {"long": "g", "text": "concat('k', g)", "double": "g / 8D", "two": "g div 7, g % 7"}[self.kind]

    def key(self, g):
        if self.kind == "two": return (None, None) if g is None else (g // 7, g % 7)
        return (None if g is None else {"long": g, "text": f"k{g}", "double": g / 8}[self.kind],)

    def rows(self):
        for p, (base, own, rows) in enumerate(self.parts):
            for i in range(rows):
                d = lambda w: dice(i, self.seed * 10 + p, w)
                g = None if self.nulls and d(1) % self.nulls == 0 else base + d(0) % own
                v = None if d(3) % 9 == 0 else (d(4) % 3 - 1) * 4294967296 + d(5) % 40 if d(3) % 4 == 0 else d(5) % 3000
                x = DOUBLES[d(6) % len(DOUBLES)]
                yield p, self.key(g), v, None if x is None else float(x[:-1]), d(2) % 3


class Large(Table):
    """Five partitions with more rows than are worked through at once, and 500 groups at the 128 that Spark has if nobody says otherwise. memory.py
    asks for it in memory, rest.py where it rests in files."""

    def __init__(self, seed=6000):
        super().__init__(seed)
        self.name, self.limit, self.kind, self.nulls, self.shuffle, self.adaptive = "large", 128, "long", 5, 200, True
        self.parts = [(50 * p, 300, 3000) for p in range(5)]


def tables(seeds): return [Table(s, large=s % 6 == 5) for s in seeds]


RECORDED = range(240)
ordered = lambda k: [(v is not None, v if v is not None else 0) for v in k]


def lines(name, groups):
    """A line for each aggregate of a table: a digest of what it is for the groups in turn. `groups`: the key, and the aggregates as text."""
    if os.environ.get("TASKS_SHOW") == name: print(name, *groups, sep="\n")
    groups = [g for _, g in sorted(groups, key=lambda g: ordered(g[0]))]
    return {f"{name} {a.split('(')[0]}": f"{len(groups)} {hashlib.md5(chr(10).join(g[i] for g in groups).encode()).hexdigest()[:10]}" for i, a in enumerate(ASKED)}


def recorded(name=""):
    """What Spark answered, for all tables or for one."""
    return {k: v for k, v in (l.rstrip("\n").split(" = ") for l in open(KEPT)) if k.startswith(name + " " if name else "")}


def answers(s, tables, keep=lambda d: d):
    """`keep`: what is done with each table before it is asked."""
    out = {}
    for t in tables:
        for k, v in t.setup().items(): s.conf.set(k, v)
        keep(s.sql(t.sql())).createOrReplaceTempView("t")
        keys = t.keys(); n = len(t.key(None))
        got = s.sql(f"select {keys}, {', '.join(ASKED)} from t group by {keys}").collect()
        out |= lines(t.name, [(tuple(r)[:n], [",".join(map(str, v)) if isinstance(v, list) else (v or "") if i == 7 else told(v) for i, v in enumerate(tuple(r)[n:])]) for r in got])
    for k in (LIMIT, MAP, PARTS, ADAPTIVE): s.conf.unset(k)
    return out


def modelled(tables):
    import spec
    got, keys = {}, {}
    with tempfile.TemporaryDirectory() as own:
        bad = spec.built(own, ["Core", "Groups", "Tasks"])
        if bad: raise SystemExit("WRONG " + bad[0])
        with open(f"{own}/rows", "w") as file:
            for t in tables:
                rows = list(t.rows())
                keys[t.name] = line = [t.key(None)] + sorted({r[1] for r in rows} - {t.key(None)}, key=ordered)
                place = {k: i for i, k in enumerate(line)}
                home = {}
                for k in line:
                    h = 42
                    for v in k: h = hashed(v, h)
                    home[k] = (h - (1 << 32) if h >= 1 << 31 else h) % t.shuffle
                print("table", t.name, t.limit or "-", int(t.kind in ("long", "double")), 0 if t.adaptive else t.shuffle, file=file)
                for p, k, v, x, o in rows: print(p, place[k], home[k], "null" if v is None else v, bits(x), o, file=file)
        r = spec.run(own, "--run", "TaskReferee.lean", f"{own}/rows")
        if r.returncode: raise SystemExit("WRONG " + (r.stdout + r.stderr)[:600])
        for l in r.stdout.splitlines(): name, k, *all = l.split(" "); got.setdefault(name, []).append((keys[name][int(k)], all + all[:1]))
    out = {}
    for t in tables: out |= lines(t.name, got.get(t.name, []))
    return out


def differing(what, got, want):
    bad = [k for k in want if got.get(k) != want[k]]
    print(f"tasks: {what}: {len(want)} answers, {len(bad)} wrong")
    for k in bad[:12]: print(f"WRONG {k}: {got.get(k)} instead of {want[k]}")
    return len(bad)


def main():
    import spec
    how = sys.argv[1] if len(sys.argv) > 1 else ""
    if how:
        from pyspark.sql import SparkSession
        s = SparkSession.builder.getOrCreate()
    if how == "--record":
        with open(KEPT, "w") as f: f.writelines(f"{k} = {v}\n" for k, v in answers(s, tables(RECORDED) + [Large()]).items())
        return 0
    spark = recorded()
    wrong = 0
    if how == "ours": wrong += differing("ours against Spark", answers(s, tables(RECORDED) + [Large()]), spark)
    if not spec.lean(): print("tasks: SKIPPED, there is no Lean here. Not looked at: " + ("tables that Spark was not asked about" if how else "the model against Spark"))
    elif how == "ours":
        new = tables(range(*map(int, os.environ.get("TASKS_SEEDS", "1000:1060").split(":"))))
        wrong += differing("ours against the model", answers(s, new), modelled(new))
    else: wrong += differing("the model against Spark", modelled(tables(RECORDED) + [Large()]), spark)
    print(f"tasks: {wrong} wrong")
    return 1 if wrong else 0


if __name__ == "__main__": sys.exit(main())
