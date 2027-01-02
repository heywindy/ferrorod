"""Sums, counts, smallest and largest of GROUP BY against the model in spec/Groups.lean, about which the laws are proved. Lean runs the model itself (spec/Referee.lean).
What real Spark 4.0.1 answered is in tests/referee.txt.

usage: referee.py             the model against Spark's answers
       referee.py ours        in a program of ferrorod: its answers against Spark's, and against the model on tables that Spark was not asked about
       referee.py --record    in a program of Spark: writes tests/referee.txt
Without Lean it says what was not looked at. REFEREE_SEEDS=2000:2200 takes other tables.
"""
import os, struct, sys, tempfile
from refusal import is_refusal

HERE = os.path.dirname(os.path.abspath(__file__))
KEPT = os.path.join(HERE, "referee.txt")
MOST = 10**38 - 1
LONG = 2**63 - 1
# What the values are taken from. Their sums depend on the order, or leave the type on the way and come back.
DOUBLES = ["0.1D", "0.2D", "0.3D", "1e16D", "-1e16D", "1D", "-1D", "3e-9D", "0D", "-0.0D", "7e15D", "1e308D", None]
FLOATS = ["0.1F", "0.7F", "16777216F", "-16777216F", "1e30F", "-1e30F", "-0.0F", None]
LONGS = [LONG, LONG - 7, 7, 1, -1, -7, -LONG, None]
LARGE = [MOST, -MOST, 6 * 10**37, -6 * 10**37, 5 * 10**37, -9 * 10**37, 1, -1, 7, None]
SMALL = [999999999999, -999999999999, 1, -1, 12345, None]  # of DECIMAL(12, 2), by units
ZEROS = ["0D", "-0.0D", None]

P = 2147483647


def dice(i, seed, which):
    return (i * i * 7919 + i * 104729 + seed * 15485863 + which * 32452843) % P * 48271 % P // 128


def dice_sql(seed, which):
    return f"((id * id * 7919 + id * 104729 + {seed * 15485863 + which * 32452843}) % {P} * 48271 % {P} div 128)"


class Table:
    """`rows` rows in `parts` partitions, of which a filter takes some away. The keys come in runs of `run`, so some are on both sides of an edge."""

    def __init__(self, name, seed, rows, parts, run, nan=False):
        self.name, self.seed, self.count, self.parts, self.run, self.nan = name, seed, rows, parts, run, nan
        self.turns = max(1, rows // parts // run)

    def sql(self):
        d, pick = lambda w: dice_sql(self.seed, w), lambda w, of, show: f"element_at(array({','.join('null' if v is None else show(v) for v in of)}), cast({dice_sql(self.seed, w)} % {len(of)} as int) + 1)"
        x = pick(2, DOUBLES, str)
        if self.nan: x = f"if(id div {self.run} % 17 = 3 and {d(7)} % 9 = 0, double('NaN'), {x})"
        return f"""select concat('c', id div {self.run} % {self.turns}, 'k', {d(1)} % 2) k, {x} d, {pick(3, FLOATS, str)} f, {pick(4, LONGS, lambda v: f"{v}L")} n,
            cast({pick(5, LARGE, lambda v: f"'{v}'")} as decimal(38, 0)) m, cast({pick(6, SMALL, lambda v: f"'{v / 100:.2f}'")} as decimal(12, 2)) u, {pick(8, ZEROS, str)} z
            from range(0, {self.count}, 1, {self.parts}) where {d(0)} % 10 < 6"""

    def rows(self):
        """The same rows: partition, key, and d, f, n, m, u, z."""
        pick = lambda i, w, of: of[dice(i, self.seed, w) % len(of)]
        for i in range(self.count):
            if dice(i, self.seed, 0) % 10 >= 6: continue
            d = pick(i, 2, DOUBLES)
            if self.nan and i // self.run % 17 == 3 and dice(i, self.seed, 7) % 9 == 0: d = "nan"
            f = pick(i, 3, FLOATS)
            if f is not None: f = struct.unpack("f", struct.pack("f", float(f[:-1])))[0]
            yield i * self.parts // self.count, f"c{i // self.run % self.turns}k{dice(i, self.seed, 1) % 2}", None if d is None else float(d.rstrip("D")), f, pick(i, 4, LONGS), pick(i, 5, LARGE), pick(i, 6, SMALL), None if (z := pick(i, 8, ZEROS)) is None else float(z[:-1])


def small(seeds): return [Table(f"s{i}", i, 4 * (1 + i % 5), 1 + i % 5, 4) for i in seeds]


BIG = Table("big", 1, 14400, 6, 8, nan=True)
TABLES = [BIG, *small(range(60))]


def bits(x): return "null" if x is None else "9221120237041090560" if x != x else str(struct.unpack("<Q", struct.pack("<d", x))[0])


def told(v):
    if isinstance(v, float): return bits(v)
    if v is None: return "null"
    if isinstance(v, (int, str)): return str(v)
    # A DECIMAL by its units. Arithmetic of Python would round it to 28 digits.
    sign, digits, _ = v.as_tuple()
    return str((-1 if sign else 1) * int("".join(map(str, digits))))


def asked(t):
    """The questions about a table: a name, ANSI or not, and the aggregates. One that can fail is asked alone, so that it does not hide another."""
    if t.name == "big": return [("plain", True, "sum(d), sum(f), sum(u), count(*), count(d)"), ("around", False, "sum(n), sum(m)"), ("best", True, "min(d), max(d), min(f), max(f), min(n), max(n), min(z), max(z)")]
    return [("plain", True, "sum(d), sum(f), sum(u), count(*), count(d)"), ("n", True, "sum(n)"), ("m", True, "sum(m)"), ("around", False, "sum(n), sum(m)"), ("try", True, "try_sum(n)"), ("best", True, "min(d), max(d), min(f), max(f), min(n), max(n), min(z), max(z)")]


def answers(s, tables):
    """A line for each question, or for each key of the large table: what the one answers that runs this program."""
    out = {}
    for t in tables:
        s.sql(t.sql()).createOrReplaceTempView("t")
        for name, ansi, what in asked(t):
            s.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
            for by in ("k", "-"):
                try: rows = sorted([told(v) for v in r] for r in s.sql(f"select {what}, {'k' if by == 'k' else repr('-')} k from t" + (" group by k" if by == "k" else "")).collect())
                except Exception as e:
                    out[f"{t.name} {name} {by}"] = str(e).split("]")[0].lstrip("[").split(".")[0]
                    continue
                if t.name == "big": out |= {f"{t.name} {name} {r[-1]}": " ".join(r[:-1]) for r in rows}
                else: out[f"{t.name} {name} {by}"] = "; ".join(" ".join(r) for r in rows)
    s.conf.unset("spark.sql.ansi.enabled")
    return out


def modelled(tables):
    """The same lines from the model. Lean works out one sum of DOUBLE at a time, so there are four sets of rows: d n m, f, u and z."""
    import spec
    sets = {"d": {}, "f": {}, "u": {}, "z": {}}
    with tempfile.TemporaryDirectory() as own:
        bad = spec.built(own, ["Core", "Groups"])
        if bad: raise SystemExit("WRONG " + bad[0])
        for which, got in sets.items():
            with open(f"{own}/rows", "w") as file:
                for t in tables:
                    for p, k, d, f, n, m, u, z in t.rows():
                        for key in (k, "-"):
                            row = {"d": (bits(d), n, m), "f": (bits(f), None, None), "u": ("null", None, u), "z": (bits(z), None, None)}[which]
                            print(p, f"{t.name}|{key}", *("null" if v is None else v for v in row), file=file)
            r = spec.run(own, "--run", "Referee.lean", f"{own}/rows")
            if r.returncode: raise SystemExit("WRONG " + (r.stdout + r.stderr)[:600])
            got |= {l.split()[0]: l.split()[1:] for l in r.stdout.splitlines()}
    out = {}
    for t in tables:
        keys = sorted({k.split("|")[1] for k in sets["d"] if k.startswith(t.name + "|")} - {"-"})
        for name, ansi, _ in asked(t):
            for by in ("k", "-"):
                rows = []
                for k in keys if by == "k" else ["-"]:
                    none = ["null"] * 5 + ["0", "0"] + ["null"] * 4
                    d, f, u, z = (sets[x].get(f"{t.name}|{k}", none) for x in "dfuz")
                    large = d[3] if by == "k" else d[4]
                    gone = lambda v: "null" if v == "error" else v
                    rows.append({"plain": [d[0], f[0], u[3] if by == "k" else u[4], d[5], d[6]], "n": [d[1]], "m": [large], "around": [d[2], gone(large)], "try": [gone(d[1])], "best": [*d[7:9], *f[7:9], *d[9:11], *z[7:9]]}[name] + [k])
                rows.sort()
                if t.name == "big": out |= {f"{t.name} {name} {r[-1]}": " ".join(r[:-1]) for r in rows}
                else: out[f"{t.name} {name} {by}"] = "error" if any("error" in r for r in rows) else "; ".join(" ".join(r) for r in rows)
    return out


def differing(what, got, want):
    """The model does not say which error it is. A refusal is none."""
    plain = lambda a: "error" if a.isupper() and " " not in a and not is_refusal(a) else a
    loose = any(v == "error" for v in want.values()) or any(v == "error" for v in got.values())
    bad = [k for k in want if (plain(got.get(k, "no answer")) != plain(want[k]) if loose else got.get(k) != want[k])]
    print(f"referee: {what}: {len(want)} answers, {len(bad)} wrong")
    for k in bad[:int(os.environ.get("REFEREE_SHOW", 12))]: print(f"WRONG {k}\n  {got.get(k, 'no answer')[:160]}\n  instead of {want[k][:160]}")
    return len(bad)


def main():
    import spec
    how = sys.argv[1] if len(sys.argv) > 1 else ""
    if how:
        from pyspark.sql import SparkSession
        s = SparkSession.builder.getOrCreate()
    if how == "--record":
        with open(KEPT, "w") as f: f.writelines(f"{k} = {v}\n" for k, v in answers(s, TABLES).items())
        return 0
    spark = dict(l.rstrip("\n").split(" = ") for l in open(KEPT))
    there = bool(spec.lean())
    wrong = 0
    if how == "ours": wrong += differing("ours against Spark", answers(s, TABLES), spark)
    if not there: print("referee: SKIPPED, there is no Lean here. Not looked at: " + ("tables that Spark was not asked about" if how else "the model against Spark"))
    elif how == "ours":
        a, b = map(int, os.environ.get("REFEREE_SEEDS", "1000:1060").split(":"))
        new = small(range(a, b))
        wrong += differing(f"ours against the model, tables {a} to {b}", answers(s, new), modelled(new))
    else: wrong += differing("the model against Spark", modelled(TABLES), spark)
    print(f"referee: {wrong} wrong")
    return 1 if wrong else 0


if __name__ == "__main__": sys.exit(main())
