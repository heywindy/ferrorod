"""The order of equal rows and of groups against the model in spec/Lines.lean, whose laws are in spec/Order.lean. It is asked what tests/ties.py asks,
and has to answer what Spark 4.0.1 answered (tests/spark_ties.json). Keys, hashes and aggregates are worked out here, so nothing of ferrorod is looked at.

usage: lines.py [-v]     Without Lean it says that nothing was looked at.
"""
import functools, hashlib, json, os, re, struct, subprocess, sys, tempfile
import spec, ties

HERE = os.path.dirname(os.path.abspath(__file__))
CORES, MASK, NO_TABLE, NO_PLACE = 10, 2**64 - 1, 1000000000, 999999999
# Windows over rows that were moved before, joins and the settings come after these, and are not in the model.
NOT_MODELLED, ASKED = "windows over", 1071
TOKEN = re.compile(r"\s*(\d+(?:\.\d+)?D?|'[^']*'|\w+|<>|[-+*/%=<>(),])")


# The few expressions of these questions.
def parsed(text):
    """A function of a row."""
    words = TOKEN.findall(text); at = [0]
    def peek(): return words[at[0]].lower() if at[0] < len(words) else ""
    def take(): at[0] += 1; return words[at[0] - 1]
    def both(f): return lambda a, b: lambda r: None if (x := a(r)) is None or (y := b(r)) is None else f(x, y)
    LEVELS = [{"=": both(lambda x, y: x == y), "<>": both(lambda x, y: x != y), ">": both(lambda x, y: x > y)}, {"+": both(lambda x, y: x + y)},
              {"*": both(lambda x, y: x * y), "/": both(lambda x, y: x / y), "%": both(lambda x, y: x % y)}]
    def level(n):
        if n == len(LEVELS): return atom()
        left = level(n + 1)
        while peek() in LEVELS[n]: left = LEVELS[n][take()](left, level(n + 1))
        if n == 0 and peek() == "is":
            take(); no = peek() == "not"
            if no: take()
            take(); of = left; return lambda r: (of(r) is None) != no
        return left
    def atom():
        w = take()
        if w == "(": e = level(0); take(); return e
        if w[0] == "'": return lambda r: w[1:-1]
        if w[0].isdigit(): v = float(w[:-1]) if w[-1] == "D" else int(w); return lambda r: v
        if w == "null": return lambda r: None
        if peek() != "(": return lambda r: r[w]
        take(); args = [level(0)]
        if w == "cast": at[0] = len(words); return args[0]
        while peek() == ",": take(); args.append(level(0))
        take()
        if w == "if": return lambda r: args[1](r) if args[0](r) else args[2](r)
        if w == "upper": return lambda r: None if args[0](r) is None else args[0](r).upper()
        assert w == "concat", text
        return lambda r: None if None in (v := [a(r) for a in args]) else "".join(str(x).lower() if isinstance(x, bool) else str(x) for x in v)
    return level(0)


def split(text):
    """What stands between the commas that are in no bracket."""
    out, deep = [""], 0
    for c in text:
        deep += (c == "(") - (c == ")")
        if c == "," and not deep: out.append("")
        else: out[-1] += c
    return [x.strip() for x in out]


# The hashes of Spark: one says to which part a key goes, the other where it stands in the small table.
def mixed(h, k):
    k = k * 0xCC9E2D51 & 0xFFFFFFFF; k = (k << 15 | k >> 17) & 0xFFFFFFFF; h ^= k * 0x1B873593 & 0xFFFFFFFF
    return ((h << 13 | h >> 19) & 0xFFFFFFFF) * 5 + 0xE6546B64 & 0xFFFFFFFF


def murmur(values):
    h = 42
    for v in values:
        if v is None: continue
        if isinstance(v, str):
            b = v.encode(); whole = len(b) // 4 * 4; n = len(b)
            words = [*struct.unpack("<%dI" % (whole // 4), b[:whole]), *((x - 256 if x > 127 else x) & 0xFFFFFFFF for x in b[whole:])]
        elif isinstance(v, bool): words, n = [int(v)], 4
        else: x = struct.unpack("<Q", struct.pack("<d", v + 0.0))[0] if isinstance(v, float) else v & MASK; words, n = [x & 0xFFFFFFFF, x >> 32], 8
        for w in words: h = mixed(h, w)
        h ^= n
        for shift, by in ((16, 0x85EBCA6B), (13, 0xC2B2AE35), (16, 1)): h = (h ^ h >> shift) * by & 0xFFFFFFFF
    return h - 2**32 if h > 2**31 - 1 else h


def small(values):
    h = 0
    for v in values:
        if v is None: return NO_PLACE
        if isinstance(v, str):
            own = 0
            for x in v.encode(): own = (own ^ 0x9E3779B9) + ((x - 256 if x > 127 else x) & 0xFFFFFFFF) + (own << 6) + (own >> 2) & 0xFFFFFFFF
            own = (own - 2**32 if own > 2**31 - 1 else own) & MASK
        else: own = struct.unpack("<Q", struct.pack("<d", v + 0.0))[0] if isinstance(v, float) else int(v) & MASK
        h = (h ^ 0xFFFFFFFF9E3779B9) + own + (h << 6) + (h >> 2) & MASK
    return h % 131072


class Model:
    """Lean, which runs spec/Lines.lean."""

    def __init__(self, own): self.p = subprocess.Popen([spec.lean(), "--run", "Lines.lean"], cwd=spec.SPEC, env={**os.environ, "LEAN_PATH": own}, stdin=-1, stdout=-1, text=True); self.parts = 200

    def ask(self, name, first, sizes, *columns):
        print(name, *first, ";", *sizes, *(x for c in columns for x in (";", *c)), file=self.p.stdin, flush=True); return [int(x) for x in self.p.stdout.readline().split()]


def ranks(values):
    values = [tuple(v) if isinstance(v, list) else v for v in values]
    line = {v: i + 1 for i, v in enumerate(sorted({v for v in values if v is not None}, key=lambda v: v.encode() if isinstance(v, str) else v))}
    return [line.get(v, 0) for v in values]


def rank_by(rows, terms):
    """A number for each row that says where its keys belong. `terms`: expression, downwards, NULL first."""
    out = []
    for e, down, first in terms:
        own = ranks([e(r) for r in rows]); far = len(rows) + 1
        out.append([(0 if first else 2 * far) if x == 0 else far - x if down else x for x in own])
    return ranks(list(zip(*out))) if out else [0] * len(rows)


def order_terms(text):
    out = []
    for t in split(text):
        m = re.fullmatch(r"(.*?)( desc)?(?: nulls (first|last))?", t); out.append((parsed(m[1]), bool(m[2]), m[3] == "first" if m[3] else not m[2]))
    return out


def moved(rows, terms):
    """Which rows are NULL for a sort that goes by one number. With text or several keys nothing is moved."""
    values = [terms[0][0](r) for r in rows]
    return [int(v is None) for v in values] if len(terms) == 1 and not any(isinstance(v, str) for v in values) else [0] * len(rows)


def evenly(n, parts): return [(i + 1) * n // parts - i * n // parts for i in range(parts)]


class Frame:
    def __init__(self, s, rows, sizes, local=False, terms=None, skip=0, take=None, cols=None, below=None): self.__dict__.update(below=below, s=s, rows=rows, sizes=sizes, local=local, terms=terms, skip=skip, count=take, cols=cols or (list(rows[0]) if rows else []))
    def but(self, **how): return Frame(**{**dict(s=self.s, rows=self.rows, sizes=self.sizes, local=self.local, terms=self.terms, skip=self.skip, take=self.count, cols=self.cols, below=self.below), **how})
    def made(self, rows, kept=None):
        """Other rows in the same partitions, or those that are `kept`. Rows of the client are spread over the cores when the query runs."""
        if kept is None: return Frame(self.s, rows, self.sizes, self.local)
        if self.local: return Frame(self.s, rows, evenly(len(rows), min(CORES, len(rows)) or 1), True, cols=self.cols)
        at, sizes = iter(kept), []
        for n in self.sizes: sizes.append(sum(next(at) for _ in range(n)))
        return Frame(self.s, rows, sizes, cols=self.cols)
    def selectExpr(self, *items): named = [re.fullmatch(r"(.*?)(?: (\w+))?", i).groups() for i in items]; es = [(n or t, parsed(t)) for t, n in named]; return self.made([{n: e(r) for n, e in es} for r in self.rows])
    def where(self, text): e = parsed(text); kept = [bool(e(r)) for r in self.rows]; return self.made([r for r, k in zip(self.rows, kept) if k], kept)
    def createOrReplaceTempView(self, name): self.s.views[name] = self
    def orderBy(self, by): assert self.count is None; return self.but(terms=by.terms if isinstance(by, By) else order_terms(by))
    def limit(self, n): return self.but(take=n if self.count is None else min(n, self.count))
    def offset(self, n): return self.but(skip=self.skip + n, take=None if self.count is None else max(0, self.count - n), below=self.count)
    def select(self, *names): return self.but(cols=[{"x": "g"}.get(n, n) for n in names])  # the questions call g so
    def head(self, n): return self.limit(n).collect()
    def groupBy(self, key): return Grouped(self, key)
    def line(self):
        m, n = self.s.model, len(self.rows)
        if self.terms is None: out = range(n)
        elif self.count is not None: out = m.ask("top", [self.below or self.skip + self.count], self.sizes, rank_by(self.rows, self.terms)) if self.count else []
        else: out = m.ask("stay" if len(self.sizes) == 1 else "sort", [m.parts], self.sizes, rank_by(self.rows, self.terms), moved(self.rows, self.terms))
        return [self.rows[i] for i in out][self.skip:None if self.count is None else self.skip + self.count]
    def collect(self): return [tuple(r[c] for c in self.cols) for r in self.line()]
    def union(self, other): return Done(self.collect() + other.collect())
    def exceptAll(self, other):
        left = self.collect()
        for r in other.collect(): left.remove(r)
        return Done(left)
    def _show_string(self, n, wide, _):
        # It asks for one row more, to say whether there are others.
        text = lambda v: "NULL" if v is None else str(v).lower() if isinstance(v, bool) else str(v)
        got = self.limit(n + 1).collect(); all_ = [self.cols] + [[text(v) for v in r] for r in got[:n]]; w = [max(3, *(len(r[i]) for r in all_)) for i in range(len(self.cols))]
        bar = "+" + "+".join("-" * x for x in w) + "+\n"; show = lambda r: "|" + "|".join(v.rjust(x) for v, x in zip(r, w)) + "|\n"
        return bar + show(all_[0]) + bar + "".join(map(show, all_[1:])) + bar + (f"only showing top {n} row{'s' if n != 1 else ''}" if len(got) > n else "")


class Done:
    def __init__(self, rows): self.rows = rows
    def collect(self): return self.rows


class Grouped:
    def __init__(self, f, key): self.f, self.key = f, key
    def agg(self, _): return groups(self.f, [self.key], "sum(id) s")


class By:
    def __init__(self, text): self.terms, self.text = order_terms(text), text
    def __mod__(self, n): return By(f"{self.text} % {n}")
    def alias(self, _): return self


class Functions: col = staticmethod(By); sum = staticmethod(lambda _: By("id"))


def value(name, distinct, given, rows):
    """An aggregate of the rows of one group, in the order in which Spark takes them."""
    got = [tuple(a(r) for a in given) for r in rows] if given else [(1,)] * len(rows)
    if name in ("first", "last"): return got[0 if name == "first" else -1][0]
    got = [v for v in got if None not in v]
    if distinct: got = list(dict.fromkeys(got))
    if name == "count": return len(got)
    got = [v[0] for v in got]
    return got if name == "collect_list" else None if not got else sum(got) if name == "sum" else sum(got) / len(got) if name == "avg" else {"max": max, "min": min}[name](got)


def groups(f, keys, calls):
    """GROUP BY, as a table in one partition."""
    m, rows, by = f.s.model, f.rows, [parsed(k) for k in keys]
    calls = [re.fullmatch(r"(\w+)\((distinct )?(.*)\)(?: (\w+))?", c).groups() for c in split(calls)] if calls else []
    calls = [(n, bool(d), [] if a == "*" else split(a), x or "c") for n, d, a, x in calls]
    told = lambda k, v: tuple((type(x).__name__, x) for x in v)  # 1 and true are no equal keys
    of_row = [tuple(e(r) for e in by) for r in rows]; number = {}
    for k in of_row: number.setdefault(k, len(number))
    of, all_ = [number[k] for k in of_row], list(number)
    parts = 1 if len(f.sizes) == 1 else m.parts
    home = lambda ks: [murmur(k) % parts for k in ks]
    members = [[] for _ in all_]
    for i, g in enumerate(of): members[g].append(i)
    ours = ranks([tuple((x is not None, x if x is not None else 0) for x in k) for k in all_])
    once = next((a for _, d, a, _ in calls if d), None)
    if any(n == "collect_list" for n, *_ in calls):
        null = [int(len(by) == 1 and k[0] is None and not any(isinstance(x[0], str) for x in all_)) for k in all_]
        flat, line, i = m.ask("lists", [], f.sizes, of, ours, home(all_), null), [], 0
        while i < len(flat): line.append(flat[i]); members[flat[i]] = flat[i + 2:i + 2 + flat[i + 1]]; i += 2 + flat[i + 1]
    elif any(n in ("max", "min", "first", "last") and a == ["t"] for n, _, a, _ in calls): line = sorted(range(len(all_)), key=ours.__getitem__)  # Spark sorts for a state without a fixed width
    elif once:
        args, of_value, seen = [parsed(a) for a in once], [], {}
        for i, r in enumerate(rows): of_value.append(seen.setdefault((of[i], *(a(r) for a in args)), len(seen)))
        full = [(*all_[v[0]], *v[1:]) for v in seen]
        line = m.ask("values", [int(not set(once) <= set(keys))], f.sizes, of_value, [small(v) for v in full], home(full), [v[0] for v in seen], [small(k) for k in all_], home(all_))
    else:
        slots = [small(k) for k in all_]; line = m.ask("groups", [], f.sizes, of, slots, [NO_TABLE] * len(all_) if calls else slots, home(all_))
    names = [f"k{i}" for i in range(len(keys))] + [c[3] for c in calls]
    out = [dict(zip(names, (*all_[g], *(value(n, d, [parsed(a) for a in args], [rows[i] for i in members[g]]) for n, d, args, _ in calls)))) for g in line]
    for r, g in zip(out, line): r["size"] = len(members[g])
    return Frame(f.s, out, [len(out)], cols=names)


class Session:
    """What tests/ties.py needs of one."""

    def __init__(self, model): self.model, self.views, self.conf = model, {}, self
    def set(self, _, parts): self.model.parts = parts
    def createDataFrame(self, rows, kinds): names = [k.split()[0] for k in kinds.split(", ")]; return Frame(self, [dict(zip(names, r)) for r in rows], evenly(len(rows), min(CORES, len(rows)) or 1), True)
    def range(self, a, b=None, _=1, parts=CORES): a, b = (0, a) if b is None else (a, b); return Frame(self, [{"id": i} for i in range(a, b)], evenly(b - a, parts))
    def sql(self, q):
        end = re.search(r"(?: limit (\d+))?(?: offset (\d+))?$", q); take, skip = end[1] and int(end[1]), int(end[2] or 0); q = q[:end.start()]
        out = self.query(q); return out.but(skip=skip, take=take) if take is not None else out
    def query(self, q):
        # Of two sorts only the last one is done.
        if m := re.fullmatch(r"select (.*?) from \((select .*)\)(?: order by (.*))?", q):
            inner = self.query(m[2])
            return inner if m[3] is None else inner.but(terms=order_terms(m[3]), cols=[m[1]])
        if m := re.fullmatch(r"select g, c \+ 1 from \((.*)\) where c > 0", q):
            f = self.query(m[1]); return f.but(rows=[{"g": r["k0"], "c": r["c"] + 1} for r in f.rows], cols=["g", "c"])
        if m := re.fullmatch(r"select distinct (.*) from (\w+)", q): return Keys(groups(self.views[m[2]], split(m[1]), ""), split(m[1]), self.views[m[2]])
        if m := re.fullmatch(r"select (.*) from (\w+) group by (.*?)(?: having count\(\*\) > 1| order by (3))?", q):
            keys = split(m[3]); items = split(m[1])[len(keys):]; f = groups(self.views[m[2]], keys, ", ".join(items))
            if "having" in q: f = f.but(rows=[r for r in f.rows if r["size"] > 1]); f.sizes = [len(f.rows)]
            return f.orderBy(f.cols[2]) if m[4] else f
        if m := re.fullmatch(r"select (.*?)((?:row_number\(\)|\w+\(id\)) over \((?:partition by (\w+) ?)?(?:order by (.*?))?\)) (\w+)(.*) from (\w+)", q): return self.window(self.views[m[7]], [c for c in split(m[1] + m[5] + m[6]) if c], m[2].split("(")[0], m[3], m[4], m[5])
        m = re.fullmatch(r"select (.*?) from (\w+)(?: order by (.*))?", q); f = self.views[m[2]]
        items = f.cols if m[1] == "*" else [i.split()[0] for i in split(m[1])]
        return f.but(terms=order_terms(m[3]) if m[3] else None, cols=items)
    def window(self, f, cols, name, part, order, new):
        terms = ([(parsed(part), False, True)] if part else []) + (order_terms(order) if order else []); rows = f.rows; alone = not part or len(f.sizes) == 1
        keys = [(r[part],) for r in rows] if part else [()] * len(rows)
        line = self.model.ask("window", [], [len(rows)] if alone else f.sizes, rank_by(rows, terms), moved(rows, terms), [0 if alone else murmur(k) % self.model.parts for k in keys])
        seen, out = {}, []
        for i in line: seen.setdefault(keys[i], []).append(i)
        for i in line:
            own = seen[keys[i]]; out.append({**rows[i], new: own.index(i) + 1 if name == "row_number" else rows[own[0]]["id"] if name == "first" else max(rows[j]["id"] for j in own)})
        return Frame(f.s, out, [len(out)], cols=cols)


class Keys(Frame):
    """Groups of which only the keys are asked for. Of these Spark takes one without grouping: that of the first row."""

    def __init__(self, g, keys, below): super().__init__(g.s, g.rows, g.sizes, cols=g.cols); self.keys, self.of = keys, below
    def but(self, **how): return Done([tuple(parsed(k)(self.of.rows[0]) for k in self.keys)][how["skip"]:]) if how.get("take") == 1 and self.rows else super().but(**how)


def main():
    if not spec.lean(): print("lines: SKIPPED, there is no Lean here"); return 0
    ties.F = Functions; known = json.load(open(os.path.join(HERE, "spark_ties.json"))); wrong = []; count = 0
    with tempfile.TemporaryDirectory() as own:
        bad = spec.built(own, ["Core", "Groups", "Order"]); assert not bad, bad
        model = Model(own)
        for name, ask in ties.questions(Session(model)):
            if name.startswith(NOT_MODELLED): break
            try: got = hashlib.md5(json.dumps([[str(c) for c in r] for r in ask()]).encode()).hexdigest()[:10]
            except (IndexError, AssertionError) as e: got = "ERR " + repr(e)
            count += 1
            if got != known[name] and not (got.startswith("ERR") and known[name].startswith("ERR")): wrong.append(name); print("WRONG", name, known[name], got)
            if "-v" in sys.argv and count % 100 == 0: print(count, len(wrong), flush=True)
        model.p.stdin.close(); model.p.wait()
    print("lines: the model answers %d of %d questions as Spark does" % (count - len(wrong), count)); return bool(wrong) or count != ASKED


if __name__ == "__main__": sys.exit(main())
