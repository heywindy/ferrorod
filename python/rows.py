code = r'''
# Why `assertDataFrameEqual` of PySpark failed. sitecustomize.py beside it loads this file when such an assertion has failed, and never before.
#
# Without checkRowOrder PySpark sorts both tables as text and compares them by position. With a tolerance that is not the question whether each row has a
# partner of its own: 10.0 and 9.9999999999 are equal, and stand at other ends of a text. That question is a matching of two sides, answered here:
#   1. `compare_rows` of PySpark itself says which cells are equal. It is not symmetric, as the tolerance is a part of the expected value, and not
#      transitive, and NaN equals every number. So no order and no hash can take its place.
#   2. Cells that have to be exactly equal part the rows into buckets. What is left of a row are its `near` cells, those with a tolerance.
#   3. In order of one such cell the partners of an expected row lie side by side. Served in the order in which these stretches end, each with the first
#      free partner, as many rows as can be get one (spec/Rows.lean). With one near cell that is all.
#   4. With more of them it is a good start, and paths of exchanges do the rest. The rows that a path without an end has met are a set of Hall: more rows
#      than they have partners.
# An equal table is checked at the end with `compare_rows`, pair by pair.
import datetime, decimal, math, time
from pyspark.sql import Row

NL = chr(10)
EXACT = {str, bool, int, bytes, bytearray, datetime.date, datetime.datetime, datetime.time, datetime.timedelta}
NOTHING = type(None)

class Late(Exception): pass

class Place:
    # What stands at one place of all rows, such as a column, a field of it or the items of a list, and how two of these compare.
    def __init__(self): self.kinds, self.inner = set(), {}
    def add(self, v):
        kind = (Row, len(v)) if isinstance(v, Row) else type(v)
        self.kinds.add(kind)
        below = enumerate(v) if type(kind) is tuple else ((0, x) for x in v) if kind is list else ((0, x) for x in v.values()) if kind is dict else ()
        for i, x in below:
            if i not in self.inner: self.inner[i] = Place()
            self.inner[i].add(x)
    def settle(self):
        for p in self.inner.values(): p.settle()
        kinds = self.kinds - {NOTHING}
        one = next(iter(kinds)) if len(kinds) == 1 else None
        self.exact = kinds <= EXACT or (type(one) is tuple or one in (list, dict)) and all(p.exact for p in self.inner.values())
        # `whole`: nothing is known about it but what `compare_rows` says to two of them.
        self.way = 'exact' if kinds <= EXACT else 'near' if one in (float, decimal.Decimal) else 'items' if type(one) is tuple else 'list' if one is list else 'map' if one is dict and self.exact else 'whole'
        return self
    def split(self, v, near):
        # Two values are equal if their keys are, and each of the cells that go to `near` with the one in its place.
        way = self.way
        if way == 'whole': near.append(v); return 0
        if v is None: return None
        if way == 'exact': return bytes(v) if type(v) is bytearray else v
        if way == 'near': near.append(v); return 0
        if way == 'items': return tuple([self.inner[i].split(x, near) for i, x in enumerate(v)])
        if way == 'list': return tuple([self.inner[0].split(x, near) for x in v])
        return frozenset([(k, self.inner[0].split(x, near)) for k, x in v.items()])

def first(low, high, good):
    while low < high:
        at = (low + high) // 2
        if good(at): high = at
        else: low = at + 1
    return low

class Skip:
    # The next number that nobody has taken.
    def __init__(self, size, like=None): self.to = like.to[:] if like else list(range(size + 1))
    def next(self, at):
        to, end = self.to, at
        while to[end] != end: end = to[end]
        while to[at] != end: to[at], at = end, to[at]
        return end
    def take(self, at): self.to[at] = at + 1

class Bucket:
    # Rows that agree in all exact cells. Here they have the numbers 0, 1, .. : `i` for an expected one, `p` for an actual one.
    def __init__(self): self.expected, self.actual = [], []

    def lay(self, search):
        cells, there = [search.expected[i] for i in self.expected], [search.actual[p] for p in self.actual]
        n, width = len(there), len((cells or there)[0])
        self.fits_in = range(width)
        # The cell with the most values leaves the fewest partners.
        best = None
        if cells and there:
            for j in range(width):
                kinds = {type(c[j]) for c in cells} | {type(c[j]) for c in there}
                if kinds not in ({float}, {decimal.Decimal}): continue
                values = len({c[j] for c in there})
                if best is None or values > best[0]: best = values, j
        self.low, self.high, self.numbers = [0] * len(cells), [n] * len(cells), n
        if best is not None:
            same, j = search.same, best[1]
            self.fits_in = [k for k in range(width) if k != j]
            # NaN is a partner of everyone and has no place in the order. It stands behind all numbers.
            line = sorted((p for p in range(n) if there[p][j] == there[p][j]), key=lambda p: there[p][j])
            self.numbers = m = len(line)
            line += [p for p in range(n) if there[p][j] != there[p][j]]
            self.actual, there = [self.actual[p] for p in line], [there[p] for p in line]
            values = [c[j] for c in there]
            for i, c in enumerate(cells):
                x = c[j]
                at = first(0, m, lambda p: values[p] >= x) if x == x else 0
                # To both sides of the expected value the distance grows.
                self.low[i] = first(0, at, lambda p: same(values[p], x))
                self.high[i] = first(at, m, lambda p: not same(values[p], x))
        self.cells, self.there, self.search = cells, there, search

    def fits(self, i, p):
        if not self.fits_in: return True
        self.search.step()
        a, e, same = self.there[p], self.cells[i], self.search.same
        for j in self.fits_in:
            if not same(a[j], e[j]): return False
        return True

    def partners(self, i, left):
        # Those among the ones that are left.
        for at, end in ((self.low[i], self.high[i]), (self.numbers, len(self.there))):
            p = left.next(at)
            while p < end:
                if self.fits(i, p): yield p
                p = left.next(p + 1)

    def match(self):
        free, self.of, self.to = Skip(len(self.there)), {}, {}
        for i in sorted(range(len(self.cells)), key=lambda i: self.high[i]):
            p = next(self.partners(i, free), None)
            if p is not None: self.of[p], self.to[i] = i, p; free.take(p)
        if not self.fits_in: return
        # What a search without an end has met leads nowhere, in the later ones too.
        dead = Skip(len(self.there))
        for i in range(len(self.cells)):
            if i not in self.to and len(self.of) < len(self.there): dead = self.exchange(i, dead)

    def exchange(self, i, dead):
        line, came, left = [i], {}, Skip(0, dead)
        for k in line:
            for p in self.partners(k, left):
                left.take(p)
                came[p] = k
                if p in self.of: line.append(self.of[p]); continue
                while p is not None:
                    k = came[p]
                    before = self.to.get(k)
                    self.of[p], self.to[k], p = k, p, before
                return dead
        return left

    def lonely(self):
        # The numbers of the rows without a partner: those that nobody can be paired with, and the others.
        none = Skip(len(self.there))
        alone, rest = [], []
        for i in range(len(self.cells)):
            if i not in self.to: (rest if next(self.partners(i, none), None) is not None else alone).append(i)
        return alone, rest

    def lonely_actual(self):
        alone, rest = [], []
        if not self.fits_in:
            # How many stretches begin at a place or before it, less those that have ended.
            change, open_ones = [0] * (len(self.there) + 1), 0
            for a, b in zip(self.low, self.high): change[a] += 1; change[b] -= 1
            for p in range(len(self.there)):
                open_ones += change[p]
                if p not in self.of: (rest if open_ones or p >= self.numbers and self.cells else alone).append(p)
            return alone, rest
        for p in range(len(self.there)):
            if p not in self.of: (rest if next(self.wanting(p, range(len(self.cells))), None) is not None else alone).append(p)
        return alone, rest

    def wanting(self, p, among):
        for i in among:
            self.search.step()
            if (self.low[i] <= p < self.high[i] or p >= self.numbers) and self.fits(i, p): yield i

    def crowd(self, i, most):
        # A set of Hall: expected rows that have one partner less than they are. Every such set with this one, and no other row that this pairing leaves
        # alone, has all of these. None if they are more than `most`.
        line, left, met = [i], Skip(len(self.there)), []
        for k in line:
            for p in self.partners(k, left):
                self.search.step()
                left.take(p)
                met.append(p)
                line.append(self.of[p])
                if len(line) > most: return None
        return [self.expected[k] for k in line], [self.actual[p] for p in met]

    def crowd_actual(self, p, most):
        line, left, met = [p], dict.fromkeys(range(len(self.cells))), []
        for q in line:
            for i in list(self.wanting(q, left)):
                del left[i]
                met.append(i)
                line.append(self.to[i])
                if len(line) > most: return None
        return [self.actual[q] for q in line], [self.expected[i] for i in met]

class Search:
    def __init__(self, same, actual, expected, until):
        self.same, self.until, self.steps = same, until, 0
        self.root = Place()
        for r in actual: self.root.add(r)
        for r in expected: self.root.add(r)
        self.root.settle()
        found = {}
        def laid(rows, side):
            out = []
            for n, r in enumerate(rows):
                near = []
                key = self.root.split(r, near)
                bucket = found.get(key)
                if bucket is None: bucket = found[key] = Bucket()
                getattr(bucket, side).append(n)
                out.append(near)
            return out
        self.actual, self.expected = laid(actual, 'actual'), laid(expected, 'expected')
        self.buckets = list(found.values())
        # To look at each cell once is never too much.
        self.free_steps = sum(map(len, self.actual)) + sum(map(len, self.expected)) + len(actual) + len(expected)

    def step(self):
        self.steps += 1
        if self.steps > self.free_steps and time.thread_time() > self.until: raise Late()

    def pairs(self):
        # The number of the actual row for each expected one that has a partner.
        out = {}
        for b in self.buckets:
            b.lay(self)
            b.match()
            for i, p in b.to.items(): out[b.expected[i]] = b.actual[p]
        return out

def many(n, one): return '1 ' + one if n == 1 else '{:,} {}s'.format(n, one)

def cells(same, a, e, path=''):
    # Where two rows differ: the place, and both values.
    if same(a, e): return []
    if isinstance(a, Row) and isinstance(e, Row):
        names = getattr(e, '__fields__', None) or range(len(e))
        below = [((path + '.' if path else '') + str(n), x, y) for n, x, y in zip(names, a, e)]
    elif type(a) is list and type(e) is list and len(a) == len(e): below = [(path + '[%d]' % i, x, y) for i, (x, y) in enumerate(zip(a, e))]
    elif type(a) is dict and type(e) is dict and a.keys() == e.keys(): below = [(path + '[%r]' % (k,), a[k], e[k]) for k in e]
    else: return [(path, a, e)]
    return [c for n, x, y in below for c in cells(same, x, y, n)]

def columns(row): return row if isinstance(row, tuple) else (row,)

class Words:
    def __init__(self, known):
        self.known, self.same = known, known['compare_rows']
        self.actual, self.expected, self.rtol, self.atol = known['actual_list'], known['expected_list'], known['rtol'], known['atol']
        self.within = 'rtol=%r and atol=%r' % (self.rtol, self.atol)

    def cell(self, path, a, e):
        said = '%s is %r, expected %r' % (path or 'it', a, e)
        if type(a) is type(e) and type(a) in (float, decimal.Decimal) and math.isfinite(a) and math.isfinite(e):
            allowed = self.atol + self.rtol * abs(float(e))
            said += ' (%.3g apart, %.3g allowed)' % (abs(a - e), allowed)
        elif type(a) is not type(e) and a is not None and e is not None: said += ' (%s and %s)' % (type(a).__name__, type(e).__name__)
        return said

    def differing(self, a, e):
        # For each column the first place that differs.
        if a is None or e is None: return ['there is no such row']
        names, out = getattr(e, '__fields__', None) or range(len(columns(e))), []
        for n, x, y in zip(names, columns(a), columns(e)):
            found = cells(self.same, x, y, str(n))
            if found: out.append(self.cell(*found[0]) + (', and %s more in %s' % (many(len(found) - 1, 'place'), n) if len(found) > 1 else ''))
        return out

    def in_order(self):
        # With checkRowOrder the pairs are fixed.
        rows, where, first_one, wrong = min(len(self.actual), len(self.expected)), {}, None, 0
        for n in range(rows):
            a, e = self.actual[n], self.expected[n]
            if self.same(a, e): continue
            wrong += 1
            if first_one is None: first_one = n
            if a is None or e is None: continue
            for name, x, y in zip(getattr(e, '__fields__', None) or range(len(columns(e))), columns(a), columns(e)):
                if not self.same(x, y): where[name] = where.get(name, 0) + 1
        said = []
        if len(self.actual) != len(self.expected): said.append('there are %s, expected %s' % (many(len(self.actual), 'row'), many(len(self.expected), 'row')))
        if wrong:
            said.append('%s of %s differ%s%s' % ('{:,}'.format(wrong), many(rows, 'row'), 's' if wrong == 1 else '', ', in ' + ', '.join('%s (%s)' % (c, many(n, 'time')) for c, n in where.items()) if where else ''))
        said = 'ferrorod: compared row by row with %s, ' % self.within + '; '.join(said) + '.'
        if first_one is not None: said += NL + '  the first is row %s: ' % '{:,}'.format(first_one + 1) + '; '.join(self.differing(self.actual[first_one], self.expected[first_one]))
        return said

    def equal(self, search, pairs):
        # Spark sorted both lists, so its pairs are those of one position.
        n = next(n for n, (a, e) in enumerate(zip(self.actual, self.expected)) if not self.same(a, e))
        return NL.join(['ferrorod: the tables are equal within %s: each row has a partner of its own. Spark sorts the rows as text and compares them by position, and so it compared' % self.within,
            '  expected  %s' % (self.expected[n],), '  with      %s' % (self.actual[n],), '  and not   %s' % (self.actual[pairs[n]],),
            self.advice(search), 'FERROROD_MATCH_ROWS=1 lets such an assertion pass in ferrorod, and says so at the end. Spark fails it all the same.'])

    def advice(self, search):
        root, names = search.root, getattr(self.expected[0], '__fields__', None)
        if root.way == 'items' and names:
            sure = [i for i in range(len(names)) if root.inner[i].way == 'exact' and root.inner[i].kinds != {NOTHING}]
            def tells(some): return all(len({tuple([bytes(r[i]) if type(r[i]) is bytearray else r[i] for i in some]) for r in rows}) == len(rows) for rows in (self.actual, self.expected))
            key = next(([i] for i in sure if tells([i])), sure if tells(sure) else None)
            if key:
                by = [names[i] for i in key]
                # A list has no orderBy.
                def sorted_one(name): return 'sorted(%s, key=lambda r: (%s,))' % (name, ', '.join('r[%r]' % c for c in by)) if isinstance(self.known.get(name), list) else '%s.orderBy(%s)' % (name, ', '.join(map(repr, by)))
                return 'To pass here and in Spark, sort by what is exact: assertDataFrameEqual(%s, %s, checkRowOrder=True)' % (sorted_one('actual'), sorted_one('expected'))
            near = [i for i in range(len(names)) if root.inner[i].way == 'near']
            digits = self.digits(near, search.until)
            if digits is not None: return 'To pass here and in Spark, round %s to %d digits in both tables before they are compared.' % (' and '.join(str(names[i]) for i in near), digits)
        return 'To pass here and in Spark, the rows need a column that is exact and tells them apart, and then orderBy and checkRowOrder=True.'

    def digits(self, near, until):
        # The most digits that make the tables equal as Spark compares them: tried, from the smallest tolerance in the table to the largest.
        allowed = [t for t in (self.atol + self.rtol * abs(float(r[i])) for r in self.expected for i in near if r[i] is not None) if 0 < t < math.inf]
        if not allowed: return None
        def rounded(rows, digits):
            out = []
            for r in rows:
                new = Row(*[round(x, digits) if i in near and x is not None and math.isfinite(x) else x for i, x in enumerate(r)])
                new.__fields__ = self.expected[0].__fields__
                out.append(new)
            return sorted(out, key=str)
        most = math.ceil(-math.log10(min(allowed)))
        for d in range(most, math.floor(-math.log10(max(allowed))) - 1, -1):
            if d < most and time.thread_time() > until: return None
            if all(map(self.same, rounded(self.actual, d), rounded(self.expected, d))): return d
        return None

    def nearest(self, row, others, taken, turned):
        # The one that differs in the fewest columns. Of several one that has no partner, and then the one whose numbers are nearest.
        best = None
        for n, other in enumerate(others):
            a, e = (row, other) if turned else (other, row)
            if a is None or e is None: continue
            wrong = far = 0
            a, e = columns(a), columns(e)
            for x, y in zip(a, e):
                if self.same(x, y): continue
                wrong += 1
                if type(x) is float and type(y) is float and math.isfinite(x - y): far += abs(x - y) / (abs(x) + abs(y) or 1)
            rank = wrong, n in taken, far
            if best is None or rank < best[0]: best = rank, n
        return best and best[1]

    def unequal(self, search, pairs):
        actual, expected = self.actual, self.expected
        said = ['ferrorod: the tables differ however their rows are paired, with %s. At most %s of %s can be paired, with %s to choose from.' % (self.within, '{:,}'.format(len(pairs)), many(len(expected), 'expected row'), many(len(actual), 'actual row'))]
        taken = set(pairs.values())
        shown = None
        alone, rest, other, more = [], [], [], []
        try:
            for b in search.buckets:
                if len(b.to) < len(b.cells):
                    mine, others = b.lonely()
                    alone += [b.expected[i] for i in mine]
                    rest += [(b, i) for i in others]
            if alone:
                n = min(alone)
                said.append('%s can be paired with no actual row%s' % (many(len(alone), 'expected row'), ':' if len(alone) == 1 else '. The first:'))
                said.append('  %s' % (expected[n],))
                shown = self.nearest(expected[n], actual, taken, False)
                if shown is not None: said += ['  nearest   %s' % (actual[shown],)] + ['    ' + c for c in self.differing(actual[shown], expected[n])]
            elif rest: said += self.crowded([(b, i, b.crowd) for b, i in rest], expected, actual, 'expected', 'actual', lambda b, i: None if b.fits_in else (b.low[i], b.high[i]))
            for b in search.buckets:
                if len(b.of) < len(b.there):
                    mine, others = b.lonely_actual()
                    other += [b.actual[p] for p in mine]
                    more += [(b, p) for p in others]
            if other and other != [shown]:
                n = min(x for x in other if x != shown)
                said.append('%s can be paired with no expected row%s' % (many(len(other), 'actual row'), ':' if len(other) == 1 else '. One of them:'))
                said.append('  %s' % (actual[n],))
                if len(pairs) == len(expected) or not alone:
                    near = self.nearest(actual[n], expected, set(pairs), True)
                    if near is not None: said += ['  nearest   %s' % (expected[near],)] + ['    ' + c for c in self.differing(actual[n], expected[near])]
            elif more and not alone and not rest: said += self.crowded([(b, p, b.crowd_actual) for b, p in more], actual, expected, 'actual', 'expected', lambda b, p: None)
        except Late: said.append('The search for a shorter reason took as long as the assertion itself and was stopped.')
        return NL.join(said)

    def crowded(self, all, rows, others, name, other, like):
        # Of the sets of Hall the one with the fewest rows.
        best, seen = None, set()
        try:
            for b, i, crowd in all:
                mark = like(b, i)
                if mark is not None:
                    if (id(b), mark) in seen: continue
                    seen.add((id(b), mark))
                found = crowd(i, len(best[0]) - 1 if best else len(rows))
                if found: best = found
        except Late:
            if best is None: raise
        def listed(numbers, of):
            # Equal rows once.
            times = {}
            for n in sorted(numbers): times[str(of[n])] = times.get(str(of[n]), 0) + 1
            return ['  ' + r + (' (%s)' % many(n, 'time') if n > 1 else '') for r, n in times.items()]
        return ['These %s have only %s that they can be paired with:' % (many(len(best[0]), name + ' row'), many(len(best[1]), other + ' row'))] + listed(best[0], rows) + ['  only'] + listed(best[1], others)

def reason(known, seconds):
    # `known`: the variables of assertDataFrameEqual where it failed. `seconds`: how long this may take beyond one look at each cell. Gives whether each row
    # has a partner, None if that was not found out, and what to say.
    words = Words(known)
    if known['checkRowOrder']: return False, words.in_order()
    try:
        search = Search(words.same, words.actual, words.expected, time.thread_time() + seconds)
        pairs = search.pairs()
    except Late:
        return None, 'ferrorod: whether the tables are equal within %s when rows are paired otherwise is not known. The search took as long as the assertion itself, %.2g s, and was stopped. It is short where a column that is exact tells most rows apart.' % (words.within, seconds)
    if len(pairs) < max(len(words.actual), len(words.expected)): return False, words.unequal(search, pairs)
    for n, p in pairs.items():
        if not words.same(words.actual[p], words.expected[n]): raise AssertionError('a pair that is none')
    return True, words.equal(search, pairs)
'''
assert '"' not in code and '\\' not in code and '$' not in code
open('src/connect/rows.blood','w').write('''/// Why `assertDataFrameEqual` failed: the Python that `ferrorod run` loads when it did.
///
/// python/rows.py writes this file, and python/beside.py asks it.
namespace ferrorod

const WHY_ROWS_DIFFER: str = "'''+code.strip('\n')+'''
"
''')
