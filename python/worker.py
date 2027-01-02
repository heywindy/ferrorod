code = r'''
import io, json, os, socket, struct, sys

def launch():
    # The worker outlives this process, which only says that it is there.
    import secrets, subprocess
    word = secrets.token_hex(16)
    # As in Spark: the order of a set of texts is the same in every process.
    os.environ.setdefault('PYTHONHASHSEED', '0')
    p = subprocess.Popen([sys.executable] + sys.orig_argv[-3:] + ['worker'], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True)
    p.stdin.write(word.encode()); p.stdin.close()
    said = p.stdout.readline().decode().strip()
    if said != 'ready':
        print(said or 'the worker did not start'); sys.exit(0)
    print('ready ' + word)

# Which way everything goes, whatever the size: see src/engine/ways.blood. '': by size.
WAY = os.environ.get('FERROROD_PATHS', '')
LARGE, SMALL = WAY == 'large', WAY == 'small'
# From so many rows on it is looked whether some are equal, so that the function is asked only once for them.
EQUAL_FROM = 1000
# So many rows are worth a process, and so many of small groups a share of the work.
SHARE, SMALL_SHARE = 2048, 256
# Seconds of work that are worth to start helpers, and to call those that are there.
START, CALL, CALL_TWICE = 0.8, 0.05, 0.15

def beyond(n): return 1 if LARGE else 1 << 60 if SMALL else n
def parts(rows, size, most): return max(1, min(3, rows) if LARGE else 1 if SMALL else min(most, rows // size))
def seconds(n): return 0 if LARGE else 1 << 60 if SMALL else n

class Missing(Exception): pass

class Refused(Exception):
    # What Spark itself says to a result.
    def __init__(self, name, text): super().__init__(name + chr(10) + text)

def java_double(v):
    if v != v: return 'NaN'
    if v in (float('inf'), float('-inf')): return 'Infinity' if v > 0 else '-Infinity'
    if v == 0 or 1e-3 <= abs(v) < 1e7: return repr(v) if 'e' not in repr(v) else format(v, 'f')
    digits, power = format_digits(v)
    return ('-' if v < 0 else '') + digits[0] + '.' + (digits[1:] or '0') + 'E' + str(power)

def format_digits(v):
    import decimal
    sign, digits, exponent = decimal.Decimal(repr(abs(v))).normalize().as_tuple()
    return ''.join(map(str, digits)), exponent + len(digits) - 1

def java_items(d):
    # In the order of a HashMap, which is what a dict becomes on the other side.
    if len(d) < 2: return list(d.items())
    def code(k):
        if isinstance(k, bool): return 1231 if k else 1237
        if isinstance(k, int): return k & 0xffffffff if -2**31 <= k < 2**31 else (k ^ (k >> 32)) & 0xffffffff if -2**63 <= k < 2**63 else missing(k)
        if isinstance(k, str):
            h, b = 0, k.encode('utf-16-be')
            for i in range(0, len(b), 2): h = (31 * h + b[i] * 256 + b[i + 1]) & 0xffffffff
            return h
        if k is None: return 0
        return missing(k)
    size = 16
    while len(d) > size * 3 // 4: size *= 2
    places = {}
    for k, v in d.items():
        h = code(k)
        places.setdefault((h ^ (h >> 16)) & (size - 1), []).append((k, v))
    if size >= 64 and max(map(len, places.values())) > 7: raise Missing('a dict of this form from a Python function')
    return [kv for i in sorted(places) for kv in places[i]]

def java_text(v):
    # What toString() makes of the value on the other side.
    import decimal
    if v is None: return 'null'
    if v is True: return 'true'
    if v is False: return 'false'
    if isinstance(v, (int, str)): return str(v)
    if isinstance(v, decimal.Decimal): return format(v, 'f') if -6 <= v.adjusted() and v.as_tuple().exponent <= 0 else missing(v)
    if isinstance(v, float): return java_double(v)
    if type(v) is list: return '[' + ', '.join(map(java_text, v)) + ']'
    if type(v) is dict: return '{' + ', '.join(java_text(k) + '=' + java_text(x) for k, x in java_items(v)) + '}'
    return missing(v)

def missing(v): raise Missing('a ' + type(v).__name__ + ' as the STRING that a Python function returns')

def as_type(v, t):
    # Spark takes what fits the type and makes NULL of everything else, without a word.
    import decimal
    from pyspark.sql import types as T
    if v is None: return None
    whole = isinstance(v, int) and not isinstance(v, bool)
    if isinstance(t, T.StringType): return java_text(v)
    if isinstance(t, T.BooleanType): return v if isinstance(v, bool) else None
    bits = {'tinyint': 8, 'smallint': 16, 'int': 32, 'bigint': 64}.get(t.simpleString())
    if bits:
        if not whole or not -2**63 <= v < 2**63: return None
        return (v + 2**(bits - 1)) % 2**bits - 2**(bits - 1)
    if isinstance(t, (T.FloatType, T.DoubleType)): return float(v) if isinstance(v, float) else None
    if isinstance(t, (T.DateType, T.TimestampType, T.TimestampNTZType)): return v if whole else None
    if isinstance(t, T.DecimalType):
        if not isinstance(v, decimal.Decimal): return None
        if not v.is_finite(): missing(v)
        with decimal.localcontext() as c:
            c.prec = 100
            x = v.quantize(decimal.Decimal(1).scaleb(-t.scale), rounding=decimal.ROUND_HALF_UP)
        if len(x.as_tuple().digits) <= t.precision or x == 0: return x
        raise Refused('NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION', ' The ' + format(x, 'f') + ' rounded half up from ' + format(v, 'f') + ' cannot be represented as Decimal(' + str(t.precision) + ', ' + str(t.scale) + ').')
    if isinstance(t, T.BinaryType): return v.encode() if isinstance(v, str) else bytes(v) if isinstance(v, (bytes, bytearray)) else None
    if isinstance(t, T.ArrayType): return [as_type(x, t.elementType) for x in v] if isinstance(v, (list, tuple)) else None
    if isinstance(t, T.MapType): return [(as_type(k, t.keyType), as_type(x, t.valueType)) for k, x in java_items(v)] if isinstance(v, dict) else None
    if isinstance(t, T.StructType):
        if not isinstance(v, tuple): return None
        if len(v) != len(t.fields): raise Refused('STRUCT_ARRAY_LENGTH_MISMATCH', 'Input row does not have expected number of values required by the schema. ' + str(len(t.fields)) + ' fields are required while ' + str(len(v)) + ' values are provided.')
        return {f.name: as_type(x, f.dataType) for f, x in zip(t.fields, v)}
    missing(v)

def column_of(values, t):
    import pyarrow as pa
    from pyspark.sql import types as T
    # Most functions return just what they said, and then there is nothing to convert.
    plain = {T.LongType: int, T.StringType: str, T.DoubleType: float, T.BooleanType: bool}.get(type(t))
    if plain and set(map(type, values)) <= {plain, type(None)}:
        try: return pa.array(values, type=arrow_type(t), from_pandas=False)
        except (OverflowError, pa.ArrowInvalid): pass
    return pa.array([as_type(v, t) for v in values], type=arrow_type(t))

def arrow_type(t):
    import pyarrow as pa
    from pyspark.sql import types as T
    if isinstance(t, T.TimestampType): return pa.timestamp('us', tz='UTC')
    if isinstance(t, T.ArrayType): return pa.list_(pa.field('element', arrow_type(t.elementType)))
    if isinstance(t, T.MapType): return pa.map_(arrow_type(t.keyType), arrow_type(t.valueType))
    if isinstance(t, T.StructType): return pa.struct([pa.field(f.name, arrow_type(f.dataType)) for f in t.fields])
    from pyspark.sql.pandas.types import to_arrow_type
    return to_arrow_type(t)

def rows_of(table):
    import pyarrow as pa
    try: from pyspark.sql.conversion import ArrowTableToRowsConversion
    except ImportError: from pyspark.sql.connect.conversion import ArrowTableToRowsConversion
    from pyspark.sql.pandas.types import from_arrow_schema
    if table.num_columns == 0: return [()] * table.num_rows
    simple = lambda t: pa.types.is_integer(t) or pa.types.is_floating(t) or pa.types.is_string(t) or pa.types.is_boolean(t)
    if all(simple(f.type) for f in table.schema): return list(zip(*(c.to_pylist() for c in table.columns)))
    def plain(v):
        if isinstance(v, bytes): return bytearray(v)
        return v
    return [tuple(plain(x) for x in r) for r in ArrowTableToRowsConversion.convert(table, from_arrow_schema(table.schema))]

def stream_of(table, cuts=None):
    import pyarrow as pa
    out = io.BytesIO()
    with pa.ipc.new_stream(out, table.schema) as w:
        if cuts is None: w.write_table(table, max_chunksize=10000)
        else:
            at = 0
            for n in cuts:
                w.write_table(table.slice(at, n).combine_chunks())
                at += n
    return out.getvalue()

def as_struct(table):
    import pyarrow as pa
    arrays = [c.combine_chunks() if c.num_chunks != 1 else c.chunk(0) for c in table.columns]
    return pa.table([pa.StructArray.from_arrays(arrays, fields=list(table.schema))], names=['_0'])

class Failed(Exception): pass

def even(n, k): return [n * (i + 1) // k - n * i // k for i in range(k)]

def shares_of(cuts, k):
    # Neighbours stay together, and each share has about as many rows as the others.
    out, had, whole = [[]], 0, sum(cuts) or 1
    for n in cuts:
        if out[-1] and had * k >= whole * len(out): out.append([])
        out[-1].append(n)
        had += n
    return out

# What a function may use and still remember nothing: the names of each module that only answer from their arguments.
MODULES = {
    're': 'compile sub subn match search fullmatch findall finditer split escape I IGNORECASE M MULTILINE S DOTALL X VERBOSE A ASCII U UNICODE error',
    'math': 'acos acosh asin asinh atan atan2 atanh cbrt ceil comb copysign cos cosh degrees dist e erf erfc exp exp2 expm1 fabs factorial floor fmod frexp fsum gamma gcd hypot inf isclose isfinite isinf isnan isqrt lcm ldexp lgamma log log10 log1p log2 modf nan perm pi pow prod radians remainder sin sinh sqrt tan tanh tau trunc',
    'unicodedata': 'normalize category name lookup east_asian_width combining bidirectional decimal digit numeric mirrored decomposition is_normalized',
    'string': 'ascii_letters ascii_lowercase ascii_uppercase digits hexdigits octdigits punctuation whitespace printable capwords',
    'json': 'loads dumps JSONDecodeError',
    'datetime': 'date datetime time timedelta timezone',
    'decimal': 'Decimal InvalidOperation ROUND_HALF_UP ROUND_HALF_EVEN ROUND_HALF_DOWN ROUND_UP ROUND_DOWN ROUND_CEILING ROUND_FLOOR ROUND_05UP',
    'hashlib': 'md5 sha1 sha224 sha256 sha384 sha512 blake2b blake2s',
    'base64': 'b64encode b64decode urlsafe_b64encode urlsafe_b64decode b32encode b32decode b16encode b16decode',
    'urllib.parse': 'quote quote_plus unquote unquote_plus urlparse urlsplit urlunparse urlunsplit parse_qs parse_qsl urlencode urljoin',
    'html': 'escape unescape',
    'zlib': 'crc32 adler32',
    'binascii': 'hexlify unhexlify crc32',
    'functools': 'reduce',
    'itertools': 'chain groupby product permutations combinations islice takewhile dropwhile zip_longest accumulate starmap repeat',
    'operator': 'itemgetter add sub mul truediv floordiv mod neg eq ne lt le gt ge and_ or_ xor not_ contains concat',
    'collections': 'Counter OrderedDict deque defaultdict',
    'bisect': 'bisect bisect_left bisect_right',
    'textwrap': 'dedent indent shorten wrap fill',
}
BUILTINS = set('abs all any ascii bin bool bytearray bytes chr complex dict divmod enumerate filter float format frozenset hex int isinstance iter len list map max min next oct ord pow range repr reversed round set slice sorted str sum tuple zip True False None Exception ValueError TypeError KeyError IndexError AttributeError ArithmeticError OverflowError ZeroDivisionError UnicodeError UnicodeDecodeError UnicodeEncodeError StopIteration LookupError AssertionError RuntimeError NotImplementedError'.split())
# Methods of the values that go in, and of what is made of them.
METHODS = set(('capitalize casefold center count encode decode endswith startswith expandtabs find format format_map index isalnum '
    'isalpha isascii isdecimal isdigit isidentifier islower isnumeric isprintable isspace istitle isupper join ljust lower '
    'lstrip maketrans partition removeprefix removesuffix replace rfind rindex rjust rpartition rsplit rstrip split '
    'splitlines strip swapcase title translate upper zfill hex fromhex bit_length to_bytes from_bytes as_integer_ratio '
    'is_integer real imag conjugate numerator denominator get keys values items copy union intersection difference '
    'symmetric_difference issubset issuperset isdisjoint fromkeys most_common elements total group groups groupdict start end '
    'span string pattern flags lastindex lastgroup sub subn match search fullmatch findall finditer year month day hour '
    'minute second microsecond weekday isoweekday isocalendar isoformat strftime strptime fromisoformat combine toordinal '
    'fromordinal timetuple total_seconds days seconds microseconds utcoffset min max quantize normalize to_integral_value '
    'to_integral as_tuple exponent digits sign is_nan is_finite is_infinite is_zero is_signed adjusted copy_abs copy_negate '
    'scaleb sqrt hexdigest digest scheme netloc path params query fragment hostname port username password geturl args '
    'from_iterable ').split())
CHANGE = {
    list: set('append extend insert remove pop clear sort reverse appendleft popleft extendleft rotate'.split()),
    dict: set('update pop popitem setdefault clear subtract'.split()),
    set: set('add discard remove pop clear update difference_update intersection_update symmetric_difference_update'.split()),
}
PURE = {}

def remembers_nothing(command, series=False):
    # How to call it, if there is a proof. None only says that there is none. `series`: it takes and gives a column of pandas.
    if (series, command) not in PURE:
        if len(PURE) > 1000: PURE.clear()
        how = None
        try:
            from pyspark.serializers import CPickleSerializer
            from pyspark.sql import types as T
            f, t = CPickleSerializer().loads(command)
            if series: f = mapped(f) if type(t) is T.StringType else None
            how = f is not None and proof_of(f) or None
            if how and series: how = 'map ' + how
        except Exception: pass
        PURE[series, command] = how
    return PURE[series, command]

def proof_of(f):
    # Only what lives longer than one call can remember: global names, defaults, and variables of functions around it. All of them
    # must be constants, functions of which the same is true, or lists, dicts and sets that no code here changes. What code does
    # is read from its instructions; anything that is not known to be harmless ends the proof.
    import builtins, datetime, decimal, dis, functools, importlib, re, types
    # The instructions of these versions were read for this.
    if not (3, 9) <= sys.version_info[:2] <= (3, 14): return False
    fixed = {type(None), bool, int, float, complex, str, bytes, decimal.Decimal, datetime.date, datetime.datetime, datetime.time, datetime.timedelta, datetime.timezone, re.Pattern, type(Ellipsis), re.RegexFlag, range}
    known = {id(getattr(builtins, n)) for n in BUILTINS}
    names = set(METHODS)
    for m, words in MODULES.items():
        names.update(words.split())
        module = importlib.import_module(m)
        known.add(id(module))
        known.update(id(getattr(module, n)) for n in words.split() if hasattr(module, n))
    kept, changes, seen, types_about, memory = set(), set(), set(), [], []
    def value(v):
        if id(v) in known or type(v) in fixed: return True
        if id(v) in seen: return True
        seen.add(id(v))
        if type(v) in (tuple, frozenset): return all(map(value, v))
        if type(v) in (list, set): kept.add(type(v)); return all(map(value, v))
        if type(v) is dict: kept.add(dict); return all(map(value, v)) and all(map(value, v.values()))
        if type(v) is functools.partial: return value(v.func) and value(v.args) and all(map(value, v.keywords.values()))
        # Its memory holds only what a pure function said, but a list in it is the same one each time.
        if type(v) is functools._lru_cache_wrapper: kept.update((list, dict, set)); memory.append(v); return value(v.__wrapped__)
        if type(v) is types.FunctionType:
            c = v.__code__
            if c.co_flags & 0x2a0: return False
            cells = dict(zip(c.co_freevars, v.__closure__ or ()))
            return all(value(x.cell_contents) for x in cells.values()) and value(v.__defaults__) and all(map(value, (v.__kwdefaults__ or {}).values())) and code(c, v.__globals__, set(c.co_freevars))
        return False
    def called(steps, at, around):
        # `list(x)`, `dict.fromkeys(x)` or `isinstance(x, list)`: the type itself goes nowhere, so nobody can write `t.append(TABLE, x)`.
        if 'NULL' in steps[at].argrepr: return True
        after, asks = steps[at + 1:at + 2], steps[at - 2] if at > 1 else None
        if after and after[0].opname == 'LOAD_ATTR': return not any(after[0].argval in words for words in CHANGE.values())
        return bool(after) and after[0].opname == 'CALL' and asks is not None and asks.opname == 'LOAD_GLOBAL' and asks.argval == 'isinstance' and 'isinstance' not in around
    def code(c, around, outer):
        module, steps = None, list(dis.get_instructions(c))
        for at, i in enumerate(steps):
            op, arg = i.opname, i.argval
            if op in ('LOAD_GLOBAL', 'LOAD_NAME'):
                if arg in around: found = around[arg]
                elif arg in BUILTINS: found = getattr(builtins, arg)
                else: return False
                if arg in ('list', 'dict', 'set') and not called(steps, at, around): types_about.append(arg)
                if not value(found): return False
            elif op in ('LOAD_ATTR', 'LOAD_METHOD'):
                touched = [k for k, words in CHANGE.items() if arg in words]
                changes.update(touched)
                if not touched and arg not in names: return False
            elif op == 'IMPORT_NAME':
                module = arg
                if arg not in MODULES: return False
            elif op == 'IMPORT_FROM':
                if arg not in MODULES[module].split(): return False
            elif op in ('STORE_SUBSCR', 'DELETE_SUBSCR', 'STORE_SLICE'): changes.update((list, dict))
            elif op in ('STORE_DEREF', 'DELETE_DEREF'):
                if arg in outer: return False
            elif op.startswith('INPLACE_') or op == 'BINARY_OP' and i.argrepr.endswith('='):
                sign = i.argrepr if op == 'BINARY_OP' else op
                if sign in ('+=', '*=', 'INPLACE_ADD', 'INPLACE_MULTIPLY'): changes.add(list)
                else: changes.update((dict, set))
            elif op.startswith(('STORE_', 'DELETE_')) and not op.startswith(('STORE_FAST', 'DELETE_FAST')) or 'IMPORT' in op or 'BUILD_CLASS' in op or 'WITH' in op or 'ASYNC' in op or 'AWAIT' in op or 'SUPER' in op or op in ('LOAD_LOCALS', 'LOAD_CLASSDEREF', 'LOAD_FROM_DICT_OR_GLOBALS', 'LOAD_FROM_DICT_OR_DEREF', 'LOAD_SPECIAL', 'CALL_INTRINSIC_2', 'LOAD_BUILD_TEMPLATE', 'BUILD_TEMPLATE'): return False
        # Functions inside begin anew with each call, and so do the variables that they share with this one.
        return all(code(x, around, outer) for x in c.co_consts if isinstance(x, types.CodeType))
    if not value(f) or type(f) is type: return False
    if not kept & changes: return 'pure'
    # Something is changed by name, which may be a list of this one call: the tables are locked, and then it shows.
    return False if memory or types_about or sys.version_info < (3, 11) else 'locked'

class Changed(BaseException): pass
TOUCHED = []

def refuse(*a, **k):
    TOUCHED.append(1)
    raise Changed()

def locked_form(kind, words):
    form = dict.fromkeys(words.split(), refuse)
    # Written and sent on as what it is.
    form['__repr__'] = lambda self: repr(kind(self))
    form['__reduce_ex__'] = lambda self, protocol: (kind, (kind(self),))
    return type(kind.__name__, (kind,), form)

LOCKED = {
    list: locked_form(list, 'append extend insert remove pop clear sort reverse __setitem__ __delitem__ __iadd__ __imul__'),
    dict: locked_form(dict, 'update pop popitem setdefault clear __setitem__ __delitem__ __ior__'),
    set: locked_form(set, 'add discard remove pop clear update difference_update intersection_update symmetric_difference_update __ior__ __iand__ __isub__ __ixor__'),
}

def locked(f):
    # The same function over copies of its tables that nobody can write to. What the user has stays as it is.
    import functools, types
    done = {}
    def copy(v):
        if id(v) in done: return done[id(v)][1]
        new = v
        if type(v) is tuple: new = tuple(map(copy, v))
        elif type(v) in (list, set): new = LOCKED[type(v)](map(copy, v))
        elif type(v) is dict: new = LOCKED[dict]((copy(k), copy(x)) for k, x in v.items())
        elif type(v) is functools.partial: new = functools.partial(copy(v.func), *map(copy, v.args), **{k: copy(x) for k, x in v.keywords.items()})
        elif type(v) is types.FunctionType:
            cells = tuple(types.CellType() for _ in v.__closure__ or ())
            around = {'__builtins__': v.__globals__.get('__builtins__', __builtins__), '__name__': v.__globals__.get('__name__')}
            new = types.FunctionType(v.__code__, around, v.__name__, None, cells or None)
            done[id(v)] = v, new
            for cell, old in zip(cells, v.__closure__ or ()): cell.cell_contents = copy(old.cell_contents)
            new.__defaults__ = copy(v.__defaults__)
            new.__kwdefaults__ = v.__kwdefaults__ and {k: copy(x) for k, x in v.__kwdefaults__.items()}
            def fill(c):
                for n in c.co_names:
                    if n in v.__globals__ and n not in around: around[n] = copy(v.__globals__[n])
                for x in c.co_consts:
                    if isinstance(x, types.CodeType): fill(x)
            fill(v.__code__)
        done[id(v)] = v, new
        return new
    return copy(f)

def text_or_none(f):
    # What pandas makes of a column of these does not depend on the others in it.
    def g(v):
        x = f(v)
        if x is not None and type(x) is not str: refuse()
        return x
    return g

def over_series(f):
    # Still by pandas: what stands for NULL there is None in one version and NaN in another.
    return lambda s: s.map(f)

THAWED = {}

def thawed(how, command):
    # What a Ready stands for, made once in each process.
    if (how, command) not in THAWED:
        from pyspark.serializers import CPickleSerializer
        f, t = CPickleSerializer().loads(command)
        if how.startswith('map '): f = mapped(f)
        if how.endswith('locked'): f = locked(f)
        if how.startswith('map '): f = over_series(text_or_none(f))
        if len(THAWED) > 100: THAWED.clear()
        THAWED[how, command] = f, t
    return THAWED[how, command]

class Ready:
    def __init__(self, *what): self.what = what
    def __reduce__(self): return thawed, self.what

def mapped(f):
    # f of `lambda s: s.map(f)`, if that is all there is.
    import dis, types
    if type(f) is not types.FunctionType or f.__code__.co_argcount != 1 or f.__code__.co_flags & 0x2ac: return None
    steps = [i for i in dis.get_instructions(f) if i.opname not in ('RESUME', 'COPY_FREE_VARS', 'PRECALL', 'CACHE', 'NOP', 'NOT_TAKEN')]
    ops = [i.opname for i in steps]
    if len(ops) < 5 or ops[0] not in ('LOAD_FAST', 'LOAD_FAST_BORROW') or ops[1] not in ('LOAD_ATTR', 'LOAD_METHOD') or steps[1].argval != 'map' or ops[-2:] != ['CALL', 'RETURN_VALUE'] or steps[-2].arg != 1: return None
    how = steps[2]
    if len(ops) == 5 and how.opname == 'LOAD_GLOBAL': g = f.__globals__.get(how.argval)
    elif len(ops) == 5 and how.opname == 'LOAD_DEREF': g = f.__closure__[f.__code__.co_freevars.index(how.argval)].cell_contents
    elif len(ops) == 6 and how.opname == 'LOAD_CONST' and ops[3] == 'MAKE_FUNCTION' and isinstance(how.argval, types.CodeType): g = types.FunctionType(how.argval, f.__globals__)
    else: return None
    return g if type(g) is types.FunctionType and not g.__code__.co_flags & 0x2a0 else None

def different(table):
    # Each different row once, in the order of the first ones, and for every row the place of its like. None: it is not worth it.
    import numpy as np
    import pyarrow as pa
    n, codes = table.num_rows, None
    for c in table.columns:
        c, t = c.combine_chunks(), c.type
        if isinstance(c, pa.ChunkedArray): c = c.chunk(0) if c.num_chunks == 1 else pa.concat_arrays(c.chunks)
        # By their bits: 0.0 is not -0.0 for a function.
        if pa.types.is_float64(t): c = c.view(pa.int64())
        elif pa.types.is_float32(t): c = c.view(pa.int32())
        elif not (pa.types.is_integer(t) or pa.types.is_boolean(t) or pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_binary(t) or pa.types.is_date(t) or pa.types.is_timestamp(t) or pa.types.is_decimal(t)): return None
        d = c.dictionary_encode(null_encoding='encode')
        new = d.indices.to_numpy(zero_copy_only=False).astype(np.int64)
        if codes is not None:
            d = pa.array(codes * len(d.dictionary) + new).dictionary_encode()
            new = d.indices.to_numpy(zero_copy_only=False).astype(np.int64)
        codes, k = new, len(d.dictionary)
        if k * 10 > n * 9 and not LARGE: return None
    if codes is None: return None
    first = np.empty(k, np.int64)
    first[codes[::-1]] = np.arange(n - 1, -1, -1)
    return table.take(pa.array(first)), pa.array(codes)

def once(ask, command, table, how):
    # The function remembers nothing: it does not matter where, in which order and how often it is called.
    import pickle
    found = different(table)
    if how != 'pure': ask, command = dict(ask, locked=True), pickle.dumps(Ready(how, command), 4)
    todo, places = found or (table, None)
    n = todo.num_rows
    outs, at = [], 0
    for c in even(n, parts(n, SMALL_SHARE, 64)):
        outs.append((dict(ask, cuts=[c]), command, todo.slice(at, c)))
        at += c
    done = together(all_of(outs))
    return stream_of(done.take(places) if places is not None else done)

def wide(ask, command, data):
    # Several processes at once, where Spark has them too: every partition and every group is on its own there.
    import pyarrow as pa
    check_python(ask)
    kind, cuts = ask['eval'], ask['cuts']
    if kind not in (100, 101, 200, 201, 202, 204, 205, 207): return run(ask, command, data)
    table = pa.ipc.open_stream(data).read_all()
    n = table.num_rows
    # Spark calls no function for a partition without rows, and a worker that gets none answers nothing at all.
    if kind in (100, 101, 200) and cuts: cuts = [c for c in cuts if c]
    if n >= beyond(EQUAL_FROM) and table.num_columns and not counts(command) and (kind in (100, 101) or kind == 200 and ask['places'] == [0] and table.num_columns == 1 and pa.types.is_string(table.schema[0].type)):
        how = remembers_nothing(command, kind == 200)
        try:
            if how: return once(ask, command, table, how)
        except (Failed, Refused, Missing):
            if how == 'pure': raise
            # It did change a table, or failed: then it is told in the usual way.
            PURE[kind == 200, command] = None
    k = parts(n, SHARE, 8)
    if kind in (100, 101) or kind in (200, 204, 205, 207) and cuts is not None:
        whole = cuts or [n]
        if len(whole) < 4 or max(whole) * 4 > n:
            done = apart(ask, command, table, whole)
            if done: return done
    if cuts is None:
        # Where the partitions are is open. If it matters for the result, nobody can foresee it. So the rows are cut in two ways
        # that have no place in common and not the same number of parts, and both have to give the same.
        if kind in (100, 101): return run(ask, command, data)
        if counts(command) and n > 1: raise Missing('a function with an accumulator that gets several rows at once, where only Spark knows which ones')
        plans = [[[c] for c in even(n, k)]]
        if n > 1: plans.append([[c] for c in even(n, k + 1)])
    elif kind == 204: plans = [[[c] for c in cuts if c] or [[0]]]
    else: plans = [shares_of(cuts, parts(n + SMALL_SHARE, SMALL_SHARE, 16) if kind in (201, 202) else k)]
    if len(plans) == 1 and len(plans[0]) == 1: return run(dict(ask, cuts=plans[0][0]), command, data)
    jobs = []
    for plan in plans:
        at = 0
        for share in plan:
            jobs.append((dict(ask, cuts=share), command, table.slice(at, sum(share))))
            at += sum(share)
    outs = all_of(jobs)
    one = together(outs[:len(plans[0])])
    if len(plans) == 2 and not same(one, together(outs[len(plans[0]):])): raise Missing('a Python function that depends on which rows it gets together')
    return Added(stream_of(one), summed(outs))

class Added(bytes):
    # An answer, and what the functions added to accumulators on the way: for each number the parameter and the sum.
    def __new__(cls, data, sums):
        self = bytes.__new__(cls, data)
        self.sums = sums
        return self

def summed(answers):
    # Each answer began at zero, and the program adds them up as it does with those of Spark's tasks.
    import copy
    sums = {}
    for a in answers:
        for k, v in getattr(a, 'sums', {}).items():
            sums[k] = (v[0], v[0].addInPlace(sums[k][1], v[1]) if k in sums else copy.deepcopy(v[1]))
    return sums

def added_now():
    # What stands in the accumulators of this process after PySpark ran a task in it.
    from pyspark.accumulators import _accumulatorRegistry
    return {k: (a.accum_param, a._value) for k, a in _accumulatorRegistry.items() if k >= 0}

def noted(sums):
    # For the server, which only passes them on: `number:pickle` in hex.
    from pyspark import cloudpickle
    return ' '.join(str(k) + ':' + cloudpickle.dumps(v[1]).hex() for k, v in sums.items()).encode()

def together(answers):
    import pyarrow as pa
    parts = [t for t in (pa.ipc.open_stream(b).read_all() for b in answers) if t.num_columns]
    return pa.concat_tables(parts).combine_chunks() if parts else pa.table({})

# The bytes, too: NaN is not equal to itself.
def same(a, b): return a.equals(b) or stream_of(a) == stream_of(b)

# Functions that remember something from one piece to the next, or draw numbers.
IN_ONE = set()

def counts(command):
    # Whether the function has an accumulator with it (see `counter` in beside.py). Every call shows then, so none may come twice or be left out.
    return b'ferrorod accumulator ' in command

def apart(ask, command, table, cuts):
    # A large partition has one process in Spark, and what a function remembers goes from one batch to the next. When that makes
    # no difference, f(a + b) = f(a) + f(b), and then the pieces may be worked on at the same time. So the batches are shared out
    # in two ways that begin at different places: every batch but the first is answered twice, with other batches before it.
    # Only if all answers agree they count. None: it is not worth it, or they do not agree, and one process has to do it.
    import time
    kind, size = ask['eval'], 1000 if ask['eval'] in (100, 101) else 10000
    pieces = [min(size, c - i) for c in cuts for i in range(0, c, size)]
    k = min(8, len(pieces) // 2)
    if k < 2 or AT_ONCE < 4 or SMALL or (kind, command) in IN_ONE or counts(command): return None
    starts = [i * len(pieces) // k for i in range(k + 1)]
    others = [0] + [(a + b + 1) // 2 for a, b in zip(starts, starts[1:])] + [len(pieces)]
    jobs = []
    for plan in (starts, others):
        for a, b in zip(plan, plan[1:]):
            rows = sum(pieces[a:b])
            jobs.append((dict(ask, cuts=[rows] if kind in (205, 207) else pieces[a:b]), command, table.slice(sum(pieces[:a]), rows)))
    began = time.monotonic()
    try:
        first = run(jobs[0][0], command, stream_of(jobs[0][2]))
        if (time.monotonic() - began) * (k - 1) < seconds(CALL_TWICE if HELPERS else START): return None
        outs = [first] + all_of(jobs[1:], True)
        one = together(outs[:k])
        if same(one, together(outs[k:])): return stream_of(one)
    except (Failed, Refused, Missing): pass
    IN_ONE.add((kind, command))
    return None

HELPERS = []
import threading
CALLING = threading.Lock()
# Not FERROROD_CORES, nor the number of local[1]: they say how rows are divided, not how fast it may go.
AT_ONCE = 4 if LARGE else 1 if SMALL else min(8, os.cpu_count() or 1)
# Seconds after which helpers leave.
REST = 30

def memory():
    # Of the machine, or of the container.
    try: most = os.sysconf('SC_PAGE_SIZE') * os.sysconf('SC_PHYS_PAGES')
    except (ValueError, OSError, AttributeError): return 1 << 32
    try: return min(most, int(open('/sys/fs/cgroup/memory.max').read()))
    except (OSError, ValueError): return most

# So many helpers there may be on the whole machine, whatever the number of programs: one for two gigabytes, one for a core.
PLACES = max(1, min((os.cpu_count() or 1) - 1, memory() >> 31))

def slot():
    # A file whose lock the helper holds as long as it lives. None: all places are taken.
    import fcntl, tempfile
    home = os.path.join(tempfile.gettempdir(), 'ferrorod-helpers-' + str(os.getuid()))
    try:
        os.makedirs(home, 0o700, exist_ok=True)
        about = os.lstat(home)
        if about.st_uid != os.getuid() or about.st_mode & 0o170000 != 0o040000: return None
        for i in range(PLACES):
            fd = os.open(os.path.join(home, str(i)), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            try: fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB); return fd
            except OSError: os.close(fd)
    except OSError: pass
    return None

class Gone(Exception): pass

class Helper:
    # How many runs have helpers now, when the last one ended, and whether somebody waits to send them home.
    busy, since, watched = 0, 0.0, False
    def __init__(self, place):
        import subprocess
        try: self.p = subprocess.Popen([sys.executable] + sys.orig_argv[-4:-1] + ['helper'], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, pass_fds=(place,))
        finally: os.close(place)

    def close(self):
        try: self.p.stdin.close()
        except OSError: pass

    def ask(self, ask, command, data):
        try:
            for b in (json.dumps(ask).encode(), command, data): self.p.stdin.write(struct.pack('<q', len(b))); self.p.stdin.write(b)
            self.p.stdin.flush()
            out = self.p.stdout.read(struct.unpack('<q', self.p.stdout.read(8))[0])
        except (OSError, ValueError, struct.error): raise Gone()
        if out[:1] == b'r': return out[1:]
        if out[:1] == b'a':
            import pickle
            size = struct.unpack('<q', out[1:9])[0]
            return Added(out[9 + size:], pickle.loads(out[9:9 + size]))
        text = out[1:].decode()
        if out[:1] == b'f': raise Failed(text)
        if out[:1] == b'e': raise Refused(*text.split(chr(10), 1))
        raise Missing(text)

def send_home():
    # Helpers take memory, so they leave when nobody needed them for a while. One thread waits for that, whatever the number of runs: with one for each
    # run, a program with many short ones had thousands of them, and then the system gives no more.
    import time
    while True:
        with CALLING:
            left = REST if Helper.busy else Helper.since + REST - time.monotonic()
            if left <= 0:
                for h in HELPERS:
                    if h: h.close()
                HELPERS.clear()
                Helper.watched = False
                return
        time.sleep(left)

def helped():
    # A run with helpers is over.
    import time
    with CALLING:
        Helper.busy, Helper.since = Helper.busy - 1, time.monotonic()
        if Helper.watched: return
        Helper.watched = True
        threading.Thread(target=send_home, daemon=True).start()

def all_of(jobs, now=False):
    # The answers in the order of the jobs. This process begins alone if not `now`; the others are asked when it would take long.
    import time
    outs, left, helping, began = [None] * len(jobs), list(range(len(jobs)))[::-1], [], time.monotonic()
    def work_on(go):
        while True:
            try: i = left.pop()
            except IndexError: return
            ask, command, rows = jobs[i]
            try: outs[i] = go(ask, command, stream_of(rows))
            except Gone:
                # Somebody else does it, at last this process.
                left.append(i)
                return
            except Exception as e:
                outs[i] = e
                left.clear()
    def help_out(at):
        if HELPERS[at] is None or HELPERS[at].p.poll() is not None:
            HELPERS[at] = None
            place = slot()
            if place is None: return
            HELPERS[at] = Helper(place)
        work_on(HELPERS[at].ask)
    def call_help():
        many = min(AT_ONCE - 1, len(left))
        if not many: return
        with CALLING:
            Helper.busy += 1
            while len(HELPERS) < AT_ONCE - 1: HELPERS.append(None)
        helping.extend(threading.Thread(target=help_out, args=(i,)) for i in range(many))
        for h in helping: h.start()
    def one(ask, command, data):
        out = run(ask, command, data)
        if not helping and left and AT_ONCE > 1 and (time.monotonic() - began) / (len(jobs) - len(left)) * len(left) > seconds(CALL if HELPERS else START): call_help()
        return out
    try:
        if now and AT_ONCE > 1: call_help()
        work_on(one)
        for h in helping: h.join()
        work_on(one)
    finally:
        if helping: helped()
    for o in outs:
        if isinstance(o, Exception): raise o
    return outs

def check_python(ask):
    mine = '%d.%d' % sys.version_info[:2]
    if ask['python'] != mine: raise Missing('a function of Python ' + ask['python'] + ' in Python ' + mine + ' (FERROROD_PYTHON names another one)')

def run(ask, command, data):
    if ask.get('locked'):
        TOUCHED.clear()
        try: return run(dict(ask, locked=False), command, data)
        finally:
            if TOUCHED: raise Missing('a Python function that changes a table')
    # A task that ended well has told what it added. The others count for nothing, as in Spark.
    sums = []
    out = run_there(ask, command, data, sums)
    return Added(out, summed(sums)) if sums else out

class Part:
    def __init__(self, sums): self.sums = sums

def run_there(ask, command, data, sums):
    import pickle
    import pyarrow as pa
    from pyspark import worker
    from pyspark.serializers import CPickleSerializer
    kind = ask['eval']
    table = pa.ipc.open_stream(data).read_all()
    if kind in (205, 207) and 'part' not in ask:
        # Every partition has a run of its own.
        at, outs = 0, []
        whole = as_struct(table)
        for n in ask['cuts']:
            t = run_there(dict(ask, part=whole.slice(at, n)), command, data, sums)
            if t.num_columns: outs.append(t)
            at += n
        return stream_of(pa.concat_tables(outs) if outs else pa.table({}))
    if 'part' in ask: table = ask['part']
    head = io.BytesIO()
    number = lambda n: head.write(struct.pack('!i', n))
    def text(b): number(len(b)); head.write(b)
    flag = lambda b: head.write(struct.pack('!?', b))
    number(0); text(ask['python'].encode()); flag(False); number(0); text(b'')
    for _ in range(3): number(0)
    head.write(struct.pack('!q', 0)); number(1); number(0); number(0)
    text(b''); number(0); flag(False); number(0)
    number(kind)
    if kind != 100:
        conf = {'spark.sql.session.timeZone': ask['zone'], 'spark.sql.execution.arrow.maxRecordsPerBatch': '10000', 'spark.sql.execution.pandas.convertToArrowArraySafely': 'false', 'spark.sql.legacy.execution.pandas.groupedMap.assignColumnsByName': 'true'}
        number(len(conf))
        for k, v in conf.items(): text(k.encode()); text(v.encode())
    flag(False)
    number(1)
    places = ask['places']
    number(len(places))
    for i in places:
        # A place, or a place and the name of the parameter.
        i, name = i if isinstance(i, list) else (i, None)
        number(i)
        if kind in (100, 101, 200, 202, 204, 203): flag(name is not None)
        if name is not None: text(name.encode())
    number(1); text(command)
    if kind == 100:
        rows = rows_of(table)
        for i in range(0, len(rows), 100): text(pickle.dumps(rows[i:i + 100], 4))
        number(-1)
    else:
        cuts = ask['cuts'] if 'part' not in ask else None
        if kind in (200, 204): cuts = [min(10000, n - i) for n in cuts for i in range(0, n, 10000)]
        head.write(stream_of(table, cuts if kind != 101 else None))
    number(-4)
    head.seek(0)
    out = io.BytesIO()
    try: worker.main(head, out)
    except SystemExit: pass
    back = io.BytesIO(out.getvalue())
    take = lambda: struct.unpack('!i', back.read(4))[0]
    if kind == 100:
        _, t = CPickleSerializer().loads(command)
        values = []
        while True:
            n = take()
            if n == -2: raise Failed(back.read(take()).decode())
            if n < 0: break
            values.extend(pickle.loads(back.read(n)))
        keep(sums)
        done = column_of(values, t)
        return stream_of(pa.table([done], names=['r']))
    n = take()
    if n == -2: raise Failed(back.read(take()).decode())
    if n in (-1, -3) and kind in (201, 205, 207):
        keep(sums)
        return pa.table({}) if 'part' in ask else stream_of(pa.table({}))
    if n != -6: raise Missing('what a Python function returned')
    done = pa.ipc.open_stream(back).read_all()
    # What went wrong after the first rows stands behind them.
    if back.read(4) == struct.pack('!i', -2): raise Failed(back.read(take()).decode())
    keep(sums)
    if kind in (201, 205, 207):
        done = pa.Table.from_batches([pa.RecordBatch.from_struct_array(b.column(0)) for b in done.to_batches()], schema=pa.schema(list(done.schema.field(0).type)))
        if 'part' in ask: return done
    return stream_of(done)

def keep(sums):
    now = added_now()
    if now: sums.append(Part(now))

def answered(go, ask, command, data, tell=noted):
    try:
        out = go(ask, command, data)
        if not getattr(out, 'sums', None): return b'r', out
        said = tell(out.sums)
        return b'a', struct.pack('<q', len(said)) + said + out
    except Failed as e:
        # How long the pieces are is up to Spark, and so is whether this fails.
        return (b'm' if 'was not the required length' in str(e) else b'f'), str(e).encode()
    except Refused as e: return b'e', str(e).encode()
    except Missing as e: return b'm', str(e).encode()
    except Exception:
        import traceback
        return b'm', ('a Python function: ' + traceback.format_exc()).encode()

def serve(f, send, go, tell=noted):
    # Answers one question after the other, until nobody asks any more.
    os.environ['SPARK_SIMPLIFIED_TRACEBACK'] = '1'
    null = os.open(os.devnull, os.O_WRONLY)
    os.dup2(null, 1)
    def block():
        n = f.read(8)
        if len(n) < 8: sys.exit(0)
        return f.read(struct.unpack('<q', n)[0])
    while True:
        ask, command, data = json.loads(block()), block(), block()
        if 'holds' in ask:
            out = ' '.join(map(str, [threading.active_count(), len(os.listdir('/dev/fd')) - 1, len([h for h in HELPERS if h])])).encode()
            send(struct.pack('<q', len(out) + 1) + b'r' + out)
            continue
        mark, out = answered(go, ask, command, data, tell)
        send(struct.pack('<q', len(out) + 1) + mark + out)

def work():
    word = sys.stdin.buffer.read()
    try:
        import pandas, pyarrow
        from pyspark import worker
    except Exception as e:
        print('a Python with pyspark, pandas and pyarrow is needed: ' + str(e).splitlines()[0]); return
    s = socket.create_connection(('127.0.0.1', int(sys.argv[1])))
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    s.sendall(word)
    print('ready', flush=True)
    serve(s.makefile('rb'), s.sendall, wide)

def help_worker():
    # What the functions print must not get between the answers.
    out = os.fdopen(os.dup(1), 'wb')
    def send(b): out.write(b); out.flush()
    # The functions may read, too.
    questions = os.fdopen(os.dup(0), 'rb')
    os.dup2(os.open(os.devnull, os.O_RDONLY), 0)
    from pyspark import cloudpickle
    serve(questions, send, run, cloudpickle.dumps)

if sys.argv[-1] == 'worker': work()
elif sys.argv[-1] == 'helper': help_worker()
else: launch()
'''
assert '"' not in code and '\\' not in code and '$' not in code
open('src/connect/worker.blood','w').write('''/// The program that runs the functions of the user. It is Python, and the only thing here that is no Blood: the functions are Python too.
///
/// It gives them to the same code of PySpark that Spark itself starts, so arguments and results have the forms they have there.
namespace ferrorod

const WORKER: str = "'''+code.strip('\n')+'''
"
''')
